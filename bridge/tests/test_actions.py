"""PR-3 unit tests covering the 19-action Pydantic registry, async lifecycle, pause interruption, errors, and EmptyDictAsList."""

from __future__ import annotations

import asyncio
import json
import math
import pathlib
import struct
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from factorio_bridge.actions import (
    ACTION_REGISTRY,
    VALID_DIRECTIONS,
    GetRecipesResult,
    GetTechnologiesResult,
    ScanEntitiesResult,
    ScanResourcesResult,
    format_validation_error,
    validate_action_params,
)
from factorio_bridge.app import create_app
from factorio_bridge.broker import BrokerError, FactorioBroker, RunLogger
from factorio_bridge.rcon_client import (
    SERVERDATA_AUTH,
    SERVERDATA_AUTH_RESPONSE,
    SERVERDATA_RESPONSE_VALUE,
    PriorityRconClient,
    RconConfig,
    pack_packet,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MOD_DIR = REPO_ROOT / "mod" / "agent_bridge"

EXPECTED_26_ACTIONS = {
    "move_to",
    "mine_nearest",
    "craft_item",
    "place_entity",
    "rotate_entity",
    "pick_up_entity",
    "repair_entity",
    "insert_items",
    "take_items",
    "set_recipe",
    "set_research",
    "cancel_task",
    "get_task_status",
    "wait_ticks",
    "scan_resources",
    "scan_entities",
    "scan_hostiles",
    "scan_water_edges",
    "scan_buildable_area",
    "inspect_entity",
    "check_placement",
    "get_recipes",
    "get_technologies",
    "say",
    "message_agent",
    "add_chart_tag",
}


async def _read_raw_frame(reader: asyncio.StreamReader) -> tuple[int, int, str]:
    header = await reader.readexactly(4)
    (size,) = struct.unpack("<i", header)
    payload = await reader.readexactly(size)
    assert payload[-2:] == b"\x00\x00"
    req_id, pkt_type = struct.unpack("<ii", payload[:8])
    body = payload[8:-2].decode("utf-8")
    return req_id, pkt_type, body


class _MockRconServer:
    def __init__(self, command_handler: Callable[[str], str]) -> None:
        self.command_handler = command_handler
        self._server: asyncio.AbstractServer | None = None
        self.port = 0

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            req_id, pkt_type, _body = await _read_raw_frame(reader)
            assert pkt_type == SERVERDATA_AUTH
            writer.write(pack_packet(req_id, SERVERDATA_AUTH_RESPONSE, ""))
            await writer.drain()
            while True:
                cmd_id, _cmd_type, cmd_body = await _read_raw_frame(reader)
                reply = self.command_handler(cmd_body)
                writer.write(pack_packet(cmd_id, SERVERDATA_RESPONSE_VALUE, reply))
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    async def __aenter__(self) -> _MockRconServer:
        self._server = await asyncio.start_server(self._handle_client, "127.0.0.1", 0)
        self.port = int(self._server.sockets[0].getsockname()[1])
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()


class _FakeActionLuaBackend:
    """Deterministic Lua backend simulating PR-3 async tasks, errors, and empty-table scan results."""

    def __init__(self) -> None:
        self.tick = 100
        self.agents: dict[str, dict[str, Any]] = {}
        self.tasks: dict[str, dict[str, Any]] = {}
        self.task_seq = 0
        self.polls_to_complete = 2
        self.force_task_error: dict[str, Any] | None = None
        self.never_finish = False
        self.return_empty_scans = False
        self.custom_error_by_action: dict[str, dict[str, Any]] = {}
        self.rpc_log: list[dict[str, Any]] = []

    def _ok(self, req_id: str, data: Any) -> str:
        return json.dumps({"req_id": req_id, "tick": self.tick, "ok": True, "data": data, "error": None})

    def _err(self, req_id: str, code: str, message: str, details: dict[str, Any], hint: str) -> str:
        return json.dumps(
            {
                "req_id": req_id,
                "tick": self.tick,
                "ok": False,
                "data": None,
                "error": {"code": code, "message": message, "details": details, "hint": hint},
            }
        )

    def handle_command(self, cmd: str) -> str:
        if cmd.startswith("/sc "):
            return json.dumps({"base": "2.1.28", "agent_bridge": "0.1.0"})
        assert cmd.startswith("/agent_rpc ")
        req = json.loads(cmd[len("/agent_rpc ") :])
        self.rpc_log.append(req)
        self.tick += 5
        action = req["action"]
        req_id = req.get("req_id", "")
        agent_id = req.get("agent_id")
        params = req.get("params") or {}

        if action == "ping":
            return self._ok(
                req_id,
                {
                    "pong": True,
                    "mod": "agent_bridge",
                    "version": "0.1.0",
                    "active_mods": {"base": "2.1.28", "agent_bridge": "0.1.0"},
                    "tick": self.tick,
                },
            )

        if action == "spawn_agent":
            record = {
                "id": agent_id,
                "parent_agent_id": None,
                "role": "engineer",
                "color": "#38BDF8",
                "unit_number": 100 + len(self.agents),
                "position": {"x": 0.0, "y": 0.0},
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "active_task": {"kind": "idle", "status": "idle"},
                "path_waypoints": {},
                "thought_summary": "",
                "inventory": {"burner-mining-drill": 1, "stone-furnace": 1, "iron-plate": 8},
                "crafting_queue": {},
                "stats": {"mined": 0, "crafted": 0, "placed": 0},
            }
            self.agents[agent_id] = record
            return self._ok(req_id, record)

        if action == "list_agents":
            ordered = [self.agents[k] for k in sorted(self.agents)]
            return self._ok(req_id, {"overlay_enabled": True, "agents": ordered if ordered else {}})

        if action == "get_telemetry":
            ordered = [self.agents[k] for k in sorted(self.agents)]
            return self._ok(
                req_id,
                {
                    "tick": self.tick,
                    "overlay_enabled": True,
                    "agents": ordered if ordered else {},
                    "landmarks": {},
                    "production": {},
                    "power": {"networks": {}},
                    "research": {},
                },
            )

        if action == "set_agent_paused":
            self.agents[agent_id]["paused"] = bool(params["paused"])
            return self._ok(req_id, {"agent_id": agent_id, "paused": self.agents[agent_id]["paused"]})

        if action == "set_agent_thought":
            self.agents[agent_id]["thought_summary"] = str(params.get("thought", ""))[:48]
            return self._ok(req_id, {"agent_id": agent_id, "thought_summary": self.agents[agent_id]["thought_summary"]})

        if action in self.custom_error_by_action:
            err = self.custom_error_by_action[action]
            return self._err(req_id, err["code"], err["message"], err.get("details", {}), err.get("hint", ""))

        if action in ("move_to", "mine_nearest", "craft_item", "wait_ticks"):
            self.task_seq += 1
            tid = f"{agent_id}-t{self.task_seq}"
            kind_map = {
                "move_to": "walking",
                "mine_nearest": "mining",
                "craft_item": "crafting",
                "wait_ticks": "waiting",
            }
            self.tasks[tid] = {
                "task_id": tid,
                "agent_id": agent_id,
                "kind": kind_map[action],
                "status": "running",
                "polls": 0,
                "target": params,
            }
            return self._ok(
                req_id,
                {
                    "task_id": tid,
                    "kind": kind_map[action],
                    "status": "running",
                    "eta_ticks": 30,
                },
            )

        if action == "cancel_task":
            for t in self.tasks.values():
                if t["agent_id"] == agent_id and t["status"] == "running":
                    t["status"] = "cancelled"
                    return self._ok(req_id, {"cancelled": True, "task_id": t["task_id"], "previous_kind": t["kind"]})
            return self._ok(req_id, {"cancelled": False, "task_id": None, "previous_kind": "idle"})

        if action == "get_task_status":
            tid = params.get("task_id")
            t = self.tasks.get(tid)
            if t is None:
                return self._ok(req_id, {"task_id": tid, "kind": "unknown", "status": "unknown", "position": {"x": 0, "y": 0}})
            agent = self.agents[agent_id]
            if t["status"] == "running" and not agent["paused"] and not self.never_finish:
                t["polls"] += 1
                if t["polls"] >= self.polls_to_complete:
                    if self.force_task_error is not None:
                        t["status"] = "failed"
                        t["error"] = self.force_task_error
                    else:
                        t["status"] = "completed"
                        t["result"] = {"done": True, "target": t["target"]}
            return self._ok(
                req_id,
                {
                    "task_id": tid,
                    "kind": t["kind"],
                    "status": t["status"],
                    "progress": 1.0 if t["status"] == "completed" else 0.5,
                    "eta_ticks": 0 if t["status"] != "running" else 15,
                    "position": {"x": 4.0, "y": -2.0},
                    "result": t.get("result"),
                    "error": t.get("error"),
                    "paused": agent["paused"],
                },
            )

        if action == "scan_resources":
            if self.return_empty_scans:
                return self._ok(req_id, {"origin": {"x": 0, "y": 0}, "radius": 48, "total_patches": 0, "patches": {}})
            return self._ok(
                req_id,
                {
                    "origin": {"x": 0, "y": 0},
                    "radius": 48,
                    "total_patches": 1,
                    "patches": [
                        {
                            "resource": "iron-ore",
                            "center": {"x": 12.5, "y": -8.0},
                            "nearest_tile": {"x": 9.5, "y": -6.5},
                            "distance": 11.51,
                            "tile_count": 140,
                            "total_amount": 95000,
                            "bounds": {"min_x": 9.5, "min_y": -11.5, "max_x": 16.5, "max_y": -5.5},
                        }
                    ],
                },
            )

        if action == "scan_entities":
            if self.return_empty_scans:
                return self._ok(
                    req_id,
                    {"origin": {"x": 0, "y": 0}, "radius": 32, "total": 0, "offset": 0, "limit": 25, "entities": {}},
                )
            return self._ok(
                req_id,
                {
                    "origin": {"x": 0, "y": 0},
                    "radius": 32,
                    "total": 1,
                    "offset": 0,
                    "limit": 25,
                    "entities": [
                        {
                            "unit_number": 501,
                            "name": "stone-furnace",
                            "type": "furnace",
                            "position": {"x": 4.0, "y": 0.0},
                            "distance": 4.0,
                            "direction": "north",
                            "force": "player",
                            "owner_agent_id": agent_id,
                        }
                    ],
                },
            )

        if action == "get_recipes":
            if self.return_empty_scans:
                return self._ok(req_id, {"total": 0, "offset": 0, "limit": 20, "recipes": {}})
            return self._ok(
                req_id,
                {
                    "total": 1,
                    "offset": 0,
                    "limit": 20,
                    "recipes": [
                        {
                            "name": "iron-gear-wheel",
                            "category": "crafting",
                            "energy": 0.5,
                            "ingredients": [{"name": "iron-plate", "amount": 2}],
                            "products": [{"name": "iron-gear-wheel", "amount": 1}],
                        }
                    ],
                },
            )

        if action == "get_technologies":
            if self.return_empty_scans:
                return self._ok(
                    req_id,
                    {
                        "current_research": None,
                        "research_progress": 0.0,
                        "total": 0,
                        "offset": 0,
                        "limit": 20,
                        "technologies": {},
                    },
                )
            return self._ok(
                req_id,
                {
                    "current_research": None,
                    "research_progress": 0.0,
                    "total": 1,
                    "offset": 0,
                    "limit": 20,
                    "technologies": [
                        {
                            "name": "automation",
                            "researched": False,
                            "researchable": True,
                            "count": 10,
                            "ingredients": [{"name": "automation-science-pack", "amount": 1}],
                            "prerequisites": {},
                            "unlocks": ["assembling-machine-1"],
                        }
                    ],
                },
            )

        return self._ok(req_id, {"action": action, "params": params})


@pytest.mark.unit
def test_action_registry_covers_all_26_actions_and_bounds() -> None:
    assert set(ACTION_REGISTRY.keys()) == EXPECTED_26_ACTIONS
    assert len(ACTION_REGISTRY) == 26

    # Valid minimal payloads for all 26 actions
    valid_samples: dict[str, dict[str, Any]] = {
        "move_to": {"x": 10.5, "y": -4.0},
        "mine_nearest": {"resource": "iron-ore", "count": 5},
        "craft_item": {"recipe": "iron-gear-wheel", "count": 2},
        "place_entity": {"name": "stone-furnace", "x": 3.0, "y": 4.0, "direction": "east"},
        "rotate_entity": {"unit_number": 42, "direction": "south"},
        "pick_up_entity": {"x": 3.0, "y": 4.0},
        "repair_entity": {"unit_number": 42, "amount": 50.0},
        "insert_items": {"unit_number": 42, "item": "coal", "count": 5},
        "take_items": {"unit_number": 42, "item": "iron-plate", "count": 10},
        "set_recipe": {"unit_number": 42, "recipe": "iron-gear-wheel"},
        "set_research": {"technology": "automation"},
        "cancel_task": {},
        "get_task_status": {},
        "wait_ticks": {"ticks": 60},
        "scan_resources": {},
        "scan_entities": {},
        "scan_hostiles": {"radius": 48.0, "limit": 20},
        "scan_water_edges": {"radius": 48.0, "limit": 8},
        "scan_buildable_area": {"radius": 32.0, "width": 8, "height": 8, "max_results": 4},
        "inspect_entity": {"unit_number": 42},
        "check_placement": {"name": "burner-mining-drill", "x": 1.0, "y": 2.0, "direction": "west"},
        "get_recipes": {},
        "get_technologies": {},
        "say": {"message": "Starting iron smelting"},
        "message_agent": {"to_agent_id": "power-1", "message": "40 iron-plate at Depot"},
        "add_chart_tag": {"x": 12.0, "y": -6.0, "text": "Iron Zone", "icon": "iron-plate"},
    }
    for action_name, sample in valid_samples.items():
        spec, validated = validate_action_params(action_name, {**sample, "thought": "Testing action"})
        assert spec.name == action_name
        assert validated.thought == "Testing action"

    # Bounds enforcement: scan radius <= 64, scan_resources limit <= 20, scan_entities limit <= 50,
    # get_recipes/get_technologies limit <= 30, thought <= 48 chars, target requires unit_number or (x, y)
    with pytest.raises(ValidationError):
        validate_action_params("scan_resources", {"radius": 65})
    with pytest.raises(ValidationError):
        validate_action_params("scan_resources", {"limit": 21})
    with pytest.raises(ValidationError):
        validate_action_params("scan_entities", {"limit": 51})
    with pytest.raises(ValidationError):
        validate_action_params("get_recipes", {"limit": 31})
    with pytest.raises(ValidationError):
        validate_action_params("get_technologies", {"limit": 31})
    with pytest.raises(ValidationError):
        validate_action_params("cancel_task", {"thought": "x" * 49})
    with pytest.raises(ValidationError):
        validate_action_params("inspect_entity", {})
    with pytest.raises(ValidationError):
        validate_action_params("move_to", {"x": 1, "y": 2, "unknown_flag": True})

    # scan_buildable_area accepts optional x/y and rejects non-finite coordinates
    _, sba_xy = validate_action_params("scan_buildable_area", {"x": 12.5, "y": -4.0, "width": 6, "height": 6})
    assert getattr(sba_xy, "x") == 12.5
    assert getattr(sba_xy, "y") == -4.0
    with pytest.raises(ValidationError):
        validate_action_params("scan_buildable_area", {"x": math.nan, "y": 0.0})
    with pytest.raises(ValidationError):
        validate_action_params("scan_buildable_area", {"x": 0.0, "y": math.inf})


@pytest.mark.unit
@pytest.mark.parametrize("bad_dir", [0, 2, 4, 8, 12, "northeast", "NORTH", "up"])
def test_string_direction_enforcement_rejects_numeric_and_invalid_values(bad_dir: Any) -> None:
    for action_name, base in (
        ("place_entity", {"name": "burner-mining-drill", "x": 1, "y": 1}),
        ("rotate_entity", {"unit_number": 5}),
        ("check_placement", {"name": "burner-mining-drill", "x": 1, "y": 1}),
    ):
        with pytest.raises(ValidationError) as exc_info:
            validate_action_params(action_name, {**base, "direction": bad_dir})
        detail = format_validation_error(action_name, exc_info.value)
        assert detail.code == "INVALID_PARAMS"
        assert "north" in detail.hint and "west" in detail.hint

    for good_dir in VALID_DIRECTIONS:
        _, validated = validate_action_params("place_entity", {"name": "stone-furnace", "x": 1, "y": 1, "direction": good_dir})
        assert getattr(validated, "direction") == good_dir


@pytest.mark.unit
def test_empty_dict_as_list_coercion_on_all_scan_models() -> None:
    res = ScanResourcesResult.model_validate({"origin": {"x": 0, "y": 0}, "radius": 48, "total_patches": 0, "patches": {}})
    assert res.patches == []

    ent = ScanEntitiesResult.model_validate(
        {"origin": {"x": 0, "y": 0}, "radius": 32, "total": 0, "offset": 0, "limit": 25, "entities": {}}
    )
    assert ent.entities == []

    rec = GetRecipesResult.model_validate({"total": 0, "offset": 0, "limit": 20, "recipes": {}})
    assert rec.recipes == []

    tech = GetTechnologiesResult.model_validate(
        {
            "current_research": None,
            "research_progress": 0,
            "total": 1,
            "offset": 0,
            "limit": 20,
            "technologies": [
                {
                    "name": "automation",
                    "researched": False,
                    "researchable": True,
                    "count": 10,
                    "ingredients": {},
                    "prerequisites": {},
                    "unlocks": {},
                }
            ],
        }
    )
    assert tech.technologies[0].ingredients == []
    assert tech.technologies[0].prerequisites == []
    assert tech.technologies[0].unlocks == []


@pytest.mark.unit
def test_async_task_lifecycle_completed_cancelled_failed_timeout_and_nonblocking(tmp_path: pathlib.Path) -> None:
    backend = _FakeActionLuaBackend()

    async def _run() -> None:
        async with _MockRconServer(backend.handle_command) as srv:
            broker = FactorioBroker(
                PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret")),
                RunLogger(tmp_path / "runs"),
                task_poll_interval_s=0.01,
            )
            await broker.start(start_poller=False)
            try:
                await broker.spawn_agent("bot-1")

                # 1. Non-blocking await_completion=False returns immediately with status="running"
                started = await broker.dispatch_action(
                    "bot-1",
                    "move_to",
                    {"x": 10, "y": 5, "await_completion": False, "thought": "Scout iron"},
                )
                assert started["ok"] is True
                assert started["data"]["status"] == "running"
                assert started["data"]["task_id"]

                # Cancel running task
                cancelled = await broker.dispatch_action("bot-1", "cancel_task", {})
                assert cancelled["data"]["cancelled"] is True

                # 2. Blocking await_completion=True polls until status="completed"
                backend.polls_to_complete = 2
                completed = await broker.dispatch_action(
                    "bot-1",
                    "mine_nearest",
                    {"resource": "iron-ore", "count": 3, "await_completion": True, "timeout_s": 2.0},
                )
                assert completed["ok"] is True
                assert completed["data"]["status"] == "completed"
                assert completed["data"]["result"]["done"] is True

                # 3. Task failure surfaces self-correcting error envelope
                backend.force_task_error = {
                    "code": "INVENTORY_FULL",
                    "message": "Inventory full while mining",
                    "details": {"mined": 2},
                    "hint": "Deposit items into a furnace or chest.",
                }
                with pytest.raises(BrokerError) as fail_exc:
                    await broker.dispatch_action(
                        "bot-1",
                        "mine_nearest",
                        {"resource": "iron-ore", "count": 5, "await_completion": True, "timeout_s": 2.0},
                    )
                assert fail_exc.value.status_code == 400
                assert fail_exc.value.error.code == "INVENTORY_FULL"
                assert "chest" in fail_exc.value.error.hint
                backend.force_task_error = None

                # 4. Exceeding timeout_s returns a NON-ERROR progress response (ok=True, timed_out=True)
                backend.never_finish = True
                prog = await broker.dispatch_action(
                    "bot-1",
                    "move_to",
                    {"x": 50, "y": 50, "await_completion": True, "timeout_s": 0.05},
                )
                assert prog["ok"] is True
                assert prog["data"]["status"] == "running"
                assert prog["data"]["timed_out"] is True
                assert "position" in prog["data"]
                assert "eta_ticks" in prog["data"]
                assert "get_task_status" in prog["data"]["hint"]
            finally:
                await broker.stop()

    asyncio.run(_run())


@pytest.mark.unit
def test_await_completion_interrupts_immediately_on_agent_paused(tmp_path: pathlib.Path) -> None:
    backend = _FakeActionLuaBackend()
    backend.never_finish = True

    async def _run() -> None:
        async with _MockRconServer(backend.handle_command) as srv:
            # Deliberately large poll interval (5.0s) to prove pause interrupts immediately via asyncio.Event
            broker = FactorioBroker(
                PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret")),
                RunLogger(tmp_path / "runs"),
                task_poll_interval_s=5.0,
            )
            await broker.start(start_poller=False)
            try:
                await broker.spawn_agent("bot-1")

                t_start = time.monotonic()
                move_task = asyncio.create_task(
                    broker.dispatch_action(
                        "bot-1",
                        "move_to",
                        {"x": 40, "y": 40, "await_completion": True, "timeout_s": 20.0},
                    )
                )
                await asyncio.sleep(0.05)
                await broker.pause_agent("bot-1")

                with pytest.raises(BrokerError) as exc_info:
                    await move_task
                elapsed = time.monotonic() - t_start

                assert exc_info.value.status_code == 409
                assert exc_info.value.error.code == "AGENT_PAUSED"
                assert "resume" in exc_info.value.error.hint.lower()
                assert elapsed < 1.0, f"Expected immediate pause interruption, took {elapsed:.2f}s"
            finally:
                await broker.stop()

    asyncio.run(_run())


@pytest.mark.unit
def test_rest_error_envelopes_empty_scans_directives_and_2kb_payload_caps(tmp_path: pathlib.Path) -> None:
    backend = _FakeActionLuaBackend()

    loop = asyncio.new_event_loop()
    ready = threading.Event()
    srv_holder: list[_MockRconServer] = []

    def _run_loop() -> None:
        asyncio.set_event_loop(loop)
        srv = _MockRconServer(backend.handle_command)
        loop.run_until_complete(srv.__aenter__())
        srv_holder.append(srv)
        ready.set()
        loop.run_forever()
        loop.run_until_complete(srv.__aexit__(None, None, None))
        loop.close()

    thread = threading.Thread(target=_run_loop, daemon=True)
    thread.start()
    assert ready.wait(timeout=2.0)

    try:
        broker = FactorioBroker(
            PriorityRconClient(RconConfig("127.0.0.1", srv_holder[0].port, "secret")),
            RunLogger(tmp_path / "runs"),
            task_poll_interval_s=0.01,
        )
        app = create_app(broker, start_poller=False)

        with TestClient(app) as client:
            assert client.post("/api/agents", json={"agent_id": "bot-1"}).status_code == 201

            # Queue directive and verify it surfaces in action responses
            d_resp = client.post("/api/agents/bot-1/directive", json={"text": "Prioritize coal", "pause": False})
            assert d_resp.status_code == 201

            # Typical responses stay well under 2 KB
            for action_name, payload in (
                ("scan_resources", {"radius": 48, "limit": 10}),
                ("scan_entities", {"radius": 32, "limit": 25}),
                ("get_recipes", {"limit": 20}),
                ("get_technologies", {"limit": 20}),
            ):
                resp = client.post(f"/api/agents/bot-1/actions/{action_name}", json=payload)
                assert resp.status_code == 200
                raw_bytes = resp.content
                assert len(raw_bytes) <= 2048, f"{action_name} exceeded 2 KB: {len(raw_bytes)} bytes"
                body = resp.json()
                assert body["ok"] is True
                assert len(body["pending_directives"]) == 1
                assert body["pending_directives"][0]["text"] == "Prioritize coal"

            # Empty Lua {} scan results coerce cleanly to [] over HTTP
            backend.return_empty_scans = True
            assert client.post("/api/agents/bot-1/actions/scan_resources", json={}).json()["data"]["patches"] == []
            assert client.post("/api/agents/bot-1/actions/scan_entities", json={}).json()["data"]["entities"] == []
            assert client.post("/api/agents/bot-1/actions/get_recipes", json={}).json()["data"]["recipes"] == []
            assert client.post("/api/agents/bot-1/actions/get_technologies", json={}).json()["data"]["technologies"] == []
            backend.return_empty_scans = False

            # Self-correcting error envelopes: OUT_OF_REACH, COLLISION, MISSING_ITEM
            for action_name, req_payload, err_spec in (
                (
                    "mine_nearest",
                    {"resource": "iron-ore"},
                    {
                        "code": "OUT_OF_REACH",
                        "message": "Target out of reach",
                        "details": {"distance": 9.5, "max_reach": 2.7},
                        "hint": "Call move_to within 2 tiles first.",
                    },
                ),
                (
                    "place_entity",
                    {"name": "stone-furnace", "x": 2, "y": 2, "direction": "north"},
                    {
                        "code": "COLLISION",
                        "message": "Cannot place stone-furnace",
                        "details": {
                            "blocking_entity": {"name": "tree-01", "position": {"x": 2, "y": 2}},
                            "nearest_valid_position": {"x": 4, "y": 2},
                        },
                        "hint": "Retry place_entity at nearest_valid_position (4, 2).",
                    },
                ),
                (
                    "place_entity",
                    {"name": "burner-mining-drill", "x": 2, "y": 2, "direction": "east"},
                    {
                        "code": "MISSING_ITEM",
                        "message": "Missing burner-mining-drill",
                        "details": {"item": "burner-mining-drill", "needed": 1, "have": 0, "missing": 1},
                        "hint": "Craft burner-mining-drill first.",
                    },
                ),
            ):
                backend.custom_error_by_action[action_name] = err_spec
                r = client.post(f"/api/agents/bot-1/actions/{action_name}", json=req_payload)
                assert r.status_code == 400
                ebody = r.json()
                assert ebody["ok"] is False
                assert ebody["error"]["code"] == err_spec["code"]
                assert ebody["error"]["details"] == err_spec["details"]
                assert ebody["error"]["hint"] == err_spec["hint"]
            backend.custom_error_by_action.clear()

            # Invalid numeric direction rejected with HTTP 422 + self-correcting hint
            bad_dir = client.post(
                "/api/agents/bot-1/actions/place_entity",
                json={"name": "stone-furnace", "x": 1, "y": 1, "direction": 4},
            )
            assert bad_dir.status_code == 422
            assert bad_dir.json()["error"]["code"] == "INVALID_PARAMS"
            assert "north" in bad_dir.json()["error"]["hint"]

            # Unknown action rejected with HTTP 400 + supported_actions
            unknown = client.post("/api/agents/bot-1/actions/fly_rocket", json={})
            assert unknown.status_code == 400
            assert unknown.json()["error"]["code"] == "UNKNOWN_ACTION"
            assert "move_to" in unknown.json()["error"]["details"]["supported_actions"]
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=2.0)


@pytest.mark.unit
def test_reconcile_and_telemetry_prune_directives_for_removed_agents(tmp_path: pathlib.Path) -> None:
    backend = _FakeActionLuaBackend()

    async def _run() -> None:
        async with _MockRconServer(backend.handle_command) as srv:
            broker = FactorioBroker(
                PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret")),
                RunLogger(tmp_path / "runs"),
            )
            await broker.start(start_poller=False)
            try:
                await broker.spawn_agent("bot-1")
                await broker.add_directive("bot-1", "Mine iron")
                assert "bot-1" in broker._directives

                # Simulate agent dying in Lua without broker despawn call
                del backend.agents["bot-1"]
                await broker.poll_telemetry_once()
                assert "bot-1" not in broker._directives
                assert "bot-1" not in broker._pause_events

                # Also verify reconcile_from_lua prunes dead agents
                await broker.spawn_agent("bot-2")
                await broker.add_directive("bot-2", "Build furnace")
                assert "bot-2" in broker._directives
                del backend.agents["bot-2"]
                await broker.reconcile_from_lua()
                assert "bot-2" not in broker._directives
            finally:
                await broker.stop()

    asyncio.run(_run())


@pytest.mark.unit
def test_all_lua_mod_files_compile_cleanly_and_use_factorio_2_prototypes() -> None:
    lupa = pytest.importorskip("lupa")
    lua = lupa.LuaRuntime()
    load_fn = lua.eval("function(code, name) return assert(load(code, name)) end")

    lua_files = sorted(MOD_DIR.glob("*.lua"))
    expected_names = {
        "actions.lua",
        "control.lua",
        "coordination.lua",
        "overlay.lua",
        "pathing.lua",
        "scan.lua",
        "telemetry.lua",
    }
    assert expected_names.issubset({p.name for p in lua_files})

    for path in lua_files:
        raw = path.read_bytes()
        assert b"\r" not in raw, f"CRLF line ending found in {path.name}"
        text = raw.decode("utf-8")
        assert "game.entity_prototypes" not in text, f"Removed 1.1 API in {path.name}"
        assert "game.recipe_prototypes" not in text, f"Removed 1.1 API in {path.name}"
        load_fn(text, path.name)


@pytest.mark.unit
@pytest.mark.parametrize("lost_status", ["unknown", "idle"])
def test_await_task_completion_exits_immediately_on_unknown_or_idle_status(
    tmp_path: pathlib.Path, lost_status: str
) -> None:
    backend = _FakeActionLuaBackend()

    orig_handle = backend.handle_command

    def _handle_with_lost_task(cmd: str) -> str:
        if cmd.startswith("/agent_rpc "):
            req = json.loads(cmd[len("/agent_rpc ") :])
            if req["action"] == "get_task_status":
                return backend._ok(
                    req.get("req_id", ""),
                    {
                        "task_id": req.get("params", {}).get("task_id"),
                        "kind": lost_status,
                        "status": lost_status,
                        "position": {"x": 0.0, "y": 0.0},
                    },
                )
        return orig_handle(cmd)

    async def _run() -> None:
        async with _MockRconServer(_handle_with_lost_task) as srv:
            broker = FactorioBroker(
                PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret")),
                RunLogger(tmp_path / "runs"),
                task_poll_interval_s=0.01,
            )
            await broker.start(start_poller=False)
            try:
                await broker.spawn_agent("bot-1")
                t0 = time.monotonic()
                with pytest.raises(BrokerError) as exc_info:
                    await broker.dispatch_action(
                        "bot-1",
                        "move_to",
                        {"x": 10, "y": 10, "await_completion": True, "timeout_s": 10.0},
                    )
                elapsed = time.monotonic() - t0
                assert exc_info.value.status_code == 404
                assert exc_info.value.error.code == "TASK_NOT_FOUND"
                assert exc_info.value.error.details["status"] == lost_status
                assert elapsed < 1.0, f"Expected immediate exit on {lost_status}, took {elapsed:.2f}s"
            finally:
                await broker.stop()

    asyncio.run(_run())


def _create_factorio_21_lua_harness() -> Any:
    """Create a lupa LuaRuntime with Factorio 2.1 defines (no furnace_source / assembling_machine_input)."""
    lupa = pytest.importorskip("lupa")
    lua = lupa.LuaRuntime(unpack_returned_tuples=True)
    mod_path = str(MOD_DIR).replace("\\", "/")
    lua.execute(
        f"""
        package.path = "{mod_path}/?.lua;" .. package.path
        defines = {{
          direction = {{ north = 0, east = 4, south = 8, west = 12 }},
          inventory = {{
            character_main = 1,
            chest = 1,
            fuel = 1,
            turret_ammo = 1,
            lab_input = 2,
            crafter_input = 2,
            crafter_output = 3,
          }},
          entity_status = {{ working = 1 }},
          build_check_type = {{ manual = 1 }},
        }}
        game = {{ tick = 100 }}
        storage = {{
          agents = {{}},
          entity_owners = {{}},
          tracked_poles = {{}},
          landmarks = {{}},
          next_task_seq = 0,
        }}
        function make_recipe_proto(spec)
          return setmetatable(spec, {{
            __index = function(_, key)
              if key == "category" then
                error("LuaRecipePrototype doesn't contain key category.")
              end
              return nil
            end,
          }})
        end

        prototypes = {{
          item = {{
            ["coal"] = {{ name = "coal" }},
            ["iron-ore"] = {{ name = "iron-ore" }},
            ["iron-plate"] = {{ name = "iron-plate" }},
            ["copper-plate"] = {{ name = "copper-plate" }},
            ["wood"] = {{ name = "wood" }},
            ["byproduct"] = {{ name = "byproduct" }},
            ["firearm-magazine"] = {{ name = "firearm-magazine" }},
          }},
          recipe = {{
            ["dual-craft"] = make_recipe_proto({{
              name = "dual-craft",
              categories = {{ "crafting" }},
              energy = 0.05,
              ingredients = {{ {{ name = "iron-ore", amount = 2 }} }},
              products = {{
                {{ name = "iron-plate", amount = 1 }},
                {{ name = "byproduct", amount = 1 }},
              }},
            }}),
            ["iron-plate"] = make_recipe_proto({{
              name = "iron-plate",
              categories = {{ "smelting" }},
              energy = 3.2,
              ingredients = {{ {{ name = "iron-ore", amount = 1 }} }},
              products = {{ {{ name = "iron-plate", amount = 1 }} }},
            }}),
            ["multi-cat-recipe"] = make_recipe_proto({{
              name = "multi-cat-recipe",
              categories = {{ "advanced-crafting", "hand-crafting" }},
              energy = 0.5,
              ingredients = {{ {{ name = "iron-plate", amount = 1 }} }},
              products = {{ {{ name = "copper-plate", amount = 1 }} }},
            }}),
          }},
          entity = {{}},
        }}

        package.loaded["overlay"] = {{
          clear_agent_path = function() end,
          sync_all_overlays = function() end,
        }}
        package.loaded["pathing"] = {{
          clear_agent_requests = function() end,
          record_completed_task = function(agent, rec)
            agent.completed_tasks = agent.completed_tasks or {{}}
            agent.completed_tasks[rec.task_id] = rec
          end,
        }}

        function make_inv(initial, capacity_by_item)
          local items = {{}}
          local qualities = {{}}
          for k, v in pairs(initial or {{}}) do
            items[k] = v
          end
          local cap = capacity_by_item or {{}}
          local inv = {{ valid = true, items = items, qualities = qualities }}
          function inv.get_item_count(name)
            return items[name] or 0
          end
          function inv.can_insert(stack)
            local limit = cap[stack.name]
            if limit ~= nil then
              return (items[stack.name] or 0) + (stack.count or 0) <= limit
            end
            return true
          end
          function inv.insert(stack)
            local want = stack.count or 0
            local limit = cap[stack.name]
            local add = want
            if limit ~= nil then
              local room = math.max(0, limit - (items[stack.name] or 0))
              add = math.min(want, room)
            end
            if add > 0 then
              items[stack.name] = (items[stack.name] or 0) + add
              if stack.quality ~= nil then
                qualities[stack.name] = stack.quality
              end
            end
            return add
          end
          function inv.remove(stack)
            local have = items[stack.name] or 0
            local rem = math.min(have, stack.count or 0)
            items[stack.name] = have - rem
            if items[stack.name] <= 0 then
              items[stack.name] = nil
            end
            return rem
          end
          function inv.get_contents()
            local out = {{}}
            for k, v in pairs(items) do
              out[#out + 1] = {{ name = k, count = v, quality = qualities[k] or "normal" }}
            end
            return out
          end
          return inv
        end

        scan = require("scan")
        actions = require("actions")
        """
    )
    return lua


@pytest.mark.unit
def test_lua_factorio_21_inventories_take_auto_and_unknown_item() -> None:
    lua = _create_factorio_21_lua_harness()
    result = lua.execute(
        """
        local char_inv = make_inv({ ["coal"] = 10, ["iron-ore"] = 10 })
        local furnace_fuel = make_inv({})
        local furnace_input = make_inv({})
        local furnace_output = make_inv({ ["iron-plate"] = 5 })
        local chest_inv = make_inv({ ["coal"] = 7 })

        local furnace = {
          valid = true,
          unit_number = 201,
          name = "stone-furnace",
          type = "furnace",
          position = { x = 2, y = 0 },
          direction = defines.direction.north,
          force = { name = "player" },
          get_fuel_inventory = function() return furnace_fuel end,
          get_output_inventory = function() return furnace_output end,
          get_inventory = function(id)
            if id == nil then
              error("get_inventory called with nil!")
            end
            if id == defines.inventory.fuel then return furnace_fuel end
            if id == defines.inventory.crafter_input then return furnace_input end
            if id == defines.inventory.crafter_output then return furnace_output end
            return nil
          end,
          insert = function(stack) return furnace_input.insert(stack) end,
          get_recipe = function() return nil end,
        }

        local chest = {
          valid = true,
          unit_number = 202,
          name = "wooden-chest",
          type = "container",
          position = { x = 3, y = 0 },
          direction = defines.direction.north,
          force = { name = "player" },
          get_fuel_inventory = function() return nil end,
          get_output_inventory = function() return nil end,
          get_inventory = function(id)
            if id == nil then
              error("get_inventory called with nil!")
            end
            if id == defines.inventory.chest then return chest_inv end
            return nil
          end,
          insert = function(stack) return chest_inv.insert(stack) end,
        }

        local distant_building = {
          valid = true,
          unit_number = 999,
          name = "stone-furnace",
          type = "furnace",
          position = { x = 500, y = 500 },
          direction = defines.direction.north,
          force = { name = "player" },
          get_fuel_inventory = function() return nil end,
          get_output_inventory = function() return nil end,
          get_inventory = function(id)
            if id == nil then error("get_inventory called with nil!") end
            return nil
          end,
        }

        local filter_calls = {}
        local surface = {
          find_entities_filtered = function(filter)
            local empty = (next(filter) == nil)
            filter_calls[#filter_calls + 1] = { empty = empty, has_force = (filter.force ~= nil), has_radius = (filter.radius ~= nil) }
            if empty then
              error("Unbounded find_entities_filtered({}) must never be called!")
            end
            if filter.force ~= nil then
              return { furnace, chest, distant_building }
            end
            return { furnace, chest }
          end,
        }

        local force = { name = "player" }
        local char = {
          valid = true,
          surface = surface,
          force = force,
          position = { x = 0, y = 0 },
          reach_distance = 10,
          can_reach_entity = function() return true end,
          get_main_inventory = function() return char_inv end,
          get_inventory = function(id)
            if id == nil then error("char.get_inventory(nil)") end
            if id == defines.inventory.character_main then return char_inv end
            return nil
          end,
        }
        local agent = { agent_id = "bot-1", entity = char, stats = { mined = 0, crafted = 0, placed = 0 } }

        -- 1. insert_items(inventory="input") into furnace uses crafter_input without nil error
        local ins_res, ins_err = actions.insert_items(agent, { unit_number = 201, item = "iron-ore", count = 4, inventory = "input" })
        -- 2. inspect_entity on furnace & chest under Factorio 2.1 defines works with zero nil error and no id=1 aliasing
        local insp, insp_code = scan.inspect_entity(agent, { unit_number = 201 })
        local insp_chest, insp_chest_code = scan.inspect_entity(agent, { unit_number = 202 })
        -- 3. take_items(inventory="auto") on chest skips nil output_inventory cleanly (no sparse ipairs bug!)
        local take_chest, take_chest_err = actions.take_items(agent, { unit_number = 202, item = "coal", count = 3, inventory = "auto" })
        -- 4. take_items(inventory="auto") on furnace pulls iron-ore from crafter_input when output has none
        local take_furn, take_furn_err = actions.take_items(agent, { unit_number = 201, item = "iron-ore", count = 2, inventory = "auto" })
        -- 5. UNKNOWN_ITEM validation on both insert_items and take_items
        local _, unk_ins_err = actions.insert_items(agent, { unit_number = 201, item = "bogus-item", count = 1 })
        local _, unk_take_err = actions.take_items(agent, { unit_number = 201, item = "bogus-item", count = 1 })
        -- 6. Distant player-force entity resolves via force-filtered fallback, never {}
        local dist_ent, dist_err = scan.resolve_entity(surface, char, { unit_number = 999 })

        return {
          ins_inserted = ins_res and ins_res.inserted or -1,
          ins_err = ins_err,
          furn_in_ore = furnace_input.get_item_count("iron-ore"),
          insp_code = insp_code,
          insp_input_ore = insp and insp.inventories and insp.inventories.input and insp.inventories.input["iron-ore"] or -1,
          insp_output_plate = insp and insp.inventories and insp.inventories.output and insp.inventories.output["iron-plate"] or -1,
          insp_furnace_has_chest = insp and insp.inventories and insp.inventories.chest ~= nil or false,
          insp_chest_code = insp_chest_code,
          insp_chest_has_fuel = insp_chest and insp_chest.inventories and insp_chest.inventories.fuel ~= nil or false,
          take_chest_taken = take_chest and take_chest.taken or -1,
          take_chest_err = take_chest_err,
          take_furn_taken = take_furn and take_furn.taken or -1,
          take_furn_err = take_furn_err,
          unk_ins_code = unk_ins_err and unk_ins_err.code or "",
          unk_take_code = unk_take_err and unk_take_err.code or "",
          dist_unit = dist_ent and dist_ent.unit_number or -1,
          dist_err = dist_err,
          filter_call_count = #filter_calls,
        }
        """
    )
    assert result["ins_err"] is None
    assert result["ins_inserted"] == 4
    assert result["furn_in_ore"] == 2  # 4 inserted, then 2 taken back via auto
    assert result["insp_code"] is None
    assert result["insp_input_ore"] == 4
    assert result["insp_output_plate"] == 5
    assert result["insp_furnace_has_chest"] is False
    assert result["insp_chest_code"] is None
    assert result["insp_chest_has_fuel"] is False
    assert result["take_chest_err"] is None
    assert result["take_chest_taken"] == 3
    assert result["take_furn_err"] is None
    assert result["take_furn_taken"] == 2
    assert result["unk_ins_code"] == "UNKNOWN_ITEM"
    assert result["unk_take_code"] == "UNKNOWN_ITEM"
    assert result["dist_err"] is None
    assert result["dist_unit"] == 999


@pytest.mark.unit
def test_lua_set_recipe_refunds_pickup_cleanup_rotate_research_mining_and_craft_rollback() -> None:
    lua = _create_factorio_21_lua_harness()
    result = lua.execute(
        """
        local flow_log = {}
        local prod_stats = {
          on_flow = function(name, delta)
            flow_log[#flow_log + 1] = { name = name, delta = delta }
          end,
        }

        local char_inv = make_inv({ ["iron-ore"] = 4 }, { ["byproduct"] = 0 })

        local assembler = {
          valid = true,
          unit_number = 301,
          name = "assembling-machine-1",
          type = "assembling-machine",
          position = { x = 1, y = 0 },
          direction = defines.direction.north,
          supports_direction = true,
          rotate = function() return false end,
          set_recipe = function(r)
            if r == "recipe-21" then
              return { { name = "iron-plate", count = 4, quality = "uncommon" } }
            end
            return { ["copper-plate"] = 3 }
          end,
          get_recipe = function() return { name = "recipe-21" } end,
        }

        local tree = {
          valid = true,
          unit_number = 302,
          name = "tree-01",
          type = "tree",
          minable = true,
          position = { x = 2, y = 0 },
          prototype = { mineable_properties = { mining_time = 0.05 } },
        }

        local rock = {
          valid = true,
          unit_number = 303,
          name = "huge-rock",
          type = "simple-entity",
          minable = true,
          position = { x = 2, y = 1 },
        }

        local pole = {
          valid = true,
          unit_number = 304,
          name = "small-electric-pole",
          type = "electric-pole",
          minable = true,
          position = { x = 1, y = 1 },
        }

        local coal = {
          valid = true,
          unit_number = nil,
          name = "coal",
          type = "resource",
          minable = true,
          amount = 2,
          position = { x = 1, y = 0 },
          prototype = {
            mineable_properties = {
              mining_time = 0.05,
              products = { { type = "item", name = "coal", amount = 1, probability = 1 } },
            },
          },
        }
        function coal.destroy()
          coal.valid = false
          coal.amount = 0
        end

        storage.entity_owners[304] = "bot-1"
        storage.tracked_poles[304] = pole

        local all_ents = { assembler, tree, rock, pole, coal }
        local surface = {
          find_entities_filtered = function(filter)
            local out = {}
            for _, e in ipairs(all_ents) do
              if e.valid then
                local ok = true
                if filter.type and e.type ~= filter.type then ok = false end
                if filter.name and e.name ~= filter.name then ok = false end
                if ok then out[#out + 1] = e end
              end
            end
            return out
          end,
        }

        local force = {
          name = "player",
          recipes = {
            ["recipe-21"] = { enabled = true },
            ["recipe-11"] = { enabled = true },
            ["dual-craft"] = { enabled = true },
          },
          technologies = {
            ["trigger-tech"] = { researched = false, prerequisites = {} },
          },
          add_research = function() return false end,
          get_item_production_statistics = function() return prod_stats end,
        }

        local char = {
          valid = true,
          surface = surface,
          force = force,
          position = { x = 0, y = 0 },
          reach_distance = 10,
          resource_reach_distance = 2.7,
          character_mining_speed = 1.0,
          prototype = { crafting_categories = { crafting = true } },
          can_reach_entity = function() return true end,
          get_main_inventory = function() return char_inv end,
          get_inventory = function(id)
            if id == defines.inventory.character_main then return char_inv end
            return nil
          end,
          get_craftable_count = function() return 1 end,
          begin_crafting = function() return 0 end,
          mine_entity = function(target)
            if target.type == "resource" then
              -- Simulate Factorio 2.1 returning false for non-destroyed resources
              return false
            end
            if target.type == "tree" then
              char_inv.insert({ name = "wood", count = 4 })
            end
            target.valid = false
            return true
          end,
        }

        local agent = {
          agent_id = "bot-1",
          entity = char,
          paused = false,
          active_task = { kind = "idle", status = "idle" },
          completed_tasks = {},
          stats = { mined = 0, crafted = 0, placed = 0 },
        }
        storage.agents["bot-1"] = agent

        -- 1. set_recipe Factorio 2.1 ItemWithQualityCount[] + legacy dict fallback
        local _, sr1_err = actions.set_recipe(agent, { unit_number = 301, recipe = "recipe-21" })
        local _, sr2_err = actions.set_recipe(agent, { unit_number = 301, recipe = "recipe-11" })

        -- 2. pick_up_entity rejects tree and rock, cleans up entity_owners & tracked_poles for pole
        local _, pick_tree_err = actions.pick_up_entity(agent, { unit_number = 302 })
        local _, pick_rock_err = actions.pick_up_entity(agent, { unit_number = 303 })
        local pick_pole, pick_pole_err = actions.pick_up_entity(agent, { unit_number = 304 })

        -- 3. rotate_entity checks false return; set_research checks false return
        local _, rot_err = actions.rotate_entity(agent, { unit_number = 301 })
        local _, res_err = actions.set_research(agent, { technology = "trigger-tech" })

        -- 4. Multi-product script craft rollback: byproduct cap=0 -> iron-plate rolled back, iron-ore refunded, ZERO flow_log entries
        local craft_start, craft_err = actions.craft_item(agent, { recipe = "dual-craft", count = 1 })
        local craft_tid = craft_start and craft_start.task_id
        for t = 101, 110 do
          game.tick = t
          actions.on_tick(t)
        end
        local craft_status = actions.get_task_status(agent, { task_id = craft_tid })
        local flow_after_failed_craft = #flow_log

        -- 5. Tick-timed resource mining of 2 coal (unit_ticks=3): waits full ticks, decrements amount to 0 & destroys tile, records on_flow
        local mine_start, mine_err = actions.mine_nearest(agent, { resource = "coal", count = 2 })
        local mine_tid = mine_start and mine_start.task_id
        game.tick = 111
        actions.on_tick(111)
        local coal_after_1_tick = char_inv.get_item_count("coal")
        for t = 112, 120 do
          game.tick = t
          actions.on_tick(t)
        end
        local mine_status = actions.get_task_status(agent, { task_id = mine_tid })

        -- 6. Resource mining with full inventory reports INVENTORY_FULL without decrementing amount
        local coal2 = {
          valid = true,
          name = "coal",
          type = "resource",
          minable = true,
          amount = 10,
          position = { x = 1, y = 0 },
          prototype = coal.prototype,
        }
        all_ents[#all_ents + 1] = coal2
        -- Cap coal at current count (2) so next harvest cannot fit
        local full_inv = make_inv({ ["coal"] = 2 }, { ["coal"] = 2 })
        char.get_main_inventory = function() return full_inv end
        local full_start = actions.mine_nearest(agent, { resource = "coal", count = 1 })
        local full_tid = full_start and full_start.task_id
        for t = 121, 130 do
          game.tick = t
          actions.on_tick(t)
        end
        local full_status = actions.get_task_status(agent, { task_id = full_tid })

        -- 7. Tree mining completes cleanly and records wood flow
        char.get_main_inventory = function() return char_inv end
        local tree_start = actions.mine_nearest(agent, { name = "tree-01", count = 1 })
        local tree_tid = tree_start and tree_start.task_id
        for t = 131, 140 do
          game.tick = t
          actions.on_tick(t)
        end
        local tree_status = actions.get_task_status(agent, { task_id = tree_tid })

        return {
          sr1_err = sr1_err,
          sr2_err = sr2_err,
          iron_plate_count = char_inv.get_item_count("iron-plate"),
          iron_plate_quality = char_inv.qualities["iron-plate"],
          copper_plate_count = char_inv.get_item_count("copper-plate"),
          pick_tree_code = pick_tree_err and pick_tree_err.code or "",
          pick_tree_hint = pick_tree_err and pick_tree_err.hint or "",
          pick_rock_code = pick_rock_err and pick_rock_err.code or "",
          pick_pole_ok = pick_pole and pick_pole.picked_up or false,
          pick_pole_err = pick_pole_err,
          owner_cleared = storage.entity_owners[304] == nil,
          pole_cleared = storage.tracked_poles[304] == nil,
          rot_code = rot_err and rot_err.code or "",
          res_code = res_err and res_err.code or "",
          craft_err = craft_err,
          craft_final_status = craft_status.status,
          craft_fail_code = craft_status.error and craft_status.error.code or "",
          iron_ore_after_rollback = char_inv.get_item_count("iron-ore"),
          flow_after_failed_craft = flow_after_failed_craft,
          mine_err = mine_err,
          coal_after_1_tick = coal_after_1_tick,
          mine_final_status = mine_status.status,
          coal_mined_total = char_inv.get_item_count("coal"),
          coal_destroyed = not coal.valid,
          full_status = full_status.status,
          full_code = full_status.error and full_status.error.code or "",
          coal2_amount = coal2.amount,
          tree_status = tree_status.status,
          wood_total = char_inv.get_item_count("wood"),
          total_flow_entries = #flow_log,
        }
        """
    )
    assert result["sr1_err"] is None
    assert result["sr2_err"] is None
    assert result["iron_plate_count"] == 4
    assert result["iron_plate_quality"] == "uncommon"
    assert result["copper_plate_count"] == 3
    assert result["pick_tree_code"] == "INVALID_TARGET"
    assert "mine_nearest" in result["pick_tree_hint"]
    assert result["pick_rock_code"] == "INVALID_TARGET"
    assert result["pick_pole_err"] is None
    assert result["pick_pole_ok"] is True
    assert result["owner_cleared"] is True
    assert result["pole_cleared"] is True
    assert result["rot_code"] == "ROTATE_FAILED"
    assert result["res_code"] == "RESEARCH_NOT_QUEUEABLE"
    assert result["craft_err"] is None
    assert result["craft_final_status"] == "failed"
    assert result["craft_fail_code"] == "INVENTORY_FULL"
    assert result["iron_ore_after_rollback"] == 4
    assert result["flow_after_failed_craft"] == 0
    assert result["mine_err"] is None
    assert result["coal_after_1_tick"] == 0  # Fair-play wait: not mined after 1 tick
    assert result["mine_final_status"] == "completed"
    assert result["coal_mined_total"] == 2
    assert result["coal_destroyed"] is True
    assert result["full_status"] == "failed"
    assert result["full_code"] == "INVENTORY_FULL"
    assert result["coal2_amount"] == 10  # Resource untouched when inventory full
    assert result["tree_status"] == "completed"
    assert result["wood_total"] == 4
    assert result["total_flow_entries"] == 3  # 2 coal harvests + 1 tree wood harvest


@pytest.mark.unit
def test_lua_factorio_21_recipe_categories_ammo_inspect_take_guard_and_set_recipe_spill() -> None:
    lua = _create_factorio_21_lua_harness()
    result = lua.execute(
        """
        local spilled = {}
        local char_inv = make_inv({ ["iron-ore"] = 4, ["iron-plate"] = 2 }, { ["iron-plate"] = 3 })
        local turret_ammo = make_inv({ ["firearm-magazine"] = 10 })

        local turret = {
          valid = true,
          unit_number = 401,
          name = "gun-turret",
          type = "ammo-turret",
          position = { x = 1, y = 0 },
          direction = defines.direction.north,
          force = { name = "player" },
          get_fuel_inventory = function() return nil end,
          get_output_inventory = function() return nil end,
          get_inventory = function(id)
            if id == nil then error("get_inventory(nil)") end
            if id == defines.inventory.turret_ammo then return turret_ammo end
            return nil
          end,
          get_recipe = function() return nil end,
        }

        local assembler = {
          valid = true,
          unit_number = 402,
          name = "assembling-machine-1",
          type = "assembling-machine",
          position = { x = 2, y = 0 },
          direction = defines.direction.north,
          prototype = { crafting_categories = { ["crafting"] = true, ["advanced-crafting"] = true } },
          set_recipe = function(r)
            -- Refund 5 iron-plate when char_inv only has room for 1 (cap 3, already has 2) -> spill 4
            return { { name = "iron-plate", count = 5, quality = "normal" } }
          end,
          get_recipe = function() return { name = "dual-craft" } end,
        }

        local chest_inv = make_inv({ ["coal"] = 5 })
        local chest = {
          valid = true,
          unit_number = 403,
          name = "wooden-chest",
          type = "container",
          position = { x = 3, y = 0 },
          direction = defines.direction.north,
          force = { name = "player" },
          get_fuel_inventory = function() return nil end,
          get_output_inventory = function() return nil end,
          get_inventory = function(id)
            if id == defines.inventory.chest then return chest_inv end
            return nil
          end,
        }

        local all_ents = { turret, assembler, chest }
        local surface = {
          find_entities_filtered = function() return all_ents end,
          spill_item_stack = function(opts)
            spilled[#spilled + 1] = opts
            return {}
          end,
        }

        local force = {
          name = "player",
          recipes = {
            ["dual-craft"] = { enabled = true },
            ["iron-plate"] = { enabled = true },
            ["multi-cat-recipe"] = { enabled = true },
          },
        }

        local char = {
          valid = true,
          surface = surface,
          force = force,
          position = { x = 0, y = 0 },
          reach_distance = 10,
          prototype = { crafting_categories = { ["crafting"] = true, ["hand-crafting"] = true } },
          can_reach_entity = function() return true end,
          get_main_inventory = function() return char_inv end,
          get_inventory = function(id)
            if id == defines.inventory.character_main then return char_inv end
            return nil
          end,
          get_craftable_count = function() return 1 end,
          begin_crafting = function() return 0 end,
        }

        local agent = {
          agent_id = "bot-1",
          entity = char,
          paused = false,
          active_task = { kind = "idle", status = "idle" },
          completed_tasks = {},
          stats = { mined = 0, crafted = 0, placed = 0 },
        }

        -- 1. craft_item rejects smelting recipe cleanly using .categories (never indexing .category)
        local _, smelt_err = actions.craft_item(agent, { recipe = "iron-plate", count = 1 })
        -- 2. craft_item accepts multi-category recipe matching second category ("hand-crafting")
        local multi_ok, multi_err = actions.craft_item(agent, { recipe = "multi-cat-recipe", count = 1 })
        actions.cancel_active_task(agent, true)
        -- 3. get_recipes works without indexing .category and filters across multi-category recipes
        local all_rec = scan.get_recipes(agent, { limit = 20 })
        local hand_rec = scan.get_recipes(agent, { category = "hand-crafting", limit = 20 })
        -- 4. set_recipe rejects incompatible smelting recipe on assembling-machine-1 via .categories
        local _, bad_rec_err = actions.set_recipe(agent, { unit_number = 402, recipe = "iron-plate" })
        -- 5. set_recipe accepts compatible recipe and spills 4 overflow iron-plate when char_inv fills up
        local ok_sr, sr_err = actions.set_recipe(agent, { unit_number = 402, recipe = "dual-craft" })
        -- 6. inspect_entity includes ammo inventory for ammo-turret
        local insp_turret, insp_err = scan.inspect_entity(agent, { unit_number = 401 })
        -- 7. take_items guards invalid char_inv without throwing
        char.get_main_inventory = function() return nil end
        char.get_inventory = function() return nil end
        local _, nil_inv_err = actions.take_items(agent, { unit_number = 403, item = "coal", count = 2 })

        return {
          smelt_code = smelt_err and smelt_err.code or "",
          smelt_cat = smelt_err and smelt_err.details and smelt_err.details.category or "",
          multi_err = multi_err,
          multi_kind = multi_ok and multi_ok.kind or "",
          all_rec_total = all_rec.total,
          hand_rec_total = hand_rec.total,
          hand_rec_first = hand_rec.recipes[1] and hand_rec.recipes[1].name or "",
          bad_rec_code = bad_rec_err and bad_rec_err.code or "",
          sr_err = sr_err,
          sr_recipe = ok_sr and ok_sr.recipe or "",
          char_plates_after_sr = char_inv.get_item_count("iron-plate"),
          spilled_count = #spilled,
          spilled_item = spilled[1] and spilled[1].stack and spilled[1].stack.name or "",
          spilled_qty = spilled[1] and spilled[1].stack and spilled[1].stack.count or 0,
          insp_err = insp_err,
          turret_ammo_qty = insp_turret and insp_turret.inventories and insp_turret.inventories.ammo and insp_turret.inventories.ammo["firearm-magazine"] or -1,
          nil_inv_code = nil_inv_err and nil_inv_err.code or "",
        }
        """
    )
    assert result["smelt_code"] == "CANNOT_HAND_CRAFT"
    assert result["smelt_cat"] == "smelting"
    assert result["multi_err"] is None
    assert result["multi_kind"] == "crafting"
    assert result["all_rec_total"] == 3
    assert result["hand_rec_total"] == 1
    assert result["hand_rec_first"] == "multi-cat-recipe"
    assert result["bad_rec_code"] == "RECIPE_NOT_SUPPORTED"
    assert result["sr_err"] is None
    assert result["sr_recipe"] == "dual-craft"
    assert result["char_plates_after_sr"] == 3  # 2 initial + 1 fit into cap=3
    assert result["spilled_count"] == 1
    assert result["spilled_item"] == "iron-plate"
    assert result["spilled_qty"] == 4  # 5 returned - 1 inserted = 4 spilled
    assert result["insp_err"] is None
    assert result["turret_ammo_qty"] == 10
    assert result["nil_inv_code"] == "INVENTORY_FULL"
