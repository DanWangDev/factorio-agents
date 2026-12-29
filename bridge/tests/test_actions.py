"""PR-3 unit tests covering the 19-action Pydantic registry, async lifecycle, pause interruption, errors, and EmptyDictAsList."""

from __future__ import annotations

import asyncio
import json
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

EXPECTED_19_ACTIONS = {
    "move_to",
    "mine_nearest",
    "craft_item",
    "place_entity",
    "rotate_entity",
    "pick_up_entity",
    "insert_items",
    "take_items",
    "set_recipe",
    "set_research",
    "cancel_task",
    "get_task_status",
    "wait_ticks",
    "scan_resources",
    "scan_entities",
    "inspect_entity",
    "check_placement",
    "get_recipes",
    "get_technologies",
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
def test_action_registry_covers_all_19_actions_and_bounds() -> None:
    assert set(ACTION_REGISTRY.keys()) == EXPECTED_19_ACTIONS
    assert len(ACTION_REGISTRY) == 19

    # Valid minimal payloads for all 19 actions
    valid_samples: dict[str, dict[str, Any]] = {
        "move_to": {"x": 10.5, "y": -4.0},
        "mine_nearest": {"resource": "iron-ore", "count": 5},
        "craft_item": {"recipe": "iron-gear-wheel", "count": 2},
        "place_entity": {"name": "stone-furnace", "x": 3.0, "y": 4.0, "direction": "east"},
        "rotate_entity": {"unit_number": 42, "direction": "south"},
        "pick_up_entity": {"x": 3.0, "y": 4.0},
        "insert_items": {"unit_number": 42, "item": "coal", "count": 5},
        "take_items": {"unit_number": 42, "item": "iron-plate", "count": 10},
        "set_recipe": {"unit_number": 42, "recipe": "iron-gear-wheel"},
        "set_research": {"technology": "automation"},
        "cancel_task": {},
        "get_task_status": {},
        "wait_ticks": {"ticks": 60},
        "scan_resources": {},
        "scan_entities": {},
        "inspect_entity": {"unit_number": 42},
        "check_placement": {"name": "burner-mining-drill", "x": 1.0, "y": 2.0, "direction": "west"},
        "get_recipes": {},
        "get_technologies": {},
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
    expected_names = {"actions.lua", "control.lua", "overlay.lua", "pathing.lua", "scan.lua", "telemetry.lua"}
    assert expected_names.issubset({p.name for p in lua_files})

    for path in lua_files:
        raw = path.read_bytes()
        assert b"\r" not in raw, f"CRLF line ending found in {path.name}"
        text = raw.decode("utf-8")
        assert "game.entity_prototypes" not in text, f"Removed 1.1 API in {path.name}"
        assert "game.recipe_prototypes" not in text, f"Removed 1.1 API in {path.name}"
        load_fn(text, path.name)
