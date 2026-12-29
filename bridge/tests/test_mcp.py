"""PR-4 unit tests covering the HTTP-only Python SDK, FastMCP server, and PR-3 hardening."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import json
import pathlib
import statistics
from collections.abc import AsyncIterator, Callable
from typing import Any
from urllib.parse import urlparse

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from factorio_bridge import (
    AgentHandle,
    FactorioAgentClient,
    FactorioApiError,
    SyncAgentHandle,
    SyncFactorioAgentClient,
)
from factorio_bridge.actions import ACTION_REGISTRY, TakeItemsParams
from factorio_bridge.app import create_app
from factorio_bridge.broker import FactorioBroker, RunLogger
from factorio_bridge.mcp_server import (
    ADMIN_TOOL_NAMES,
    FACTORIO_GUIDE_URI,
    MAX_MCP_RESPONSE_BYTES,
    MAX_THOUGHT_CHARS,
    build_arg_parser,
    create_mcp_server,
    format_mcp_response,
    generate_default_thought,
)
from factorio_bridge.models import RpcResponse

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
BRIDGE_SRC = REPO_ROOT / "bridge" / "src" / "factorio_bridge"
MOD_DIR = REPO_ROOT / "mod" / "agent_bridge"


class _FakeRconClient:
    """In-memory async RCON stub backed by `_FakeLuaBackend` (zero OS sockets/threads)."""

    def __init__(self, backend: _FakeLuaBackend) -> None:
        self._backend = backend
        self.is_connected = False

    async def connect(self) -> None:
        self.is_connected = True

    async def close(self) -> None:
        self.is_connected = False

    async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str, int]:
        return {"base": "2.1.28", "agent_bridge": "0.1.0"}, "2.1.28", self._backend.tick

    async def send_rpc(
        self,
        action: str,
        *,
        agent_id: str | None = None,
        params: dict[str, Any] | None = None,
        priority: int = 1,
    ) -> RpcResponse:
        del priority
        req = {
            "req_id": f"fake-{len(self._backend.rpc_log) + 1}",
            "action": action,
            "agent_id": agent_id,
            "params": params or {},
        }
        raw = self._backend.handle_command(f"/agent_rpc {json.dumps(req)}")
        return RpcResponse.model_validate_json(raw)


class _AsgiWebSocket:
    """In-process ASGI 3.0 WebSocket client adapter for deterministic unit tests."""

    def __init__(
        self,
        app: Any,
        url: str,
        *,
        on_accept: Callable[[], None] | None = None,
    ) -> None:
        self._app = app
        self._url = url
        self._on_accept = on_accept
        self._to_app: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._from_app: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> _AsgiWebSocket:
        parsed = urlparse(self._url)
        path = parsed.path or "/ws/events"
        scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "scheme": parsed.scheme or "ws",
            "path": path,
            "raw_path": path.encode("ascii"),
            "query_string": (parsed.query or "").encode("ascii"),
            "headers": [],
            "client": ("127.0.0.1", 0),
            "server": (parsed.hostname or "testserver", parsed.port or 80),
            "subprotocols": [],
        }

        async def _receive() -> dict[str, Any]:
            return await self._to_app.get()

        async def _send(message: dict[str, Any]) -> None:
            await self._from_app.put(message)

        self._task = asyncio.create_task(self._app(scope, _receive, _send))
        await self._to_app.put({"type": "websocket.connect"})
        msg = await asyncio.wait_for(self._from_app.get(), timeout=5.0)
        assert msg["type"] == "websocket.accept", f"Unexpected ASGI WS message: {msg}"
        if self._on_accept is not None:
            self._on_accept()
        return self

    async def __aexit__(self, *args: object) -> None:
        await self._to_app.put({"type": "websocket.disconnect", "code": 1000})
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=5.0)
            except asyncio.TimeoutError:
                self._task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._task

    def __aiter__(self) -> _AsgiWebSocket:
        return self

    async def __anext__(self) -> str:
        msg = await asyncio.wait_for(self._from_app.get(), timeout=5.0)
        if msg["type"] == "websocket.close":
            raise StopAsyncIteration
        if msg["type"] == "websocket.send":
            if "text" in msg and msg["text"] is not None:
                return str(msg["text"])
            if "bytes" in msg and msg["bytes"] is not None:
                return bytes(msg["bytes"]).decode("utf-8")
        raise StopAsyncIteration


class _FakeLuaBackend:
    """In-memory Factorio Lua backend for unit-testing SDK and MCP over real ASGI."""

    def __init__(self) -> None:
        self.tick = 100
        self.overlay_enabled = True
        self.agents: dict[str, dict[str, Any]] = {}
        self.tasks: dict[str, dict[str, Any]] = {}
        self.task_seq = 0
        self.rpc_log: list[dict[str, Any]] = []
        self.thoughts: list[tuple[str, str]] = []

    def _ok(self, req_id: str, data: Any) -> str:
        return json.dumps(
            {"req_id": req_id, "tick": self.tick, "ok": True, "data": data, "error": None}
        )

    def _err(
        self,
        req_id: str,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
        hint: str = "",
    ) -> str:
        return json.dumps(
            {
                "req_id": req_id,
                "tick": self.tick,
                "ok": False,
                "data": None,
                "error": {
                    "code": code,
                    "message": message,
                    "details": details or {},
                    "hint": hint,
                },
            }
        )

    def handle_command(self, cmd: str) -> str:
        if cmd.startswith("/sc "):
            return json.dumps({"base": "2.1.28", "agent_bridge": "0.1.0"})
        assert cmd.startswith("/agent_rpc ")
        req = json.loads(cmd[len("/agent_rpc ") :])
        self.rpc_log.append(req)
        self.tick += 2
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
            if agent_id in self.agents:
                return self._err(
                    req_id,
                    "AGENT_ALREADY_EXISTS",
                    f"Agent '{agent_id}' already exists",
                    {"agent_id": agent_id},
                    "Choose a different agent_id.",
                )
            pos = params.get("position") or {"x": 0.0, "y": 0.0}
            kit = params.get("starter_kit", "freeplay")
            inv = (
                {"iron-plate": 8, "burner-mining-drill": 1, "stone-furnace": 1}
                if kit == "freeplay"
                else {}
            )
            record = {
                "id": agent_id,
                "parent_agent_id": params.get("parent_agent_id"),
                "role": params.get("role", "engineer"),
                "color": (params.get("color") or "#38BDF8").upper(),
                "unit_number": 200 + len(self.agents),
                "position": {"x": float(pos["x"]), "y": float(pos["y"])},
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "active_task": {"kind": "idle", "status": "idle"},
                "path_waypoints": {},
                "thought_summary": "",
                "inventory": inv,
                "crafting_queue": {},
                "stats": {"mined": 0, "crafted": 0, "placed": 0},
            }
            self.agents[agent_id] = record
            return self._ok(req_id, record)

        if action == "despawn_agent":
            if agent_id not in self.agents:
                return self._err(req_id, "AGENT_NOT_FOUND", f"Agent '{agent_id}' not found")
            del self.agents[agent_id]
            return self._ok(req_id, {"agent_id": agent_id, "despawned": True})

        if action == "list_agents":
            ordered = [self.agents[k] for k in sorted(self.agents)]
            return self._ok(
                req_id,
                {"overlay_enabled": self.overlay_enabled, "agents": ordered if ordered else {}},
            )

        if action == "get_telemetry":
            ordered = [self.agents[k] for k in sorted(self.agents)]
            return self._ok(
                req_id,
                {
                    "tick": self.tick,
                    "overlay_enabled": self.overlay_enabled,
                    "agents": ordered if ordered else {},
                    "landmarks": {},
                    "production": {
                        "items_produced_total": {"iron-ore": 12, "iron-plate": 5},
                        "items_consumed_total": {"coal": 3},
                        "items_produced_per_min": {"iron-ore": 24.0, "iron-plate": 10.0},
                        "items_consumed_per_min": {"coal": 6.0},
                    },
                    "power": {
                        "network_count": 1,
                        "production_watts": 900000.0,
                        "consumption_watts": 120000.0,
                        "networks": {},
                    },
                    "research": {"current_research": "automation", "research_progress": 0.25},
                },
            )

        if action == "set_overlay_enabled":
            self.overlay_enabled = bool(params.get("enabled", True))
            return self._ok(req_id, {"enabled": self.overlay_enabled})

        if agent_id not in self.agents:
            return self._err(
                req_id,
                "AGENT_NOT_FOUND",
                f"Agent '{agent_id}' does not exist",
                {"agent_id": agent_id},
                "Call spawn_agent first.",
            )
        agent = self.agents[agent_id]

        if action == "get_state":
            return self._ok(req_id, agent)

        if action == "set_agent_paused":
            agent["paused"] = bool(params.get("paused", False))
            return self._ok(req_id, {"agent_id": agent_id, "paused": agent["paused"]})

        if action == "set_agent_thought":
            thought = str(params.get("thought", ""))
            agent["thought_summary"] = thought
            self.thoughts.append((agent_id, thought))
            return self._ok(req_id, {"agent_id": agent_id, "thought_summary": thought})

        if action in ("move_to", "mine_nearest", "craft_item", "wait_ticks"):
            self.task_seq += 1
            tid = f"{agent_id}-t{self.task_seq}"
            result_data: dict[str, Any] = {"action": action, "params": params}
            if action == "move_to":
                agent["position"] = {"x": float(params["x"]), "y": float(params["y"])}
                result_data = {"arrived": True, "position": agent["position"]}
            elif action == "mine_nearest":
                res_name = params.get("resource") or params.get("name") or "iron-ore"
                qty = int(params.get("count", 1))
                agent["inventory"][res_name] = agent["inventory"].get(res_name, 0) + qty
                agent["stats"]["mined"] += qty
                result_data = {"mined": qty, "target": res_name}
            elif action == "craft_item":
                rec = params["recipe"]
                qty = int(params.get("count", 1))
                agent["inventory"][rec] = agent["inventory"].get(rec, 0) + qty
                agent["stats"]["crafted"] += qty
                result_data = {"recipe": rec, "crafted": qty}
            elif action == "wait_ticks":
                result_data = {"waited_ticks": int(params.get("ticks", 60))}

            self.tasks[tid] = {
                "task_id": tid,
                "kind": action,
                "status": "completed",
                "progress": 1.0,
                "eta_ticks": 0,
                "position": agent["position"],
                "completed_tick": self.tick + 1,
                "result": result_data,
            }
            return self._ok(
                req_id,
                {"task_id": tid, "kind": action, "status": "running", "eta_ticks": 2},
            )

        if action == "get_task_status":
            tid = params.get("task_id")
            if tid and tid in self.tasks:
                return self._ok(req_id, {**self.tasks[tid], "paused": agent["paused"]})
            return self._ok(
                req_id,
                {
                    "task_id": None,
                    "kind": "idle",
                    "status": "idle",
                    "progress": 1.0,
                    "eta_ticks": 0,
                    "position": agent["position"],
                    "paused": agent["paused"],
                },
            )

        if action == "cancel_task":
            return self._ok(req_id, {"cancelled": False, "previous_kind": "idle"})

        if action == "scan_resources":
            return self._ok(
                req_id,
                {
                    "origin": agent["position"],
                    "radius": float(params.get("radius", 48.0)),
                    "total_patches": 1,
                    "patches": [
                        {
                            "resource": params.get("resource") or "iron-ore",
                            "center": {"x": 12.0, "y": -6.0},
                            "nearest_tile": {"x": 10.0, "y": -5.0},
                            "distance": 11.18,
                            "tile_count": 42,
                            "total_amount": 35000,
                            "bounds": {"min_x": 8.0, "min_y": -9.0, "max_x": 16.0, "max_y": -3.0},
                        }
                    ],
                },
            )

        if action == "scan_entities":
            return self._ok(
                req_id,
                {
                    "origin": agent["position"],
                    "radius": float(params.get("radius", 32.0)),
                    "total": 1,
                    "offset": 0,
                    "limit": int(params.get("limit", 25)),
                    "entities": [
                        {
                            "unit_number": 501,
                            "name": "stone-furnace",
                            "type": "furnace",
                            "position": {"x": 3.0, "y": 1.0},
                            "distance": 3.16,
                            "direction": "north",
                            "force": "player",
                            "owner_agent_id": agent_id,
                        }
                    ],
                },
            )

        if action == "get_recipes":
            return self._ok(
                req_id,
                {
                    "total": 1,
                    "offset": 0,
                    "limit": int(params.get("limit", 20)),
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
            return self._ok(
                req_id,
                {
                    "current_research": "automation",
                    "research_progress": 0.25,
                    "total": 1,
                    "offset": 0,
                    "limit": int(params.get("limit", 20)),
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

        if action == "check_placement":
            return self._ok(
                req_id,
                {
                    "name": params["name"],
                    "position": {"x": params["x"], "y": params["y"]},
                    "direction": params.get("direction", "north"),
                    "can_place": True,
                },
            )

        if action == "place_entity":
            agent["stats"]["placed"] += 1
            return self._ok(
                req_id,
                {
                    "unit_number": 601,
                    "name": params["name"],
                    "position": {"x": params["x"], "y": params["y"]},
                    "direction": params.get("direction", "north"),
                    "owner_agent_id": agent_id,
                },
            )

        return self._ok(req_id, {"action": action, "params": params})


def _extract_mcp_json(call_result: Any) -> tuple[dict[str, Any], int]:
    """Parse FastMCP `call_tool()` output into `(dict, raw_utf8_bytes)`."""
    content_list = call_result[0] if isinstance(call_result, tuple) else call_result
    text = content_list[0].text
    return json.loads(text), len(text.encode("utf-8"))


@contextlib.asynccontextmanager
async def _in_process_broker_app(
    tmp_path: pathlib.Path,
) -> AsyncIterator[tuple[Any, FactorioBroker, _FakeLuaBackend]]:
    backend = _FakeLuaBackend()
    rcon = _FakeRconClient(backend)
    broker = FactorioBroker(
        rcon,  # type: ignore[arg-type]
        RunLogger(tmp_path / "runs", run_id="test-pr4"),
        poll_interval_s=10.0,
        task_poll_interval_s=0.01,
    )
    app = create_app(broker, start_poller=False)
    await broker.start(start_poller=False)
    try:
        yield app, broker, backend
    finally:
        await broker.stop()


# --- Architectural boundary tests ---


@pytest.mark.unit
def test_sdk_and_mcp_never_import_rcon_client() -> None:
    """ADR-0001 / ADR-0004: SDK and MCP server must be strictly HTTP-only, never RCON."""
    for filename in ("sdk.py", "mcp_server.py"):
        tree = ast.parse((BRIDGE_SRC / filename).read_text(encoding="utf-8"))
        imported_modules: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported_modules.add(alias.name)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_modules.add(node.module)
        for mod in imported_modules:
            assert "rcon" not in mod.lower(), f"{filename} must not import RCON module {mod!r}"
            assert mod != "factorio_bridge.broker", f"{filename} must talk over HTTP, not import broker"


# --- Python SDK (Async + Sync + Handles + Errors + WS Stream) ---


@pytest.mark.unit
def test_async_sdk_all_endpoints_handles_and_19_actions(tmp_path: pathlib.Path) -> None:
    async def _run() -> None:
        async with _in_process_broker_app(tmp_path) as (app, _broker, backend):
            transport = httpx.ASGITransport(app=app)
            async with FactorioAgentClient("http://testserver", transport=transport) as client:
                health = await client.get_health()
                assert health["bridge_ok"] is True
                assert health["rcon_ok"] is True

                handle = await client.spawn_agent(
                    "eng-1",
                    parent_agent_id="lead-0",
                    role="miner",
                    color="#F472B6",
                    starter_kit="freeplay",
                )
                assert isinstance(handle, AgentHandle)
                assert handle.agent_id == "eng-1"
                assert handle.summary is not None
                assert handle.summary["parent_agent_id"] == "lead-0"
                assert handle.summary["role"] == "miner"
                assert handle.summary["color"] == "#F472B6"

                # Verify all 19 ACTION_REGISTRY typed methods exist and succeed on AgentHandle
                for action_name in ACTION_REGISTRY:
                    assert hasattr(handle, action_name), f"AgentHandle missing {action_name}"
                    assert hasattr(client, action_name), f"FactorioAgentClient missing {action_name}"

                assert (await handle.scan_resources(resource="iron-ore"))["data"]["total_patches"] == 1
                assert (await handle.find_resources(resource="iron-ore"))["data"]["total_patches"] == 1
                assert (await handle.move_to(10.0, -5.0, await_completion=True))["data"]["status"] == "completed"
                assert (await handle.move_to(11.0, -5.0, await_completion=False))["data"]["status"] == "running"
                assert (await handle.mine_nearest(resource="iron-ore", count=5))["data"]["result"]["mined"] == 5
                assert (await handle.craft_item("iron-gear-wheel", count=2))["data"]["result"]["crafted"] == 2
                assert (await handle.place_entity("stone-furnace", 2.0, 2.0, direction="east"))["data"]["direction"] == "east"
                assert (await handle.rotate_entity(unit_number=601, direction="south"))["ok"] is True
                assert (await handle.pick_up_entity(unit_number=601))["ok"] is True
                assert (await handle.insert_items("coal", count=2, unit_number=501, inventory="fuel"))["ok"] is True
                assert (await handle.take_items("firearm-magazine", count=5, unit_number=501, inventory="ammo"))["ok"] is True
                assert (await handle.set_recipe(recipe="iron-gear-wheel", unit_number=501))["ok"] is True
                assert (await handle.set_research("automation"))["ok"] is True
                assert (await handle.cancel_task())["ok"] is True
                assert (await handle.get_task_status())["ok"] is True
                assert (await handle.wait_ticks(ticks=10))["data"]["status"] == "completed"
                assert (await handle.scan_entities(radius=16))["data"]["total"] == 1
                assert (await handle.inspect_entity(unit_number=501))["ok"] is True
                assert (await handle.check_placement("stone-furnace", 4.0, 4.0))["data"]["can_place"] is True
                assert (await handle.get_recipes(search="gear"))["data"]["total"] == 1
                assert (await handle.get_technologies())["data"]["total"] == 1

                # Pause, resume, directive, ack, telemetry, overlay, runs
                assert (await handle.pause())["paused"] is True
                with pytest.raises(FactorioApiError) as paused_exc:
                    await handle.place_entity("stone-furnace", 1.0, 1.0)
                assert paused_exc.value.status_code == 409
                assert paused_exc.value.code == "AGENT_PAUSED"
                assert paused_exc.value.hint

                assert (await handle.resume())["paused"] is False

                directive = await handle.send_directive("Focus on copper next")
                state = await handle.get_state()
                assert len(state["pending_directives"]) == 1
                assert state["inventory"]["iron-ore"] == 5

                acked = await handle.acknowledge_directive(
                    directive["directive_id"],
                    status="acknowledged",
                    note="Switching to copper",
                )
                assert acked["status"] == "acknowledged"

                telemetry = await client.get_telemetry(fresh=True)
                assert telemetry["production"]["items_produced_total"]["iron-ore"] == 12
                assert (await client.toggle_overlay(False))["enabled"] is False
                assert backend.overlay_enabled is False

                runs = await client.list_runs()
                assert any(r["run_id"] == "test-pr4" for r in runs)
                idx = await client.get_run_index("test-pr4")
                assert idx["event_count"] > 0
                page = await client.get_run_events("test-pr4", after_seq=0, limit=50)
                assert len(page["events"]) > 0

                removed = await handle.remove()
                assert removed["despawned"] is True

    asyncio.run(_run())


@pytest.mark.unit
def test_sync_sdk_client_and_handle_work_over_http(tmp_path: pathlib.Path) -> None:
    backend = _FakeLuaBackend()
    rcon = _FakeRconClient(backend)
    broker = FactorioBroker(
        rcon,  # type: ignore[arg-type]
        RunLogger(tmp_path / "runs", run_id="sync-run"),
        poll_interval_s=10.0,
        task_poll_interval_s=0.01,
    )
    app = create_app(broker, start_poller=False)
    with TestClient(app) as tc:
        # TestClient inherits httpx.Client, so SyncFactorioAgentClient wraps it directly.
        with SyncFactorioAgentClient("http://testserver", client=tc) as client:
            bot = client.spawn_agent("sync-1", role="scout")
            assert isinstance(bot, SyncAgentHandle)
            for action_name in ACTION_REGISTRY:
                assert hasattr(bot, action_name)
                assert hasattr(client, action_name)
            patches = bot.scan_resources(resource="iron-ore")["data"]["patches"]
            assert len(patches) == 1
            bot.move_to(10.0, -5.0)
            bot.mine_nearest(resource="iron-ore", count=3)
            state = bot.get_state()
            assert state["inventory"]["iron-ore"] == 3
            assert client.get_telemetry(fresh=True)["tick"] > 0
            assert bot.remove()["despawned"] is True


@pytest.mark.unit
def test_sdk_raises_broker_unreachable_when_offline() -> None:
    def _failing_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("Connection refused")

    async def _run() -> None:
        transport = httpx.MockTransport(_failing_handler)
        async with FactorioAgentClient("http://127.0.0.1:59999", transport=transport) as client:
            with pytest.raises(FactorioApiError) as exc_info:
                await client.get_health()
            assert exc_info.value.code == "BROKER_UNREACHABLE"
            assert exc_info.value.status_code == 503
            assert "scripts/dev.py up" in exc_info.value.hint

    asyncio.run(_run())

    with SyncFactorioAgentClient(
        "http://127.0.0.1:59999",
        transport=httpx.MockTransport(_failing_handler),
    ) as sync_client:
        with pytest.raises(FactorioApiError) as sync_exc:
            sync_client.get_health()
        assert sync_exc.value.code == "BROKER_UNREACHABLE"


@pytest.mark.unit
def test_sdk_stream_events_catchup_and_live_dedup(tmp_path: pathlib.Path) -> None:
    async def _run() -> None:
        async with _in_process_broker_app(tmp_path) as (app, broker, _backend):
            await broker.spawn_agent("ws-1")
            await broker.set_overlay_enabled(False)
            # RunLogger now has seq 1 (spawn) and seq 2 (overlay)

            class _FakeWs:
                def __init__(self, frames: list[str]) -> None:
                    self._frames = frames

                async def __aenter__(self) -> _FakeWs:
                    return self

                async def __aexit__(self, *args: object) -> None:
                    return None

                def __aiter__(self) -> _FakeWs:
                    self._iter = iter(self._frames)
                    return self

                async def __anext__(self) -> str:
                    try:
                        return next(self._iter)
                    except StopIteration as exc:
                        raise StopAsyncIteration from exc

            ws_frames = [
                # Duplicate of seq 2 should be deduplicated
                json.dumps({"seq": 2, "ts_ms": 1, "tick": 100, "kind": "control", "payload": {}}),
                # Fresh live event seq 3 + future additive kind seq 4
                json.dumps({"seq": 3, "ts_ms": 2, "tick": 105, "kind": "telemetry", "payload": {"tick": 105}}),
                json.dumps({"seq": 4, "ts_ms": 3, "tick": 110, "kind": "world_event", "payload": {"event": "damage"}}),
            ]
            seen_urls: list[str] = []

            def _fake_connect(url: str) -> _FakeWs:
                seen_urls.append(url)
                return _FakeWs(ws_frames)

            transport = httpx.ASGITransport(app=app)
            async with FactorioAgentClient("http://testserver", transport=transport) as client:
                received = [
                    ev
                    async for ev in client.stream_events(after_seq=1, ws_connect=_fake_connect)
                ]

            assert seen_urls == ["ws://testserver/ws/events"]
            assert [ev["seq"] for ev in received] == [2, 3, 4]
            assert received[-1]["kind"] == "world_event"

    asyncio.run(_run())


@pytest.mark.unit
def test_sdk_stream_events_in_process_asgi_websocket(tmp_path: pathlib.Path) -> None:
    """Verify `stream_events()` end-to-end against the real FastAPI `/ws/events` route in-process."""

    async def _run() -> None:
        async with _in_process_broker_app(tmp_path) as (app, _broker, _backend):
            transport = httpx.ASGITransport(app=app)
            async with FactorioAgentClient("http://testserver", transport=transport) as client:
                collected: list[dict[str, Any]] = []
                ws_ready = asyncio.Event()

                def _asgi_ws_connect(url: str) -> _AsgiWebSocket:
                    return _AsgiWebSocket(app, url, on_accept=ws_ready.set)

                async def _consume() -> None:
                    async with contextlib.aclosing(
                        client.stream_events(ws_connect=_asgi_ws_connect)
                    ) as stream:
                        async for ev in stream:
                            collected.append(ev)
                            if len(collected) >= 2:
                                break

                consumer = asyncio.create_task(_consume())
                await asyncio.wait_for(ws_ready.wait(), timeout=5.0)
                await client.spawn_agent("ws-asgi-1")
                await client.toggle_overlay(False)
                await asyncio.wait_for(consumer, timeout=5.0)

                assert len(collected) == 2
                assert collected[0]["kind"] == "control"
                assert collected[0]["payload"]["action"] == "spawn_agent"
                assert collected[1]["payload"]["action"] == "overlay"

    asyncio.run(asyncio.wait_for(_run(), timeout=5.0))


# --- FastMCP Server Tests ---


@pytest.mark.unit
def test_mcp_offline_startup_tool_registry_gating_and_guide() -> None:
    async def _run() -> None:
        default_srv = create_mcp_server(broker_url="http://127.0.0.1:1")
        admin_srv = create_mcp_server(broker_url="http://127.0.0.1:1", expose_admin_tools=True)
        try:
            default_tools = await default_srv.list_tools()
            default_names = {t.name for t in default_tools}

            # Every ACTION_REGISTRY action is registered with matching required schema fields
            for action_name, spec in ACTION_REGISTRY.items():
                assert action_name in default_names, f"Missing MCP tool for {action_name}"
                tool_obj = next(t for t in default_tools if t.name == action_name)
                props = tool_obj.inputSchema.get("properties", {})
                assert "agent_id" in props
                for fname in spec.params_model.model_fields:
                    assert fname in props, f"Tool {action_name} missing param {fname}"
                expected_req = {
                    fname
                    for fname, finfo in spec.params_model.model_fields.items()
                    if finfo.is_required()
                }
                assert set(tool_obj.inputSchema.get("required", [])) == expected_req

            # Core gameplay tools present
            for core in (
                "spawn_agent",
                "remove_agent",
                "get_agent_state",
                "get_telemetry_summary",
                "get_pending_directives",
                "acknowledge_directive",
            ):
                assert core in default_names

            # Admin tools MUST NOT be exposed by default
            assert default_names.isdisjoint(ADMIN_TOOL_NAMES)

            # Admin tools ARE exposed when opted in
            admin_names = {t.name for t in await admin_srv.list_tools()}
            assert ADMIN_TOOL_NAMES.issubset(admin_names)

            # Resource factorio://guide readable offline
            resources = await default_srv.list_resources()
            assert any(str(r.uri) == FACTORIO_GUIDE_URI for r in resources)
            guide_contents = await default_srv.read_resource(FACTORIO_GUIDE_URI)
            guide_text = guide_contents[0].content
            assert "+X" in guide_text and "+Y" in guide_text
            assert '"north"' in guide_text and '"east"' in guide_text
            assert "pick_up_entity" in guide_text
            assert "acknowledge_directive" in guide_text

            # Calling a tool while broker is offline returns structured JSON error, never crashes
            raw_call = await default_srv.call_tool("get_telemetry_summary", {})
            data, nbytes = _extract_mcp_json(raw_call)
            assert data["ok"] is False
            assert data["error"]["code"] == "BROKER_UNREACHABLE"
            assert "scripts/dev.py up" in data["error"]["hint"]
            assert nbytes < MAX_MCP_RESPONSE_BYTES
        finally:
            await default_srv._factorio_close()  # type: ignore[attr-defined]
            await admin_srv._factorio_close()  # type: ignore[attr-defined]

    asyncio.run(_run())


@pytest.mark.unit
def test_mcp_session_binding_auto_thought_directives_and_size_bounds(tmp_path: pathlib.Path) -> None:
    async def _run() -> None:
        async with _in_process_broker_app(tmp_path) as (app, broker, backend):
            transport = httpx.ASGITransport(app=app)
            srv = create_mcp_server(broker_url="http://testserver", transport=transport)
            try:
                # Calling an agent tool before spawning returns structured NO_AGENT_BOUND
                unbound, _ = _extract_mcp_json(await srv.call_tool("get_agent_state", {}))
                assert unbound["ok"] is False
                assert unbound["error"]["code"] == "NO_AGENT_BOUND"

                reply_sizes: list[int] = []

                # Spawn binds default session agent_id automatically
                spawned, sz = _extract_mcp_json(
                    await srv.call_tool(
                        "spawn_agent",
                        {"agent_id": "mcp-1", "role": "engineer", "parent_agent_id": "boss-0"},
                    )
                )
                reply_sizes.append(sz)
                assert spawned["ok"] is True
                assert spawned["agent_id"] == "mcp-1"
                assert spawned["bound_as_default"] is True
                assert spawned["parent_agent_id"] == "boss-0"

                # Subsequent gameplay calls omit agent_id and omit thought -> auto-bound + auto-thought
                scan_res, sz = _extract_mcp_json(
                    await srv.call_tool("scan_resources", {"resource": "iron-ore"})
                )
                reply_sizes.append(sz)
                assert scan_res["ok"] is True
                assert scan_res["data"]["patches"][0]["resource"] == "iron-ore"

                move_res, sz = _extract_mcp_json(
                    await srv.call_tool("move_to", {"x": 10.0, "y": -5.0})
                )
                reply_sizes.append(sz)
                assert move_res["ok"] is True

                mine_res, sz = _extract_mcp_json(
                    await srv.call_tool("mine_nearest", {"resource": "iron-ore", "count": 5})
                )
                reply_sizes.append(sz)
                assert mine_res["ok"] is True
                assert mine_res["data"]["result"]["mined"] == 5

                # Verify auto-mirrored thoughts were sent and all <= 48 chars
                assert len(backend.thoughts) >= 3
                for aid, thought in backend.thoughts:
                    assert aid == "mcp-1"
                    assert 0 < len(thought) <= MAX_THOUGHT_CHARS

                # Explicit thought overrides auto-generated thought
                await srv.call_tool("get_recipes", {"search": "gear", "thought": "Checking gear recipe"})
                assert backend.thoughts[-1] == ("mcp-1", "Checking gear recipe")

                # Queue directive on broker -> discover via MCP -> acknowledge via MCP
                directive = await broker.add_directive("mcp-1", "Switch to copper after 5 iron")
                pending_res, sz = _extract_mcp_json(
                    await srv.call_tool("get_pending_directives", {})
                )
                reply_sizes.append(sz)
                assert len(pending_res["pending_directives"]) == 1
                assert pending_res["pending_directives"][0]["directive_id"] == directive.directive_id

                state_res, sz = _extract_mcp_json(await srv.call_tool("get_agent_state", {}))
                reply_sizes.append(sz)
                assert state_res["inventory"]["iron-ore"] == 5
                assert len(state_res["pending_directives"]) == 1

                ack_res, sz = _extract_mcp_json(
                    await srv.call_tool(
                        "acknowledge_directive",
                        {
                            "directive_id": directive.directive_id,
                            "status": "acknowledged",
                            "note": "Done with iron",
                        },
                    )
                )
                reply_sizes.append(sz)
                assert ack_res["ok"] is True
                assert ack_res["status"] == "acknowledged"

                after_pending, _ = _extract_mcp_json(
                    await srv.call_tool("get_pending_directives", {})
                )
                assert after_pending["pending_directives"] == []

                telem_res, sz = _extract_mcp_json(
                    await srv.call_tool("get_telemetry_summary", {"fresh": True})
                )
                reply_sizes.append(sz)
                assert telem_res["ok"] is True
                assert telem_res["agent_count"] == 1
                assert telem_res["production"]["produced_total"]["iron-ore"] == 12

                # Spawning a sub-agent must NOT hijack default_agent_id away from mcp-1
                sub_res, sz = _extract_mcp_json(
                    await srv.call_tool(
                        "spawn_agent",
                        {"agent_id": "sub-1", "parent_agent_id": "mcp-1", "role": "hauler"},
                    )
                )
                reply_sizes.append(sz)
                assert sub_res["bound_as_default"] is False
                state_default, _ = _extract_mcp_json(await srv.call_tool("get_agent_state", {}))
                assert state_default["id"] == "mcp-1"

                # Removing bound agent clears default binding
                rem_res, sz = _extract_mcp_json(await srv.call_tool("remove_agent", {}))
                reply_sizes.append(sz)
                assert rem_res["ok"] is True
                assert rem_res["despawned"] is True
                unbound_again, _ = _extract_mcp_json(await srv.call_tool("get_agent_state", {}))
                assert unbound_again["error"]["code"] == "NO_AGENT_BOUND"

                assert statistics.median(reply_sizes) < 2048
                assert max(reply_sizes) <= MAX_MCP_RESPONSE_BYTES
            finally:
                await srv._factorio_close()  # type: ignore[attr-defined]

    asyncio.run(_run())


@pytest.mark.unit
def test_mcp_admin_tools_execute_when_enabled(tmp_path: pathlib.Path) -> None:
    async def _run() -> None:
        async with _in_process_broker_app(tmp_path) as (app, _broker, _backend):
            transport = httpx.ASGITransport(app=app)
            srv = create_mcp_server(
                broker_url="http://testserver",
                default_agent_id="ops-1",
                expose_admin_tools=True,
                transport=transport,
            )
            try:
                await srv.call_tool("spawn_agent", {"agent_id": "ops-1"})
                paused, _ = _extract_mcp_json(await srv.call_tool("pause_agent", {}))
                assert paused["ok"] is True and paused["paused"] is True

                resumed, _ = _extract_mcp_json(await srv.call_tool("resume_agent", {}))
                assert resumed["ok"] is True and resumed["paused"] is False

                sent, _ = _extract_mcp_json(
                    await srv.call_tool("send_directive", {"text": "Hold position", "pause": True})
                )
                assert sent["ok"] is True and sent["status"] == "queued"

                ov, _ = _extract_mcp_json(await srv.call_tool("toggle_overlay", {"enabled": False}))
                assert ov["ok"] is True and ov["enabled"] is False

                reset, _ = _extract_mcp_json(await srv.call_tool("reset_world", {}))
                assert reset["ok"] is True and reset["run_id"]
            finally:
                await srv._factorio_close()  # type: ignore[attr-defined]

    asyncio.run(_run())


@pytest.mark.unit
def test_generate_default_thought_covers_all_actions_within_48_chars() -> None:
    for action_name in ACTION_REGISTRY:
        thought = generate_default_thought(
            action_name,
            {
                "x": 1234.56,
                "y": -9876.54,
                "resource": "extremely-long-prototype-resource-name-example",
                "recipe": "advanced-processing-unit-super-long-name",
                "name": "electric-mining-drill-extra-long-name",
                "item": "uranium-rounds-magazine-super-long-name",
                "technology": "automation-science-pack-research-extra-long",
                "count": 25,
                "ticks": 120,
                "unit_number": 99999,
            },
        )
        assert isinstance(thought, str) and thought.strip()
        assert len(thought) <= MAX_THOUGHT_CHARS, f"{action_name} thought too long: {thought!r}"


@pytest.mark.unit
def test_mcp_cli_arg_parser_defaults_and_flags() -> None:
    parser = build_arg_parser()
    defaults = parser.parse_args([])
    assert defaults.transport == "stdio"
    assert defaults.host == "127.0.0.1"
    assert defaults.port == 8080
    assert defaults.expose_admin_tools is False

    custom = parser.parse_args(
        [
            "--transport",
            "streamable-http",
            "--host",
            "0.0.0.0",
            "--port",
            "9090",
            "--broker-url",
            "http://127.0.0.1:8123",
            "--agent-id",
            "bot-9",
            "--expose-admin-tools",
        ]
    )
    assert custom.transport == "streamable-http"
    assert custom.host == "0.0.0.0"
    assert custom.port == 9090
    assert custom.broker_url == "http://127.0.0.1:8123"
    assert custom.agent_id == "bot-9"
    assert custom.expose_admin_tools is True


# --- PR-4 Review Fix-Round Regression & Coverage Tests ---


@pytest.mark.unit
def test_sdk_quotes_path_segments_and_blocks_admin_path_injection(tmp_path: pathlib.Path) -> None:
    """Verify SDK percent-encodes all path parameters and cannot hit admin routes via injection."""
    seen_urls: list[tuple[str, str]] = []

    def _capture_handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append((request.method, str(request.url)))
        return httpx.Response(200, json={"ok": True})

    async def _run_mock_checks() -> None:
        async with FactorioAgentClient(
            "http://testserver",
            transport=httpx.MockTransport(_capture_handler),
        ) as client:
            await client.get_state("eng-1/pause?")
            await client.call_action("eng-1/resume#", "move_to", {"x": 1, "y": 2})
            await client.call_action("../reset?", "../pause?", {})
            await client.acknowledge_directive("eng-1", "../../pause?")
            await client.get_run_index("../agents?")
            await client.get_run_events("../agents#")

            for bad in ("", "   ", ".", ".."):
                with pytest.raises(FactorioApiError) as exc_info:
                    await client.get_state(bad)
                assert exc_info.value.code == "INVALID_PARAMS"

    asyncio.run(_run_mock_checks())

    with SyncFactorioAgentClient(
        "http://testserver",
        transport=httpx.MockTransport(_capture_handler),
    ) as sync_client:
        sync_client.get_state("eng-1/pause?")
        sync_client.call_action("eng-1/resume#", "move_to", {"x": 1, "y": 2})
        sync_client.acknowledge_directive("eng-1", "../../pause?")
        sync_client.get_run_index("../agents?")
        for bad in ("", "   ", ".", ".."):
            with pytest.raises(FactorioApiError) as sync_exc:
                sync_client.get_state(bad)
            assert sync_exc.value.code == "INVALID_PARAMS"

    assert seen_urls == [
        ("GET", "http://testserver/api/agents/eng-1%2Fpause%3F/state"),
        ("POST", "http://testserver/api/agents/eng-1%2Fresume%23/actions/move_to"),
        ("POST", "http://testserver/api/agents/..%2Freset%3F/actions/..%2Fpause%3F"),
        ("POST", "http://testserver/api/agents/eng-1/directives/..%2F..%2Fpause%3F/ack"),
        ("GET", "http://testserver/api/runs/..%2Fagents%3F/index"),
        ("GET", "http://testserver/api/runs/..%2Fagents%23/events?after_seq=0&limit=500&stride=1"),
        ("GET", "http://testserver/api/agents/eng-1%2Fpause%3F/state"),
        ("POST", "http://testserver/api/agents/eng-1%2Fresume%23/actions/move_to"),
        ("POST", "http://testserver/api/agents/eng-1/directives/..%2F..%2Fpause%3F/ack"),
        ("GET", "http://testserver/api/runs/..%2Fagents%3F/index"),
    ]

    # End-to-end against real ASGI broker: injected payloads must never pause/resume/reset
    async def _run_asgi_checks() -> None:
        async with _in_process_broker_app(tmp_path) as (app, broker, backend):
            transport = httpx.ASGITransport(app=app)
            async with FactorioAgentClient("http://testserver", transport=transport) as client:
                await client.spawn_agent("eng-1")
                initial_run_id = (await client.get_health())["run_id"]

                for bad_id in ("eng-1/pause?", "eng-1/resume#", "../reset?"):
                    with pytest.raises(FactorioApiError):
                        await client.call_action(bad_id, "move_to", {"x": 1.0, "y": 1.0})
                    with pytest.raises(FactorioApiError):
                        await client.get_state(bad_id)

                with pytest.raises(FactorioApiError):
                    await client.acknowledge_directive("eng-1", "../../pause?")

                assert backend.agents["eng-1"]["paused"] is False
                assert (await client.get_health())["run_id"] == initial_run_id

                # Pause eng-1 and ensure resume injection cannot unpause it
                await broker.pause_agent("eng-1")
                with pytest.raises(FactorioApiError):
                    await client.call_action("eng-1/resume#", "get_task_status", {})
                assert backend.agents["eng-1"]["paused"] is True

    asyncio.run(_run_asgi_checks())


@pytest.mark.unit
def test_mcp_rejects_path_injection_in_agent_id_and_directive_id(tmp_path: pathlib.Path) -> None:
    """Verify MCP (expose_admin_tools=False) blocks path-injection IDs before calling broker."""

    async def _run() -> None:
        async with _in_process_broker_app(tmp_path) as (app, broker, backend):
            transport = httpx.ASGITransport(app=app)
            srv = create_mcp_server(
                broker_url="http://testserver",
                expose_admin_tools=False,
                transport=transport,
            )
            try:
                spawned, _ = _extract_mcp_json(await srv.call_tool("spawn_agent", {"agent_id": "eng-1"}))
                assert spawned["ok"] is True
                initial_run_id = broker.run_logger.run_id
                rpc_count_before = len(backend.rpc_log)

                malicious_ids = ["eng-1/pause?", "eng-1/resume#", "../reset?", "..", "bad id"]
                for bad_id in malicious_ids:
                    for tool_name, args in (
                        ("get_agent_state", {"agent_id": bad_id}),
                        ("remove_agent", {"agent_id": bad_id}),
                        ("move_to", {"agent_id": bad_id, "x": 1.0, "y": 1.0}),
                        ("spawn_agent", {"agent_id": bad_id}),
                    ):
                        reply, _ = _extract_mcp_json(await srv.call_tool(tool_name, args))
                        assert reply["ok"] is False, f"{tool_name}({bad_id!r}) should fail"
                        assert reply["error"]["code"] == "INVALID_PARAMS"

                for bad_dir in ("../pause?", "dir-1/ack#", "../../reset?", "..", "bad dir"):
                    reply, _ = _extract_mcp_json(
                        await srv.call_tool("acknowledge_directive", {"directive_id": bad_dir})
                    )
                    assert reply["ok"] is False
                    assert reply["error"]["code"] == "INVALID_PARAMS"

                # Zero broker/Lua calls occurred for any rejected payload
                assert len(backend.rpc_log) == rpc_count_before
                assert backend.agents["eng-1"]["paused"] is False
                assert broker.run_logger.run_id == initial_run_id

                # Even when paused, MCP injection cannot resume eng-1
                await broker.pause_agent("eng-1")
                rpc_after_pause = len(backend.rpc_log)
                res, _ = _extract_mcp_json(
                    await srv.call_tool("get_task_status", {"agent_id": "eng-1/resume#"})
                )
                assert res["ok"] is False
                assert res["error"]["code"] == "INVALID_PARAMS"
                assert len(backend.rpc_log) == rpc_after_pause
                assert backend.agents["eng-1"]["paused"] is True
            finally:
                await srv._factorio_close()  # type: ignore[attr-defined]

    asyncio.run(_run())


@pytest.mark.unit
def test_sdk_stream_events_does_not_drop_event_emitted_during_http_catchup(
    tmp_path: pathlib.Path,
) -> None:
    """Verify WS connects before HTTP catch-up so events emitted mid-catch-up are never dropped."""

    async def _run() -> None:
        async with _in_process_broker_app(tmp_path) as (app, broker, _backend):
            # Seq 1 (spawn) and seq 2 (overlay=False) are already logged before streaming starts.
            await broker.spawn_agent("ws-gap-1")
            await broker.set_overlay_enabled(False)

            injected = False

            class _InjectDuringCatchupTransport(httpx.ASGITransport):
                async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                    nonlocal injected
                    response = await super().handle_async_request(request)
                    if not injected and request.url.path.endswith("/events"):
                        injected = True
                        # Emit seq 3 *after* the HTTP catch-up page was serialized, while
                        # stream_events is still in the HTTP catch-up phase.
                        await broker.set_overlay_enabled(True)
                    return response

            transport = _InjectDuringCatchupTransport(app=app)
            async with FactorioAgentClient("http://testserver", transport=transport) as client:
                collected: list[dict[str, Any]] = []

                def _asgi_ws_connect(url: str) -> _AsgiWebSocket:
                    return _AsgiWebSocket(app, url)

                async with contextlib.aclosing(
                    client.stream_events(after_seq=1, ws_connect=_asgi_ws_connect)
                ) as stream:
                    async for ev in stream:
                        collected.append(ev)
                        if len(collected) == 2:
                            # Emit seq 4 live after seq 3 arrived from buffered WS queue.
                            await broker.set_overlay_enabled(False)
                        if len(collected) >= 3:
                            break

            assert injected is True
            assert [ev["seq"] for ev in collected] == [2, 3, 4]
            assert collected[1]["payload"]["enabled"] is True
            assert collected[2]["payload"]["enabled"] is False

    asyncio.run(asyncio.wait_for(_run(), timeout=5.0))


@pytest.mark.unit
def test_mcp_spawn_agent_rejects_half_specified_coordinates(tmp_path: pathlib.Path) -> None:
    """Verify spawn_agent returns INVALID_PARAMS when only one of x or y is provided."""

    async def _run() -> None:
        async with _in_process_broker_app(tmp_path) as (app, _broker, backend):
            transport = httpx.ASGITransport(app=app)
            srv = create_mcp_server(broker_url="http://testserver", transport=transport)
            try:
                only_x, _ = _extract_mcp_json(
                    await srv.call_tool("spawn_agent", {"agent_id": "half-x", "x": 10.0})
                )
                assert only_x["ok"] is False
                assert only_x["error"]["code"] == "INVALID_PARAMS"
                assert "Provide both x and y, or omit both." in only_x["error"]["hint"]
                assert "half-x" not in backend.agents
                assert srv._factorio_session.default_agent_id is None  # type: ignore[attr-defined]

                only_y, _ = _extract_mcp_json(
                    await srv.call_tool("spawn_agent", {"agent_id": "half-y", "y": -4.0})
                )
                assert only_y["ok"] is False
                assert only_y["error"]["code"] == "INVALID_PARAMS"
                assert "Provide both x and y, or omit both." in only_y["error"]["hint"]
                assert "half-y" not in backend.agents

                both, _ = _extract_mcp_json(
                    await srv.call_tool(
                        "spawn_agent",
                        {"agent_id": "full-xy", "x": 10.0, "y": -4.0},
                    )
                )
                assert both["ok"] is True
                assert both["position"] == {"x": 10.0, "y": -4.0}
                assert srv._factorio_session.default_agent_id == "full-xy"  # type: ignore[attr-defined]
            finally:
                await srv._factorio_close()  # type: ignore[attr-defined]

    asyncio.run(_run())


@pytest.mark.unit
def test_format_mcp_response_truncates_large_lists_and_oversized_errors() -> None:
    """Verify format_mcp_response enforces MAX_MCP_RESPONSE_BYTES for lists and error envelopes."""
    large_list_payload = {
        "ok": True,
        "tick": 420,
        "data": {
            "entities": [
                {"unit_number": i, "name": "iron-chest", "note": "x" * 100}
                for i in range(40)
            ]
        },
    }
    encoded_list = format_mcp_response(large_list_payload)
    assert len(encoded_list.encode("utf-8")) <= MAX_MCP_RESPONSE_BYTES
    parsed_list = json.loads(encoded_list)
    assert parsed_list["ok"] is True
    assert parsed_list["truncated"] is True
    assert len(parsed_list["data"]["entities"]) < 40

    huge_details_error = {
        "ok": False,
        "error": {
            "code": "INVALID_PARAMS",
            "message": "Schema validation failed.",
            "details": {"blob": "A" * 5000, "extra": list(range(500))},
            "hint": "Fix the invalid parameters and retry.",
        },
    }
    encoded_details = format_mcp_response(huge_details_error)
    assert len(encoded_details.encode("utf-8")) <= MAX_MCP_RESPONSE_BYTES
    parsed_details = json.loads(encoded_details)
    assert parsed_details["ok"] is False
    assert parsed_details["truncated"] is True
    assert parsed_details["error"]["code"] == "INVALID_PARAMS"
    assert parsed_details["error"]["details"] == {"truncated": True}

    huge_msg_error = {
        "ok": False,
        "error": {
            "code": "BROKER_ERROR",
            "message": "B" * 4000,
            "details": {"nested": "D" * 4000},
            "hint": "C" * 4000,
        },
    }
    encoded_msg = format_mcp_response(huge_msg_error)
    assert len(encoded_msg.encode("utf-8")) <= MAX_MCP_RESPONSE_BYTES
    parsed_msg = json.loads(encoded_msg)
    assert parsed_msg["ok"] is False
    assert parsed_msg["truncated"] is True
    assert parsed_msg["error"]["code"] == "BROKER_ERROR"


@pytest.mark.unit
def test_sdk_set_thought_async_and_sync_clients_and_handles(tmp_path: pathlib.Path) -> None:
    """Verify set_thought() works on both async and sync clients and handles."""

    async def _run_async() -> None:
        async with _in_process_broker_app(tmp_path / "async") as (app, _broker, backend):
            transport = httpx.ASGITransport(app=app)
            async with FactorioAgentClient("http://testserver", transport=transport) as client:
                handle = await client.spawn_agent("think-async")
                res1 = await client.set_thought("think-async", "Planning iron line")
                assert res1["ok"] is True
                assert res1["data"]["thought_summary"] == "Planning iron line"

                res2 = await handle.set_thought("Building stone furnaces")
                assert res2["ok"] is True
                assert res2["data"]["thought_summary"] == "Building stone furnaces"

                assert backend.thoughts == [
                    ("think-async", "Planning iron line"),
                    ("think-async", "Building stone furnaces"),
                ]

    asyncio.run(_run_async())

    backend = _FakeLuaBackend()
    rcon = _FakeRconClient(backend)
    broker = FactorioBroker(
        rcon,  # type: ignore[arg-type]
        RunLogger(tmp_path / "sync" / "runs", run_id="think-sync-run"),
        poll_interval_s=10.0,
        task_poll_interval_s=0.01,
    )
    app = create_app(broker, start_poller=False)
    with TestClient(app) as tc:
        with SyncFactorioAgentClient("http://testserver", client=tc) as sync_client:
            handle = sync_client.spawn_agent("think-sync")
            res1 = sync_client.set_thought("think-sync", "Checking coal supply")
            assert res1["ok"] is True
            assert res1["data"]["thought_summary"] == "Checking coal supply"

            res2 = handle.set_thought("Refueling drills")
            assert res2["ok"] is True
            assert res2["data"]["thought_summary"] == "Refueling drills"

            assert backend.thoughts == [
                ("think-sync", "Checking coal supply"),
                ("think-sync", "Refueling drills"),
            ]


# --- PR-3 Review Follow-up Hardening Tests ---


@pytest.mark.unit
def test_take_items_params_accepts_ammo_inventory() -> None:
    parsed = TakeItemsParams(unit_number=401, item="firearm-magazine", count=10, inventory="ammo")
    assert parsed.inventory == "ammo"
    with pytest.raises(ValidationError):
        TakeItemsParams(unit_number=401, item="firearm-magazine", count=10, inventory="invalid")  # type: ignore[arg-type]


@pytest.mark.unit
def test_lua_mine_nearest_rejects_buildings_and_take_items_supports_ammo() -> None:
    lupa = pytest.importorskip("lupa")
    lua = lupa.LuaRuntime(unpack_returned_tuples=True)
    mod_path_lua = str(MOD_DIR).replace("\\", "/")

    result = lua.execute(
        f"""
        package.path = "{mod_path_lua}/?.lua;" .. package.path
        defines = {{
          direction = {{ north = 0, east = 4, south = 8, west = 12 }},
          inventory = {{
            character_main = 1,
            fuel = 2,
            burnt_result = 3,
            chest = 4,
            furnace_source = 5,
            furnace_result = 6,
            assembling_machine_input = 7,
            assembling_machine_output = 8,
            turret_ammo = 9,
          }},
          build_check_type = {{ manual = 1 }},
          entity_status = {{ working = 1 }},
        }}
        game = {{ tick = 500 }}
        storage = {{
          agents = {{}},
          entity_owners = {{}},
          tracked_poles = {{}},
          landmarks = {{}},
          path_requests = {{}},
          path_retries = {{}},
          next_task_seq = 0,
        }}
        prototypes = {{
          item = {{
            ["firearm-magazine"] = {{ name = "firearm-magazine" }},
            ["stone-furnace"] = {{ name = "stone-furnace" }},
          }},
          entity = {{}},
          recipe = {{}},
        }}
        package.loaded["overlay"] = {{
          clear_agent_path = function() end,
          sync_all_overlays = function() end,
        }}

        local actions = require("actions")

        local function make_inv(initial)
          local store = {{}}
          for k, v in pairs(initial or {{}}) do store[k] = v end
          return {{
            valid = true,
            get_item_count = function(name) return store[name] or 0 end,
            get_contents = function()
              local out = {{}}
              for k, v in pairs(store) do
                if v > 0 then out[#out + 1] = {{ name = k, count = v }} end
              end
              return out
            end,
            insert = function(stack)
              store[stack.name] = (store[stack.name] or 0) + stack.count
              return stack.count
            end,
            remove = function(stack)
              local have = store[stack.name] or 0
              local take = math.min(have, stack.count)
              store[stack.name] = have - take
              return take
            end,
          }}
        end

        local char_inv = make_inv({{}})
        local turret_ammo = make_inv({{ ["firearm-magazine"] = 20 }})

        local furnace = {{
          valid = true,
          unit_number = 701,
          name = "stone-furnace",
          type = "furnace",
          minable = true,
          position = {{ x = 1, y = 0 }},
          prototype = {{ mineable_properties = {{ mining_time = 0.5 }} }},
        }}

        local tree = {{
          valid = true,
          unit_number = nil,
          name = "tree-01",
          type = "tree",
          minable = true,
          position = {{ x = 2, y = 0 }},
          prototype = {{ mineable_properties = {{ mining_time = 0.5 }} }},
        }}

        local turret = {{
          valid = true,
          unit_number = 702,
          name = "gun-turret",
          type = "ammo-turret",
          minable = true,
          position = {{ x = 2, y = 1 }},
          direction = defines.direction.north,
          force = {{ name = "player" }},
          get_fuel_inventory = function() return nil end,
          get_output_inventory = function() return nil end,
          get_inventory = function(id)
            if id == defines.inventory.turret_ammo then return turret_ammo end
            return nil
          end,
        }}

        local all_entities = {{ furnace, tree, turret }}
        local surface = {{
          find_entities_filtered = function(filter)
            local out = {{}}
            for _, ent in ipairs(all_entities) do
              local ok = true
              if filter.name and ent.name ~= filter.name then ok = false end
              if filter.type and ent.type ~= filter.type then ok = false end
              if ok then out[#out + 1] = ent end
            end
            return out
          end,
        }}

        local char = {{
          valid = true,
          surface = surface,
          force = {{ name = "player" }},
          position = {{ x = 0, y = 0 }},
          reach_distance = 10,
          resource_reach_distance = 2.7,
          character_mining_speed = 0.5,
          prototype = {{ mining_speed = 0.5 }},
          can_reach_entity = function() return true end,
          get_main_inventory = function() return char_inv end,
          get_inventory = function(id)
            if id == defines.inventory.character_main then return char_inv end
            return nil
          end,
        }}

        local agent = {{
          agent_id = "bot-1",
          entity = char,
          paused = false,
          active_task = {{ kind = "idle", status = "idle" }},
          completed_tasks = {{}},
          stats = {{ mined = 0, crafted = 0, placed = 0 }},
        }}

        -- 1. mine_nearest(name="stone-furnace") rejects placed building with INVALID_TARGET + pick_up_entity hint
        local _, furnace_err = actions.mine_nearest(agent, {{ name = "stone-furnace", count = 1, radius = 10 }})

        -- 2. mine_nearest(name="tree-01") succeeds on natural tree
        local tree_ok, tree_err = actions.mine_nearest(agent, {{ name = "tree-01", count = 1, radius = 10 }})
        actions.cancel_active_task(agent, true)

        -- 3. take_items(inventory="ammo") withdraws firearm-magazine from gun-turret
        local ammo_ok, ammo_err = actions.take_items(agent, {{
          unit_number = 702,
          item = "firearm-magazine",
          count = 8,
          inventory = "ammo",
        }})

        -- 4. take_items(inventory="auto") also finds remaining ammo on gun-turret
        local auto_ok, auto_err = actions.take_items(agent, {{
          unit_number = 702,
          item = "firearm-magazine",
          count = 4,
          inventory = "auto",
        }})

        return {{
          furnace_err_code = furnace_err and furnace_err.code or "",
          furnace_err_hint = furnace_err and furnace_err.hint or "",
          tree_err = tree_err,
          tree_kind = tree_ok and tree_ok.kind or "",
          ammo_err = ammo_err,
          ammo_taken = ammo_ok and ammo_ok.taken or 0,
          auto_err = auto_err,
          auto_taken = auto_ok and auto_ok.taken or 0,
          char_ammo = char_inv.get_item_count("firearm-magazine"),
          turret_ammo_left = turret_ammo.get_item_count("firearm-magazine"),
        }}
        """
    )

    assert result["furnace_err_code"] == "INVALID_TARGET"
    assert "pick_up_entity" in result["furnace_err_hint"]
    assert result["tree_err"] is None
    assert result["tree_kind"] == "mining"
    assert result["ammo_err"] is None
    assert result["ammo_taken"] == 8
    assert result["auto_err"] is None
    assert result["auto_taken"] == 4
    assert result["char_ammo"] == 12
    assert result["turret_ammo_left"] == 8
