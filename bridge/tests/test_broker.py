"""PR-2 unit tests covering RCON framing, Pydantic coercion, broker state, replay, WS, and REST."""

from __future__ import annotations

import asyncio
import json
import pathlib
import shutil
import struct
from collections.abc import Callable
from typing import Any

import pytest
from fastapi.testclient import TestClient

from factorio_bridge.app import create_app
from factorio_bridge.broker import (
    WS_CLOSE_POLICY_VIOLATION,
    BrokerError,
    FactorioBroker,
    RunLogger,
    WsClientManager,
    validate_run_id,
)
from factorio_bridge.models import (
    AgentSummary,
    EventEnvelope,
    TelemetrySnapshot,
)
from factorio_bridge.rcon_client import (
    PRIORITY_ACTION,
    PRIORITY_CONTROL,
    PRIORITY_TELEMETRY,
    SERVERDATA_AUTH,
    SERVERDATA_AUTH_RESPONSE,
    SERVERDATA_RESPONSE_VALUE,
    DlcActiveError,
    ModNotLoadedError,
    PriorityRconClient,
    RconAuthError,
    RconConfig,
    RconDisconnectedError,
    RconUnreachableError,
    pack_packet,
)

FIXTURE_RUN = pathlib.Path(__file__).resolve().parent / "fixtures" / "sample_run.jsonl"


async def _read_raw_frame(reader: asyncio.StreamReader) -> tuple[int, int, str]:
    header = await reader.readexactly(4)
    (size,) = struct.unpack("<i", header)
    payload = await reader.readexactly(size)
    assert payload[-2:] == b"\x00\x00"
    req_id, pkt_type = struct.unpack("<ii", payload[:8])
    body = payload[8:-2].decode("utf-8")
    return req_id, pkt_type, body


async def _write_chunked(
    writer: asyncio.StreamWriter,
    data: bytes,
    chunk_sizes: tuple[int, ...],
) -> None:
    offset = 0
    idx = 0
    while offset < len(data):
        step = chunk_sizes[idx % len(chunk_sizes)]
        writer.write(data[offset : offset + step])
        await writer.drain()
        offset += step
        idx += 1
        await asyncio.sleep(0)


class _MockRconServer:
    def __init__(
        self,
        *,
        password: str = "secret",
        send_leading_type0_auth: bool = False,
        command_handler: Callable[[str, int], str | None] | None = None,
        response_chunk_sizes: tuple[int, ...] | None = None,
        stall_first_command: bool = False,
        delay_s: float = 0.0,
    ) -> None:
        self.password = password
        self.send_leading_type0_auth = send_leading_type0_auth
        self.command_handler = command_handler or (lambda cmd, _n: f"ok:{cmd}")
        self.response_chunk_sizes = response_chunk_sizes
        self.stall_first_command = stall_first_command
        self.delay_s = delay_s
        self.received_commands: list[str] = []
        self.connection_count = 0
        self.client_disconnected = asyncio.Event()
        self._server: asyncio.AbstractServer | None = None
        self.port = 0

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self.connection_count += 1
        conn_num = self.connection_count
        cmd_count = 0
        try:
            req_id, pkt_type, body = await _read_raw_frame(reader)
            assert pkt_type == SERVERDATA_AUTH
            if self.send_leading_type0_auth:
                writer.write(pack_packet(req_id, SERVERDATA_RESPONSE_VALUE, ""))
            if body == self.password:
                writer.write(pack_packet(req_id, SERVERDATA_AUTH_RESPONSE, ""))
                await writer.drain()
            else:
                writer.write(pack_packet(-1, SERVERDATA_AUTH_RESPONSE, ""))
                await writer.drain()
                return

            while True:
                cmd_id, _cmd_type, cmd_body = await _read_raw_frame(reader)
                self.received_commands.append(cmd_body)
                cmd_count += 1
                if self.stall_first_command and conn_num == 1 and cmd_count == 1:
                    partial = pack_packet(cmd_id, SERVERDATA_RESPONSE_VALUE, "partial-unterminated-payload")
                    writer.write(partial[:14])
                    await writer.drain()
                    await reader.read(1)
                    return

                if self.delay_s > 0:
                    await asyncio.sleep(self.delay_s)

                reply = self.command_handler(cmd_body, cmd_count)
                if reply is None:
                    return
                frame = pack_packet(cmd_id, SERVERDATA_RESPONSE_VALUE, reply)
                if self.response_chunk_sizes:
                    await _write_chunked(writer, frame, self.response_chunk_sizes)
                else:
                    writer.write(frame)
                    await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            self.client_disconnected.set()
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


class _FakeLuaBackend:
    """In-memory Factorio agent_bridge RPC simulator for deterministic broker & REST tests."""

    def __init__(self) -> None:
        self.tick = 100
        self.overlay_enabled = True
        self.agents: dict[str, dict[str, Any]] = {}
        self.next_unit = 1000
        self.fail_next_action: str | None = None
        self.palette = ["#38BDF8", "#F472B6", "#FACC15", "#A78BFA", "#FB923C", "#2DD4BF"]
        self.active_mods = {"base": "2.1.28", "agent_bridge": "0.1.0"}
        self.rpc_log: list[dict[str, Any]] = []

    def handle_command(self, cmd: str, _count: int) -> str:
        if cmd.startswith("/sc "):
            return json.dumps(self.active_mods)
        assert cmd.startswith("/agent_rpc ")
        req = json.loads(cmd[len("/agent_rpc ") :])
        self.rpc_log.append(req)
        self.tick += 5
        action = req["action"]
        req_id = req.get("req_id", "")
        agent_id = req.get("agent_id")
        params = req.get("params") or {}

        if self.fail_next_action == action:
            self.fail_next_action = None
            return json.dumps(
                {
                    "req_id": req_id,
                    "tick": self.tick,
                    "ok": False,
                    "data": None,
                    "error": {
                        "code": "LUA_RUNTIME_ERROR",
                        "message": f"Injected failure on {action}",
                        "details": {},
                        "hint": "Retry",
                    },
                }
            )

        if action == "ping":
            return json.dumps(
                {
                    "req_id": req_id,
                    "tick": self.tick,
                    "ok": True,
                    "data": {
                        "pong": True,
                        "mod": "agent_bridge",
                        "version": self.active_mods.get("agent_bridge", "0.1.0"),
                        "active_mods": self.active_mods,
                        "tick": self.tick,
                    },
                    "error": None,
                }
            )

        if action == "spawn_agent":
            self.next_unit += 1
            color = self.palette[len(self.agents) % len(self.palette)]
            pos = params.get("position") or {"x": 0.0, "y": 0.0}
            raw_parent = params.get("parent_agent_id")
            parent_agent_id = raw_parent.strip() if isinstance(raw_parent, str) and raw_parent.strip() else None
            raw_role = params.get("role")
            role = (
                str(raw_role).strip()[:24]
                if isinstance(raw_role, str) and raw_role.strip()
                else "engineer"
            )
            record = {
                "id": agent_id,
                "parent_agent_id": parent_agent_id,
                "role": role,
                "color": color,
                "unit_number": self.next_unit,
                "position": pos,
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "active_task": {"kind": "idle"},
                "path_waypoints": {},
                "thought_summary": "",
                "inventory": {"iron-plate": 8} if params.get("starter_kit", "freeplay") == "freeplay" else {},
                "crafting_queue": {},
                "stats": {"mined": 0, "crafted": 0, "placed": 0},
            }
            self.agents[agent_id] = record
            return json.dumps({"req_id": req_id, "tick": self.tick, "ok": True, "data": record, "error": None})

        if action == "despawn_agent":
            if agent_id not in self.agents:
                return self._not_found(req_id, agent_id)
            del self.agents[agent_id]
            return json.dumps(
                {"req_id": req_id, "tick": self.tick, "ok": True, "data": {"agent_id": agent_id, "despawned": True}, "error": None}
            )

        if action == "list_agents":
            ordered = [self.agents[k] for k in sorted(self.agents)]
            return json.dumps(
                {
                    "req_id": req_id,
                    "tick": self.tick,
                    "ok": True,
                    "data": {"overlay_enabled": self.overlay_enabled, "agents": ordered if ordered else {}},
                    "error": None,
                }
            )

        if action == "get_state":
            if agent_id not in self.agents:
                return self._not_found(req_id, agent_id)
            return json.dumps({"req_id": req_id, "tick": self.tick, "ok": True, "data": self.agents[agent_id], "error": None})

        if action == "set_agent_paused":
            if agent_id not in self.agents:
                return self._not_found(req_id, agent_id)
            self.agents[agent_id]["paused"] = bool(params["paused"])
            return json.dumps(
                {
                    "req_id": req_id,
                    "tick": self.tick,
                    "ok": True,
                    "data": {"agent_id": agent_id, "paused": self.agents[agent_id]["paused"]},
                    "error": None,
                }
            )

        if action == "set_agent_thought":
            if agent_id not in self.agents:
                return self._not_found(req_id, agent_id)
            thought = str(params.get("thought", ""))[:48]
            self.agents[agent_id]["thought_summary"] = thought
            return json.dumps(
                {
                    "req_id": req_id,
                    "tick": self.tick,
                    "ok": True,
                    "data": {"agent_id": agent_id, "thought_summary": thought, "thought_tick": self.tick},
                    "error": None,
                }
            )

        if action == "set_overlay_enabled":
            self.overlay_enabled = bool(params["enabled"])
            return json.dumps(
                {"req_id": req_id, "tick": self.tick, "ok": True, "data": {"enabled": self.overlay_enabled}, "error": None}
            )

        if action == "get_telemetry":
            ordered = [self.agents[k] for k in sorted(self.agents)]
            return json.dumps(
                {
                    "req_id": req_id,
                    "tick": self.tick,
                    "ok": True,
                    "data": {
                        "tick": self.tick,
                        "overlay_enabled": self.overlay_enabled,
                        "agents": ordered if ordered else {},
                        "landmarks": {},
                        "production": {
                            "items_produced_total": {},
                            "items_consumed_total": {},
                            "items_produced_per_min": {},
                            "items_consumed_per_min": {},
                        },
                        "power": {
                            "network_count": 0,
                            "production_watts": 0,
                            "consumption_watts": 0,
                            "produced_joules": 0,
                            "consumed_joules": 0,
                            "accumulator_joules": 0,
                            "networks": {},
                        },
                        "research": {"current_research": None, "research_progress": 0},
                    },
                    "error": None,
                }
            )

        return json.dumps(
            {
                "req_id": req_id,
                "tick": self.tick,
                "ok": True,
                "data": {"echo_action": action, "params": params},
                "error": None,
            }
        )

    def _not_found(self, req_id: str, agent_id: str | None) -> str:
        return json.dumps(
            {
                "req_id": req_id,
                "tick": self.tick,
                "ok": False,
                "data": None,
                "error": {
                    "code": "AGENT_NOT_FOUND",
                    "message": f"Agent {agent_id!r} not found",
                    "details": {"agent_id": agent_id},
                    "hint": "Spawn agent first.",
                },
            }
        )


@pytest.mark.unit
def test_rcon_reassembles_large_frame_and_sends_no_empty_sentinel() -> None:
    big_payload = "A" * 16_500

    async def _run() -> None:
        async with _MockRconServer(
            command_handler=lambda _cmd, _n: big_payload,
            response_chunk_sizes=(13, 97, 512, 1024, 31),
        ) as srv:
            client = PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret", timeout_s=2.0))
            async with client:
                reply = await client.command("/agent_rpc {}")
                assert reply == big_payload
                assert srv.received_commands == ["/agent_rpc {}"]

    asyncio.run(_run())


@pytest.mark.unit
@pytest.mark.parametrize("leading_type0", [False, True])
def test_rcon_auth_handles_optional_leading_type0_and_rejects_bad_password(leading_type0: bool) -> None:
    async def _run() -> None:
        async with _MockRconServer(password="pw", send_leading_type0_auth=leading_type0) as srv:
            good = PriorityRconClient(RconConfig("127.0.0.1", srv.port, "pw", timeout_s=2.0))
            async with good:
                assert await good.command("ping") == "ok:ping"

            bad = PriorityRconClient(RconConfig("127.0.0.1", srv.port, "wrong", timeout_s=2.0))
            with pytest.raises(RconAuthError):
                await bad.connect()
            assert not bad.is_connected

    asyncio.run(_run())


@pytest.mark.unit
def test_rcon_timeout_force_closes_and_recovers_cleanly_on_reconnect() -> None:
    async def _run() -> None:
        async with _MockRconServer(
            stall_first_command=True,
            command_handler=lambda cmd, _n: f"fresh:{cmd}",
        ) as srv:
            client = PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret", timeout_s=0.15))
            await client.connect()
            with pytest.raises(TimeoutError):
                await client.command("first-stalled")
            assert not client.is_connected
            await asyncio.wait_for(srv.client_disconnected.wait(), timeout=1.0)

            with pytest.raises(RconDisconnectedError):
                await client.command("while-disconnected")

            await client.connect()
            assert await client.command("after-reconnect") == "fresh:after-reconnect"
            await client.close()

    asyncio.run(_run())


@pytest.mark.unit
def test_rcon_verify_mod_and_dlc_diagnostics() -> None:
    async def _run() -> None:
        async with _MockRconServer(
            command_handler=lambda cmd, _n: (
                'Unknown command "agent_rpc"' if cmd.startswith("/agent_rpc") else '{"base":"2.1.28"}'
            )
        ) as srv:
            async with PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret")) as client:
                with pytest.raises(ModNotLoadedError) as exc_info:
                    await client.verify_mod_and_dlc()
                assert exc_info.value.code == "MOD_NOT_LOADED"

        async with _MockRconServer(
            command_handler=lambda cmd, _n: (
                'Unknown command "agent_rpc"'
                if cmd.startswith("/agent_rpc")
                else '{"base":"2.1.28","space-age":"2.1.28"}'
            )
        ) as srv:
            async with PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret")) as client:
                with pytest.raises(DlcActiveError) as exc_info:
                    await client.verify_mod_and_dlc()
                assert exc_info.value.code == "DLC_ACTIVE"

    asyncio.run(_run())


@pytest.mark.unit
def test_rcon_priority_queue_control_preempts_telemetry_and_action() -> None:
    async def _run() -> None:
        async with _MockRconServer(delay_s=0.05) as srv:
            async with PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret", timeout_s=2.0)) as client:
                t_holder = asyncio.create_task(client.command("holder", priority=PRIORITY_TELEMETRY))
                await asyncio.sleep(0.01)

                t_tel1 = asyncio.create_task(client.command("telemetry-1", priority=PRIORITY_TELEMETRY))
                t_act1 = asyncio.create_task(client.command("action-1", priority=PRIORITY_ACTION))
                t_ctrl = asyncio.create_task(client.command("control-pause", priority=PRIORITY_CONTROL))
                t_tel2 = asyncio.create_task(client.command("telemetry-2", priority=PRIORITY_TELEMETRY))

                await asyncio.gather(t_holder, t_tel1, t_act1, t_ctrl, t_tel2)
                assert srv.received_commands == [
                    "holder",
                    "control-pause",
                    "action-1",
                    "telemetry-1",
                    "telemetry-2",
                ]

    asyncio.run(_run())


@pytest.mark.unit
def test_empty_dict_as_list_coercion_on_fresh_save_telemetry() -> None:
    raw_fresh_lua = {
        "tick": 120,
        "overlay_enabled": True,
        "agents": {},
        "landmarks": {},
        "production": {
            "items_produced_total": {},
            "items_consumed_total": {},
            "items_produced_per_min": {},
            "items_consumed_per_min": {},
        },
        "power": {
            "network_count": 0,
            "production_watts": 0,
            "consumption_watts": 0,
            "produced_joules": 0,
            "consumed_joules": 0,
            "accumulator_joules": 0,
            "networks": {},
        },
        "research": {"current_research": None, "research_progress": 0},
    }
    snap = TelemetrySnapshot.model_validate(raw_fresh_lua)
    assert snap.agents == []
    assert snap.landmarks == []
    assert snap.power.networks == []

    agent = AgentSummary.model_validate(
        {
            "id": "eng-1",
            "path_waypoints": {},
            "crafting_queue": {},
            "inventory": {},
        }
    )
    assert agent.path_waypoints == []
    assert agent.crafting_queue == []


@pytest.mark.unit
def test_lua_first_pause_and_reconcile_from_lua(tmp_path: pathlib.Path) -> None:
    backend = _FakeLuaBackend()

    async def _run() -> None:
        async with _MockRconServer(command_handler=backend.handle_command) as srv:
            rcon = PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret"))
            logger = RunLogger(tmp_path / "runs")
            broker = FactorioBroker(rcon, logger)
            await broker.start(start_poller=False)
            try:
                await broker.spawn_agent("eng-1")
                assert broker.agents["eng-1"].paused is False

                backend.fail_next_action = "set_agent_paused"
                with pytest.raises(BrokerError):
                    await broker.pause_agent("eng-1")
                assert broker.agents["eng-1"].paused is False
                assert backend.agents["eng-1"]["paused"] is False

                await broker.pause_agent("eng-1")
                assert broker.agents["eng-1"].paused is True
                assert backend.agents["eng-1"]["paused"] is True

                with pytest.raises(BrokerError) as paused_err:
                    await broker.dispatch_action("eng-1", "move_to", {"x": 5, "y": 5})
                assert paused_err.value.error.code == "AGENT_PAUSED"

                # Simulate fresh broker reconnecting to existing Lua storage state
                rcon2 = PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret"))
                broker2 = FactorioBroker(rcon2, RunLogger(tmp_path / "runs2"))
                await broker2.start(start_poller=False)
                try:
                    assert "eng-1" in broker2.agents
                    assert broker2.agents["eng-1"].paused is True
                finally:
                    await broker2.stop()
            finally:
                await broker.stop()

    asyncio.run(_run())


@pytest.mark.unit
def test_directive_lifecycle_and_atomic_send_and_pause(tmp_path: pathlib.Path) -> None:
    backend = _FakeLuaBackend()

    async def _run() -> None:
        async with _MockRconServer(command_handler=backend.handle_command) as srv:
            broker = FactorioBroker(
                PriorityRconClient(RconConfig("127.0.0.1", srv.port, "secret")),
                RunLogger(tmp_path / "runs"),
            )
            await broker.start(start_poller=False)
            try:
                await broker.spawn_agent("eng-1")
                d1 = await broker.add_directive("eng-1", "Hold smelting", pause=True)
                assert d1.status == "queued"
                assert broker.agents["eng-1"].paused is True
                assert broker.agents["eng-1"].unacknowledged_directives == 1

                state = await broker.get_agent_state("eng-1")
                assert len(state["pending_directives"]) == 1
                assert state["pending_directives"][0]["directive_id"] == d1.directive_id

                acked = await broker.ack_directive("eng-1", d1.directive_id, status="acknowledged", note="Will do")
                assert acked.status == "acknowledged"
                assert acked.ack_note == "Will do"
                assert broker.agents["eng-1"].unacknowledged_directives == 0

                d2 = await broker.add_directive("eng-1", "Build radar", pause=False)
                failed = await broker.ack_directive("eng-1", d2.directive_id, status="failed", note="No iron")
                assert failed.status == "failed"
            finally:
                await broker.stop()

    asyncio.run(_run())


@pytest.mark.unit
def test_run_logger_validation_cursor_stride_and_incomplete_line(tmp_path: pathlib.Path) -> None:
    for bad in ("../../.env", "../secret", "a/b", "run.jsonl", "", "a" * 65, "space id"):
        with pytest.raises(ValueError):
            validate_run_id(bad)

    async def _run() -> None:
        logger = RunLogger(tmp_path, run_id="test_run_01")
        await logger.append("control", 10, {"action": "spawn_agent"}, agent_id="eng-1")
        for i in range(1, 7):
            await logger.append("telemetry", 10 + i * 30, {"tick": 10 + i * 30, "agents": [{"id": "eng-1"}]})
            if i == 3:
                await logger.append("agent_action", 10 + i * 30 + 1, {"action": "move_to"}, agent_id="eng-1")
        await logger.append("error", 220, {"code": "COLLISION"}, agent_id="eng-1")

        # Append an incomplete trailing line (no \n) simulating active concurrent writer
        with logger.active_path.open("ab") as fh:
            fh.write(b'{"seq":999,"ts_ms":1,"tick":999,"kind":"telemetry","payload":')

        index = logger.get_run_index("test_run_01")
        assert index.event_count == 9
        assert index.first_seq == 1
        assert index.last_seq == 9
        assert index.agents == ["eng-1"]
        assert [m.kind for m in index.markers] == ["control", "agent_action", "error"]

        # Stride=3 downsamples ONLY telemetry (keeps 1st and 4th telemetry) while keeping ALL 3 discrete events
        page1 = logger.get_run_events("test_run_01", after_seq=0, limit=3, stride=3)
        assert [e.kind for e in page1.events] == ["control", "telemetry", "agent_action"]
        assert page1.has_more is True

        page2 = logger.get_run_events("test_run_01", after_seq=page1.next_seq, limit=10, stride=3)
        assert [e.kind for e in page2.events] == ["telemetry", "error"]
        assert page2.has_more is False

        # Atomic rotation resets seq to 1 on a fresh file
        old_run = logger.run_id
        new_run = await logger.rotate()
        assert new_run != old_run
        ev = await logger.append("control", 0, {"action": "reset"})
        assert ev.seq == 1

    asyncio.run(_run())


@pytest.mark.unit
def test_sample_run_fixture_is_valid_multi_agent_replay(tmp_path: pathlib.Path) -> None:
    assert FIXTURE_RUN.is_file()
    assert b"\r" not in FIXTURE_RUN.read_bytes()
    shutil.copyfile(FIXTURE_RUN, tmp_path / "sample_run.jsonl")

    logger = RunLogger(tmp_path, run_id="active_placeholder")
    index = logger.get_run_index("sample_run")
    assert index.event_count >= 40
    assert index.agents == ["eng-1", "eng-2", "sub-1"]
    marker_kinds = {m.kind for m in index.markers}
    assert {"control", "agent_action", "agent_thought", "map_landmark", "error"}.issubset(marker_kinds)

    page = logger.get_run_events("sample_run", after_seq=0, limit=100, stride=5)
    assert page.has_more is False
    returned_discrete = [e for e in page.events if e.kind != "telemetry"]
    assert len(returned_discrete) == len(index.markers)

    telemetry_events = [e for e in page.events if e.kind == "telemetry"]
    assert telemetry_events
    latest_snap = TelemetrySnapshot.model_validate(telemetry_events[-1].payload)
    by_id = {agent.id: agent for agent in latest_snap.agents}
    assert by_id["eng-1"].parent_agent_id is None
    assert by_id["eng-1"].role == "engineer"
    assert by_id["eng-2"].parent_agent_id is None
    assert by_id["eng-2"].role == "engineer"
    assert by_id["sub-1"].parent_agent_id == "eng-1"
    assert by_id["sub-1"].role == "miner"


@pytest.mark.unit
def test_ws_manager_drops_stale_telemetry_and_evicts_slow_discrete_consumer() -> None:
    class _SlowWebSocket:
        def __init__(self, *, stall: bool = True) -> None:
            self.stall = stall
            self.accepted = False
            self.sent: list[str] = []
            self.closed_code: int | None = None
            self._gate = asyncio.Event()

        async def accept(self) -> None:
            self.accepted = True

        async def send_text(self, data: str) -> None:
            if self.stall:
                await self._gate.wait()
            self.sent.append(data)

        async def close(self, code: int = 1000, reason: str = "") -> None:
            self.closed_code = code
            self._gate.set()

    async def _run() -> None:
        # Case 1: Queue(maxsize=64) drops oldest telemetry when saturated, keeping discrete events
        mgr = WsClientManager(maxsize=64, send_timeout_s=5.0)
        ws = _SlowWebSocket(stall=True)
        client = await mgr.connect(ws)
        await asyncio.sleep(0)

        for seq in range(1, 70):
            mgr.broadcast(EventEnvelope(seq=seq, ts_ms=seq, tick=seq, kind="telemetry", payload={"n": seq}))
        mgr.broadcast(EventEnvelope(seq=70, ts_ms=70, tick=70, kind="control", payload={"action": "pause"}))

        assert len(client.buffer) <= 64
        assert client.buffer.dropped_telemetry >= 5
        assert mgr.client_count == 1
        await mgr.close_all()

        # Case 2: Slow consumer that fills all 64 slots with discrete events gets closed with 1008
        mgr2 = WsClientManager(maxsize=4, send_timeout_s=5.0)
        ws2 = _SlowWebSocket(stall=True)
        client2 = await mgr2.connect(ws2)
        await asyncio.sleep(0)
        for seq in range(1, 7):
            mgr2.broadcast(EventEnvelope(seq=seq, ts_ms=seq, tick=seq, kind="control", payload={"n": seq}))
        await asyncio.sleep(0.02)
        assert ws2.closed_code == WS_CLOSE_POLICY_VIOLATION
        assert client2.closed_code == WS_CLOSE_POLICY_VIOLATION
        assert mgr2.client_count == 0

        # Case 3: Send timeout closes consumer with 1008
        mgr3 = WsClientManager(maxsize=4, send_timeout_s=0.05)
        ws3 = _SlowWebSocket(stall=True)
        await mgr3.connect(ws3)
        mgr3.broadcast(EventEnvelope(seq=1, ts_ms=1, tick=1, kind="telemetry", payload={}))
        await asyncio.sleep(0.12)
        assert ws3.closed_code == WS_CLOSE_POLICY_VIOLATION
        assert mgr3.client_count == 0

    asyncio.run(_run())


@pytest.mark.unit
def test_fastapi_rest_and_websocket_contract(tmp_path: pathlib.Path) -> None:
    backend = _FakeLuaBackend()

    async def _start_mock_server() -> _MockRconServer:
        srv = _MockRconServer(command_handler=backend.handle_command)
        await srv.__aenter__()
        return srv

    # Run mock TCP server on a background thread event loop so synchronous TestClient can talk to it
    import threading

    loop = asyncio.new_event_loop()
    ready = threading.Event()
    srv_holder: list[_MockRconServer] = []

    def _run_loop() -> None:
        asyncio.set_event_loop(loop)
        srv = loop.run_until_complete(_start_mock_server())
        srv_holder.append(srv)
        ready.set()
        loop.run_forever()
        loop.run_until_complete(srv.__aexit__(None, None, None))
        loop.close()

    thread = threading.Thread(target=_run_loop, daemon=True)
    thread.start()
    assert ready.wait(timeout=2.0)
    port = srv_holder[0].port

    try:
        rcon = PriorityRconClient(RconConfig("127.0.0.1", port, "secret", timeout_s=2.0))
        logger = RunLogger(tmp_path / "runs")
        broker = FactorioBroker(rcon, logger)
        app = create_app(broker, start_poller=False, cors_origins=["http://localhost:5173"])

        with TestClient(app) as client:
            health = client.get("/api/health", headers={"Origin": "http://localhost:5173"})
            assert health.status_code == 200
            assert health.headers.get("access-control-allow-origin") == "http://localhost:5173"
            hbody = health.json()
            assert hbody["bridge_ok"] is True
            assert hbody["rcon_ok"] is True
            assert hbody["factorio_version"] == "2.1.28"
            assert hbody["active_mods"]["agent_bridge"] == "0.1.0"

            spawn = client.post("/api/agents", json={"agent_id": "eng-1", "starter_kit": "freeplay"})
            assert spawn.status_code == 201
            assert spawn.json()["id"] == "eng-1"
            assert spawn.json()["color"] == "#38BDF8"

            agents = client.get("/api/agents")
            assert agents.status_code == 200
            assert [a["id"] for a in agents.json()] == ["eng-1"]

            # WebSocket receives live broadcast on control event
            with client.websocket_connect("/ws/events") as ws:
                ov_off = client.post("/api/overlay", json={"enabled": False})
                assert ov_off.status_code == 200
                assert ov_off.json() == {"enabled": False}
                msg = ws.receive_json()
                assert msg["kind"] == "control"
                assert msg["payload"]["action"] == "overlay"
                assert msg["payload"]["enabled"] is False

                ov_off2 = client.post("/api/overlay", json={"enabled": False})
                assert ov_off2.json() == {"enabled": False}
                _ = ws.receive_json()

            # Pause, directive + ack, resume
            d_resp = client.post("/api/agents/eng-1/directive", json={"text": "Mine coal", "pause": True})
            assert d_resp.status_code == 201
            d_id = d_resp.json()["directive_id"]

            blocked = client.post("/api/agents/eng-1/actions/move_to", json={"x": 2, "y": 2})
            assert blocked.status_code == 409
            assert blocked.json()["error"]["code"] == "AGENT_PAUSED"

            ack = client.post(
                f"/api/agents/eng-1/directives/{d_id}/ack",
                json={"status": "acknowledged", "note": "On it"},
            )
            assert ack.status_code == 200
            assert ack.json()["status"] == "acknowledged"

            resumed = client.post("/api/agents/eng-1/resume")
            assert resumed.status_code == 200
            assert resumed.json()["paused"] is False

            act = client.post(
                "/api/agents/eng-1/actions/set_agent_thought",
                json={"thought": "Heading to iron patch"},
            )
            assert act.status_code == 200
            assert act.json()["ok"] is True

            # Runs listing, index, events, and path traversal rejection
            runs = client.get("/api/runs")
            assert runs.status_code == 200
            run_id = runs.json()[0]["run_id"]

            idx = client.get(f"/api/runs/{run_id}/index")
            assert idx.status_code == 200
            assert idx.json()["event_count"] >= 5

            evs = client.get(f"/api/runs/{run_id}/events", params={"after_seq": 0, "limit": 50, "stride": 1})
            assert evs.status_code == 200
            assert len(evs.json()["events"]) == idx.json()["event_count"]

            traversal = client.get("/api/runs/..%2F..%2F.env/events")
            assert traversal.status_code == 400
            assert traversal.json()["detail"]["code"] == "INVALID_RUN_ID"

            traversal_idx = client.get("/api/runs/bad.id/index")
            assert traversal_idx.status_code == 400

            # Reset rotates run_id atomically and reconciles existing Lua agents
            reset_resp = client.post("/api/reset")
            assert reset_resp.status_code == 200
            assert reset_resp.json()["run_id"] != run_id
            assert reset_resp.json()["agents"] == ["eng-1"]

            # Delete agent
            deleted = client.delete("/api/agents/eng-1")
            assert deleted.status_code == 200
            assert deleted.json()["despawned"] is True
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=2.0)


@pytest.mark.unit
def test_subagent_parent_id_and_role_roundtrip_and_reconcile(tmp_path: pathlib.Path) -> None:
    backend = _FakeLuaBackend()

    async def _start_mock_server() -> _MockRconServer:
        srv = _MockRconServer(command_handler=backend.handle_command)
        await srv.__aenter__()
        return srv

    import threading

    loop = asyncio.new_event_loop()
    ready = threading.Event()
    srv_holder: list[_MockRconServer] = []

    def _run_loop() -> None:
        asyncio.set_event_loop(loop)
        srv = loop.run_until_complete(_start_mock_server())
        srv_holder.append(srv)
        ready.set()
        loop.run_forever()
        loop.run_until_complete(srv.__aexit__(None, None, None))
        loop.close()

    thread = threading.Thread(target=_run_loop, daemon=True)
    thread.start()
    assert ready.wait(timeout=2.0)
    port = srv_holder[0].port

    try:
        rcon = PriorityRconClient(RconConfig("127.0.0.1", port, "secret", timeout_s=2.0))
        logger = RunLogger(tmp_path / "runs")
        broker = FactorioBroker(rcon, logger)
        app = create_app(broker, start_poller=False)

        with TestClient(app) as client:
            root_resp = client.post("/api/agents", json={"agent_id": "eng-1", "starter_kit": "freeplay"})
            assert root_resp.status_code == 201
            root_body = root_resp.json()
            assert root_body["id"] == "eng-1"
            assert root_body["parent_agent_id"] is None
            assert root_body["role"] == "engineer"

            sub_resp = client.post(
                "/api/agents",
                json={
                    "agent_id": "sub-1",
                    "parent_agent_id": "eng-1",
                    "role": "miner",
                    "starter_kit": "freeplay",
                },
            )
            assert sub_resp.status_code == 201
            sub_body = sub_resp.json()
            assert sub_body["id"] == "sub-1"
            assert sub_body["parent_agent_id"] == "eng-1"
            assert sub_body["role"] == "miner"

            too_long_role = client.post(
                "/api/agents",
                json={"agent_id": "sub-2", "parent_agent_id": "eng-1", "role": "x" * 25},
            )
            assert too_long_role.status_code == 422

            listed = client.get("/api/agents")
            assert listed.status_code == 200
            by_id = {item["id"]: item for item in listed.json()}
            assert by_id["eng-1"]["parent_agent_id"] is None
            assert by_id["eng-1"]["role"] == "engineer"
            assert by_id["sub-1"]["parent_agent_id"] == "eng-1"
            assert by_id["sub-1"]["role"] == "miner"

            state = client.get("/api/agents/sub-1/state")
            assert state.status_code == 200
            assert state.json()["parent_agent_id"] == "eng-1"
            assert state.json()["role"] == "miner"

        async def _verify_reconcile() -> None:
            rcon2 = PriorityRconClient(RconConfig("127.0.0.1", port, "secret", timeout_s=2.0))
            broker2 = FactorioBroker(rcon2, RunLogger(tmp_path / "runs2"))
            await broker2.start(start_poller=False)
            try:
                reconciled = await broker2.reconcile_from_lua()
                reconciled_by_id = {agent.id: agent for agent in reconciled}
                assert reconciled_by_id["eng-1"].parent_agent_id is None
                assert reconciled_by_id["eng-1"].role == "engineer"
                assert reconciled_by_id["sub-1"].parent_agent_id == "eng-1"
                assert reconciled_by_id["sub-1"].role == "miner"
                assert broker2.agents["sub-1"].parent_agent_id == "eng-1"
                assert broker2.agents["sub-1"].role == "miner"
            finally:
                await broker2.stop()

        asyncio.run(_verify_reconcile())
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=2.0)


@pytest.mark.unit
def test_run_logger_stride_pagination_matches_full_fetch(tmp_path: pathlib.Path) -> None:
    async def _run() -> None:
        logger = RunLogger(tmp_path, run_id="stride_page_test")
        await logger.append("control", 10, {"action": "spawn_agent"}, agent_id="eng-1")
        for i in range(1, 10):
            await logger.append(
                "telemetry",
                10 + i * 30,
                {"tick": 10 + i * 30, "agents": [{"id": "eng-1"}]},
            )
            if i in (3, 6):
                await logger.append(
                    "agent_action",
                    10 + i * 30 + 1,
                    {"action": f"step_{i}"},
                    agent_id="eng-1",
                )
        await logger.append("error", 400, {"code": "COLLISION"}, agent_id="eng-1")

        full = logger.get_run_events("stride_page_test", after_seq=0, limit=100, stride=3)
        assert full.has_more is False

        paged: list[EventEnvelope] = []
        cursor = 0
        pages = 0
        while True:
            page = logger.get_run_events("stride_page_test", after_seq=cursor, limit=2, stride=3)
            paged.extend(page.events)
            pages += 1
            assert pages <= 20
            if not page.has_more:
                break
            assert page.next_seq > cursor
            cursor = page.next_seq

        assert [e.seq for e in paged] == [e.seq for e in full.events]
        assert [e.kind for e in paged] == [e.kind for e in full.events]

    asyncio.run(_run())


@pytest.mark.unit
def test_directive_returns_503_when_rcon_disconnected(tmp_path: pathlib.Path) -> None:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        unused_port = int(sock.getsockname()[1])

    rcon = PriorityRconClient(RconConfig("127.0.0.1", unused_port, "secret", timeout_s=0.5))
    broker = FactorioBroker(rcon, RunLogger(tmp_path / "runs"))
    app = create_app(broker, start_poller=False)

    with TestClient(app) as client:
        resp = client.post(
            "/api/agents/eng-1/directive",
            json={"text": "Hold smelting", "pause": False},
        )
        assert resp.status_code == 503
        body = resp.json()
        assert body["ok"] is False
        assert "code" in body["error"]

    # Also verify reconcile_from_lua maps an unexpected mid-session RconError to HTTP 503.
    class _BrokenRconClient(PriorityRconClient):
        @property
        def is_connected(self) -> bool:
            return True

        async def send_rpc(self, *args: Any, **kwargs: Any) -> Any:
            raise RconDisconnectedError("Lost TCP peer")

    broken_rcon = _BrokenRconClient(RconConfig("127.0.0.1", unused_port, "secret", timeout_s=0.5))
    broken_broker = FactorioBroker(broken_rcon, RunLogger(tmp_path / "runs_broken"))
    broken_broker._rcon_ok = True
    broken_app = create_app(broken_broker, start_poller=False)

    with TestClient(broken_app) as client:
        resp2 = client.post(
            "/api/agents/eng-2/directive",
            json={"text": "Stop mining", "pause": False},
        )
        assert resp2.status_code == 503
        body2 = resp2.json()
        assert body2["ok"] is False
        assert body2["error"]["code"] == "RCON_DISCONNECTED"
        assert broken_broker.get_health().rcon_ok is False


@pytest.mark.unit
def test_rcon_timeout_returns_503_and_auth_timeout_does_not_crash_start(tmp_path: pathlib.Path) -> None:
    async def _verify_auth_timeout() -> None:
        release = asyncio.Event()

        async def _stalling_auth_handler(
            reader: asyncio.StreamReader,
            writer: asyncio.StreamWriter,
        ) -> None:
            try:
                await _read_raw_frame(reader)
                await release.wait()
            except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
                pass
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(_stalling_auth_handler, "127.0.0.1", 0)
        port = int(server.sockets[0].getsockname()[1])
        try:
            direct = PriorityRconClient(RconConfig("127.0.0.1", port, "secret", timeout_s=0.1))
            with pytest.raises(RconUnreachableError):
                await direct.connect()
            assert not direct.is_connected

            broker = FactorioBroker(
                PriorityRconClient(RconConfig("127.0.0.1", port, "secret", timeout_s=0.1)),
                RunLogger(tmp_path / "runs_auth_timeout"),
            )
            await broker.start(start_poller=False)
            try:
                health = broker.get_health()
                assert health.bridge_ok is True
                assert health.rcon_ok is False
                assert health.rcon_error is not None
                assert health.rcon_error.code == "RCON_UNREACHABLE"
            finally:
                await broker.stop()
        finally:
            release.set()
            server.close()
            await server.wait_closed()

    asyncio.run(_verify_auth_timeout())

    class _TimeoutRconClient(PriorityRconClient):
        @property
        def is_connected(self) -> bool:
            return True

        async def connect(self) -> None:
            return None

        async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str | None, int]:
            raise TimeoutError("Timed out verifying mods")

        async def send_rpc(self, *args: Any, **kwargs: Any) -> Any:
            raise TimeoutError("Factorio busy saving")

    # RPC timeout during _rpc_or_raise -> HTTP 503 with RCON_TIMEOUT
    rpc_broker = FactorioBroker(
        _TimeoutRconClient(RconConfig("127.0.0.1", 27025, "secret", timeout_s=0.1)),
        RunLogger(tmp_path / "runs_rpc_timeout"),
    )
    rpc_broker._rcon_ok = True
    rpc_app = create_app(rpc_broker, start_poller=False)

    with TestClient(rpc_app) as client:
        resp = client.post("/api/overlay", json={"enabled": False})
        assert resp.status_code == 503
        body = resp.json()
        assert body["ok"] is False
        assert body["error"]["code"] == "RCON_TIMEOUT"
        assert "Factorio busy saving" in body["error"]["message"]
        assert rpc_broker.get_health().rcon_ok is False
        assert rpc_broker.get_health().rcon_error is not None
        assert rpc_broker.get_health().rcon_error.code == "RCON_TIMEOUT"

    # Timeout during reconcile_from_lua -> HTTP 503 with RCON_TIMEOUT
    rec_broker = FactorioBroker(
        _TimeoutRconClient(RconConfig("127.0.0.1", 27025, "secret", timeout_s=0.1)),
        RunLogger(tmp_path / "runs_reconcile_timeout"),
    )
    rec_broker._rcon_ok = True
    rec_app = create_app(rec_broker, start_poller=False)

    with TestClient(rec_app) as client:
        resp2 = client.post(
            "/api/agents/eng-1/directive",
            json={"text": "Hold", "pause": False},
        )
        assert resp2.status_code == 503
        body2 = resp2.json()
        assert body2["ok"] is False
        assert body2["error"]["code"] == "RCON_TIMEOUT"
        assert rec_broker.get_health().rcon_ok is False

    # Timeout during ensure_connected (verify_mod_and_dlc) does not crash broker.start()
    async def _verify_start_verify_timeout() -> None:
        start_broker = FactorioBroker(
            _TimeoutRconClient(RconConfig("127.0.0.1", 27025, "secret", timeout_s=0.1)),
            RunLogger(tmp_path / "runs_start_timeout"),
        )
        await start_broker.start(start_poller=False)
        try:
            health = start_broker.get_health()
            assert health.rcon_ok is False
            assert health.rcon_error is not None
            assert health.rcon_error.code == "RCON_TIMEOUT"
        finally:
            await start_broker.stop()

    asyncio.run(_verify_start_verify_timeout())


@pytest.mark.unit
def test_run_logger_stride_preserves_global_phase_across_interleaved_controls(tmp_path: pathlib.Path) -> None:
    async def _run() -> None:
        logger = RunLogger(tmp_path, run_id="stride_interleaved")
        # Interleave telemetry and discrete events at non-multiple-of-3 boundaries.
        sequence: list[tuple[str, dict[str, Any]]] = [
            ("control", {"action": "spawn_agent"}),
            ("telemetry", {"n": 0}),
            ("control", {"action": "pause"}),
            ("telemetry", {"n": 1}),
            ("agent_action", {"action": "move_to"}),
            ("telemetry", {"n": 2}),
            ("telemetry", {"n": 3}),
            ("control", {"action": "resume"}),
            ("telemetry", {"n": 4}),
            ("agent_thought", {"thought": "smelting"}),
            ("telemetry", {"n": 5}),
            ("telemetry", {"n": 6}),
            ("control", {"action": "overlay"}),
            ("telemetry", {"n": 7}),
            ("error", {"code": "BLOCKED"}),
            ("telemetry", {"n": 8}),
            ("telemetry", {"n": 9}),
        ]
        for idx, (kind, payload) in enumerate(sequence, start=1):
            await logger.append(kind, idx * 10, payload, agent_id="eng-1")  # type: ignore[arg-type]

        full = logger.get_run_events("stride_interleaved", after_seq=0, limit=100, stride=3)
        assert full.has_more is False
        assert [e.payload["n"] for e in full.events if e.kind == "telemetry"] == [0, 3, 6, 9]

        paged: list[EventEnvelope] = []
        cursor = 0
        pages = 0
        while True:
            page = logger.get_run_events("stride_interleaved", after_seq=cursor, limit=2, stride=3)
            paged.extend(page.events)
            pages += 1
            assert pages <= 20
            if not page.has_more:
                break
            assert page.next_seq > cursor
            cursor = page.next_seq

        assert [e.seq for e in paged] == [e.seq for e in full.events]
        assert [e.kind for e in paged] == [e.kind for e in full.events]

        # Also exercise sparse-index boundary (>250 lines) with interleaved discrete events.
        large_logger = RunLogger(tmp_path, run_id="stride_sparse_index")
        tel_idx = 0
        for i in range(1, 285):
            if i % 11 == 0:
                await large_logger.append("control", i * 10, {"action": f"ctrl_{i}"}, agent_id="eng-1")
            else:
                await large_logger.append("telemetry", i * 10, {"n": tel_idx})
                tel_idx += 1

        large_full = large_logger.get_run_events("stride_sparse_index", after_seq=0, limit=500, stride=3)
        assert large_full.has_more is False

        large_paged: list[EventEnvelope] = []
        cursor = 0
        while True:
            page = large_logger.get_run_events("stride_sparse_index", after_seq=cursor, limit=17, stride=3)
            large_paged.extend(page.events)
            if not page.has_more:
                break
            assert page.next_seq > cursor
            cursor = page.next_seq

        assert [e.seq for e in large_paged] == [e.seq for e in large_full.events]
        assert [e.kind for e in large_paged] == [e.kind for e in large_full.events]

    asyncio.run(_run())
