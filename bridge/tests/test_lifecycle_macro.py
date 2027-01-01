"""PR-11 unit tests: operator lifecycle macros, RCON maintenance mode, swarm runner, and secret redaction."""

from __future__ import annotations

import asyncio
import json
import math
import pathlib
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from factorio_bridge.app import create_app
from factorio_bridge.broker import (
    BrokerError,
    FactorioBroker,
    RunLogger,
    _default_compose_runner,
    build_world_wipe_compose_args,
    redact_secrets,
    resolve_gemini_api_key,
)
from factorio_bridge.mcp_server import create_mcp_server
from factorio_bridge.models import (
    ResetAndRunMacroRequest,
    RpcResponse,
    SwarmLaunchRequest,
    SwarmStopRequest,
    WorldResetRequest,
)
from factorio_bridge.rcon_client import RconError


class _FakeMaintenanceRcon:
    """Fake PriorityRconClient tracking connect/close calls and recording RPC traffic."""

    def __init__(self, *, map_seed: int = 424242) -> None:
        self.is_connected = True
        self.last_map_seed = map_seed
        self.connect_calls = 0
        self.close_calls = 0
        self.rpcs: list[tuple[str, dict[str, Any]]] = []
        self.agents: dict[str, dict[str, Any]] = {}
        self.fail_connect_attempts = 0
        self.tick = 120

    async def connect(self) -> None:
        self.connect_calls += 1
        if self.fail_connect_attempts > 0:
            self.fail_connect_attempts -= 1
            raise RconError("Factorio still booting")
        self.is_connected = True

    async def close(self) -> None:
        self.close_calls += 1
        self.is_connected = False

    async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str, int]:
        return ({"base": "2.1.28", "agent_bridge": "0.1.0"}, "2.1.28", self.tick)

    async def send_rpc(
        self,
        action: str,
        *,
        agent_id: str | None = None,
        params: dict[str, Any] | None = None,
        priority: int = 1,
    ) -> RpcResponse:
        del priority
        payload = dict(params or {})
        self.rpcs.append((action, payload))
        if action == "get_telemetry":
            return RpcResponse(
                ok=True,
                request_id="req-tel",
                tick=self.tick,
                data={
                    "tick": self.tick,
                    "ups": 60.0,
                    "map_seed": self.last_map_seed,
                    "agents": list(self.agents.values()),
                    "items_produced_total": {},
                    "items_produced_per_min": {},
                    "power": {"network_count": 0, "production_watts": 0.0, "consumption_watts": 0.0},
                    "research": {"current_research": None, "research_progress": 0.0, "completed_technologies": []},
                    "world_events": [],
                },
            )
        if action == "list_agents":
            return RpcResponse(
                ok=True,
                request_id="req-list",
                tick=self.tick,
                data={"agents": list(self.agents.values())},
            )
        if action == "despawn_agent":
            if agent_id:
                self.agents.pop(agent_id, None)
            return RpcResponse(
                ok=True,
                request_id="req-despawn",
                tick=self.tick,
                data={"despawned": True, "agent_id": agent_id},
            )
        if action == "sync_mission_overlay":
            return RpcResponse(
                ok=True,
                request_id="req-mission",
                tick=self.tick,
                data={"synced": True},
            )
        if action == "sync_zone_overlays":
            return RpcResponse(ok=True, request_id="req-zones", tick=self.tick, data={"synced": True})
        return RpcResponse(ok=True, request_id="req-ok", tick=self.tick, data={"ok": True})


class _FakeStdout:
    def __init__(self, lines: list[bytes]) -> None:
        self._queue: asyncio.Queue[bytes] = asyncio.Queue()
        for line in lines:
            self._queue.put_nowait(line)
        self._queue.put_nowait(b"")

    async def readline(self) -> bytes:
        return await self._queue.get()


class _FakeProcess:
    """Fake asyncio.subprocess.Process supporting graceful signal or timeout-to-kill tests."""

    def __init__(
        self,
        *,
        pid: int = 42424,
        stdout_lines: list[bytes] | None = None,
        exit_on_signal: bool = True,
        exit_code: int = 0,
    ) -> None:
        self.pid = pid
        self.returncode: int | None = None
        self.stdout = _FakeStdout(stdout_lines or [])
        self._exit_on_signal = exit_on_signal
        self._exit_code = exit_code
        self._done = asyncio.Event()
        self.signals_received: list[int] = []
        self.terminated = False
        self.killed = False

    def finish(self, code: int = 0) -> None:
        self.returncode = code
        self._done.set()

    def send_signal(self, sig: int) -> None:
        self.signals_received.append(sig)
        if self._exit_on_signal:
            self.finish(self._exit_code)

    def terminate(self) -> None:
        self.terminated = True
        if self._exit_on_signal:
            self.finish(self._exit_code)

    def kill(self) -> None:
        self.killed = True
        self.finish(1)

    async def wait(self) -> int:
        await self._done.wait()
        assert self.returncode is not None
        return self.returncode


@pytest.mark.unit
def test_lifecycle_request_validation_and_mcp_exclusion() -> None:
    # Seed bounds (uint32 only) and NaN/Inf rejection
    with pytest.raises(ValidationError):
        WorldResetRequest(seed=-1)
    with pytest.raises(ValidationError):
        WorldResetRequest(seed=2**32)
    with pytest.raises(ValidationError):
        WorldResetRequest(seed="42; rm -rf /")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        WorldResetRequest(timeout_s=math.nan)

    with pytest.raises(ValidationError):
        SwarmLaunchRequest(preset="invalid_preset")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        SwarmLaunchRequest(preset="green_science")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        ResetAndRunMacroRequest(preset="green_science")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        SwarmLaunchRequest(mode="turbo")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        SwarmLaunchRequest(model="gemini; rm -rf /")
    with pytest.raises(ValidationError):
        SwarmLaunchRequest(duration_s=math.inf)
    with pytest.raises(ValidationError):
        SwarmLaunchRequest(budget_cap_usd=math.nan)

    # SSRF prevention: reject non-loopback, non-http, credentials, query/fragment, and bad ports
    for bad_url in (
        "http://169.254.169.254:80",
        "https://evil.example",
        "https://127.0.0.1:8000",
        "http://user:pass@127.0.0.1:8000",
        "http://127.0.0.1:8000?token=leak",
        "http://127.0.0.1:8000#frag",
        "http://127.0.0.1:0",
        "http://127.0.0.1:70000",
        "http://127.0.0.1:8000/api",
    ):
        with pytest.raises(ValidationError):
            SwarmLaunchRequest(broker_url=bad_url)
        with pytest.raises(ValidationError):
            ResetAndRunMacroRequest(broker_url=bad_url)

    for good_url in (
        "http://127.0.0.1:8000",
        "http://localhost:8123",
        "http://[::1]:8000",
    ):
        assert SwarmLaunchRequest(broker_url=good_url).broker_url == good_url
        assert ResetAndRunMacroRequest(broker_url=good_url).broker_url == good_url

    # Goal control character / NUL rejection
    for bad_goal in ("build\x00red", "build\nred", "build\x1bred"):
        with pytest.raises(ValidationError):
            SwarmLaunchRequest(goal=bad_goal)
        with pytest.raises(ValidationError):
            ResetAndRunMacroRequest(goal=bad_goal)

    req_ok = ResetAndRunMacroRequest(seed=1337, preset="automation", mode="gemini", duration_s=540.0)
    assert req_ok.seed == 1337
    assert req_ok.preset == "automation"

    # Wipe compose argv passes override via -e env var and constant sh -c string (zero shell interpolation)
    wipe_args = build_world_wipe_compose_args(seed=998877, peaceful_mode=True)
    assert wipe_args[:2] == ["run", "--rm"]
    assert "-e" in wipe_args
    assert 'MAP_GEN_OVERRIDE_JSON={"seed":998877,"peaceful_mode":true}' in wipe_args
    assert "--entrypoint" in wipe_args
    assert "map-gen-override.json" in wipe_args[-1]

    # Default MCP server must NEVER expose Docker/subprocess host lifecycle tools
    mcp = create_mcp_server(expose_admin_tools=False)
    tool_names = set(mcp._tool_manager._tools.keys())  # type: ignore[attr-defined]
    for forbidden in (
        "world_reset",
        "reset_factorio_world",
        "swarm_launch",
        "launch_swarm",
        "swarm_stop",
        "stop_swarm",
        "reset_and_run",
        "run_reset_and_start_macro",
    ):
        assert forbidden not in tool_names


@pytest.mark.unit
@pytest.mark.asyncio
async def test_rcon_maintenance_mode_pauses_poller_and_recovers_on_docker_failure(tmp_path: pathlib.Path) -> None:
    rcon = _FakeMaintenanceRcon(map_seed=424242)
    run_logger = RunLogger(tmp_path / "runs")
    compose_calls: list[list[str]] = []

    async def failing_compose(args: list[str], cwd: pathlib.Path) -> tuple[int, str, str]:
        del cwd
        compose_calls.append(list(args))
        if args[0] == "up":
            return (1, "", "docker daemon unreachable")
        return (0, "ok", "")

    broker = FactorioBroker(
        rcon,  # type: ignore[arg-type]
        run_logger,
        compose_runner=failing_compose,
        reconnect_retry_interval_s=0.01,
    )
    await broker.start(start_poller=False)

    # Enter maintenance: RCON closes, missed_polls stays 0, health/actions report WORLD_RESET_IN_PROGRESS
    await broker.enter_maintenance("test_reset")
    assert rcon.close_calls == 1
    assert broker._maintenance_mode is True
    health = broker.get_health()
    assert health.rcon_ok is False
    assert health.rcon_error is not None
    assert health.rcon_error.code == "WORLD_RESET_IN_PROGRESS"

    with pytest.raises(BrokerError) as exc_info:
        await broker.dispatch_action("bot-1", "scan_resources", {})
    assert exc_info.value.status_code == 503
    assert exc_info.value.error.code == "WORLD_RESET_IN_PROGRESS"

    # Reconnect clears maintenance cleanly
    rcon.fail_connect_attempts = 1
    rec = await broker.exit_maintenance_and_reconnect(timeout_s=2.0)
    assert rec["connected"] is True
    assert broker._maintenance_mode is False
    assert broker._missed_polls == 0
    assert broker.get_health().map_seed == 424242

    # Failing compose during reset_factorio_world must ALWAYS release _maintenance_mode & _lifecycle_busy,
    # clear stale _map_seed, and replace WORLD_RESET_IN_PROGRESS with WORLD_RESET_FAILED in /api/health
    with pytest.raises(BrokerError) as fail_exc:
        await broker.reset_factorio_world(WorldResetRequest(seed=777, timeout_s=15.0))
    assert fail_exc.value.error.code == "WORLD_RESET_FAILED"
    assert broker._maintenance_mode is False
    assert broker._lifecycle_busy is False
    post_fail_health = broker.get_health()
    assert post_fail_health.map_seed is None
    assert post_fail_health.rcon_error is not None
    assert post_fail_health.rcon_error.code == "WORLD_RESET_FAILED"
    assert [c[0] for c in compose_calls] == ["stop", "run", "up"]

    await broker.stop()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_swarm_launch_stop_conflict_and_windows_gemini_key_redaction(tmp_path: pathlib.Path) -> None:
    secret_key = "AIza-TEST-SUPER-SECRET-KEY-987654"
    rcon = _FakeMaintenanceRcon(map_seed=424242)
    rcon.agents = {
        "coord-1": {"id": "coord-1", "position": {"x": 0.0, "y": 0.0}, "role": "coordinator"},
        "iron-1": {
            "id": "iron-1",
            "parent_agent_id": "coord-1",
            "position": {"x": 2.0, "y": 0.0},
            "role": "smelter",
        },
    }
    run_logger = RunLogger(tmp_path / "runs")
    spawned_calls: list[tuple[list[str], dict[str, str], pathlib.Path]] = []
    fake_proc = _FakeProcess(
        pid=5150,
        stdout_lines=[
            b"Swarm started with key AIza-TEST-SUPER-SECRET-KEY-987654\n",
            b"M0_recon running\n",
        ],
        exit_on_signal=True,
    )

    async def fake_spawner(argv: list[str], env: dict[str, str], cwd: pathlib.Path) -> Any:
        spawned_calls.append((list(argv), dict(env), cwd))
        return fake_proc

    broker = FactorioBroker(
        rcon,  # type: ignore[arg-type]
        run_logger,
        swarm_spawner=fake_spawner,
        gemini_key_resolver=lambda: secret_key,
    )
    await broker.start(start_poller=False)

    # Launch swarm with leading-dash goal to verify safe `--goal=...` argv encoding
    status = await broker.launch_swarm(
        SwarmLaunchRequest(
            mode="gemini",
            preset="automation",
            goal="-build red",
            duration_s=540.0,
            budget_cap_usd=3.5,
            max_rpm=20,
        )
    )
    await asyncio.sleep(0.05)

    assert status.state == "running"
    assert status.pid == 5150
    assert status.gemini_key_available is True
    assert len(spawned_calls) == 1
    argv, child_env, _ = spawned_calls[0]
    assert "--preset" in argv and "automation" in argv
    assert "--duration" in argv and "540.0" in argv
    assert "--goal=-build red" in argv
    assert "--goal" not in argv
    assert child_env["GEMINI_API_KEY"] == secret_key

    # Concurrent launch must return 409 SWARM_ALREADY_RUNNING
    with pytest.raises(BrokerError) as conflict:
        await broker.launch_swarm(SwarmLaunchRequest(preset="smelting"))
    assert conflict.value.status_code == 409
    assert conflict.value.error.code == "SWARM_ALREADY_RUNNING"

    # Secret must NEVER leak in runner status, logs, or JSONL
    runner_dump = json.dumps(broker.get_swarm_runner().model_dump())
    assert secret_key not in runner_dump
    assert "[REDACTED]" in runner_dump

    # Stop swarm: enqueues stop_swarm command, signals gracefully, and cleans up swarm agents
    stopped = await broker.stop_swarm(SwarmStopRequest(timeout_s=2.0, cleanup_agents=True))
    assert stopped.state == "completed"
    assert rcon.agents == {}
    assert any(cmd.command == "stop_swarm" for cmd in broker.list_swarm_commands())

    jsonl_text = run_logger.active_path.read_text(encoding="utf-8")
    assert secret_key not in jsonl_text

    await broker.stop()


@pytest.mark.unit
def test_resolve_gemini_api_key_windows_registry_fallback_and_redact(tmp_path: pathlib.Path) -> None:
    assert redact_secrets("err key=ABC123456 end", ["ABC123456"]) == "err key=[REDACTED] end"

    fake_env_file = tmp_path / ".env"
    fake_env_file.write_text("FACTORIO_RCON_PORT=27025\n", encoding="utf-8")

    with (
        patch.dict("os.environ", {"GEMINI_API_KEY": ""}, clear=False),
        patch("factorio_bridge.broker._read_windows_registry_env", return_value="AIza-FROM-HKCU-REG"),
    ):
        assert resolve_gemini_api_key(fake_env_file) == "AIza-FROM-HKCU-REG"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_reset_and_run_macro_streams_ordered_5_steps_and_handles_failure(tmp_path: pathlib.Path) -> None:
    rcon = _FakeMaintenanceRcon(map_seed=1337)
    run_logger = RunLogger(tmp_path / "runs")
    compose_log: list[list[str]] = []

    async def ok_compose(args: list[str], cwd: pathlib.Path) -> tuple[int, str, str]:
        del cwd
        compose_log.append(list(args))
        return (0, "ok", "")

    proc_holder: list[_FakeProcess] = []

    async def ok_spawner(argv: list[str], env: dict[str, str], cwd: pathlib.Path) -> Any:
        del argv, env, cwd
        proc = _FakeProcess(pid=8888, stdout_lines=[b"Swarm macro launch ok\n"])
        proc_holder.append(proc)
        return proc

    broker = FactorioBroker(
        rcon,  # type: ignore[arg-type]
        run_logger,
        compose_runner=ok_compose,
        swarm_spawner=ok_spawner,
        gemini_key_resolver=lambda: None,
        reconnect_retry_interval_s=0.01,
    )
    app = create_app(broker, start_poller=False)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        await broker.start(start_poller=False)
        initial_run_id = run_logger.run_id

        resp = await client.post(
            "/api/macros/reset-and-run",
            json={
                "seed": 1337,
                "peaceful_mode": True,
                "preset": "red_science",
                "mode": "heuristic",
                "goal": "Reset and build Red Science",
                "duration_s": 240.0,
            },
        )
        assert resp.status_code == 202
        macro_id = resp.json()["macro_id"]

        # Wait for background macro completion
        final_macro: dict[str, Any] = {}
        for _ in range(100):
            r = await client.get(f"/api/macros/{macro_id}")
            assert r.status_code == 200
            final_macro = r.json()
            if final_macro["status"] in ("completed", "failed"):
                break
            await asyncio.sleep(0.02)

        assert final_macro["status"] == "completed"
        assert [s["step"] for s in final_macro["steps"]] == [
            "stop_swarm",
            "world_reset",
            "broker_reset",
            "apply_goal_and_control",
            "launch_swarm",
        ]
        assert all(s["status"] == "completed" for s in final_macro["steps"])
        assert final_macro["result"]["run_id"] != initial_run_id
        assert final_macro["result"]["pid"] == 8888

        # Runner status reflects completed macro and running swarm
        runner = (await client.get("/api/swarm/runner")).json()
        assert runner["state"] == "running"
        assert runner["active_macro"]["macro_id"] == macro_id

        # Check ordered macro_progress control events in JSONL
        lines = [json.loads(ln) for ln in run_logger.active_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        macro_events = [
            ev["payload"]
            for ev in lines
            if ev["kind"] == "control" and ev["payload"].get("action") == "macro_progress"
        ]
        completed_steps = [e["step"] for e in macro_events if e.get("step_status") == "completed" and e.get("step")]
        assert "broker_reset" in completed_steps
        assert "apply_goal_and_control" in completed_steps
        assert "launch_swarm" in completed_steps

        # Cleanly stop the fake swarm
        await client.post("/api/swarm/stop", json={"timeout_s": 1.0, "cleanup_agents": False})
        await broker.stop()


@pytest.mark.unit
def test_http_unknown_macro_returns_404(tmp_path: pathlib.Path) -> None:
    rcon = _FakeMaintenanceRcon()
    broker = FactorioBroker(rcon, RunLogger(tmp_path / "runs"))  # type: ignore[arg-type]
    app = create_app(broker, start_poller=False)
    with TestClient(app) as client:
        resp = client.get("/api/macros/macro-does-not-exist")
        assert resp.status_code == 404
        assert resp.json()["error"]["code"] == "MACRO_NOT_FOUND"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_default_compose_runner_kills_on_timeout(tmp_path: pathlib.Path) -> None:
    class _HangingProc:
        def __init__(self) -> None:
            self.returncode: int | None = None
            self.killed = False

        async def communicate(self) -> tuple[bytes, bytes]:
            if not self.killed:
                await asyncio.sleep(5.0)
            return (b"", b"")

        def kill(self) -> None:
            self.killed = True
            self.returncode = -9

    hanging = _HangingProc()

    async def _fake_exec(*_args: Any, **_kwargs: Any) -> Any:
        return hanging

    with patch("asyncio.create_subprocess_exec", side_effect=_fake_exec):
        rc, _out, err = await _default_compose_runner(["ps"], tmp_path, timeout_s=0.05)

    assert rc == 124
    assert hanging.killed is True
    assert "timed out" in err


@pytest.mark.unit
@pytest.mark.asyncio
async def test_gemini_swarm_poll_control_plane_handles_stop_swarm() -> None:
    import importlib.util
    import sys

    swarm_path = pathlib.Path(__file__).resolve().parents[2] / "examples" / "gemini_swarm.py"
    mod_name = "gemini_swarm_pr11_test"
    spec = importlib.util.spec_from_file_location(mod_name, swarm_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.modules.pop(mod_name, None)

    runner = mod.GeminiSwarmRunner(mode="heuristic", preset="smelting", duration=30.0)
    acks: list[tuple[str, str, str | None]] = []

    class _FakeSwarmClient:
        async def get_swarm_control(self) -> dict[str, Any]:
            return {"goal": runner.goal, "goal_version": 1, "policy_mode": "heuristic", "llm_frozen": False}

        async def list_swarm_commands(self, status: str = "pending") -> list[dict[str, Any]]:
            del status
            return [{"command_id": "cmd-stop-1", "command": "stop_swarm", "note": "Operator stop"}]

        async def ack_swarm_command(
            self,
            command_id: str,
            *,
            status: str = "acknowledged",
            note: str | None = None,
        ) -> dict[str, Any]:
            acks.append((command_id, status, note))
            return {"ok": True}

    assert runner._stop_event.is_set() is False
    await runner._poll_control_plane(_FakeSwarmClient())
    assert runner._stop_event.is_set() is True
    assert acks == [("cmd-stop-1", "acknowledged", "Stopping swarm gracefully")]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_mcp_scan_buildable_area_serializes_nested_position_origin(tmp_path: pathlib.Path) -> None:
    rcon = _FakeMaintenanceRcon(map_seed=424242)
    rcon.agents["scout-1"] = {"id": "scout-1", "position": {"x": 0.0, "y": 0.0}, "role": "scout"}
    broker = FactorioBroker(rcon, RunLogger(tmp_path / "runs"))  # type: ignore[arg-type]
    app = create_app(broker, start_poller=False)
    await broker.start(start_poller=False)

    orig_send_rpc = rcon.send_rpc

    async def _scan_rpc(
        action: str,
        *,
        agent_id: str | None = None,
        params: dict[str, Any] | None = None,
        priority: int = 1,
    ) -> RpcResponse:
        if action == "scan_buildable_area":
            rcon.rpcs.append((action, dict(params or {})))
            return RpcResponse(
                ok=True,
                request_id="req-scan",
                tick=120,
                data={
                    "origin": (params or {}).get("origin") or {"x": 0.0, "y": 0.0},
                    "radius": 32,
                    "width": 8,
                    "height": 8,
                    "avoid_resources": True,
                    "total_candidates": 1,
                    "candidates": [],
                },
            )
        return await orig_send_rpc(action, agent_id=agent_id, params=params, priority=priority)

    rcon.send_rpc = _scan_rpc  # type: ignore[method-assign]

    mcp = create_mcp_server(
        broker_url="http://testserver",
        default_agent_id="scout-1",
        transport=httpx.ASGITransport(app=app),
    )
    res = await mcp.call_tool(
        "scan_buildable_area",
        {"origin": {"x": 10.0, "y": 20.0}, "width": 6, "height": 6},
    )
    text_block = res[0][0].text if isinstance(res, tuple) else res[0].text
    parsed = json.loads(text_block)
    assert parsed["ok"] is True
    assert parsed["data"]["origin"] == {"x": 10.0, "y": 20.0}
    await broker.stop()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stop_swarm_honors_command_grace_window_and_rejects_leading_hyphen_model(
    tmp_path: pathlib.Path,
) -> None:
    with pytest.raises(ValidationError):
        SwarmLaunchRequest(model="-h")
    with pytest.raises(ValidationError):
        ResetAndRunMacroRequest(coordinator_model="--help")

    rcon = _FakeMaintenanceRcon(map_seed=424242)
    run_logger = RunLogger(tmp_path / "runs")
    proc = _FakeProcess(pid=7070, exit_on_signal=False)

    async def spawner(argv: list[str], env: dict[str, str], cwd: pathlib.Path) -> Any:
        del argv, env, cwd
        return proc

    broker = FactorioBroker(rcon, run_logger, swarm_spawner=spawner)  # type: ignore[arg-type]
    await broker.start(start_poller=False)
    await broker.launch_swarm(SwarmLaunchRequest(mode="heuristic", preset="smelting"))

    async def _graceful_exit() -> None:
        await asyncio.sleep(0.05)
        proc.finish(0)

    asyncio.create_task(_graceful_exit())
    stopped = await broker.stop_swarm(SwarmStopRequest(timeout_s=2.0, cleanup_agents=False))
    assert stopped.state == "completed"
    # Process exited cleanly during command grace window without needing OS signal or kill
    assert proc.signals_received == []
    assert proc.terminated is False
    assert proc.killed is False
    await broker.stop()
