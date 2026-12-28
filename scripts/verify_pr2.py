"""PR-2 live and performance verification against a running Docker Factorio server."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import pathlib
import socket
import statistics
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from typing import Any

import httpx
import uvicorn

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
if str(BRIDGE_SRC) not in sys.path:
    sys.path.insert(0, str(BRIDGE_SRC))

from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.rcon_client import (  # noqa: E402
    PRIORITY_CONTROL,
    PRIORITY_TELEMETRY,
    PriorityRconClient,
    load_rcon_config,
)


def percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        raise ValueError("Cannot compute percentile of empty sequence")
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return float(ordered[idx])


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class _EmbeddedBridgeServer:
    """Runs the real FastAPI broker inside uvicorn on a background thread for self-contained live tests."""

    def __init__(self, rcon_env_path: pathlib.Path, runs_dir: pathlib.Path) -> None:
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        rcon = PriorityRconClient(load_rcon_config(rcon_env_path))
        logger = RunLogger(runs_dir)
        self.broker = FactorioBroker(rcon, logger, poll_interval_s=0.5)
        self.app = create_app(self.broker, start_poller=True)
        config = uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def __enter__(self) -> _EmbeddedBridgeServer:
        self._thread.start()
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(f"{self.base_url}/api/health", timeout=1.0)
                if resp.status_code == 200:
                    return self
            except httpx.HTTPError:
                pass
            time.sleep(0.15)
        raise RuntimeError(f"Embedded FastAPI bridge failed to start on {self.base_url}")

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10.0)


async def _run_rcon_sc(env_path: pathlib.Path, lua_body: str) -> str:
    config = load_rcon_config(env_path)
    async with PriorityRconClient(config) as client:
        return await client.execute_sc(lua_body, priority=PRIORITY_CONTROL)


async def _run_rcon_rpc(env_path: pathlib.Path, action: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    config = load_rcon_config(env_path)
    async with PriorityRconClient(config) as client:
        resp = await client.send_rpc(action, params=params or {}, priority=PRIORITY_CONTROL)
        return resp.model_dump()


async def _measure_perf(
    env_path: pathlib.Path,
    *,
    duration_s: float,
    min_ups: float,
    max_p95_ms: float,
) -> dict[str, Any]:
    config = load_rcon_config(env_path)
    latencies_ms: list[float] = []
    async with PriorityRconClient(config) as client:
        start_resp = await client.send_rpc("get_telemetry", priority=PRIORITY_TELEMETRY)
        assert start_resp.ok
        start_tick = start_resp.tick
        t_start = time.monotonic()

        while (time.monotonic() - t_start) < duration_s:
            t_call = time.perf_counter()
            resp = await client.send_rpc("get_telemetry", priority=PRIORITY_TELEMETRY)
            elapsed_ms = (time.perf_counter() - t_call) * 1000.0
            if not resp.ok:
                raise RuntimeError(f"get_telemetry failed during perf loop: {resp.error}")
            latencies_ms.append(elapsed_ms)
            sleep_s = max(0.0, 0.5 - (time.perf_counter() - t_call))
            remaining = duration_s - (time.monotonic() - t_start)
            if remaining <= 0:
                break
            await asyncio.sleep(min(sleep_s, remaining))

        end_resp = await client.send_rpc("get_telemetry", priority=PRIORITY_TELEMETRY)
        assert end_resp.ok
        elapsed_total = time.monotonic() - t_start
        tick_delta = end_resp.tick - start_tick
        ups = tick_delta / elapsed_total if elapsed_total > 0 else 0.0
        med_ms = float(statistics.median(latencies_ms))
        p95_ms = percentile(latencies_ms, 95.0)
        return {
            "duration_s": round(elapsed_total, 2),
            "samples": len(latencies_ms),
            "tick_start": start_tick,
            "tick_end": end_resp.tick,
            "tick_delta": tick_delta,
            "ups": round(ups, 2),
            "median_ms": round(med_ms, 2),
            "p95_ms": round(p95_ms, 2),
            "min_ups_ok": ups >= min_ups,
            "p95_ok": p95_ms <= max_p95_ms,
        }


def _cleanup_agents(client: httpx.Client, names: Sequence[str]) -> None:
    existing = {a["id"] for a in client.get("/api/agents").json()}
    for name in names:
        if name in existing:
            client.delete(f"/api/agents/{name}")


def run_verification(
    *,
    env_path: pathlib.Path,
    bridge_url: str | None,
    perf_seconds: float,
    skip_perf: bool,
    min_ups: float,
    max_p95_ms: float,
) -> dict[str, Any]:
    runs_dir = REPO_ROOT / "runs"
    report: dict[str, Any] = {"checks": {}}

    server_ctx = None if bridge_url else _EmbeddedBridgeServer(env_path, runs_dir)
    if server_ctx is not None:
        server_ctx.__enter__()
        target_url = server_ctx.base_url
    else:
        assert bridge_url is not None
        target_url = bridge_url.rstrip("/")

    try:
        with httpx.Client(base_url=target_url, timeout=15.0) as http:
            # 1. Health + active_mods + zero DLC
            health = http.get("/api/health").json()
            assert health["bridge_ok"] is True, f"bridge_ok false: {health}"
            assert health["rcon_ok"] is True, f"rcon_ok false: {health}"
            mods = health["active_mods"]
            assert "agent_bridge" in mods, f"agent_bridge missing from active_mods: {mods}"
            for dlc in ("space-age", "quality", "elevated-rails"):
                assert dlc not in mods, f"Disallowed DLC active: {dlc}"
            report["checks"]["health_and_mods"] = {"ok": True, "active_mods": mods}
            print(f"[PASS] health_and_mods: {json.dumps(mods, sort_keys=True)}")

            # Clean slate for test agent IDs
            _cleanup_agents(http, ("eng-1", "eng-2", "eng-3", "eng-4", "death-test-1"))

            # 2. Fresh-save / baseline telemetry schema
            fresh_tel = asyncio.run(_run_rcon_rpc(env_path, "get_telemetry"))
            assert fresh_tel["ok"] is True, f"get_telemetry failed: {fresh_tel}"
            assert "production" in fresh_tel["data"] and "power" in fresh_tel["data"]
            report["checks"]["fresh_telemetry"] = {"ok": True, "tick": fresh_tel["tick"]}
            print(f"[PASS] fresh_telemetry: tick={fresh_tel['tick']}")

            # 3. Spawn eng-1 and eng-2 with distinct unit_numbers & Okabe-Ito colors
            r1 = http.post("/api/agents", json={"agent_id": "eng-1", "starter_kit": "freeplay"})
            r2 = http.post("/api/agents", json={"agent_id": "eng-2", "starter_kit": "freeplay"})
            assert r1.status_code == 201 and r2.status_code == 201
            a1, a2 = r1.json(), r2.json()
            assert a1["unit_number"] != a2["unit_number"]
            assert a1["color"] != a2["color"]
            report["checks"]["spawn_agents"] = {
                "ok": True,
                "eng-1": {"unit_number": a1["unit_number"], "color": a1["color"]},
                "eng-2": {"unit_number": a2["unit_number"], "color": a2["color"]},
            }
            print(f"[PASS] spawn_agents: eng-1={a1['unit_number']}({a1['color']}), eng-2={a2['unit_number']}({a2['color']})")

            # 4. Update thoughts + check LuaRenderObject.valid
            t1 = http.post("/api/agents/eng-1/actions/set_agent_thought", json={"thought": "Planning iron smelting"})
            t2 = http.post("/api/agents/eng-2/actions/set_agent_thought", json={"thought": "Scouting copper patch"})
            assert t1.status_code == 200 and t2.status_code == 200
            overlays = asyncio.run(_run_rcon_rpc(env_path, "check_overlays"))
            assert overlays["ok"] is True
            assert overlays["data"]["all_valid"] is True, f"Invalid LuaRenderObject: {overlays}"
            assert overlays["data"]["agent_count"] >= 2
            report["checks"]["overlays_valid"] = {"ok": True, "agent_count": overlays["data"]["agent_count"]}
            print(f"[PASS] overlays_valid: all_valid=True ({overlays['data']['agent_count']} agents)")

            # 5. Populated production & power telemetry fixture
            fixture_lua = (
                "local s = game.surfaces['nauvis']; local f = game.forces['player']; "
                "s.daytime = 0; "
                "local p_pos = s.find_non_colliding_position('small-electric-pole', {x=6, y=0}, 32, 0.5) or {x=6, y=0}; "
                "s.create_entity{name='small-electric-pole', position=p_pos, force=f, raise_built=true}; "
                "local sol_pos = s.find_non_colliding_position('solar-panel', {x=p_pos.x+2, y=p_pos.y}, 16, 0.5); "
                "if sol_pos then s.create_entity{name='solar-panel', position=sol_pos, force=f, raise_built=true} end; "
                "local rad_pos = s.find_non_colliding_position('radar', {x=p_pos.x-2, y=p_pos.y}, 16, 0.5); "
                "if rad_pos then s.create_entity{name='radar', position=rad_pos, force=f, raise_built=true} end; "
                "local fur_pos = s.find_non_colliding_position('stone-furnace', {x=p_pos.x, y=p_pos.y+4}, 16, 0.5); "
                "if fur_pos then "
                "  local fur = s.create_entity{name='stone-furnace', position=fur_pos, force=f, raise_built=true}; "
                "  if fur and fur.valid then fur.insert{name='coal', count=2}; fur.insert{name='iron-ore', count=4} end "
                "end; "
                "rcon.print('fixture_ok')"
            )
            fixture_out = asyncio.run(_run_rcon_sc(env_path, fixture_lua))
            assert "fixture_ok" in fixture_out, f"Fixture failed: {fixture_out}"

            pop_tel: dict[str, Any] = {}
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                pop_tel = asyncio.run(_run_rcon_rpc(env_path, "get_telemetry"))["data"]
                prod_total = pop_tel.get("production", {}).get("items_produced_total", {})
                power = pop_tel.get("power", {})
                if prod_total and power.get("network_count", 0) >= 1 and power.get("production_watts", 0) > 0:
                    break
                time.sleep(0.5)

            assert pop_tel.get("production", {}).get("items_produced_total"), f"Empty production stats: {pop_tel.get('production')}"
            assert pop_tel.get("power", {}).get("network_count", 0) >= 1, f"Empty power networks: {pop_tel.get('power')}"
            assert pop_tel.get("power", {}).get("production_watts", 0) > 0, f"Zero power flow: {pop_tel.get('power')}"
            report["checks"]["populated_telemetry"] = {
                "ok": True,
                "items_produced_total": pop_tel["production"]["items_produced_total"],
                "network_count": pop_tel["power"]["network_count"],
                "production_watts": pop_tel["power"]["production_watts"],
                "consumption_watts": pop_tel["power"]["consumption_watts"],
            }
            print(
                f"[PASS] populated_telemetry: produced={pop_tel['production']['items_produced_total']} "
                f"power_w={pop_tel['power']['production_watts']}"
            )

            # 6. Pause, directive + ack, resume, idempotent overlay toggle
            d_resp = http.post("/api/agents/eng-1/directive", json={"text": "Hold position", "pause": True})
            assert d_resp.status_code == 201
            d_id = d_resp.json()["directive_id"]
            paused_block = http.post("/api/agents/eng-1/actions/get_telemetry", json={})
            assert paused_block.status_code == 409

            ack_resp = http.post(
                f"/api/agents/eng-1/directives/{d_id}/ack",
                json={"status": "acknowledged", "note": "Holding"},
            )
            assert ack_resp.status_code == 200 and ack_resp.json()["status"] == "acknowledged"

            assert http.post("/api/agents/eng-1/resume").json()["paused"] is False
            assert http.post("/api/overlay", json={"enabled": False}).json() == {"enabled": False}
            assert http.post("/api/overlay", json={"enabled": False}).json() == {"enabled": False}
            assert http.post("/api/overlay", json={"enabled": True}).json() == {"enabled": True}
            report["checks"]["control_endpoints"] = {"ok": True}
            print("[PASS] control_endpoints: pause/directive/ack/resume/overlay verified")

            # 7. on_entity_died cleanup
            death_spawn = http.post("/api/agents", json={"agent_id": "death-test-1", "starter_kit": "empty"})
            assert death_spawn.status_code == 201
            death_unit = death_spawn.json()["unit_number"]
            kill_lua = (
                f"for _, e in pairs(game.surfaces['nauvis'].find_entities_filtered{{name='character'}}) do "
                f"if e.valid and e.unit_number == {death_unit} then e.die() end end; rcon.print('killed')"
            )
            kill_out = asyncio.run(_run_rcon_sc(env_path, kill_lua))
            assert "killed" in kill_out
            time.sleep(0.4)
            agents_after_death = [a["id"] for a in http.get("/api/agents").json()]
            assert "death-test-1" not in agents_after_death, f"Dead agent still listed: {agents_after_death}"
            ov_after_death = asyncio.run(_run_rcon_rpc(env_path, "check_overlays"))["data"]
            ov_ids = [a["agent_id"] for a in ov_after_death.get("agents", [])]
            assert "death-test-1" not in ov_ids
            assert ov_after_death["all_valid"] is True
            report["checks"]["on_entity_died_cleanup"] = {"ok": True}
            print("[PASS] on_entity_died_cleanup: dead agent removed and LuaRenderObjects destroyed")

            # 8. reload-mod persistence (on_configuration_changed + reconcile_from_lua)
            assert http.post("/api/agents/eng-1/pause").json()["paused"] is True
            reload_res = subprocess.run(
                [sys.executable, str(REPO_ROOT / "scripts" / "dev.py"), "reload-mod"],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert reload_res.returncode == 0, f"reload-mod failed: {reload_res.stdout}\n{reload_res.stderr}"

            # Wait for broker reconnect + reconcile_from_lua
            reconciled = False
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                h_after = http.get("/api/health").json()
                if h_after["rcon_ok"]:
                    agents_after = {a["id"]: a for a in http.get("/api/agents").json()}
                    if "eng-1" in agents_after and agents_after["eng-1"]["paused"] is True and "eng-2" in agents_after:
                        reconciled = True
                        break
                time.sleep(0.5)
            assert reconciled, "Broker did not reconcile eng-1 (paused=True) and eng-2 after reload-mod"
            assert http.post("/api/agents/eng-1/resume").json()["paused"] is False
            report["checks"]["reload_mod_reconcile"] = {"ok": True}
            print("[PASS] reload_mod_reconcile: agents and paused state survived container reload")

            # 9. Verify JSONL log persistence and replay API
            run_id = http.get("/api/health").json()["run_id"]
            run_file = runs_dir / f"{run_id}.jsonl"
            assert run_file.is_file() and run_file.stat().st_size > 0
            idx = http.get(f"/api/runs/{run_id}/index").json()
            assert idx["event_count"] >= 5
            evs = http.get(f"/api/runs/{run_id}/events", params={"after_seq": 0, "limit": 500, "stride": 1}).json()
            assert len(evs["events"]) > 0
            report["checks"]["jsonl_replay"] = {"ok": True, "run_id": run_id, "event_count": idx["event_count"]}
            print(f"[PASS] jsonl_replay: run_id={run_id}, events={idx['event_count']}")

            # 10. Perf check with 4 spawned agents at 2 Hz telemetry
            if not skip_perf:
                http.post("/api/agents", json={"agent_id": "eng-3", "starter_kit": "freeplay"})
                http.post("/api/agents", json={"agent_id": "eng-4", "starter_kit": "freeplay"})
                print(f"Running {perf_seconds:.0f}s perf check with 4 agents at 2 Hz...")
                perf = asyncio.run(
                    _measure_perf(
                        env_path,
                        duration_s=perf_seconds,
                        min_ups=min_ups,
                        max_p95_ms=max_p95_ms,
                    )
                )
                report["checks"]["perf"] = perf
                assert perf["min_ups_ok"], f"UPS below threshold ({perf['ups']} < {min_ups})"
                assert perf["p95_ok"], f"Telemetry p95 above threshold ({perf['p95_ms']} ms > {max_p95_ms} ms)"
                print(
                    f"[PASS] perf: {perf['ups']} ticks/s (>= {min_ups}), "
                    f"telemetry median={perf['median_ms']} ms, p95={perf['p95_ms']} ms (<= {max_p95_ms} ms)"
                )

            _cleanup_agents(http, ("eng-1", "eng-2", "eng-3", "eng-4", "death-test-1"))
    finally:
        if server_ctx is not None:
            server_ctx.__exit__(None, None, None)

    report["ok"] = True
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Verify PR-2 live Factorio mod, overlay, broker, and perf.")
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument("--bridge-url", default=None, help="Connect to an already-running broker URL instead of embedded uvicorn.")
    parser.add_argument("--perf-seconds", type=float, default=60.0)
    parser.add_argument("--min-ups", type=float, default=58.0)
    parser.add_argument("--max-p95-ms", type=float, default=150.0)
    parser.add_argument("--skip-perf", action="store_true")
    parser.add_argument("--json", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = run_verification(
            env_path=args.env_file,
            bridge_url=args.bridge_url,
            perf_seconds=args.perf_seconds,
            skip_perf=args.skip_perf,
            min_ups=args.min_ups,
            max_p95_ms=args.max_p95_ms,
        )
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
