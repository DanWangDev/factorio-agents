"""PR-9 live Factorio 2.1.28 E2E verifier for spectating bug fixes, long-horizon primitives, control plane, and steam_power progression."""

from __future__ import annotations

import argparse
import asyncio
import json
import pathlib
import socket
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import Sequence
from typing import Any

import httpx
import uvicorn

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
if str(BRIDGE_SRC) not in sys.path:
    sys.path.insert(0, str(BRIDGE_SRC))

from factorio_bridge import FactorioAgentClient, SqliteEventStore  # noqa: E402
from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.rcon_client import PriorityRconClient, load_rcon_config  # noqa: E402


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class _EmbeddedBridgeServer:
    def __init__(self, rcon_env_path: pathlib.Path, runs_dir: pathlib.Path, sqlite_path: pathlib.Path) -> None:
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.rcon = PriorityRconClient(load_rcon_config(rcon_env_path))
        self.run_logger = RunLogger(runs_dir)
        self.store = SqliteEventStore(sqlite_path, run_id_provider=lambda: self.run_logger.run_id)
        self.broker = FactorioBroker(
            self.rcon,
            self.run_logger,
            event_sinks=[self.store],
            poll_interval_s=0.5,
        )
        self.broker._owned_closers.append(self.store.close)
        self.app = create_app(self.broker, start_poller=True)
        config = uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def __enter__(self) -> _EmbeddedBridgeServer:
        self._thread.start()
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(f"{self.base_url}/api/health", timeout=1.0)
                if resp.status_code == 200 and resp.json().get("rcon_ok"):
                    return self
            except httpx.HTTPError:
                pass
            time.sleep(0.2)
        raise RuntimeError(f"Embedded FastAPI bridge failed to connect on {self.base_url}")

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10.0)


async def _verify_live_primitives_and_control_plane(
    base_url: str,
    env_path: pathlib.Path,
) -> dict[str, Any]:
    """Verify Bug A (0-damage crash-site spam), scan_water_edges, tree mining, and live control plane."""
    async with FactorioAgentClient(base_url, timeout_s=45.0) as client:
        health = await client.get_health()
        run_id = str(health["run_id"])

        # 1. Bug A check: trigger 0-damage hit on crash-site-spaceship (if present) via live RCON /sc
        # and confirm ZERO SECTOR_ATTACKED alerts are emitted!
        rcon_cfg = load_rcon_config(env_path)
        rcon = PriorityRconClient(rcon_cfg)
        await rcon.connect()
        try:
            lua_sim = (
                "local s = game.surfaces['nauvis']; "
                "local ships = s.find_entities_filtered{name='crash-site-spaceship'}; "
                "if #ships > 0 then ships[1].damage(0, 'enemy', 'fire') end; "
                "rcon.print(tostring(#ships))"
            )
            ship_count_raw = await rcon.execute_sc(lua_sim)
        finally:
            await rcon.close()

        await asyncio.sleep(1.2)
        events_page = await client.get_run_events(run_id, after_seq=0, limit=500, stride=1)
        sector_alerts = [
            ev
            for ev in events_page["events"]
            if ev.get("kind") == "alert"
            and (ev.get("payload") or {}).get("incident_type") == "SECTOR_ATTACKED"
        ]
        assert len(sector_alerts) == 0, f"Unexpected SECTOR_ATTACKED alerts from crash-site: {sector_alerts}"

        # 2. Spawn probe agent -> scan_water_edges + mine_nearest(entity_type="tree") + furnace_loss drill
        probe_id = "pr9-probe"
        for a in await client.list_agents():
            if a["id"] == probe_id:
                await client.remove_agent(probe_id)

        bot = await client.spawn_agent(probe_id, role="scout", starter_kit="freeplay", position={"x": 0.0, "y": 0.0})
        try:
            # 2a. scan_water_edges (search origin and cardinal offsets if water > 64 tiles away)
            water_placements: list[dict[str, Any]] = []
            for cx, cy in ((None, None), (56.0, 0.0), (-56.0, 0.0), (0.0, 56.0), (0.0, -56.0)):
                wres = await bot.scan_water_edges(radius=64.0, limit=8, x=cx, y=cy)
                water_placements = wres["data"]["placements"]
                if water_placements:
                    break
            assert len(water_placements) >= 1, "scan_water_edges found 0 valid offshore-pump shoreline placements"

            # 2b. mine_nearest(entity_type="tree") chops a real tree for wood
            st_before = await bot.get_state()
            wood_before = int((st_before.get("inventory") or {}).get("wood", 0))
            trees = (await bot.scan_entities(radius=64.0, type="tree", limit=5))["data"]["entities"]
            assert len(trees) >= 1, "No trees found within radius 64"
            tpos = trees[0]["position"]
            await bot.move_to(tpos["x"], tpos["y"], radius=2.5, timeout_s=35.0, thought="Moving to tree")
            mine_res = await bot.mine_nearest(entity_type="tree", count=1, radius=10.0, timeout_s=25.0)
            assert mine_res["data"]["status"] == "completed", f"Tree mining failed: {mine_res}"
            st_after = await bot.get_state()
            wood_after = int((st_after.get("inventory") or {}).get("wood", 0))
            assert wood_after > wood_before, f"Expected wood increase ({wood_before} -> {wood_after})"

            # 3. Live control plane endpoints
            goal_res = await client.update_goal("PR-9 Live Control Plane Test", preset="steam_power")
            assert goal_res["ok"] is True and goal_res["goal_version"] >= 2

            ctrl_res = await client.update_swarm_control(llm_frozen=True, policy_mode="heuristic")
            assert ctrl_res["llm_frozen"] is True

            cmd = await client.enqueue_swarm_command("retry_node", node_id="M1_iron_smelt", note="probe")
            acked = await client.ack_swarm_command(cmd["command_id"], status="acknowledged", note="ok")
            assert acked["status"] == "acknowledged"

            await client.record_llm_call(
                {
                    "agent_id": "coord-1",
                    "role": "coordinator",
                    "model": "gemini-2.5-flash",
                    "purpose": "pr9_verify",
                    "latency_ms": 123.4,
                    "input_tokens": 500,
                    "output_tokens": 80,
                    "est_cost_usd": 0.00012,
                    "status": "ok",
                }
            )
            llm_summary = await client.get_llm_summary()
            assert llm_summary["total_calls"] >= 1

            ckpt = await client.save_checkpoint("pr9_live_verify")
            assert ckpt["saved"] is True and ckpt["name"] == "pr9_live_verify"

            meta = await client.upsert_run_metadata(
                run_id,
                goal="PR-9 Live Verification",
                mode="heuristic",
                tags=["pr9", "live"],
            )
            assert meta["checkpoint_name"] == "pr9_live_verify"

            # Place a stone-furnace and trigger live furnace_loss drill!
            ppos = st_after["position"]
            chk = (await bot.check_placement("stone-furnace", ppos["x"] + 2.0, ppos["y"]))["data"]
            fx = float((chk.get("nearest_valid_position") or {"x": ppos["x"] + 2.0})["x"]) if not chk["can_place"] else ppos["x"] + 2.0
            fy = float((chk.get("nearest_valid_position") or {"y": ppos["y"]})["y"]) if not chk["can_place"] else ppos["y"]
            await bot.move_to(fx, fy, radius=4.0, timeout_s=20.0)
            placed_f = (await bot.place_entity("stone-furnace", fx, fy))["data"]
            drill = await client.trigger_drill("furnace_loss", agent_id=probe_id)
            assert drill["triggered"] is True
            assert drill["unit_number"] == placed_f["unit_number"]

            return {
                "crash_site_ships_found": ship_count_raw.strip(),
                "sector_attacked_alerts": len(sector_alerts),
                "water_edge_placements": len(water_placements),
                "first_water_edge": water_placements[0],
                "wood_gained": wood_after - wood_before,
                "checkpoint_saved": ckpt["name"],
                "drill_unit_destroyed": drill["unit_number"],
                "llm_total_calls": llm_summary["total_calls"],
            }
        finally:
            await client.remove_agent(probe_id)


def run_verification(
    *,
    env_path: pathlib.Path,
    preset: str,
    skip_reset: bool,
    min_ups: float,
    duration: float,
) -> dict[str, Any]:
    if not skip_reset:
        print("Resetting world to deterministic seed=424242...", file=sys.stderr)
        reset_cmd = [sys.executable, str(REPO_ROOT / "scripts" / "reset_world.py"), "--env-file", str(env_path)]
        res = subprocess.run(reset_cmd, cwd=REPO_ROOT, check=False)
        if res.returncode != 0:
            raise RuntimeError(f"scripts/reset_world.py exited with {res.returncode}")

    runs_dir = REPO_ROOT / "runs"
    sqlite_path = runs_dir / "pr9_verify.db"
    with _EmbeddedBridgeServer(env_path, runs_dir, sqlite_path) as server:
        primitives_report = asyncio.run(
            _verify_live_primitives_and_control_plane(server.base_url, env_path)
        )

        # Unfreeze control plane before swarm run
        httpx.post(
            f"{server.base_url}/api/swarm/control",
            json={"llm_frozen": False, "policy_mode": "heuristic"},
            timeout=5.0,
        ).raise_for_status()

        swarm_cmd = [
            sys.executable,
            str(REPO_ROOT / "examples" / "gemini_swarm.py"),
            "--broker-url",
            server.base_url,
            "--mode",
            "heuristic",
            "--preset",
            preset,
            "--duration",
            str(duration),
            "--json",
        ]
        proc = subprocess.run(
            swarm_cmd,
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"examples/gemini_swarm.py --preset {preset} failed (rc={proc.returncode}):\n"
                f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
            )
        swarm_report = json.loads(proc.stdout)
        assert swarm_report.get("ok") is True, f"Swarm report not ok: {swarm_report}"
        assert swarm_report.get("hierarchy_ok") is True, f"Hierarchy check failed: {swarm_report}"
        ups = float(swarm_report["ups"])
        assert ups >= min_ups, f"UPS {ups:.2f} < {min_ups:.2f}"

        if preset in ("steam_power", "red_science", "automation"):
            conn = swarm_report.get("electric_connectivity") or {}
            assert conn.get("steam_engine") is not None, f"steam_engine has no electric_network_id: {conn}"
            assert conn.get("power_pole") == conn.get("steam_engine"), f"Grid mismatch: {conn}"
            assert "power-1" in (swarm_report.get("spawned_specialists") or [])
            plumbing = swarm_report.get("power_plumbing") or {}
            assert plumbing.get("boiler_unit") is not None, f"Missing boiler plumbing info: {plumbing}"
            assert plumbing.get("pipes_placed", 0) >= 1 or plumbing.get("direct_coupled") is True, (
                f"Expected offshore-pump -> boiler plumbing (pipes or direct coupling): {plumbing}"
            )
            assert int(plumbing.get("boiler_fuel", 0)) >= 1, f"Boiler has no coal fuel: {plumbing}"
            assert plumbing.get("boiler_status") not in ("no_ingredients", "low_input_fluid", "no_fuel"), (
                f"Boiler not receiving water/fuel: {plumbing}"
            )

        remaining_res = httpx.get(f"{server.base_url}/api/reservations", timeout=5.0).json()
        assert len(remaining_res) == 0, f"Leaked reservations after swarm run: {remaining_res}"
        assert int(swarm_report.get("active_reservations", 0)) == 0, (
            f"Leaked reservations reported at end of swarm run: {swarm_report}"
        )

        return {
            "ok": True,
            "preset": preset,
            "primitives_and_control_plane": primitives_report,
            "swarm": swarm_report,
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify PR-9 fixes, Factorio 2.1 long-horizon primitives, control plane, and steam_power progression live.",
    )
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument(
        "--preset",
        choices=("smelting", "steam_power", "red_science", "automation"),
        default="steam_power",
    )
    parser.add_argument("--skip-reset", action="store_true")
    parser.add_argument("--duration", type=float, default=210.0)
    parser.add_argument("--min-ups", type=float, default=55.0)
    parser.add_argument("--json", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = run_verification(
            env_path=args.env_file,
            preset=args.preset,
            skip_reset=args.skip_reset,
            min_ups=args.min_ups,
            duration=args.duration,
        )
    except Exception as exc:
        traceback.print_exc(file=sys.stderr)
        print(f"FAIL: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        sw = report["swarm"]
        pr = report["primitives_and_control_plane"]
        print(
            f"PASS PR-9 live ({args.preset}): alerts={pr['sector_attacked_alerts']} "
            f"water_edges={pr['water_edge_placements']} wood_gained={pr['wood_gained']} "
            f"grid={sw.get('electric_connectivity')} ups={sw['ups']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
