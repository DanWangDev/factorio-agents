"""PR-12 live Factorio 2.1.28 E2E verifier for Upfront Planned Layout + 7-Agent Red & Green Science progression."""

from __future__ import annotations

import argparse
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

from factorio_bridge import SqliteEventStore  # noqa: E402
from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.rcon_client import PriorityRconClient, load_rcon_config  # noqa: E402

REQUIRED_TECHNOLOGIES = {
    "steam-power",
    "electronics",
    "automation-science-pack",
    "automation",
    "logistic-science-pack",
}
REQUIRED_ASSEMBLER_RECIPES = {
    "copper-cable",
    "electronic-circuit",
    "transport-belt",
    "inserter",
    "automation-science-pack",
    "logistic-science-pack",
}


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
        deadline = time.monotonic() + 25.0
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


def _count_comms_events(base_url: str, run_id: str) -> int:
    comms = 0
    after_seq = 0
    while True:
        resp = httpx.get(
            f"{base_url}/api/runs/{run_id}/events",
            params={"after_seq": after_seq, "limit": 1000, "stride": 1},
            timeout=10.0,
        )
        resp.raise_for_status()
        page = resp.json()
        events = page.get("events") or []
        for ev in events:
            if ev.get("kind") == "comms":
                comms += 1
        if not page.get("has_more") or not events:
            break
        next_seq = int(page.get("next_seq", after_seq + len(events)))
        if next_seq <= after_seq:
            break
        after_seq = next_seq
    return comms


def run_verification(
    *,
    env_path: pathlib.Path,
    skip_reset: bool,
    min_ups: float,
    duration: float,
) -> dict[str, Any]:
    if not skip_reset:
        print("Resetting world to deterministic seed=424242...", file=sys.stderr)
        reset_cmd = [
            sys.executable,
            str(REPO_ROOT / "scripts" / "reset_world.py"),
            "--direct",
            "--seed",
            "424242",
            "--env-file",
            str(env_path),
        ]
        res = subprocess.run(reset_cmd, cwd=REPO_ROOT, check=False, timeout=180.0)
        if res.returncode != 0:
            raise RuntimeError(f"scripts/reset_world.py exited with {res.returncode}")

    runs_dir = REPO_ROOT / "runs"
    sqlite_path = runs_dir / "pr12_green_verify.db"
    with _EmbeddedBridgeServer(env_path, runs_dir, sqlite_path) as server:
        swarm_cmd = [
            sys.executable,
            str(REPO_ROOT / "examples" / "gemini_swarm.py"),
            "--broker-url",
            server.base_url,
            "--mode",
            "heuristic",
            "--preset",
            "green_science",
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
            timeout=duration + 120.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"examples/gemini_swarm.py --preset green_science failed (rc={proc.returncode}):\n"
                f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
            )

        swarm_report = json.loads(proc.stdout)
        run_id = str(swarm_report.get("run_id") or "")
        assert run_id, f"Missing run_id in swarm report: {swarm_report}"
        comms_events = _count_comms_events(server.base_url, run_id)

        # 1. Basic completion, hierarchy, UPS, and reservation hygiene
        assert swarm_report.get("ok") is True, f"Swarm report not ok: {swarm_report}"
        assert swarm_report.get("hierarchy_ok") is True, f"Hierarchy check failed: {swarm_report}"
        ups = float(swarm_report["ups"])
        assert ups >= min_ups, f"UPS {ups:.2f} < {min_ups:.2f}"

        remaining_res = httpx.get(f"{server.base_url}/api/reservations", timeout=5.0).json()
        assert len(remaining_res) == 0, f"Leaked reservations after swarm run: {remaining_res}"
        assert int(swarm_report.get("active_reservations", 0)) == 0, (
            f"Leaked reservations reported at end of swarm run: {swarm_report}"
        )

        # 2. Upfront terrain planning verified live: ZERO furnaces placed on ore!
        furnaces_on_ore = int(swarm_report.get("furnaces_on_ore_count", -1))
        assert furnaces_on_ore == 0, f"Expected 0 furnaces on ore, got {furnaces_on_ore}"
        districts = swarm_report.get("layout_districts") or {}
        assert set(districts.keys()) == {"depot", "iron", "copper", "power", "science"}, (
            f"Expected 5 planned districts, got {districts}"
        )

        # 3. 1.8 MW steam engines, 4+ labs, 6+ assemblers ALL sharing the SAME electric_network_id!
        entities = swarm_report.get("entities") or {}
        assert int(entities.get("steam_engines", 0)) >= 2, f"Expected >= 2 steam engines: {entities}"
        assert int(entities.get("labs", 0)) >= 4, f"Expected >= 4 labs: {entities}"
        assert int(entities.get("assemblers", 0)) >= 6, f"Expected >= 6 assemblers: {entities}"

        conn = swarm_report.get("electric_connectivity") or {}
        se_net = conn.get("steam_engine")
        assert se_net is not None, f"steam_engine has no electric_network_id: {conn}"
        for key in ("power_pole", "science_pole", "lab_anchor", "assembler_anchor"):
            assert conn.get(key) == se_net, (
                f"Electric network mismatch on {key}: expected {se_net}, got {conn.get(key)} ({conn})"
            )

        # 4. Peak live electrical load >= 150 kW
        peak_watts = float(swarm_report.get("power_watts_peak", 0.0))
        assert peak_watts >= 150_000.0, f"Peak power {peak_watts:.1f}W < 150,000W"

        # 5. Technologies & Science Pack production
        completed_techs = set(swarm_report.get("completed_technologies") or [])
        missing_techs = REQUIRED_TECHNOLOGIES - completed_techs
        assert not missing_techs, f"Missing required completed technologies: {missing_techs} (got {completed_techs})"

        prod = swarm_report.get("production") or {}
        red_produced = int(prod.get("automation-science-pack", 0))
        green_produced = int(prod.get("logistic-science-pack", 0))
        assert red_produced >= 85, f"Expected >= 85 automation-science-pack, got {red_produced}"
        assert green_produced >= 10, f"Expected >= 10 logistic-science-pack, got {green_produced}"

        # 6. Powered assembler recipes & non-handcrafted Green Science
        recipes = set(swarm_report.get("assembler_recipes") or [])
        missing_recipes = REQUIRED_ASSEMBLER_RECIPES - recipes
        assert not missing_recipes, f"Missing required assembler recipes: {missing_recipes} (got {recipes})"
        asm_green = int(swarm_report.get("assembler_crafted_green_science", 0))
        assert asm_green >= 10, (
            f"Expected >= 10 assembler_crafted_green_science, got {asm_green}"
        )

        # 7. Live dual-pack Lab consumption (landfill research_progress > 0)
        research = swarm_report.get("research") or {}
        assert research.get("current_research") == "landfill" or "landfill" in completed_techs, (
            f"Expected active landfill dual-pack research, got {research}"
        )
        assert float(research.get("research_progress", 0.0)) > 0.0 or "landfill" in completed_techs, (
            f"Expected live landfill research_progress > 0, got {research}"
        )

        # 8. Rich inter-bot communication
        assert comms_events >= 15, f"Expected >= 15 comms events, got {comms_events}"

        return {
            "ok": True,
            "preset": "green_science",
            "comms_events": comms_events,
            "swarm": swarm_report,
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify PR-12 live Factorio 2.1.28 Upfront Planned Base Layout + Red & Green Science progression.",
    )
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument("--skip-reset", action="store_true")
    parser.add_argument("--duration", type=float, default=900.0)
    parser.add_argument("--min-ups", type=float, default=55.0)
    parser.add_argument("--json", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = run_verification(
            env_path=args.env_file,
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
        prod = sw["production"]
        ent = sw["entities"]
        print(
            f"PASS PR-12 live Red+Green Science: duration={sw['duration_s']}s ups={sw['ups']} "
            f"furnaces_on_ore={sw['furnaces_on_ore_count']} engines={ent['steam_engines']} "
            f"labs={ent['labs']} assemblers={ent['assemblers']} peak_kw={sw['power_watts_peak']/1000:.0f} "
            f"red={prod['automation-science-pack']} green={prod['logistic-science-pack']} "
            f"comms={report['comms_events']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
