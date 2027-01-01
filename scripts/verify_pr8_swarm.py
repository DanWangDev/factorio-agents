"""PR-8 live Factorio 2.1.28 E2E verifier for Milestone DAG + Gemini Swarm (--mode heuristic --inject-fault)."""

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

from factorio_bridge import FactorioAgentClient  # noqa: E402
from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.rcon_client import PriorityRconClient, load_rcon_config  # noqa: E402


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class _EmbeddedBridgeServer:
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


async def _verify_replay_log(base_url: str, run_id: str, runs_dir: pathlib.Path) -> dict[str, Any]:
    async with FactorioAgentClient(base_url, timeout_s=30.0) as client:
        jsonl_path = runs_dir / f"{run_id}.jsonl"
        assert jsonl_path.is_file() and jsonl_path.stat().st_size > 0, f"Missing replay log {jsonl_path}"
        run_index = await client.get_run_index(run_id)
        for expected_agent in ("coord-1", "iron-1", "copper-1", "scout-1"):
            assert expected_agent in run_index["agents"], (
                f"{expected_agent} missing from run_index.agents: {run_index['agents']}"
            )

        all_events: list[dict[str, Any]] = []
        cursor = 0
        while True:
            page = await client.get_run_events(run_id, after_seq=cursor, limit=500, stride=1)
            all_events.extend(page["events"])
            if not page["has_more"] or page["next_seq"] <= cursor:
                break
            cursor = int(page["next_seq"])

        dag_events = [ev for ev in all_events if ev.get("kind") == "dag_update"]
        saw_degraded = any(
            any(n.get("status") == "DEGRADED" for n in (ev.get("payload", {}).get("nodes") or []))
            for ev in dag_events
        )
        saw_patched_version = any(
            int(ev.get("payload", {}).get("dag_version", 1)) >= 2 for ev in dag_events
        )
        saw_parent_links = all(
            any(
                ev.get("agent_id") == child and ev.get("parent_agent_id") == "coord-1"
                for ev in all_events
            )
            for child in ("iron-1", "copper-1", "scout-1")
        )
        assert len(dag_events) >= 3, f"Expected >= 3 dag_update events, got {len(dag_events)}"
        assert saw_degraded, "Expected DEGRADED state in recorded dag_update events"
        assert saw_patched_version, "Expected dag_version >= 2 in recorded dag_update events"
        assert saw_parent_links, "Expected parent_agent_id='coord-1' for iron-1, copper-1, scout-1"

        return {
            "jsonl_path": str(jsonl_path),
            "event_count": len(all_events),
            "dag_update_count": len(dag_events),
            "saw_degraded": saw_degraded,
            "saw_patched_version": saw_patched_version,
            "saw_parent_links": saw_parent_links,
            "agents": run_index["agents"],
        }


def run_verification(
    *,
    env_path: pathlib.Path,
    bridge_url: str | None,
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
    server_ctx = None if bridge_url else _EmbeddedBridgeServer(env_path, runs_dir)
    if server_ctx is not None:
        server_ctx.__enter__()
        target_url = server_ctx.base_url
    else:
        assert bridge_url is not None
        target_url = bridge_url.rstrip("/")

    try:
        swarm_cmd = [
            sys.executable,
            str(REPO_ROOT / "examples" / "gemini_swarm.py"),
            "--broker-url",
            target_url,
            "--mode",
            "heuristic",
            "--duration",
            str(duration),
            "--inject-fault",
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
                f"examples/gemini_swarm.py failed (rc={proc.returncode}):\n"
                f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
            )
        swarm_report = json.loads(proc.stdout)

        assert swarm_report.get("ok") is True, f"Swarm report not ok: {swarm_report}"
        assert swarm_report.get("hierarchy_ok") is True, f"Hierarchy check failed: {swarm_report}"
        iron_plates = int(swarm_report["production"]["iron-plate"])
        copper_plates = int(swarm_report["production"]["copper-plate"])
        assert iron_plates >= 10, f"iron-plate {iron_plates} < 10"
        assert copper_plates >= 10, f"copper-plate {copper_plates} < 10"

        fault = swarm_report["fault_injection"]
        assert fault["injected"] is True, f"Fault not injected: {fault}"
        assert fault["degraded_observed"] is True, f"DEGRADED state not observed: {fault}"
        assert fault["patch_applied"] is True, f"Coordinator patch not applied: {fault}"
        assert fault["recovered"] is True, f"Fault recovery not completed: {fault}"
        assert int(swarm_report["dag"]["dag_version"]) >= 2, (
            f"Expected dag_version >= 2 after fault patch, got {swarm_report['dag']}"
        )
        ups = float(swarm_report["ups"])
        assert ups >= min_ups, f"UPS {ups:.2f} < {min_ups:.2f}"

        run_id = str(swarm_report["run_id"])
        replay_check = asyncio.run(_verify_replay_log(target_url, run_id, runs_dir))

        return {
            "ok": True,
            "run_id": run_id,
            "swarm": swarm_report,
            "replay": replay_check,
        }
    finally:
        if server_ctx is not None:
            server_ctx.__exit__(None, None, None)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify PR-8 Milestone DAG + multi-agent swarm fault-injection E2E on live Factorio 2.1.28.",
    )
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument("--bridge-url", default=None, help="Connect to an already-running broker URL.")
    parser.add_argument("--skip-reset", action="store_true", help="Do not reset world before running.")
    parser.add_argument("--duration", type=float, default=180.0)
    parser.add_argument("--min-ups", type=float, default=55.0)
    parser.add_argument("--json", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = run_verification(
            env_path=args.env_file,
            bridge_url=args.bridge_url,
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
        swarm = report["swarm"]
        print(
            f"PASS PR-8 swarm E2E: iron-plate={swarm['production']['iron-plate']} "
            f"copper-plate={swarm['production']['copper-plate']} "
            f"dag_version={swarm['dag']['dag_version']} "
            f"dag_updates={report['replay']['dag_update_count']} "
            f"ups={swarm['ups']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
