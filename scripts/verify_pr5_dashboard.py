"""PR-5 live end-to-end dashboard verification against Vite dev proxy and Docker Factorio 2.1.28."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import threading
import time
from typing import Any

import httpx
import uvicorn
import websockets

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
DASHBOARD_DIR = REPO_ROOT / "dashboard"
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
if str(BRIDGE_SRC) not in sys.path:
    sys.path.insert(0, str(BRIDGE_SRC))

from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.rcon_client import PriorityRconClient, load_rcon_config  # noqa: E402


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _npm_executable() -> str:
    candidate = shutil.which("npm.cmd") if os.name == "nt" else shutil.which("npm")
    if candidate:
        return candidate
    fallback = shutil.which("npm")
    if fallback:
        return fallback
    raise RuntimeError("npm executable not found on PATH")


def _terminate_process_tree(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
            capture_output=True,
            check=False,
        )
    else:
        proc.terminate()
    try:
        proc.wait(timeout=10.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5.0)


class _EmbeddedBridgeServer:
    """Starts a real local FastAPI broker against Docker Factorio."""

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
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(f"{self.base_url}/api/health", timeout=1.0)
                if resp.status_code == 200 and resp.json().get("rcon_ok"):
                    return self
            except httpx.HTTPError:
                pass
            time.sleep(0.2)
        raise RuntimeError(f"Embedded FastAPI broker failed to connect to Factorio on {self.base_url}")

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10.0)


class _ViteDevServer:
    """Spawns Vite dev server with /api and /ws proxied to the embedded FastAPI broker."""

    def __init__(self, bridge_url: str) -> None:
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.ws_url = f"ws://127.0.0.1:{self.port}/ws/events"
        self.bridge_url = bridge_url
        self._proc: subprocess.Popen[str] | None = None

    def __enter__(self) -> _ViteDevServer:
        env = dict(os.environ)
        env["VITE_BRIDGE_URL"] = self.bridge_url
        env["VITE_BRIDGE_WS_URL"] = self.bridge_url.replace("http://", "ws://", 1)
        cmd = [
            _npm_executable(),
            "run",
            "dev",
            "--",
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--strictPort",
        ]
        self._proc = subprocess.Popen(
            cmd,
            cwd=DASHBOARD_DIR,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            if self._proc.poll() is not None:
                out = self._proc.stdout.read() if self._proc.stdout else ""
                raise RuntimeError(f"Vite dev server exited prematurely: {out}")
            try:
                resp = httpx.get(self.base_url, timeout=1.0)
                if resp.status_code == 200 and '<div id="root">' in resp.text:
                    return self
            except httpx.HTTPError:
                pass
            time.sleep(0.25)
        self.__exit__(None, None, None)
        raise RuntimeError(f"Vite dev server did not become ready on {self.base_url}")

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if self._proc is not None:
            _terminate_process_tree(self._proc)
            self._proc = None


def _run_npm_step(args: list[str]) -> dict[str, Any]:
    t0 = time.perf_counter()
    res = subprocess.run(
        [_npm_executable(), *args],
        cwd=DASHBOARD_DIR,
        capture_output=True,
        text=True,
        check=False,
    )
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    if res.returncode != 0:
        raise RuntimeError(
            f"npm {' '.join(args)} failed (exit {res.returncode}):\n{res.stdout}\n{res.stderr}"
        )
    return {
        "command": f"npm {' '.join(args)}",
        "exit_code": res.returncode,
        "elapsed_ms": elapsed_ms,
    }


async def _verify_live_proxy(vite_base_url: str, vite_ws_url: str) -> dict[str, Any]:
    async with httpx.AsyncClient(base_url=vite_base_url, timeout=15.0) as http:
        # 1. Verify HTML served by Vite
        root_resp = await http.get("/")
        assert root_resp.status_code == 200
        assert '<div id="root">' in root_resp.text

        # 2. Verify proxied /api/health
        health_resp = await http.get("/api/health")
        assert health_resp.status_code == 200
        health = health_resp.json()
        assert health["bridge_ok"] is True
        assert health["rcon_ok"] is True
        run_id = health["run_id"]

        # Clean up any leftover test agents
        existing = {a["id"] for a in (await http.get("/api/agents")).json()}
        for stale in ("sub-1", "eng-1"):
            if stale in existing:
                await http.delete(f"/api/agents/{stale}")

        # 3. Connect to proxied /ws/events and spawn eng-1 + sub-1 (parent_agent_id="eng-1", role="scout")
        ws_events_seen = 0
        saw_both_agents = False
        saw_paused_telemetry = False
        saw_directive_event = False
        directive_id = ""

        try:
            async with websockets.connect(vite_ws_url, open_timeout=10.0) as ws:
                r1 = await http.post(
                    "/api/agents",
                    json={"agent_id": "eng-1", "starter_kit": "freeplay", "role": "engineer"},
                )
                assert r1.status_code == 201, f"Failed to spawn eng-1: {r1.text}"

                r2 = await http.post(
                    "/api/agents",
                    json={
                        "agent_id": "sub-1",
                        "parent_agent_id": "eng-1",
                        "role": "scout",
                        "starter_kit": "empty",
                    },
                )
                assert r2.status_code == 201, f"Failed to spawn sub-1: {r2.text}"

                # Wait for live WS telemetry containing both eng-1 and sub-1
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline and not saw_both_agents:
                    raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    ev = json.loads(raw)
                    ws_events_seen += 1
                    if ev.get("kind") == "telemetry":
                        agents_map = {a["id"]: a for a in ev.get("payload", {}).get("agents", [])}
                        if "eng-1" in agents_map and "sub-1" in agents_map:
                            sub = agents_map["sub-1"]
                            assert sub.get("parent_agent_id") == "eng-1", f"Unexpected parent: {sub}"
                            assert sub.get("role") == "scout", f"Unexpected role: {sub}"
                            saw_both_agents = True

                assert saw_both_agents, "Did not receive proxied WS telemetry with eng-1 and sub-1"

                # 4. Pause eng-1 and send directive via Vite /api proxy
                pause_resp = await http.post("/api/agents/eng-1/pause")
                assert pause_resp.status_code == 200 and pause_resp.json().get("paused") is True

                dir_resp = await http.post(
                    "/api/agents/eng-1/directive",
                    json={"text": "Verify iron smelter alignment", "pause": False},
                )
                assert dir_resp.status_code == 201, f"Directive failed: {dir_resp.text}"
                dir_body = dir_resp.json()
                assert dir_body["status"] == "queued"
                directive_id = dir_body["directive_id"]

                # Verify paused=true + directive queued over WS
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline and not (saw_paused_telemetry and saw_directive_event):
                    raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    ev = json.loads(raw)
                    ws_events_seen += 1
                    if (
                        ev.get("kind") == "control"
                        and ev.get("agent_id") == "eng-1"
                        and ev.get("payload", {}).get("action") == "directive_queued"
                    ):
                        saw_directive_event = True
                    elif ev.get("kind") == "telemetry":
                        agents_map = {a["id"]: a for a in ev.get("payload", {}).get("agents", [])}
                        eng1 = agents_map.get("eng-1")
                        if eng1 and eng1.get("paused") is True and eng1.get("unacknowledged_directives", 0) >= 1:
                            saw_paused_telemetry = True

                assert saw_directive_event, "Did not receive directive_queued event over proxied WS"
                assert saw_paused_telemetry, "Did not receive paused=true telemetry for eng-1 over proxied WS"

            # Confirm via proxied REST /api/agents/eng-1/state
            state_resp = await http.get("/api/agents/eng-1/state")
            assert state_resp.status_code == 200
            state_body = state_resp.json()
            assert state_body["paused"] is True
            pending_ids = [d["directive_id"] for d in state_body.get("pending_directives", [])]
            assert directive_id in pending_ids

            # 5. Verify proxied replay APIs (/api/runs, /index, /events with stride)
            runs_resp = await http.get("/api/runs")
            assert runs_resp.status_code == 200
            runs = runs_resp.json()
            assert any(r["run_id"] == run_id for r in runs), f"Active run {run_id} missing from /api/runs"

            idx_resp = await http.get(f"/api/runs/{run_id}/index")
            assert idx_resp.status_code == 200
            idx = idx_resp.json()
            assert idx["event_count"] >= 4
            assert "eng-1" in idx["agents"] and "sub-1" in idx["agents"]

            events_resp = await http.get(
                f"/api/runs/{run_id}/events",
                params={"after_seq": 0, "limit": 500, "stride": 2},
            )
            assert events_resp.status_code == 200
            events_page = events_resp.json()
            assert len(events_page["events"]) > 0
            assert any(
                e.get("kind") == "control" and e.get("payload", {}).get("action") == "directive_queued"
                for e in events_page["events"]
            ), "stride=2 must preserve discrete control events"
        finally:
            await http.delete("/api/agents/sub-1")
            await http.delete("/api/agents/eng-1")

    return {
        "vite_html_ok": True,
        "proxy_health_ok": True,
        "run_id": run_id,
        "ws_events_seen": ws_events_seen,
        "subagent_hierarchy_ok": saw_both_agents,
        "pause_and_directive_ok": saw_paused_telemetry and saw_directive_event,
        "replay_index_events": idx["event_count"],
        "replay_stride_events": len(events_page["events"]),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Live end-to-end PR-5 dashboard + Vite proxy verification.",
    )
    parser.add_argument("--json", action="store_true", help="Output JSON report.")
    args = parser.parse_args(argv)

    env_path = REPO_ROOT / ".env"
    runs_dir = REPO_ROOT / "runs"

    try:
        npm_test = _run_npm_step(["test"])
        npm_build = _run_npm_step(["run", "build"])
        with _EmbeddedBridgeServer(env_path, runs_dir) as bridge:
            with _ViteDevServer(bridge.base_url) as vite:
                live_report = asyncio.run(_verify_live_proxy(vite.base_url, vite.ws_url))
        report = {
            "passed": True,
            "npm_test": npm_test,
            "npm_build": npm_build,
            "live": live_report,
        }
    except Exception as exc:
        if args.json:
            print(json.dumps({"passed": False, "error": str(exc)}, indent=2))
        else:
            print(f"FAIL: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print("PR-5 dashboard live verification: PASS")
        print(f"  npm test:  {npm_test['elapsed_ms']} ms")
        print(f"  npm build: {npm_build['elapsed_ms']} ms")
        print(
            f"  Vite proxy + WS: events={live_report['ws_events_seen']}, "
            f"subagent_hierarchy={live_report['subagent_hierarchy_ok']}, "
            f"pause_and_directive={live_report['pause_and_directive_ok']}, "
            f"replay_events={live_report['replay_index_events']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
