"""PR-10 live end-to-end console verification against Docker Factorio 2.1.28 + FastAPI broker + Vite proxy."""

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
import tempfile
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
    def __init__(self, rcon_env_path: pathlib.Path, runs_dir: pathlib.Path) -> None:
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        rcon = PriorityRconClient(load_rcon_config(rcon_env_path))
        logger = RunLogger(runs_dir)
        self.broker = FactorioBroker(rcon, logger, poll_interval_s=0.5)
        self.app = create_app(self.broker, start_poller=True)
        config = uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> _EmbeddedBridgeServer:
        self._task = asyncio.create_task(self._server.serve())
        deadline = time.monotonic() + 25.0
        async with httpx.AsyncClient(timeout=1.5) as client:
            while time.monotonic() < deadline:
                if self._task.done():
                    exc = self._task.exception()
                    raise RuntimeError(f"Embedded FastAPI broker exited early: {exc}")
                try:
                    resp = await client.get(f"{self.base_url}/api/health")
                    if resp.status_code == 200 and resp.json().get("rcon_ok"):
                        return self
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.2)
        await self.__aexit__(None, None, None)
        raise RuntimeError(f"Embedded FastAPI broker failed to connect to Factorio on {self.base_url}")

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        self._server.should_exit = True
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=10.0)
            except TimeoutError:
                self._task.cancel()
            self._task = None


class _ViteDevServer:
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


async def _verify_pr10_e2e(
    vite_base_url: str,
    vite_ws_url: str,
    broker: FactorioBroker,
) -> dict[str, Any]:
    results: dict[str, Any] = {}
    async with httpx.AsyncClient(base_url=vite_base_url, timeout=20.0) as http:
        # 1. Verify Vite serves the dashboard HTML cleanly
        root_resp = await http.get("/")
        assert root_resp.status_code == 200
        assert '<div id="root">' in root_resp.text
        results["vite_html_ok"] = True

        # 2. Verify proxied /api/health
        health = (await http.get("/api/health")).json()
        assert health["bridge_ok"] is True
        assert health["rcon_ok"] is True
        run_id = health["run_id"]
        results["factorio_version"] = health.get("factorio_version")
        results["active_mods"] = health.get("active_mods")

        # Clean up any stale test agents
        existing = {a["id"] for a in (await http.get("/api/agents")).json()}
        for stale in ("pr10-coord", "pr10-iron"):
            if stale in existing:
                await http.delete(f"/api/agents/{stale}")

        saw_broadcast_ws = False
        saw_direct_ws = False
        saw_llm_ws = False
        furnace_unit: int | None = None

        try:
            async with websockets.connect(vite_ws_url, open_timeout=10.0) as ws:
                # 3. Spawn two agents
                r1 = await http.post(
                    "/api/agents",
                    json={"agent_id": "pr10-coord", "role": "coordinator", "starter_kit": "freeplay"},
                )
                assert r1.status_code == 201, r1.text
                r2 = await http.post(
                    "/api/agents",
                    json={
                        "agent_id": "pr10-iron",
                        "parent_agent_id": "pr10-coord",
                        "role": "smelter",
                        "starter_kit": "freeplay",
                        "position": {"x": 6.0, "y": 0.0},
                    },
                )
                assert r2.status_code == 201, r2.text

                # 4. Call say + message_agent via Vite proxy
                say_resp = await http.post(
                    "/api/agents/pr10-coord/actions/say",
                    json={"message": "PR-10 swarm console online"},
                )
                assert say_resp.status_code == 200 and say_resp.json()["ok"] is True, say_resp.text

                msg_resp = await http.post(
                    "/api/agents/pr10-coord/actions/message_agent",
                    json={"to_agent_id": "pr10-iron", "message": "40 iron-plate at Depot"},
                )
                assert msg_resp.status_code == 200, msg_resp.text
                msg_data = msg_resp.json()["data"]
                assert msg_data["sent"] is True
                assert msg_data["from_agent_id"] == "pr10-coord"
                assert msg_data["to_agent_id"] == "pr10-iron"
                results["message_agent"] = msg_data

                # Verify Lua overlay state has active speech bubble & comm line with zero errors
                ov_resp = await broker.rcon.send_rpc("check_overlays")
                assert ov_resp.ok is True
                assert ov_resp.data["all_valid"] is True
                assert ov_resp.data["active_speech_bubbles"] >= 1
                assert ov_resp.data["active_comm_lines"] >= 1
                results["lua_overlays"] = {
                    "all_valid": ov_resp.data["all_valid"],
                    "active_speech_bubbles": ov_resp.data["active_speech_bubbles"],
                    "active_comm_lines": ov_resp.data["active_comm_lines"],
                }

                # 5. Test PR-9/PR-10 control plane endpoints through Vite proxy
                ctrl_resp = await http.post(
                    "/api/swarm/control",
                    json={"policy_mode": "heuristic", "llm_frozen": True, "budget_cap_usd": 2.5},
                )
                assert ctrl_resp.status_code == 200, ctrl_resp.text
                assert ctrl_resp.json()["llm_frozen"] is True
                results["swarm_control_ok"] = True

                goal_resp = await http.post(
                    "/api/dag/goal",
                    json={
                        "goal": "Bootstrap steam power and iron smelting",
                        "preset": "steam_power",
                        "strategy": "replan_tail",
                    },
                )
                assert goal_resp.status_code == 200, goal_resp.text
                assert goal_resp.json()["ok"] is True
                results["dag_goal_ok"] = True

                cmd_resp = await http.post(
                    "/api/swarm/commands",
                    json={"command": "force_replan", "note": "PR-10 console verification"},
                )
                assert cmd_resp.status_code == 201, cmd_resp.text
                results["force_replan_command_id"] = cmd_resp.json()["command_id"]

                llm_post = await http.post(
                    "/api/telemetry/llm",
                    json={
                        "agent_id": "pr10-coord",
                        "role": "coordinator",
                        "model": "gemini-2.5-flash",
                        "purpose": "replan",
                        "latency_ms": 215.5,
                        "input_tokens": 420,
                        "output_tokens": 88,
                        "est_cost_usd": 0.000116,
                        "status": "ok",
                        "digest_summary": "Iron smelting healthy; ready for steam power",
                        "decision": "Dispatch power-1 to shoreline",
                        "rationale": "Iron and copper buffers full",
                    },
                )
                assert llm_post.status_code == 201, llm_post.text
                llm_summary = (await http.get("/api/telemetry/llm/summary")).json()
                assert llm_summary["total_calls"] >= 1
                results["llm_summary"] = {
                    "total_calls": llm_summary["total_calls"],
                    "avg_latency_ms": llm_summary["avg_latency_ms"],
                    "total_est_cost_usd": llm_summary["total_est_cost_usd"],
                }

                # Checkpoint
                ckpt_resp = await http.post(
                    "/api/checkpoints",
                    json={"name": "pr10-verify-ckpt"},
                )
                assert ckpt_resp.status_code == 200, ckpt_resp.text
                assert ckpt_resp.json()["saved"] is True
                results["checkpoint_ok"] = True

                # Cancel convenience route
                cancel_resp = await http.post("/api/agents/pr10-coord/cancel")
                assert cancel_resp.status_code == 200 and cancel_resp.json()["ok"] is True
                results["cancel_endpoint_ok"] = True

                # Place an agent-owned stone-furnace and trigger furnace_loss drill
                iron_state = (await http.get("/api/agents/pr10-iron/state")).json()
                ix = iron_state["position"]["x"]
                iy = iron_state["position"]["y"]
                placed = None
                for dx, dy in ((3.0, 0.0), (0.0, 3.0), (-3.0, 0.0), (0.0, -3.0), (4.0, 4.0)):
                    chk = await http.post(
                        "/api/agents/pr10-iron/actions/check_placement",
                        json={"name": "stone-furnace", "x": ix + dx, "y": iy + dy, "direction": "north"},
                    )
                    if chk.status_code == 200 and chk.json()["data"].get("can_place"):
                        pr = await http.post(
                            "/api/agents/pr10-iron/actions/place_entity",
                            json={"name": "stone-furnace", "x": ix + dx, "y": iy + dy, "direction": "north"},
                        )
                        if pr.status_code == 200 and pr.json()["ok"]:
                            placed = pr.json()["data"]
                            furnace_unit = placed.get("unit_number")
                            break
                assert placed is not None, "Could not place stone-furnace for furnace_loss drill"

                drill_resp = await http.post(
                    "/api/drills/furnace_loss",
                    json={"agent_id": "pr10-iron"},
                )
                assert drill_resp.status_code == 200, drill_resp.text
                assert drill_resp.json()["triggered"] is True
                results["furnace_loss_drill"] = {
                    "triggered": True,
                    "unit_number": drill_resp.json().get("unit_number"),
                    "placed_unit": furnace_unit,
                }

                # Drain WS events to confirm comms (broadcast + direct) and llm_call arrived live
                deadline = time.monotonic() + 8.0
                while time.monotonic() < deadline and not (saw_broadcast_ws and saw_direct_ws and saw_llm_ws):
                    raw = await asyncio.wait_for(ws.recv(), timeout=4.0)
                    ev = json.loads(raw)
                    if ev.get("kind") == "comms":
                        ck = ev.get("payload", {}).get("comm_kind")
                        if ck == "broadcast":
                            saw_broadcast_ws = True
                        elif ck == "direct":
                            saw_direct_ws = True
                    elif ev.get("kind") == "llm_call":
                        saw_llm_ws = True

                assert saw_broadcast_ws, "Missing broadcast comms event on WS"
                assert saw_direct_ws, "Missing direct comms event on WS"
                assert saw_llm_ws, "Missing llm_call event on WS"
                results["ws_events_verified"] = {
                    "broadcast_comms": saw_broadcast_ws,
                    "direct_comms": saw_direct_ws,
                    "llm_call": saw_llm_ws,
                }

                # Verify JSONL replay page contains comms and llm_call
                events_page = (await http.get(f"/api/runs/{run_id}/events?after_seq=0&limit=500")).json()
                kinds = {e["kind"] for e in events_page["events"]}
                assert "comms" in kinds and "llm_call" in kinds
                results["replay_kinds_present"] = sorted(kinds)
        finally:
            for aid in ("pr10-iron", "pr10-coord"):
                await http.delete(f"/api/agents/{aid}")

    results["ok"] = True
    return results


async def _run_all(env_path: pathlib.Path) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="pr10-verify-") as tmpdir:
        runs_dir = pathlib.Path(tmpdir) / "runs"
        async with _EmbeddedBridgeServer(env_path, runs_dir) as bridge:
            with _ViteDevServer(bridge.base_url) as vite:
                return await _verify_pr10_e2e(vite.base_url, vite.ws_url, bridge.broker)


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify PR-10 console, comms, and control plane live E2E.")
    parser.add_argument("--json", action="store_true", help="Emit JSON summary report.")
    args = parser.parse_args()

    t0 = time.perf_counter()
    env_path = REPO_ROOT / ".env"
    report = asyncio.run(_run_all(env_path))

    report["elapsed_s"] = round(time.perf_counter() - t0, 2)
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print("PR-10 live console verification PASSED:")
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
