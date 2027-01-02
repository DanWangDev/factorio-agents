"""Real headless Chrome/Edge CDP E2E verifier for the Factorio Agent Dashboard.

Starts an embedded FastAPI broker seeded with a realistic green_science DAG,
blockers, comms, landmarks, and Replay JSONL (no Docker required), starts the
Vite dashboard server proxying to that broker, and drives headless Chrome/Edge
over CDP across 1440x900 and 1280x720 viewports in both Live and Replay modes.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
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

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
if str(BRIDGE_SRC) not in sys.path:
    sys.path.insert(0, str(BRIDGE_SRC))

from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.dag import (  # noqa: E402
    DagPatchRecord,
    DagSnapshot,
    DoneRule,
    InvariantRule,
    MilestoneNode,
    RuntimeBlocker,
)
from factorio_bridge.models import (  # noqa: E402
    LlmCallRecord,
    Position,
    RpcResponse,
    RunMetadataRequest,
    SwarmControlUpdateRequest,
)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _locate_browser() -> str:
    env_bin = os.environ.get("CHROME_BIN", "").strip()
    if env_bin and pathlib.Path(env_bin).exists():
        return env_bin

    candidates: list[str] = []
    if sys.platform == "win32":
        pf = os.environ.get("ProgramFiles", r"C:\Program Files")
        pf86 = os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)")
        local = os.environ.get("LOCALAPPDATA", "")
        candidates.extend(
            [
                os.path.join(pf, "Google", "Chrome", "Application", "chrome.exe"),
                os.path.join(pf86, "Google", "Chrome", "Application", "chrome.exe"),
                os.path.join(local, "Google", "Chrome", "Application", "chrome.exe"),
                os.path.join(pf, "Microsoft", "Edge", "Application", "msedge.exe"),
                os.path.join(pf86, "Microsoft", "Edge", "Application", "msedge.exe"),
            ]
        )
    else:
        for name in (
            "google-chrome",
            "google-chrome-stable",
            "chromium",
            "chromium-browser",
            "microsoft-edge",
        ):
            found = shutil.which(name)
            if found:
                candidates.append(found)

    for cand in candidates:
        if cand and pathlib.Path(cand).exists():
            return cand
    raise RuntimeError(
        "No Chrome/Chromium/Edge binary found. Set CHROME_BIN to your browser executable."
    )


def _kill_process_tree(proc: subprocess.Popen[Any] | None) -> None:
    if proc is None:
        return
    if proc.poll() is not None:
        return
    try:
        if sys.platform == "win32":
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=10,
            )
        else:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
    except Exception:
        with contextlib.suppress(Exception):
            proc.kill()


class StubRconClient:
    """In-memory Factorio RCON stub so E2E browser verification runs without Docker."""

    def __init__(self) -> None:
        self.is_connected = False
        self.tick = 1800
        self.map_seed = 424242
        self.overlay_enabled = True
        self.agents: dict[str, dict[str, Any]] = {
            "coord-1": {
                "id": "coord-1",
                "parent_agent_id": None,
                "role": "coordinator",
                "color": "#E69F00",
                "unit_number": 101,
                "position": {"x": 0.0, "y": 0.0},
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "active_task": {
                    "task_id": "t-coord",
                    "kind": "coordinating",
                    "status": "running",
                    "target": None,
                    "started_tick": 60,
                    "eta_tick": None,
                    "progress": 0.6,
                },
                "path_waypoints": [],
                "thought_summary": "Orchestrating green science swarm",
                "inventory": {"iron-plate": 40, "coal": 25},
                "crafting_queue": [],
                "stats": {"mined": 12, "crafted": 8, "placed": 4},
                "owned_entities": 4,
            },
            "iron-1": {
                "id": "iron-1",
                "parent_agent_id": "coord-1",
                "role": "smelter",
                "color": "#56B4E9",
                "unit_number": 102,
                "position": {"x": -18.0, "y": 6.0},
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "active_task": {
                    "task_id": "t-smelt",
                    "kind": "smelting",
                    "status": "running",
                    "target": "iron-plate",
                    "started_tick": 300,
                    "eta_tick": 2100,
                    "progress": 0.55,
                },
                "path_waypoints": [{"x": -14.0, "y": 4.0}, {"x": -8.0, "y": 2.0}],
                "thought_summary": "Smelting iron plates for assemblers",
                "inventory": {"iron-ore": 30, "iron-plate": 24, "coal": 15},
                "crafting_queue": [],
                "stats": {"mined": 48, "crafted": 10, "placed": 8},
                "owned_entities": 8,
            },
            "power-1": {
                "id": "power-1",
                "parent_agent_id": "coord-1",
                "role": "power",
                "color": "#009E73",
                "unit_number": 103,
                "position": {"x": 14.0, "y": -24.0},
                "health": 210.0,
                "max_health": 250.0,
                "paused": True,
                "active_task": {
                    "task_id": None,
                    "kind": "idle",
                    "status": "paused",
                    "target": None,
                    "started_tick": 0,
                    "eta_tick": None,
                },
                "path_waypoints": [],
                "thought_summary": "Waiting for coal feed at boiler line",
                "inventory": {"boiler": 1, "steam-engine": 2, "pipe": 12},
                "crafting_queue": [],
                "stats": {"mined": 22, "crafted": 14, "placed": 12},
                "owned_entities": 12,
            },
            "sci-1": {
                "id": "sci-1",
                "parent_agent_id": "coord-1",
                "role": "science",
                "color": "#CC79A7",
                "unit_number": 104,
                "position": {"x": 20.0, "y": 14.0},
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "active_task": {
                    "task_id": "t-sci",
                    "kind": "crafting",
                    "status": "running",
                    "target": "logistic-science-pack",
                    "started_tick": 900,
                    "eta_tick": 2400,
                    "progress": 0.4,
                },
                "path_waypoints": [],
                "thought_summary": "Assembling inserters and belts for green science",
                "inventory": {"electronic-circuit": 18, "transport-belt": 20, "inserter": 6},
                "crafting_queue": [{"recipe": "logistic-science-pack", "count": 5}],
                "stats": {"mined": 15, "crafted": 32, "placed": 10},
                "owned_entities": 10,
            },
        }
        self.landmarks = [
            {
                "kind": "resource_patch_discovered",
                "name": "iron-ore",
                "x": -22.0,
                "y": 8.0,
                "agent_id": "iron-1",
                "tick": 120,
            },
            {
                "kind": "resource_patch_discovered",
                "name": "copper-ore",
                "x": 24.0,
                "y": -6.0,
                "agent_id": "coord-1",
                "tick": 140,
            },
            {
                "kind": "entity_placed",
                "name": "boiler",
                "x": 14.0,
                "y": -28.0,
                "agent_id": "power-1",
                "tick": 600,
            },
        ]

    async def connect(self) -> None:
        self.is_connected = True

    async def close(self) -> None:
        self.is_connected = False

    async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str, int]:
        return {"base": "2.0.72", "agent_bridge": "0.1.0"}, "2.0.72", self.tick

    async def send_rpc(
        self,
        op: str,
        params: dict[str, Any] | None = None,
        *,
        agent_id: str | None = None,
        priority: int = 1,
        timeout_s: float | None = None,
        **_extra: Any,
    ) -> RpcResponse:
        del agent_id, priority, timeout_s, _extra
        params = params or {}
        if op == "health":
            return RpcResponse(
                ok=True,
                tick=self.tick,
                data={
                    "version": "2.0.72",
                    "active_mods": {"base": "2.0.72", "agent_bridge": "0.1.0"},
                    "map_seed": self.map_seed,
                    "overlay_enabled": self.overlay_enabled,
                },
            )
        if op == "get_telemetry":
            return RpcResponse(
                ok=True,
                tick=self.tick,
                data={
                    "tick": self.tick,
                    "ups": 60.0,
                    "map_seed": self.map_seed,
                    "overlay_enabled": self.overlay_enabled,
                    "agents": list(self.agents.values()),
                    "landmarks": self.landmarks,
                    "production": {
                        "items_produced_total": {
                            "iron-plate": 180,
                            "copper-plate": 120,
                            "automation-science-pack": 20,
                            "logistic-science-pack": 6,
                        },
                        "items_consumed_total": {"iron-ore": 190, "copper-ore": 125},
                        "items_produced_per_min": {
                            "iron-plate": 48.0,
                            "copper-plate": 32.0,
                            "automation-science-pack": 6.0,
                            "logistic-science-pack": 2.5,
                        },
                        "items_consumed_per_min": {"iron-ore": 50.0, "copper-ore": 34.0},
                    },
                    "power": {
                        "network_count": 1,
                        "production_watts": 1_800_000.0,
                        "consumption_watts": 1_120_000.0,
                        "produced_joules": 4_200_000.0,
                        "consumed_joules": 2_800_000.0,
                        "accumulator_joules": 0.0,
                        "networks": [
                            {
                                "network_id": 1,
                                "production_watts": 1_800_000.0,
                                "consumption_watts": 1_120_000.0,
                                "produced_joules": 4_200_000.0,
                                "consumed_joules": 2_800_000.0,
                            }
                        ],
                    },
                    "research": {
                        "current_research": "logistic-science-pack",
                        "research_progress": 0.65,
                        "completed_technologies": ["automation"],
                    },
                    "world_events": [],
                    "last_world_event_id": 0,
                },
            )
        if op == "list_agents":
            return RpcResponse(ok=True, tick=self.tick, data=list(self.agents.values()))
        if op == "set_overlay":
            self.overlay_enabled = bool(params.get("enabled", True))
            return RpcResponse(ok=True, tick=self.tick, data={"enabled": self.overlay_enabled})
        if op == "set_paused":
            aid = str(params.get("agent_id", ""))
            if aid in self.agents:
                self.agents[aid]["paused"] = bool(params.get("paused", False))
            return RpcResponse(
                ok=True,
                tick=self.tick,
                data={"agent_id": aid, "paused": bool(params.get("paused", False))},
            )
        return RpcResponse(ok=True, tick=self.tick, data={"status": "ok"})


def _build_seed_dag(ts_ms: int) -> DagSnapshot:
    return DagSnapshot(
        dag_version=5,
        goal="Build planned base, 1.8 MW steam power, 4 Labs, 6+ Assemblers, Red & Green Science",
        preset="green_science",
        mode="gemini",
        runner_state="running",
        map_seed=424242,
        coordinator_llm_calls=4,
        tick=1800,
        updated_ts_ms=ts_ms,
        status_counts={
            "DONE": 2,
            "RUNNING": 2,
            "DEGRADED": 1,
            "BLOCKED": 1,
            "READY": 0,
            "PENDING": 0,
        },
        nodes=[
            MilestoneNode(
                id="M0_layout_plan",
                title="Terrain Layout Plan",
                role="coordinator",
                zone="origin",
                zone_center=Position(x=0.0, y=0.0),
                priority=100,
                depends_on=[],
                status="DONE",
                assigned_agent_id="coord-1",
                done_rule=DoneRule(kind="manual", min_value=1, description="Base grid planned"),
                invariant_summary="complete",
            ),
            MilestoneNode(
                id="M1_iron_smelt",
                title="Iron Smelting Array",
                role="smelter",
                zone="iron-west",
                zone_center=Position(x=-18.0, y=6.0),
                priority=90,
                depends_on=["M0_layout_plan"],
                status="DONE",
                assigned_agent_id="iron-1",
                done_rule=DoneRule(
                    kind="item_produced_total",
                    item="iron-plate",
                    min_value=80,
                    description="Smelt 80 iron-plate",
                ),
                invariant_summary="iron-plate: 180/80",
            ),
            MilestoneNode(
                id="M2_steam_power",
                title="1.8 MW Steam Power",
                role="power",
                zone="water-north",
                zone_center=Position(x=14.0, y=-24.0),
                priority=95,
                depends_on=["M0_layout_plan"],
                status="DEGRADED",
                assigned_agent_id="power-1",
                done_rule=DoneRule(
                    kind="power_satisfaction",
                    min_value=0.9,
                    min_production_watts=1_800_000,
                    description="1.8 MW connected steam power",
                ),
                invariant_rule=InvariantRule(
                    kind="power_satisfaction",
                    min_value=0.85,
                    description="Maintain >=85% power satisfaction",
                ),
                degraded_reason="Boiler coal feed low",
                blocker=RuntimeBlocker(
                    code="FUEL_STARVED",
                    message="Boiler coal line stalled in water-north",
                    agent_id="power-1",
                    since_ts_ms=ts_ms - 5000,
                    retry_count=1,
                ),
                invariant_summary="power 62% (1120 kW)",
            ),
            MilestoneNode(
                id="M3_assemblers",
                title="6+ Assembler Mall",
                role="builder",
                zone="mall-east",
                zone_center=Position(x=12.0, y=6.0),
                priority=80,
                depends_on=["M1_iron_smelt"],
                status="RUNNING",
                assigned_agent_id="iron-1",
                done_rule=DoneRule(
                    kind="owned_entities",
                    entity_names=["assembling-machine-1"],
                    min_value=6,
                    description="Place 6 assembling-machine-1",
                ),
                invariant_summary="assemblers: 4/6",
            ),
            MilestoneNode(
                id="M4_red_science",
                title="Red Science + 4 Labs",
                role="science",
                zone="lab-core",
                zone_center=Position(x=20.0, y=14.0),
                priority=75,
                depends_on=["M1_iron_smelt", "M3_assemblers"],
                status="RUNNING",
                assigned_agent_id="sci-1",
                done_rule=DoneRule(
                    kind="item_produced_total",
                    item="automation-science-pack",
                    min_value=20,
                    description="Produce 20 automation-science-pack",
                ),
                invariant_summary="automation-science-pack: 14/20",
            ),
            MilestoneNode(
                id="M5_green_science",
                title="Green Science Line",
                role="science",
                zone="lab-core",
                zone_center=Position(x=24.0, y=18.0),
                priority=70,
                depends_on=["M2_steam_power", "M4_red_science"],
                status="BLOCKED",
                assigned_agent_id="sci-1",
                done_rule=DoneRule(
                    kind="item_produced_total",
                    item="logistic-science-pack",
                    min_value=10,
                    description="Produce 10 logistic-science-pack",
                ),
                blocked_by=["M2_steam_power"],
                invariant_summary="blocked by M2_steam_power",
            ),
        ],
        assignments={
            "M0_layout_plan": "coord-1",
            "M1_iron_smelt": "iron-1",
            "M2_steam_power": "power-1",
            "M3_assemblers": "iron-1",
            "M4_red_science": "sci-1",
            "M5_green_science": "sci-1",
        },
        patch_history=[
            DagPatchRecord(
                dag_version=5,
                base_dag_version=4,
                scope="water-north",
                reason="Prioritize boiler coal recovery",
                author="coord-1",
                critical_override=True,
                op_count=1,
                summary="reprioritize M2_steam_power -> 95",
                applied_ts_ms=ts_ms - 4000,
            )
        ],
    )


async def _seed_broker(broker: FactorioBroker, runs_dir: pathlib.Path) -> None:
    ts_ms = int(time.time() * 1000)
    initial_snap = await broker.get_telemetry(fresh=True)
    await broker._emit("telemetry", initial_snap.model_dump())
    await broker.update_swarm_control(
        SwarmControlUpdateRequest(
            goal="Build planned base, 1.8 MW steam power, 4 Labs, 6+ Assemblers, Red & Green Science",
            preset="green_science",
            mode="gemini",
            policy_mode="gemini",
            effective_policy_mode="gemini",
            runner_state="running",
            llm_frozen=False,
        )
    )
    dag = _build_seed_dag(ts_ms)
    await broker.publish_dag_snapshot(dag)
    await broker.record_llm_call(
        LlmCallRecord(
            agent_id="coord-1",
            role="coordinator",
            model="gemini-2.5-flash",
            purpose="replan",
            latency_ms=260.0,
            input_tokens=620,
            output_tokens=140,
            est_cost_usd=0.00021,
            status="ok",
            decision="Assign power-1 to restore boiler coal",
            rationale="M2_steam_power degraded",
            ts_ms=ts_ms - 3000,
        )
    )
    await broker.record_llm_call(
        LlmCallRecord(
            agent_id="sci-1",
            role="worker",
            model="gemini-2.5-flash",
            purpose="step",
            latency_ms=190.0,
            input_tokens=300,
            output_tokens=50,
            est_cost_usd=0.00009,
            status="rate_limited",
            error_code="429",
            ts_ms=ts_ms - 2000,
        )
    )
    await broker._emit(
        "comms",
        {
            "comm_kind": "direct",
            "from_agent_id": "iron-1",
            "to_agent_id": "sci-1",
            "message": "Stocked 40 iron-plate and 20 gears at mall chest",
            "from_position": {"x": -18.0, "y": 6.0},
            "to_position": {"x": 20.0, "y": 14.0},
        },
        agent_id="iron-1",
    )
    await broker._emit(
        "comms",
        {
            "comm_kind": "direct",
            "from_agent_id": "coord-1",
            "to_agent_id": "power-1",
            "message": "Refuel boiler array in water-north immediately",
            "from_position": {"x": 0.0, "y": 0.0},
            "to_position": {"x": 14.0, "y": -24.0},
        },
        agent_id="coord-1",
    )
    await broker._emit(
        "control",
        {
            "action": "directive_queued",
            "directive_id": "dir-seed-1",
            "text": "Verify steam engine electric pole connection",
            "pause": False,
        },
        agent_id="power-1",
    )
    await broker._emit(
        "world_event",
        {
            "subtype": "entity_damaged",
            "entity_name": "boiler",
            "message": "Boiler took damage near water-north",
            "position": {"x": 14.0, "y": -28.0},
        },
        agent_id="power-1",
    )
    await broker._emit(
        "error",
        {
            "code": "PATH_BLOCKED",
            "message": "Cliffs blocking direct route to lab-core",
        },
        agent_id="sci-1",
    )
    await broker.upsert_run_metadata(
        broker.run_logger.run_id,
        RunMetadataRequest(
            goal=dag.goal,
            mode="gemini",
            notes="Automated browser verification seeded live run",
        ),
    )

    # Also write a standalone recorded Replay JSONL run so Replay mode has rich data
    replay_path = runs_dir / "run_replay_demo.jsonl"
    replay_events = [
        {
            "seq": 1,
            "ts_ms": ts_ms - 10_000,
            "tick": 1200,
            "kind": "telemetry",
            "agent_id": None,
            "parent_agent_id": None,
            "payload": (await broker.get_telemetry(fresh=False)).model_dump(),
        },
        {
            "seq": 2,
            "ts_ms": ts_ms - 8_000,
            "tick": 1500,
            "kind": "dag_update",
            "agent_id": None,
            "parent_agent_id": None,
            "payload": dag.model_dump(),
        },
        {
            "seq": 3,
            "ts_ms": ts_ms - 6_000,
            "tick": 1650,
            "kind": "comms",
            "agent_id": "iron-1",
            "parent_agent_id": "coord-1",
            "payload": {
                "comm_kind": "direct",
                "from_agent_id": "iron-1",
                "to_agent_id": "sci-1",
                "message": "Replay comm: 40 iron-plate delivered",
                "from_position": {"x": -18.0, "y": 6.0},
                "to_position": {"x": 20.0, "y": 14.0},
            },
        },
        {
            "seq": 4,
            "ts_ms": ts_ms - 4_000,
            "tick": 1800,
            "kind": "error",
            "agent_id": "sci-1",
            "parent_agent_id": "coord-1",
            "payload": {"code": "OUT_OF_REACH", "message": "Replay test error"},
        },
    ]
    replay_path.write_text(
        "\n".join(json.dumps(ev) for ev in replay_events) + "\n",
        encoding="utf-8",
    )


class CdpSession:
    """Minimal async Chrome DevTools Protocol client over websockets."""

    def __init__(self, ws_url: str) -> None:
        self.ws_url = ws_url
        self._ws: Any = None
        self._next_id = 1
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._reader_task: asyncio.Task[None] | None = None
        self.console_errors: list[str] = []
        self.page_errors: list[str] = []
        self.http_errors: list[dict[str, Any]] = []

    async def __aenter__(self) -> CdpSession:
        self._ws = await websockets.connect(self.ws_url, max_size=16 * 1024 * 1024)
        self._reader_task = asyncio.create_task(self._read_loop())
        await self.send("Page.enable")
        await self.send("Runtime.enable")
        await self.send("Log.enable")
        await self.send("Network.enable")
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._reader_task is not None:
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reader_task
        if self._ws is not None:
            await self._ws.close()

    async def _read_loop(self) -> None:
        assert self._ws is not None
        async for raw in self._ws:
            msg = json.loads(raw)
            if "id" in msg:
                fut = self._pending.pop(msg["id"], None)
                if fut and not fut.done():
                    fut.set_result(msg)
                continue

            method = msg.get("method", "")
            params = msg.get("params", {})
            if method == "Runtime.consoleAPICalled" and params.get("type") == "error":
                args_txt = " ".join(
                    str(a.get("value", a.get("description", "")))
                    for a in params.get("args", [])
                )
                self.console_errors.append(args_txt)
            elif method == "Runtime.exceptionThrown":
                desc = (
                    params.get("exceptionDetails", {})
                    .get("exception", {})
                    .get("description")
                    or params.get("exceptionDetails", {}).get("text")
                    or "Uncaught exception"
                )
                self.page_errors.append(str(desc))
            elif method == "Log.entryAdded":
                entry = params.get("entry", {})
                if entry.get("level") == "error":
                    self.console_errors.append(
                        f"{entry.get('source', 'log')}: {entry.get('text', '')}"
                    )
            elif method == "Network.responseReceived":
                resp = params.get("response", {})
                status = int(resp.get("status", 0))
                if status >= 400:
                    self.http_errors.append({"url": resp.get("url", ""), "status": status})

    async def send(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        assert self._ws is not None
        req_id = self._next_id
        self._next_id += 1
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[req_id] = fut
        await self._ws.send(json.dumps({"id": req_id, "method": method, "params": params or {}}))
        res = await asyncio.wait_for(fut, timeout=15.0)
        if "error" in res:
            raise RuntimeError(f"CDP {method} error: {res['error']}")
        return res.get("result", {})

    async def evaluate(self, expression: str) -> Any:
        res = await self.send(
            "Runtime.evaluate",
            {
                "expression": expression,
                "returnByValue": True,
                "awaitPromise": True,
            },
        )
        if "exceptionDetails" in res:
            raise RuntimeError(f"JS eval error: {res['exceptionDetails']}")
        return res.get("result", {}).get("value")

    async def set_viewport(self, width: int, height: int) -> None:
        await self.send(
            "Emulation.setDeviceMetricsOverride",
            {
                "width": width,
                "height": height,
                "deviceScaleFactor": 1,
                "mobile": False,
            },
        )
        await asyncio.sleep(0.15)


HEADER_OVERLAP_JS = """
(() => {
  const header = document.querySelector('.control-bar');
  const strip = document.querySelector('.mission-strip');
  const vw = window.innerWidth;
  const checkContainer = (root, name) => {
    if (!root) return { name, missing: true, overlaps: [], clipped: [] };
    const items = Array.from(root.querySelectorAll('button, select, .health-pill, .replay-readonly-tag, .readout-strip, .brand-mark, .mission-strip-goal'))
      .filter((el) => {
        const st = getComputedStyle(el);
        const r = el.getBoundingClientRect();
        return st.display !== 'none' && st.visibility !== 'hidden' && r.width > 0 && r.height > 0;
      });
    const overlaps = [];
    const clipped = [];
    for (let i = 0; i < items.length; i++) {
      const a = items[i].getBoundingClientRect();
      if (a.right > vw + 1 || a.left < -1) {
        clipped.push({ text: (items[i].textContent || '').trim().slice(0, 30), left: a.left, right: a.right, vw });
      }
      for (let j = i + 1; j < items.length; j++) {
        if (items[i].contains(items[j]) || items[j].contains(items[i])) continue;
        const b = items[j].getBoundingClientRect();
        const ox = Math.min(a.right, b.right) - Math.max(a.left, b.left);
        const oy = Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top);
        if (ox > 1 && oy > 1) {
          overlaps.push({
            a: (items[i].textContent || '').trim().slice(0, 24),
            b: (items[j].textContent || '').trim().slice(0, 24),
            ox: Math.round(ox),
            oy: Math.round(oy),
          });
        }
      }
    }
    return { name, overlaps, clipped };
  };
  return {
    vw,
    header: checkContainer(header, 'control-bar'),
    strip: checkContainer(strip, 'mission-strip'),
  };
})()
"""


async def _wait_for_http(url: str, timeout_s: float = 25.0) -> None:
    deadline = time.monotonic() + timeout_s
    async with httpx.AsyncClient(timeout=2.0) as client:
        while time.monotonic() < deadline:
            try:
                resp = await client.get(url)
                if resp.status_code < 500:
                    return
            except Exception:
                pass
            await asyncio.sleep(0.2)
    raise TimeoutError(f"Timed out waiting for {url}")


async def _wait_for_condition(
    cdp: CdpSession,
    js_expr: str,
    *,
    timeout_s: float = 12.0,
    desc: str = "condition",
) -> Any:
    deadline = time.monotonic() + timeout_s
    last_val = None
    while time.monotonic() < deadline:
        last_val = await cdp.evaluate(js_expr)
        if last_val:
            return last_val
        await asyncio.sleep(0.2)
    raise AssertionError(f"Timed out waiting for {desc} (last={last_val!r})")


async def _click_button(cdp: CdpSession, label: str) -> None:
    ok = await cdp.evaluate(
        f"""
        (() => {{
          const target = {json.dumps(label)};
          const btns = Array.from(document.querySelectorAll('button'));
          const found = btns.find((b) => (b.textContent || '').trim() === target || (b.textContent || '').trim().startsWith(target));
          if (!found) return false;
          found.click();
          return true;
        }})()
        """
    )
    if not ok:
        raise AssertionError(f"Could not find clickable button matching {label!r}")
    await asyncio.sleep(0.2)


async def run_verification() -> dict[str, Any]:
    t0 = time.monotonic()
    broker_port = _find_free_port()
    vite_port = _find_free_port()
    cdp_port = _find_free_port()
    browser_bin = _locate_browser()

    tmp_dir = pathlib.Path(tempfile.mkdtemp(prefix="factorio_dash_e2e_"))
    runs_dir = tmp_dir / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    chrome_profile = tmp_dir / "chrome_profile"

    stub_rcon = StubRconClient()
    run_logger = RunLogger(runs_dir)
    broker = FactorioBroker(stub_rcon, run_logger)  # type: ignore[arg-type]
    app = create_app(
        broker,
        start_poller=False,
        cors_origins=[f"http://127.0.0.1:{vite_port}", f"http://localhost:{vite_port}"],
    )

    uvicorn_config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=broker_port,
        log_level="warning",
    )
    uvicorn_server = uvicorn.Server(uvicorn_config)
    broker_task = asyncio.create_task(uvicorn_server.serve())

    vite_proc: subprocess.Popen[Any] | None = None
    chrome_proc: subprocess.Popen[Any] | None = None
    checks: dict[str, Any] = {}

    try:
        await _wait_for_http(f"http://127.0.0.1:{broker_port}/api/health", timeout_s=15.0)
        await _seed_broker(broker, runs_dir)

        npx_bin = shutil.which("npx") or shutil.which("npx.cmd")
        if not npx_bin:
            raise RuntimeError("npx not found on PATH")

        vite_env = os.environ.copy()
        vite_env["VITE_BRIDGE_URL"] = f"http://127.0.0.1:{broker_port}"
        vite_env["VITE_BRIDGE_WS_URL"] = f"ws://127.0.0.1:{broker_port}"
        vite_proc = subprocess.Popen(
            [
                npx_bin,
                "vite",
                "--host",
                "127.0.0.1",
                "--port",
                str(vite_port),
                "--strictPort",
            ],
            cwd=str(REPO_ROOT / "dashboard"),
            env=vite_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        await _wait_for_http(f"http://127.0.0.1:{vite_port}/", timeout_s=25.0)

        chrome_proc = subprocess.Popen(
            [
                browser_bin,
                "--headless=new",
                "--disable-gpu",
                "--no-sandbox",
                "--disable-dev-shm-usage",
                f"--remote-debugging-port={cdp_port}",
                f"--user-data-dir={chrome_profile}",
                "about:blank",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        await _wait_for_http(f"http://127.0.0.1:{cdp_port}/json/list", timeout_s=15.0)

        async with httpx.AsyncClient(timeout=5.0) as client:
            targets = (await client.get(f"http://127.0.0.1:{cdp_port}/json/list")).json()
        page_target = next(t for t in targets if t.get("type") == "page")
        ws_url = page_target["webSocketDebuggerUrl"]

        async with CdpSession(ws_url) as cdp:
            await cdp.set_viewport(1440, 900)
            await cdp.send("Page.navigate", {"url": f"http://127.0.0.1:{vite_port}/"})

            # Wait for Live hydration (4 agents + DAG hydrated)
            await _wait_for_condition(
                cdp,
                "(document.body.textContent || '').includes('2/6 DONE') && (document.body.textContent || '').toLowerCase().includes('green_science')",
                desc="Live dashboard hydration",
            )

            # 1. Header overlap check in Live mode @ 1440x900 and 1280x720
            live_1440 = await cdp.evaluate(HEADER_OVERLAP_JS)
            await cdp.set_viewport(1280, 720)
            live_1280 = await cdp.evaluate(HEADER_OVERLAP_JS)
            await cdp.set_viewport(1440, 900)
            checks["header_live_1440"] = live_1440
            checks["header_live_1280"] = live_1280

            # 2. Dedicated DAG Graph tab: SVG nodes >= 4, edges >= 3, clickable Node Inspector drawer
            await _click_button(cdp, "DAG Graph")
            dag_counts = await _wait_for_condition(
                cdp,
                """
                (() => {
                  const nodes = document.querySelectorAll('svg.dag-svg [data-node-id]').length;
                  const edges = document.querySelectorAll('svg.dag-svg [data-edge-id]').length;
                  return nodes >= 4 && edges >= 3 ? { nodes, edges } : null;
                })()
                """,
                desc="DAG Graph SVG nodes & edges",
            )
            await cdp.evaluate(
                "document.querySelector('[data-node-id=\"M2_steam_power\"]').dispatchEvent(new MouseEvent('click', { bubbles: true }))"
            )
            await asyncio.sleep(0.2)
            inspector_ok = await cdp.evaluate(
                """
                (() => {
                  const drawer = document.querySelector('.dag-inspector-drawer');
                  if (!drawer) return null;
                  const text = drawer.innerText;
                  return {
                    open: true,
                    hasBlocker: text.includes('FUEL_STARVED'),
                    hasRetryBtn: !!Array.from(drawer.querySelectorAll('button')).find(b => b.textContent.trim() === 'Retry Node'),
                    hasResetBotBtn: !!Array.from(drawer.querySelectorAll('button')).find(b => b.textContent.trim() === 'Reset Assigned Bot'),
                  };
                })()
                """
            )
            checks["dag_graph"] = {**dag_counts, "inspector": inspector_ok}

            # 3. Blocked Queue panel renders blockers + remediation buttons
            await _click_button(cdp, "Blocked")
            blocked_info = await _wait_for_condition(
                cdp,
                """
                (() => {
                  const rows = document.querySelectorAll('.blocked-row');
                  if (rows.length < 2) return null;
                  const text = document.querySelector('.blocked-panel')?.innerText || '';
                  return {
                    count: rows.length,
                    hasRetry: text.includes('Retry Node'),
                    hasResume: text.includes('Resume'),
                    hasSwitchHeuristic: text.includes('Switch to Heuristic'),
                  };
                })()
                """,
                desc="Blocked queue rows & remediation controls",
            )
            checks["blocked_queue_live"] = blocked_info

            # 4. Right-rail Comms tab renders Bot Comms bubbles & composer
            await _click_button(cdp, "Comms")
            comms_info = await _wait_for_condition(
                cdp,
                """
                (() => {
                  const bubbles = document.querySelectorAll('.comms-bubble');
                  const input = document.querySelector('.comms-composer input[type="text"]');
                  if (bubbles.length < 2 || !input) return null;
                  return {
                    bubbles: bubbles.length,
                    composerEnabled: !input.disabled,
                  };
                })()
                """,
                desc="Bot Comms feed & composer",
            )
            checks["bot_comms_live"] = comms_info

            # 5. Mission Control modal opens with CLI params, Reset World, and 5-Step Macro
            await _click_button(cdp, "Mission Control")
            modal_info = await _wait_for_condition(
                cdp,
                """
                (() => {
                  const modal = document.querySelector('.mission-modal');
                  if (!modal) return null;
                  const text = modal.textContent || '';
                  return {
                    open: true,
                    hasGreenScience: text.toLowerCase().includes('green_science'),
                    hasResetWorld: text.includes('Reset World'),
                    hasMacroBtn: text.includes('Reset World + Set Goal + Start Swarm'),
                    hasDurationField: !!modal.querySelector('input[aria-label="Swarm duration seconds"]'),
                    hasSeedField: !!modal.querySelector('input[aria-label="Map seed"]'),
                  };
                })()
                """,
                desc="Mission Control modal",
            )
            checks["mission_control_live"] = modal_info
            await cdp.evaluate("document.querySelector('button[aria-label=\"Close Mission Control\"]')?.click()")
            await asyncio.sleep(0.15)

            # 6. Switch to Replay mode: verify header overlaps at 1440x900 & 1280x720 + read-only locks
            await _click_button(cdp, "REPLAY")
            await _wait_for_condition(
                cdp,
                "(document.body.textContent || '').includes('READ-ONLY REPLAY')",
                desc="Replay mode activation",
            )
            await asyncio.sleep(0.4)

            replay_1440 = await cdp.evaluate(HEADER_OVERLAP_JS)
            await cdp.set_viewport(1280, 720)
            replay_1280 = await cdp.evaluate(HEADER_OVERLAP_JS)
            await cdp.set_viewport(1440, 900)
            checks["header_replay_1440"] = replay_1440
            checks["header_replay_1280"] = replay_1280

            replay_locks = await cdp.evaluate(
                """
                (() => {
                  const headerText = document.querySelector('.control-bar')?.innerText || '';
                  const composerInput = document.querySelector('.comms-composer input[type="text"]');
                  const blockedText = document.querySelector('.blocked-panel')?.innerText || '';
                  return {
                    pauseAllHidden: !headerText.includes('Pause All'),
                    overlayHidden: !headerText.includes('Overlay:'),
                    greenLivePillHidden: !document.querySelector('.control-bar .health-pill.health-live'),
                    composerLocked: Boolean(composerInput && composerInput.disabled),
                    blockedHasNoRetry: !blockedText.includes('Retry Node'),
                  };
                })()
                """
            )
            checks["replay_readonly"] = replay_locks

            # Collect final error telemetry
            console_errors = list(cdp.console_errors)
            page_errors = list(cdp.page_errors)
            http_errors = list(cdp.http_errors)

        # Assertions
        failures: list[str] = []
        if console_errors:
            failures.append(f"console_errors: {console_errors}")
        if page_errors:
            failures.append(f"page_errors: {page_errors}")
        if http_errors:
            failures.append(f"http_errors: {http_errors}")

        for key in ("header_live_1440", "header_live_1280", "header_replay_1440", "header_replay_1280"):
            res = checks[key]
            for region in ("header", "strip"):
                if res[region]["overlaps"] or res[region]["clipped"]:
                    failures.append(f"{key}.{region} layout issue: {res[region]}")

        if not (checks["dag_graph"]["nodes"] >= 4 and checks["dag_graph"]["edges"] >= 3):
            failures.append(f"DAG counts too small: {checks['dag_graph']}")
        if not (checks["dag_graph"]["inspector"] and checks["dag_graph"]["inspector"]["hasBlocker"]):
            failures.append(f"DAG inspector check failed: {checks['dag_graph']}")
        if not (checks["blocked_queue_live"]["hasRetry"] and checks["blocked_queue_live"]["hasResume"]):
            failures.append(f"Blocked queue check failed: {checks['blocked_queue_live']}")
        if not (checks["bot_comms_live"]["bubbles"] >= 2 and checks["bot_comms_live"]["composerEnabled"]):
            failures.append(f"Bot comms check failed: {checks['bot_comms_live']}")
        if not all(checks["mission_control_live"].values()):
            failures.append(f"Mission Control check failed: {checks['mission_control_live']}")
        if not all(checks["replay_readonly"].values()):
            failures.append(f"Replay read-only check failed: {checks['replay_readonly']}")

        return {
            "ok": len(failures) == 0,
            "elapsed_s": round(time.monotonic() - t0, 2),
            "browser": browser_bin,
            "console_error_count": len(console_errors),
            "page_error_count": len(page_errors),
            "http_error_count": len(http_errors),
            "console_errors": console_errors,
            "page_errors": page_errors,
            "http_errors": http_errors,
            "checks": checks,
            "failures": failures,
        }
    finally:
        _kill_process_tree(chrome_proc)
        _kill_process_tree(vite_proc)
        uvicorn_server.should_exit = True
        with contextlib.suppress(Exception):
            await asyncio.wait_for(broker_task, timeout=5.0)
        shutil.rmtree(tmp_dir, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Real headless Chrome/Edge CDP dashboard E2E verifier.")
    parser.add_argument("--json", action="store_true", help="Output machine-readable JSON result.")
    args = parser.parse_args()

    result = asyncio.run(run_verification())
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        status = "PASS" if result["ok"] else "FAIL"
        print(f"[{status}] Dashboard Browser E2E ({result['elapsed_s']}s) via {result['browser']}")
        if result["failures"]:
            for err in result["failures"]:
                print(f"  - {err}")
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
