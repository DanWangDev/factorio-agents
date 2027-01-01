"""PR-11 live end-to-end verification against Docker Factorio 2.1.28 + embedded FastAPI broker.

Verifies:
1. `map_seed` exposed in `/api/health` and `/api/telemetry`.
2. `scan_resources` returns `perimeter_clear_tiles`, `scan_water_edges` returns `inland_dir` & `inland_clear_depth`,
   and `scan_buildable_area` returns valid clear buildable parcels on real Factorio 2.1.28 terrain.
3. `BaseLayoutPlanner` computes 5 strictly pairwise-disjoint districts with 0 furnaces overlapping ore bounds
   and pole_trunk hops <= 7.0 on the live map.
4. `sync_mission_overlay` updates the Lua spectator HUD (`has_mission_overlay=True`, `mission_node_count >= 2`)
   via broker `POST /api/dag` and clears cleanly on `POST /api/reset`.
5. `complete_one_script_craft` crafting `lab` unlocks Factorio 2.1 `craft-item` trigger tech
   `automation-science-pack` when `steam-power` and `electronics` are researched.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import pathlib
import socket
import tempfile
import time
from typing import Any

import httpx
import uvicorn

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
import sys  # noqa: E402

if str(BRIDGE_SRC) not in sys.path:
    sys.path.insert(0, str(BRIDGE_SRC))

from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.dag import DagSnapshot, DoneRule, MilestoneNode, RuntimeBlocker  # noqa: E402
from factorio_bridge.layout import (  # noqa: E402
    DEFAULT_CLEARANCE_MARGIN,
    BaseLayoutPlanner,
    aabb_clearance_ok,
    furnace_overlaps_ore,
)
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
        self._task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> _EmbeddedBridgeServer:
        self._task = asyncio.create_task(self._server.serve())
        deadline = time.monotonic() + 25.0
        async with httpx.AsyncClient(timeout=2.0) as client:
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


async def run_verification(env_path: pathlib.Path) -> dict[str, Any]:
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="pr11_verify_") as tmp_dir:
        runs_dir = pathlib.Path(tmp_dir) / "runs"
        async with _EmbeddedBridgeServer(env_path, runs_dir) as server:
            async with httpx.AsyncClient(base_url=server.base_url, timeout=30.0) as client:
                health = (await client.get("/api/health")).json()
                assert health["rcon_ok"] is True, f"RCON unhealthy: {health}"
                map_seed = health.get("map_seed")
                assert isinstance(map_seed, int), f"Expected integer map_seed in /api/health, got {health}"

                tel = (await client.get("/api/telemetry?fresh=true")).json()
                assert tel.get("map_seed") == map_seed, f"Telemetry map_seed mismatch: {tel.get('map_seed')} vs {map_seed}"

                agent_id = "pr11-probe"
                # Ensure clean probe agent
                await client.delete(f"/api/agents/{agent_id}")
                spawn_resp = await client.post(
                    "/api/agents",
                    json={"agent_id": agent_id, "role": "scout", "starter_kit": "empty", "position": {"x": 0.0, "y": 0.0}},
                )
                assert spawn_resp.status_code == 201, spawn_resp.text

                try:
                    # 1. Scan resources (perimeter_clear_tiles), water edges (inland_dir/depth), and buildable parcels
                    res_map: dict[str, Any] = {}
                    for rname in ("iron-ore", "copper-ore", "coal", "stone"):
                        r = await client.post(
                            f"/api/agents/{agent_id}/actions/scan_resources",
                            json={"radius": 64.0, "resource": rname, "limit": 3},
                        )
                        assert r.status_code == 200, r.text
                        patches = r.json()["data"].get("patches") or []
                        if patches:
                            res_map[rname] = patches[0]

                    assert "iron-ore" in res_map and "copper-ore" in res_map, f"Missing core patches: {list(res_map)}"
                    assert len(res_map["iron-ore"].get("perimeter_clear_tiles") or []) > 0, "Missing perimeter_clear_tiles"

                    we_resp = await client.post(
                        f"/api/agents/{agent_id}/actions/scan_water_edges",
                        json={"radius": 64.0, "limit": 8},
                    )
                    assert we_resp.status_code == 200, we_resp.text
                    water_edges = we_resp.json()["data"].get("placements") or []
                    assert len(water_edges) > 0, "Expected at least 1 water edge placement"
                    assert water_edges[0].get("inland_dir") in ("north", "east", "south", "west")
                    assert isinstance(water_edges[0].get("inland_clear_depth"), int)

                    ba_resp = await client.post(
                        f"/api/agents/{agent_id}/actions/scan_buildable_area",
                        json={"radius": 36.0, "width": 8, "height": 8, "avoid_resources": True, "max_results": 6},
                    )
                    assert ba_resp.status_code == 200, ba_resp.text
                    parcels = ba_resp.json()["data"].get("candidates") or []
                    assert len(parcels) > 0, "Expected clear buildable candidates"

                    # 2. Run BaseLayoutPlanner on real live terrain and assert all geometric invariants
                    planner = BaseLayoutPlanner(clearance_margin=DEFAULT_CLEARANCE_MARGIN)
                    plan = planner.plan(
                        resources=res_map,
                        water_edges=water_edges,
                        buildable_parcels=parcels,
                    )
                    names = ["depot", "iron", "copper", "power", "science"]
                    for i, a in enumerate(names):
                        for b in names[i + 1 :]:
                            assert aabb_clearance_ok(
                                plan.districts[a].area,
                                plan.districts[b].area,
                                margin=DEFAULT_CLEARANCE_MARGIN,
                            ), f"Live layout districts {a} & {b} collided!"
                    for fp in plan.iron.furnace_positions:
                        assert not furnace_overlaps_ore(fp, plan.iron.ore_bounds), f"Iron furnace {fp} overlapped ore!"
                    for fp in plan.copper.furnace_positions:
                        assert not furnace_overlaps_ore(fp, plan.copper.ore_bounds), f"Copper furnace {fp} overlapped ore!"
                    max_hop = max(
                        math.hypot(b.x - a.x, b.y - a.y)
                        for a, b in zip(plan.pole_trunk, plan.pole_trunk[1:], strict=False)
                    )
                    assert max_hop <= 7.0, f"Pole trunk max hop {max_hop:.2f} > 7.0"

                    # 3. Publish DAG with DEGRADED node -> verify sync_mission_overlay in Lua HUD
                    dag_snap = DagSnapshot(
                        goal="PR-11 Live Mission HUD Verification",
                        preset="green_science",
                        mode="heuristic",
                        map_seed=map_seed,
                        runner_state="running",
                        dag_version=1,
                        tick=health["tick"],
                        nodes=[
                            MilestoneNode(id="M0_recon", title="Recon", status="DONE"),
                            MilestoneNode(
                                id="M1_iron",
                                title="Iron Row",
                                status="DEGRADED",
                                assigned_agent_id=agent_id,
                                degraded_reason="Test blocker",
                                blocker=RuntimeBlocker(code="PATH_NOT_FOUND", message="Test blocker", agent_id=agent_id),
                                done_rule=DoneRule(kind="owned_entities", entity_names=["stone-furnace"], min_value=2),
                            ),
                        ],
                        status_counts={"DONE": 1, "DEGRADED": 1},
                    )
                    dag_resp = await client.post("/api/dag", json=dag_snap.model_dump())
                    assert dag_resp.status_code == 200, dag_resp.text

                    ov_rpc = await server.broker.rcon.send_rpc("check_overlays")
                    ov_data = ov_rpc.data if isinstance(ov_rpc.data, dict) else {}
                    assert ov_data.get("has_mission_overlay") is True, f"Mission overlay missing: {ov_data}"
                    assert ov_data.get("mission_node_count") == 2, f"Unexpected mission node count: {ov_data}"

                    # 4. Live Factorio 2.1 script-craft trigger verification: crafting lab unlocks automation-science-pack
                    # Prepare prerequisite techs & exact lab ingredients via single-socket test fixture command
                    agent_st = (await client.get(f"/api/agents/{agent_id}/state")).json()
                    probe_unit = int(agent_st.get("unit_number") or 0)
                    setup_lua = (
                        'local f=game.forces["player"]; '
                        'f.technologies["steam-power"].researched=true; '
                        'f.technologies["electronics"].researched=true; '
                        'f.technologies["automation-science-pack"].researched=false; '
                        'local s=game.surfaces["nauvis"]; '
                        'local chars=s.find_entities_filtered({type="character",force="player"}); '
                        'local target=nil; '
                        f'for _,c in ipairs(chars) do if c.valid and ({probe_unit}==0 or c.unit_number=={probe_unit}) then target=c; break end end; '
                        'if not target then target=chars[1] end; '
                        'assert(target and target.valid, "probe character not found"); '
                        'local inv=target.get_main_inventory(); '
                        'inv.insert({name="electronic-circuit",count=10}); '
                        'inv.insert({name="iron-gear-wheel",count=10}); '
                        'inv.insert({name="transport-belt",count=4}); '
                        'rcon.print("SETUP_OK")'
                    )
                    setup_out = await server.broker.rcon.execute_sc(setup_lua)
                    assert "SETUP_OK" in setup_out, f"Lab trigger setup failed: {setup_out}"

                    craft_resp = await client.post(
                        f"/api/agents/{agent_id}/actions/craft_item",
                        json={"recipe": "lab", "count": 1, "await_completion": True, "timeout_s": 30.0},
                    )
                    assert craft_resp.status_code == 200, craft_resp.text

                    tel_after = (await client.get("/api/telemetry?fresh=true")).json()
                    completed_techs = tel_after.get("research", {}).get("completed_technologies") or []
                    assert "automation-science-pack" in completed_techs, (
                        f"Expected script-craft of lab to unlock automation-science-pack! completed={completed_techs}"
                    )

                    # 5. Runner status & broker reset clears mission overlay
                    runner_status = (await client.get("/api/swarm/runner")).json()
                    assert runner_status["state"] == "idle"
                    reset_resp = await client.post("/api/reset")
                    assert reset_resp.status_code == 200
                    ov_after_reset = (await server.broker.rcon.send_rpc("check_overlays")).data or {}
                    assert ov_after_reset.get("has_mission_overlay") is False, f"Overlay not cleared: {ov_after_reset}"

                    return {
                        "ok": True,
                        "factorio_version": health["factorio_version"],
                        "active_mods": health["active_mods"],
                        "map_seed": map_seed,
                        "iron_perimeter_clear_tiles": len(res_map["iron-ore"].get("perimeter_clear_tiles") or []),
                        "water_edges_found": len(water_edges),
                        "first_water_inland": {
                            "direction": water_edges[0]["direction"],
                            "inland_dir": water_edges[0]["inland_dir"],
                            "inland_clear_depth": water_edges[0]["inland_clear_depth"],
                        },
                        "buildable_parcels_found": len(parcels),
                        "layout_districts": sorted(plan.districts.keys()),
                        "pole_trunk_hops": len(plan.pole_trunk) - 1,
                        "pole_trunk_max_hop": round(max_hop, 2),
                        "mission_overlay_verified": True,
                        "script_craft_lab_unlocked_red_science": True,
                        "elapsed_s": round(time.monotonic() - started, 2),
                    }
                finally:
                    await client.delete(f"/api/agents/{agent_id}")


def main() -> int:
    parser = argparse.ArgumentParser(description="PR-11 live Factorio 2.1.28 control-plane & terrain verification")
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    result = asyncio.run(run_verification(args.env_file))
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(f"PR-11 live verification PASSED in {result['elapsed_s']}s (seed={result['map_seed']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
