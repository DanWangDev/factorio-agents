"""PR-3 live gameplay and 4-agent pathfinding performance verification against Docker Factorio 2.1.28."""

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
    PRIORITY_TELEMETRY,
    PriorityRconClient,
    load_rcon_config,
)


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


def _post_action(
    http: httpx.Client,
    agent_id: str,
    action: str,
    payload: dict[str, Any],
    *,
    allow_error: bool = False,
) -> dict[str, Any]:
    resp = http.post(f"/api/agents/{agent_id}/actions/{action}", json=payload)
    body = resp.json()
    if not allow_error and (resp.status_code >= 400 or not body.get("ok")):
        raise RuntimeError(f"Action {action}({payload}) failed [{resp.status_code}]: {body}")
    return body


def _cleanup_agents(http: httpx.Client, names: Sequence[str]) -> None:
    resp = http.get("/api/agents")
    if resp.status_code != 200:
        return
    existing = {a["id"] for a in resp.json()}
    for name in names:
        if name in existing:
            http.delete(f"/api/agents/{name}")


async def _get_telemetry_snapshot(env_path: pathlib.Path) -> dict[str, Any]:
    async with PriorityRconClient(load_rcon_config(env_path)) as client:
        resp = await client.send_rpc("get_telemetry", priority=PRIORITY_TELEMETRY)
        if not resp.ok or not isinstance(resp.data, dict):
            raise RuntimeError(f"get_telemetry failed: {resp}")
        return resp.data


def _find_drill_and_furnace_pair(
    http: httpx.Client,
    agent_id: str,
    iron_patch: dict[str, Any],
) -> tuple[tuple[float, float], str, tuple[float, float]] | None:
    """Find a valid (drill_pos, direction, furnace_pos) where the drill feeds directly into the furnace."""
    bounds = iron_patch["bounds"]
    anchor_x = int(round(iron_patch["nearest_tile"]["x"]))
    anchor_y = int(round(iron_patch["nearest_tile"]["y"]))
    cx = int(round(iron_patch["center"]["x"]))
    cy = int(round(iron_patch["center"]["y"]))

    # Candidate drill centers around nearest_tile and patch center (2x2 entities snap cleanly on integer grids)
    candidates: list[tuple[int, int]] = []
    seen: set[tuple[int, int]] = set()
    for base_x, base_y in ((anchor_x, anchor_y), (cx, cy)):
        for r in range(0, 8):
            for dx in range(-r, r + 1):
                for dy in range(-r, r + 1):
                    px, py = base_x + dx, base_y + dy
                    if (px, py) in seen:
                        continue
                    if bounds["min_x"] - 1 <= px <= bounds["max_x"] + 1 and bounds["min_y"] - 1 <= py <= bounds["max_y"] + 1:
                        seen.add((px, py))
                        candidates.append((px, py))

    dir_offsets: tuple[tuple[str, int, int], ...] = (
        ("east", 2, 0),
        ("west", -2, 0),
        ("south", 0, 2),
        ("north", 0, -2),
    )

    for px, py in candidates[:45]:
        drill_check = _post_action(
            http,
            agent_id,
            "check_placement",
            {"name": "burner-mining-drill", "x": float(px), "y": float(py), "direction": "north"},
        )["data"]
        if not drill_check.get("can_place"):
            continue
        for direction, ox, oy in dir_offsets:
            fx, fy = float(px + ox), float(py + oy)
            furnace_check = _post_action(
                http,
                agent_id,
                "check_placement",
                {"name": "stone-furnace", "x": fx, "y": fy, "direction": "north"},
            )["data"]
            if furnace_check.get("can_place"):
                return (float(px), float(py)), direction, (fx, fy)
    return None


def _find_resource_patch(http: httpx.Client, agent_id: str, resource: str) -> dict[str, Any]:
    """Locate the nearest resource patch using bounded scan_resources (expanding search centers if needed)."""
    centers: tuple[tuple[float | None, float | None], ...] = (
        (None, None),
        (48.0, 0.0),
        (-48.0, 0.0),
        (0.0, 48.0),
        (0.0, -48.0),
    )
    for cx, cy in centers:
        payload: dict[str, Any] = {
            "radius": 64,
            "resource": resource,
            "limit": 10,
            "thought": f"Scanning for {resource}",
        }
        if cx is not None and cy is not None:
            payload["x"] = cx
            payload["y"] = cy
        res = _post_action(http, agent_id, "scan_resources", payload)
        patches = res["data"]["patches"]
        if patches:
            return patches[0]
    raise RuntimeError(f"No '{resource}' patch found within extended bounded scan around origin")


def _run_smelting_bot(http: httpx.Client, env_path: pathlib.Path) -> dict[str, Any]:
    """Run fair-play bot-1 from freeplay kit to >= 10 iron-plate in LuaFlowStatistics."""
    _cleanup_agents(http, ("bot-1",))
    spawn = http.post("/api/agents", json={"agent_id": "bot-1", "starter_kit": "freeplay"})
    assert spawn.status_code == 201, f"Failed to spawn bot-1: {spawn.text}"
    print("[STEP 1] Spawned bot-1 with freeplay starter kit")

    # 1. Scan resources
    coal_patch = _find_resource_patch(http, "bot-1", "coal")
    iron_patch = _find_resource_patch(http, "bot-1", "iron-ore")
    print(
        f"[STEP 2] Found coal at {coal_patch['nearest_tile']} (dist={coal_patch['distance']}) "
        f"and iron-ore at {iron_patch['nearest_tile']} (dist={iron_patch['distance']})"
    )

    # 2. Walk to coal patch and mine 8 coal
    _post_action(
        http,
        "bot-1",
        "move_to",
        {
            "x": coal_patch["nearest_tile"]["x"],
            "y": coal_patch["nearest_tile"]["y"],
            "radius": 1.5,
            "timeout_s": 30.0,
            "thought": "Walking to coal patch",
        },
    )
    mine_coal = _post_action(
        http,
        "bot-1",
        "mine_nearest",
        {"resource": "coal", "count": 8, "timeout_s": 30.0, "thought": "Mining coal"},
    )
    assert mine_coal["data"]["status"] == "completed", f"Coal mining did not complete: {mine_coal}"
    print(f"[STEP 3] Mined coal: {mine_coal['data'].get('result')}")

    # 3. Exercise craft_item (tests native begin_crafting + script-crafting fallback)
    craft_resp = _post_action(
        http,
        "bot-1",
        "craft_item",
        {"recipe": "iron-gear-wheel", "count": 1, "timeout_s": 15.0, "thought": "Crafting iron gear"},
    )
    assert craft_resp["data"]["status"] == "completed", f"craft_item failed: {craft_resp}"
    state_after_craft = http.get("/api/agents/bot-1/state").json()
    assert state_after_craft["inventory"].get("iron-gear-wheel", 0) >= 1
    assert state_after_craft["stats"]["crafted"] >= 1
    print(f"[STEP 4] Crafted iron-gear-wheel via mode={craft_resp['data'].get('result', {}).get('craft_mode')}")

    # 4. Walk to iron-ore patch and locate direct drill->furnace pair
    _post_action(
        http,
        "bot-1",
        "move_to",
        {
            "x": iron_patch["nearest_tile"]["x"],
            "y": iron_patch["nearest_tile"]["y"],
            "radius": 2.0,
            "timeout_s": 30.0,
            "thought": "Walking to iron patch",
        },
    )
    pair = _find_drill_and_furnace_pair(http, "bot-1", iron_patch)
    assert pair is not None, "Could not find unobstructed drill+furnace placement pair on iron patch"
    (dx, dy), drill_dir, (fx, fy) = pair

    # Move within build reach of both positions
    mid_x = (dx + fx) / 2.0
    mid_y = (dy + fy) / 2.0
    _post_action(
        http,
        "bot-1",
        "move_to",
        {"x": mid_x, "y": mid_y, "radius": 4.0, "timeout_s": 25.0, "thought": "Moving to build site"},
    )

    # 5. Place burner mining drill facing north, then rotate_entity to feed directly into stone furnace
    initial_dir = "south" if drill_dir == "north" else "north"
    drill = _post_action(
        http,
        "bot-1",
        "place_entity",
        {
            "name": "burner-mining-drill",
            "x": dx,
            "y": dy,
            "direction": initial_dir,
            "thought": "Placing burner drill",
        },
    )["data"]
    drill_unit = drill["unit_number"]
    rotated = _post_action(
        http,
        "bot-1",
        "rotate_entity",
        {"unit_number": drill_unit, "direction": drill_dir, "thought": "Aligning drill output"},
    )["data"]
    assert rotated["direction"] == drill_dir

    furnace = _post_action(
        http,
        "bot-1",
        "place_entity",
        {
            "name": "stone-furnace",
            "x": fx,
            "y": fy,
            "direction": "north",
            "thought": "Placing stone furnace",
        },
    )["data"]
    furnace_unit = furnace["unit_number"]
    print(f"[STEP 5] Placed drill #{drill_unit} ({dx},{dy} -> {drill_dir}) feeding furnace #{furnace_unit} ({fx},{fy})")

    # 6. Fuel both drill and furnace with mined coal
    _post_action(
        http,
        "bot-1",
        "insert_items",
        {"unit_number": drill_unit, "item": "coal", "count": 4, "inventory": "fuel", "thought": "Fueling drill"},
    )
    _post_action(
        http,
        "bot-1",
        "insert_items",
        {"unit_number": furnace_unit, "item": "coal", "count": 4, "inventory": "fuel", "thought": "Fueling furnace"},
    )

    # 7. Wait via wait_ticks and inspect_entity until >= 10 iron-plate produced in LuaFlowStatistics
    produced_plates = 0
    furnace_output = 0
    deadline = time.monotonic() + 90.0
    while time.monotonic() < deadline:
        _post_action(http, "bot-1", "wait_ticks", {"ticks": 180, "timeout_s": 10.0, "thought": "Smelting iron plates"})
        insp = _post_action(http, "bot-1", "inspect_entity", {"unit_number": furnace_unit})["data"]
        furnace_output = insp.get("inventories", {}).get("output", {}).get("iron-plate", 0)
        tel = asyncio.run(_get_telemetry_snapshot(env_path))
        produced_plates = int(tel.get("production", {}).get("items_produced_total", {}).get("iron-plate", 0))
        print(f"  smelting progress: produced_total={produced_plates}, furnace_output={furnace_output}")
        if produced_plates >= 10:
            break

    assert produced_plates >= 10, f"Expected >= 10 iron-plate produced, got {produced_plates}"

    # 8. Withdraw smelted plates with take_items
    taken = 0
    if furnace_output > 0:
        take_resp = _post_action(
            http,
            "bot-1",
            "take_items",
            {"unit_number": furnace_unit, "item": "iron-plate", "count": furnace_output, "inventory": "output"},
        )["data"]
        taken = int(take_resp.get("taken", 0))

    print(f"[PASS] fair_play_smelting: iron-plate produced_total={produced_plates} (>= 10), taken={taken}")
    return {
        "ok": True,
        "iron_plate_produced": produced_plates,
        "iron_plate_taken": taken,
        "drill_unit": drill_unit,
        "furnace_unit": furnace_unit,
        "craft_mode": craft_resp["data"].get("result", {}).get("craft_mode"),
    }


def _run_4agent_walk_perf(
    http: httpx.Client,
    env_path: pathlib.Path,
    *,
    duration_s: float,
    min_ups: float,
    max_path_resolve_s: float,
) -> dict[str, Any]:
    """Run 4 agents continuously pathfinding via request_path and measure UPS and path latency."""
    agent_ids = ("perf-1", "perf-2", "perf-3", "perf-4")
    _cleanup_agents(http, agent_ids)
    for idx, aid in enumerate(agent_ids):
        resp = http.post(
            "/api/agents",
            json={
                "agent_id": aid,
                "starter_kit": "empty",
                "position": {"x": float((idx - 1.5) * 4.0), "y": 0.0},
            },
        )
        assert resp.status_code == 201, f"Failed to spawn {aid}: {resp.text}"

    raw_waypoints = [
        (-10.0, -10.0),
        (10.0, -10.0),
        (10.0, 10.0),
        (-10.0, 10.0),
    ]
    waypoints: list[tuple[float, float]] = []
    for wx, wy in raw_waypoints:
        chk = _post_action(
            http,
            agent_ids[0],
            "check_placement",
            {"name": "wooden-chest", "x": wx, "y": wy, "direction": "north"},
        )["data"]
        if chk.get("can_place"):
            waypoints.append((wx, wy))
        elif chk.get("nearest_valid_position"):
            nvp = chk["nearest_valid_position"]
            waypoints.append((float(nvp["x"]), float(nvp["y"])))
        else:
            waypoints.append((0.0, 0.0))
    wp_idx = {aid: i for i, aid in enumerate(agent_ids)}
    active_tasks: dict[str, tuple[str, float, bool]] = {}  # aid -> (task_id, issued_mono, resolved)
    resolve_times_s: list[float] = []
    requests_issued = 0

    start_tel = asyncio.run(_get_telemetry_snapshot(env_path))
    start_tick = int(start_tel["tick"])
    t_start = time.monotonic()

    try:
        while (time.monotonic() - t_start) < duration_s:
            now = time.monotonic()
            for aid in agent_ids:
                current = active_tasks.get(aid)
                need_new = current is None
                if current is not None:
                    tid, issued_at, resolved = current
                    st = _post_action(http, aid, "get_task_status", {"task_id": tid})["data"]
                    status = st.get("status")
                    pstate = st.get("path_state")
                    if not resolved and (pstate == "walking" or status in ("completed", "failed")):
                        resolve_dt = time.monotonic() - issued_at
                        resolve_times_s.append(resolve_dt)
                        resolved = True
                        active_tasks[aid] = (tid, issued_at, True)
                    elif not resolved and (now - issued_at) > max_path_resolve_s:
                        raise RuntimeError(
                            f"Path request {tid} for {aid} failed to resolve within {max_path_resolve_s}s (state={st})"
                        )
                    if status in ("completed", "failed", "cancelled", "idle"):
                        need_new = True

                if need_new:
                    wi = wp_idx[aid] % len(waypoints)
                    gx, gy = waypoints[wi]
                    wp_idx[aid] += 1
                    started = _post_action(
                        http,
                        aid,
                        "move_to",
                        {"x": gx, "y": gy, "radius": 2.0, "await_completion": False},
                    )["data"]
                    requests_issued += 1
                    tid = started["task_id"]
                    already_done = started.get("status") == "completed"
                    if already_done:
                        resolve_times_s.append(0.0)
                    active_tasks[aid] = (tid, time.monotonic(), already_done)

            time.sleep(0.1)

        end_tel = asyncio.run(_get_telemetry_snapshot(env_path))
        elapsed = time.monotonic() - t_start
        end_tick = int(end_tel["tick"])
        tick_delta = end_tick - start_tick
        ups = tick_delta / elapsed if elapsed > 0 else 0.0
        max_resolve = max(resolve_times_s) if resolve_times_s else 0.0
        mean_resolve = (sum(resolve_times_s) / len(resolve_times_s)) if resolve_times_s else 0.0

        result = {
            "duration_s": round(elapsed, 2),
            "tick_start": start_tick,
            "tick_end": end_tick,
            "tick_delta": tick_delta,
            "ups": round(ups, 2),
            "requests_issued": requests_issued,
            "paths_resolved": len(resolve_times_s),
            "mean_resolve_s": round(mean_resolve, 3),
            "max_resolve_s": round(max_resolve, 3),
            "min_ups_ok": ups >= min_ups,
            "resolve_ok": max_resolve <= max_path_resolve_s and len(resolve_times_s) > 0,
        }
        assert result["min_ups_ok"], f"UPS below threshold: {result['ups']} < {min_ups}"
        assert result["resolve_ok"], f"Path resolve exceeded {max_path_resolve_s}s: {result}"
        print(
            f"[PASS] 4agent_walk_perf: {result['ups']} ticks/s (>= {min_ups}), "
            f"paths={result['paths_resolved']}, max_resolve={result['max_resolve_s']}s (<= {max_path_resolve_s}s)"
        )
        return result
    finally:
        _cleanup_agents(http, agent_ids)


def run_verification(
    *,
    env_path: pathlib.Path,
    bridge_url: str | None,
    skip_reset: bool,
    perf_seconds: float,
    skip_perf: bool,
    min_ups: float,
    max_path_resolve_s: float,
) -> dict[str, Any]:
    if not skip_reset:
        print("Resetting world to deterministic seed=424242...")
        reset_cmd = [sys.executable, str(REPO_ROOT / "scripts" / "reset_world.py"), "--env-file", str(env_path)]
        res = subprocess.run(reset_cmd, cwd=REPO_ROOT, check=False)
        if res.returncode != 0:
            raise RuntimeError(f"scripts/reset_world.py exited with {res.returncode}")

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
        with httpx.Client(base_url=target_url, timeout=45.0) as http:
            report["checks"]["smelting_bot"] = _run_smelting_bot(http, env_path)
            if not skip_perf:
                report["checks"]["walk_perf"] = _run_4agent_walk_perf(
                    http,
                    env_path,
                    duration_s=perf_seconds,
                    min_ups=min_ups,
                    max_path_resolve_s=max_path_resolve_s,
                )
            _cleanup_agents(http, ("bot-1",))
    finally:
        if server_ctx is not None:
            server_ctx.__exit__(None, None, None)

    report["ok"] = True
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Verify PR-3 fair-play smelting bot and 4-agent pathfinding perf.")
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument("--bridge-url", default=None, help="Connect to an already-running broker URL.")
    parser.add_argument("--skip-reset", action="store_true", help="Do not wipe/reset the Factorio world before running.")
    parser.add_argument("--perf-seconds", type=float, default=60.0)
    parser.add_argument("--min-ups", type=float, default=55.0)
    parser.add_argument("--max-path-resolve-s", type=float, default=2.0)
    parser.add_argument("--skip-perf", action="store_true")
    parser.add_argument("--json", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = run_verification(
            env_path=args.env_file,
            bridge_url=args.bridge_url,
            skip_reset=args.skip_reset,
            perf_seconds=args.perf_seconds,
            skip_perf=args.skip_perf,
            min_ups=args.min_ups,
            max_path_resolve_s=args.max_path_resolve_s,
        )
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
