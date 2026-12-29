"""PR-6 live multi-agent coordination, concurrent iron+copper smelting, replay, UPS, and RSS verifier."""

from __future__ import annotations

import argparse
import asyncio
import ctypes
import json
import os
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

from factorio_bridge import FactorioAgentClient, FactorioApiError  # noqa: E402
from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.rcon_client import PriorityRconClient, load_rcon_config  # noqa: E402


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _get_process_rss_mb() -> float:
    """Measure current process resident set size (RSS) in MiB with zero external dependencies."""
    if os.name == "nt":
        from ctypes import wintypes

        class _ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetCurrentProcess.argtypes = []
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        kernel32.K32GetProcessMemoryInfo.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_ProcessMemoryCounters),
            wintypes.DWORD,
        ]
        kernel32.K32GetProcessMemoryInfo.restype = wintypes.BOOL

        counters = _ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        handle = kernel32.GetCurrentProcess()
        ok = kernel32.K32GetProcessMemoryInfo(
            handle,
            ctypes.byref(counters),
            counters.cb,
        )
        if not ok:
            err = ctypes.get_last_error()
            raise OSError(f"K32GetProcessMemoryInfo failed (winerror={err})")
        return counters.WorkingSetSize / (1024.0 * 1024.0)

    statm_path = pathlib.Path("/proc/self/statm")
    if statm_path.is_file():
        parts = statm_path.read_text(encoding="utf-8").split()
        if len(parts) >= 2:
            pages = int(parts[1])
            page_size = os.sysconf("SC_PAGE_SIZE")
            return (pages * page_size) / (1024.0 * 1024.0)

    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return usage / (1024.0 * 1024.0)
    return usage / 1024.0


class _EmbeddedBridgeServer:
    """Runs the real FastAPI broker inside uvicorn on a background thread."""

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


async def _find_resource_patch(
    client: FactorioAgentClient,
    agent_id: str,
    resource: str,
) -> dict[str, Any]:
    centers: tuple[tuple[float | None, float | None], ...] = (
        (None, None),
        (48.0, 0.0),
        (-48.0, 0.0),
        (0.0, 48.0),
        (0.0, -48.0),
    )
    for cx, cy in centers:
        res = await client.scan_resources(
            agent_id,
            radius=64.0,
            resource=resource,
            limit=10,
            x=cx,
            y=cy,
            thought=f"Scanning for {resource}",
        )
        patches = res["data"]["patches"]
        if patches:
            return patches[0]
    raise RuntimeError(f"No '{resource}' patch found within extended bounded scan around origin")


async def _find_drill_and_furnace_pair(
    client: FactorioAgentClient,
    agent_id: str,
    patch: dict[str, Any],
) -> tuple[tuple[float, float], str, tuple[float, float]] | None:
    bounds = patch["bounds"]
    anchor_x = int(round(patch["nearest_tile"]["x"]))
    anchor_y = int(round(patch["nearest_tile"]["y"]))
    cx = int(round(patch["center"]["x"]))
    cy = int(round(patch["center"]["y"]))

    candidates: list[tuple[int, int]] = []
    seen: set[tuple[int, int]] = set()
    for base_x, base_y in ((anchor_x, anchor_y), (cx, cy)):
        for r in range(0, 8):
            for dx in range(-r, r + 1):
                for dy in range(-r, r + 1):
                    px, py = base_x + dx, base_y + dy
                    if (px, py) in seen:
                        continue
                    if (
                        bounds["min_x"] - 1 <= px <= bounds["max_x"] + 1
                        and bounds["min_y"] - 1 <= py <= bounds["max_y"] + 1
                    ):
                        seen.add((px, py))
                        candidates.append((px, py))

    dir_offsets: tuple[tuple[str, int, int], ...] = (
        ("east", 2, 0),
        ("west", -2, 0),
        ("south", 0, 2),
        ("north", 0, -2),
    )

    for px, py in candidates[:45]:
        drill_check = (
            await client.check_placement(
                agent_id,
                "burner-mining-drill",
                float(px),
                float(py),
                direction="north",
            )
        )["data"]
        if not drill_check.get("can_place"):
            continue
        for direction, ox, oy in dir_offsets:
            fx, fy = float(px + ox), float(py + oy)
            furnace_check = (
                await client.check_placement(
                    agent_id,
                    "stone-furnace",
                    fx,
                    fy,
                    direction="north",
                )
            )["data"]
            if furnace_check.get("can_place"):
                return (float(px), float(py)), direction, (fx, fy)
    return None


def _patch_zone_area(patch: dict[str, Any], pad: float = 2.0) -> dict[str, dict[str, float]]:
    bounds = patch["bounds"]
    min_x = float(bounds["min_x"]) - pad
    min_y = float(bounds["min_y"]) - pad
    max_x = float(bounds["max_x"]) + pad
    max_y = float(bounds["max_y"]) + pad
    if max_x <= min_x:
        max_x = min_x + 4.0
    if max_y <= min_y:
        max_y = min_y + 4.0
    return {
        "left_top": {"x": round(min_x, 1), "y": round(min_y, 1)},
        "right_bottom": {"x": round(max_x, 1), "y": round(max_y, 1)},
    }


def _boxes_overlap(a: dict[str, dict[str, float]], b: dict[str, dict[str, float]]) -> bool:
    return (
        a["left_top"]["x"] < b["right_bottom"]["x"]
        and a["right_bottom"]["x"] > b["left_top"]["x"]
        and a["left_top"]["y"] < b["right_bottom"]["y"]
        and a["right_bottom"]["y"] > b["left_top"]["y"]
    )


async def _smelt_worker(
    client: FactorioAgentClient,
    agent_id: str,
    *,
    ore_name: str,
    plate_name: str,
    ore_patch: dict[str, Any],
    coal_target: dict[str, float],
    target_plates: int = 10,
) -> dict[str, Any]:
    bot = client.agent(agent_id)

    # 1. Walk to coal and mine 8 coal
    await bot.move_to(
        coal_target["x"],
        coal_target["y"],
        radius=1.8,
        timeout_s=35.0,
        thought=f"Walking to coal ({plate_name})",
    )
    mine_coal = await bot.mine_nearest(
        resource="coal",
        count=8,
        timeout_s=35.0,
        thought="Mining coal for smelting",
    )
    assert mine_coal["data"]["status"] == "completed", f"{agent_id} coal mining failed: {mine_coal}"

    # 2. Walk to assigned ore patch
    await bot.move_to(
        ore_patch["nearest_tile"]["x"],
        ore_patch["nearest_tile"]["y"],
        radius=2.0,
        timeout_s=35.0,
        thought=f"Heading to {ore_name}",
    )

    pair = await _find_drill_and_furnace_pair(client, agent_id, ore_patch)
    assert pair is not None, f"{agent_id} could not find drill+furnace pair on {ore_name}"
    (dx, dy), drill_dir, (fx, fy) = pair

    mid_x = (dx + fx) / 2.0
    mid_y = (dy + fy) / 2.0
    await bot.move_to(mid_x, mid_y, radius=4.0, timeout_s=25.0, thought=f"Moving to {ore_name} site")

    # 3. Place burner-mining-drill + stone-furnace
    drill = (
        await bot.place_entity(
            "burner-mining-drill",
            dx,
            dy,
            direction=drill_dir,  # type: ignore[arg-type]
            thought=f"Placing {ore_name} drill",
        )
    )["data"]
    drill_unit = int(drill["unit_number"])

    furnace = (
        await bot.place_entity(
            "stone-furnace",
            fx,
            fy,
            direction="north",
            thought=f"Placing {plate_name} furnace",
        )
    )["data"]
    furnace_unit = int(furnace["unit_number"])

    # 4. Fuel drill and furnace with coal
    await bot.insert_items("coal", count=4, unit_number=drill_unit, inventory="fuel", thought="Fueling drill")
    await bot.insert_items("coal", count=4, unit_number=furnace_unit, inventory="fuel", thought="Fueling furnace")

    # 5. Wait until target_plates produced in LuaFlowStatistics
    produced = 0
    deadline = time.monotonic() + 110.0
    while time.monotonic() < deadline:
        await bot.wait_ticks(ticks=180, timeout_s=12.0, thought=f"Smelting {plate_name}")
        tel = await client.get_telemetry(fresh=True)
        produced = int(tel.get("production", {}).get("items_produced_total", {}).get(plate_name, 0))
        if produced >= target_plates:
            break

    assert produced >= target_plates, f"{agent_id}: expected >= {target_plates} {plate_name}, got {produced}"
    return {
        "agent_id": agent_id,
        "plate": plate_name,
        "produced_total": produced,
        "drill_unit": drill_unit,
        "furnace_unit": furnace_unit,
    }


async def _scout_worker(client: FactorioAgentClient, agent_id: str) -> dict[str, Any]:
    scout = client.agent(agent_id)
    await scout.say("Scout online, mapping perimeter.")
    waypoints = ((6.0, 6.0), (-6.0, 6.0))
    visited = 0
    for wx, wy in waypoints:
        chk = (await scout.check_placement("wooden-chest", wx, wy))["data"]
        tx, ty = wx, wy
        if not chk.get("can_place") and chk.get("nearest_valid_position"):
            tx = float(chk["nearest_valid_position"]["x"])
            ty = float(chk["nearest_valid_position"]["y"])
        await scout.move_to(tx, ty, radius=2.0, timeout_s=25.0, thought="Scouting perimeter")
        await scout.scan_resources(radius=48.0, limit=5, thought="Scanning perimeter")
        visited += 1
    await scout.say("Perimeter scout complete.")
    return {"agent_id": agent_id, "waypoints_visited": visited}


async def _cleanup_agents_and_reservations(
    client: FactorioAgentClient,
    agent_ids: Sequence[str],
) -> None:
    try:
        reservations = await client.list_reservations()
        for res in reservations:
            try:
                await client.release_reservation(res["reservation_id"])
            except FactorioApiError:
                pass
    except FactorioApiError:
        pass

    try:
        existing = {a["id"] for a in await client.list_agents()}
        for aid in agent_ids:
            if aid in existing:
                try:
                    await client.remove_agent(aid)
                except FactorioApiError:
                    pass
    except FactorioApiError:
        pass


async def _run_async_verification(
    *,
    base_url: str,
    runs_dir: pathlib.Path,
    perf_seconds: float,
    min_ups: float,
    max_rss_growth_mb: float,
    embedded: bool = True,
) -> dict[str, Any]:
    agent_ids = ("eng-1", "eng-1-scout", "eng-2")
    report: dict[str, Any] = {"checks": {}}

    async with FactorioAgentClient(base_url, timeout_s=60.0) as client:
        await _cleanup_agents_and_reservations(client, agent_ids)
        try:
            health = await client.get_health()
            run_id = str(health["run_id"])
            report["run_id"] = run_id

            # 1. Spawn coordinator eng-1, sub-agent eng-1-scout, and engineer eng-2
            await client.spawn_agent("eng-1", role="coordinator", starter_kit="freeplay")
            await client.spawn_agent(
                "eng-1-scout",
                parent_agent_id="eng-1",
                role="scout",
                starter_kit="empty",
                position={"x": 2.0, "y": 2.0},
            )
            await client.spawn_agent(
                "eng-2",
                role="engineer",
                starter_kit="freeplay",
                position={"x": -2.0, "y": 2.0},
            )
            print("[STEP 1] Spawned eng-1 (coordinator), eng-1-scout (child of eng-1), and eng-2 (engineer)")

            # 2. Scan patches and reserve non-overlapping strict zones
            coal_patch = await _find_resource_patch(client, "eng-1", "coal")
            iron_patch = await _find_resource_patch(client, "eng-1", "iron-ore")
            copper_patch = await _find_resource_patch(client, "eng-2", "copper-ore")

            iron_area = _patch_zone_area(iron_patch, pad=2.0)
            copper_area = _patch_zone_area(copper_patch, pad=2.0)
            if _boxes_overlap(iron_area, copper_area):
                iron_area = _patch_zone_area(iron_patch, pad=0.0)
                copper_area = _patch_zone_area(copper_patch, pad=0.0)
            assert not _boxes_overlap(iron_area, copper_area), "Iron and copper zones overlap"

            res_iron = await client.create_reservation(
                "eng-1",
                label="Iron Smelting",
                area=iron_area,
                task_key="smelt-iron",
                strict=True,
                ttl_s=300.0,
            )
            res_copper = await client.create_reservation(
                "eng-2",
                label="Copper Smelting",
                area=copper_area,
                task_key="smelt-copper",
                strict=True,
                ttl_s=300.0,
            )
            assert res_iron["conflicts"] == [], f"Unexpected iron conflict: {res_iron}"
            assert res_copper["conflicts"] == [], f"Unexpected copper conflict: {res_copper}"
            res_iron_id = res_iron["reservation"]["reservation_id"]
            res_copper_id = res_copper["reservation"]["reservation_id"]

            # Deliberate strict-conflict enforcement probe
            conflict_rejected = False
            try:
                await client.create_reservation(
                    "eng-1-scout",
                    label="Conflict Probe",
                    area=iron_area,
                    strict=False,
                )
            except FactorioApiError as exc:
                conflict_rejected = exc.status_code == 409 and exc.code == "RESERVATION_CONFLICT"
            assert conflict_rejected, "Expected strict zone conflict to be rejected with HTTP 409 RESERVATION_CONFLICT"

            # Announce zones with say + add_chart_tag
            say1 = await client.say("eng-1", "Claimed Iron Smelting zone (strict)")
            say2 = await client.say("eng-2", "Claimed Copper Smelting zone (strict)")
            tag1 = await client.add_chart_tag(
                "eng-1",
                iron_patch["center"]["x"],
                iron_patch["center"]["y"],
                text="Iron Smelting",
                icon="iron-plate",
            )
            tag2 = await client.add_chart_tag(
                "eng-2",
                copper_patch["center"]["x"],
                copper_patch["center"]["y"],
                text="Copper Smelting",
                icon="copper-plate",
            )
            assert say1["data"]["spoken"] is True and say2["data"]["spoken"] is True, (
                f"say failed: say1={say1}, say2={say2}"
            )
            assert isinstance(tag1["data"]["tag_number"], int) and tag1["data"]["tag_number"] >= 0, (
                f"Unexpected tag1 response: {tag1}"
            )
            assert isinstance(tag2["data"]["tag_number"], int) and tag2["data"]["tag_number"] >= 0, (
                f"Unexpected tag2 response: {tag2}"
            )

            report["checks"]["coordination"] = {
                "ok": True,
                "iron_reservation_id": res_iron_id,
                "copper_reservation_id": res_copper_id,
                "conflicts": 0,
                "strict_conflict_probe_rejected": conflict_rejected,
                "chart_tags": [tag1["data"]["tag_number"], tag2["data"]["tag_number"]],
            }
            print("[STEP 2] Reserved non-overlapping strict zones (0 conflicts), verified 409 strict probe, said & tagged map")

            # 3. Concurrent iron smelting (eng-1), copper smelting (eng-2), and scouting (eng-1-scout)
            iron_res, copper_res, scout_res = await asyncio.gather(
                _smelt_worker(
                    client,
                    "eng-1",
                    ore_name="iron-ore",
                    plate_name="iron-plate",
                    ore_patch=iron_patch,
                    coal_target=coal_patch["nearest_tile"],
                    target_plates=10,
                ),
                _smelt_worker(
                    client,
                    "eng-2",
                    ore_name="copper-ore",
                    plate_name="copper-plate",
                    ore_patch=copper_patch,
                    coal_target=coal_patch["center"],
                    target_plates=10,
                ),
                _scout_worker(client, "eng-1-scout"),
            )

            tel_after_smelt = await client.get_telemetry(fresh=True)
            prod_totals = tel_after_smelt.get("production", {}).get("items_produced_total", {})
            iron_produced = int(prod_totals.get("iron-plate", 0))
            copper_produced = int(prod_totals.get("copper-plate", 0))
            agents_by_id = {a["id"]: a for a in tel_after_smelt.get("agents", [])}

            eng1_owned = int(agents_by_id["eng-1"].get("owned_entities", 0))
            eng2_owned = int(agents_by_id["eng-2"].get("owned_entities", 0))
            assert iron_produced >= 10, f"iron-plate produced {iron_produced} < 10"
            assert copper_produced >= 10, f"copper-plate produced {copper_produced} < 10"
            assert eng1_owned > 0 and eng2_owned > 0, (
                f"Expected distinct owned_entities > 0 for both agents, got eng-1={eng1_owned}, eng-2={eng2_owned}"
            )
            assert agents_by_id["eng-1-scout"].get("parent_agent_id") == "eng-1"

            report["checks"]["concurrent_smelting"] = {
                "ok": True,
                "iron_plate_produced": iron_produced,
                "copper_plate_produced": copper_produced,
                "eng1_owned_entities": eng1_owned,
                "eng2_owned_entities": eng2_owned,
                "eng1_stats": agents_by_id["eng-1"]["stats"],
                "eng2_stats": agents_by_id["eng-2"]["stats"],
                "scout_waypoints": scout_res["waypoints_visited"],
                "iron_worker": iron_res,
                "copper_worker": copper_res,
            }
            print(
                f"[STEP 3] Concurrent smelting PASS: iron-plate={iron_produced} (>=10), "
                f"copper-plate={copper_produced} (>=10), owned_entities eng-1={eng1_owned}, eng-2={eng2_owned}"
            )

            # 4. Sustained multi-agent perf & bridge RSS window
            start_tel = await client.get_telemetry(fresh=True)
            start_tick = int(start_tel["tick"])
            rss_start_mb = _get_process_rss_mb()
            t0 = time.monotonic()
            patrol_targets = [
                (iron_patch["nearest_tile"]["x"], iron_patch["nearest_tile"]["y"]),
                (copper_patch["nearest_tile"]["x"], copper_patch["nearest_tile"]["y"]),
                (0.0, 4.0),
                (4.0, 0.0),
            ]
            step_idx = 0
            while (time.monotonic() - t0) < perf_seconds:
                remaining = perf_seconds - (time.monotonic() - t0)
                if remaining <= 0.5:
                    break
                tx, ty = patrol_targets[step_idx % len(patrol_targets)]
                step_idx += 1
                try:
                    await client.move_to(
                        "eng-1-scout",
                        tx,
                        ty,
                        radius=2.5,
                        await_completion=False,
                        thought="Perf patrol",
                    )
                except FactorioApiError:
                    pass
                if step_idx % 5 == 0:
                    await client.renew_reservation(res_iron_id, ttl_s=300.0)
                    await client.renew_reservation(res_copper_id, ttl_s=300.0)
                await client.get_telemetry(fresh=False)
                await asyncio.sleep(min(1.0, max(0.1, perf_seconds - (time.monotonic() - t0))))

            end_tel = await client.get_telemetry(fresh=True)
            elapsed = time.monotonic() - t0
            end_tick = int(end_tel["tick"])
            ups = (end_tick - start_tick) / elapsed if elapsed > 0 else 0.0
            rss_end_mb = _get_process_rss_mb()
            rss_growth_mb = rss_end_mb - rss_start_mb

            assert ups >= min_ups, f"UPS dropped below threshold: {ups:.2f} < {min_ups}"
            assert rss_growth_mb < max_rss_growth_mb, (
                f"Bridge RSS growth {rss_growth_mb:.2f} MB >= {max_rss_growth_mb:.2f} MB"
            )
            report["checks"]["sustained_perf"] = {
                "ok": True,
                "duration_s": round(elapsed, 2),
                "tick_start": start_tick,
                "tick_end": end_tick,
                "ups": round(ups, 2),
                "rss_scope": "embedded_broker_process" if embedded else "verifier_client_process",
                "rss_start_mb": round(rss_start_mb, 2),
                "rss_end_mb": round(rss_end_mb, 2),
                "rss_growth_mb": round(rss_growth_mb, 2),
            }
            print(
                f"[STEP 4] Sustained perf PASS ({elapsed:.1f}s): ups={ups:.2f} (>= {min_ups}), "
                f"rss_growth={rss_growth_mb:.2f} MB (< {max_rss_growth_mb} MB)"
            )

            # 5. Verify replayable runs/<run_id>.jsonl via /index & /events
            jsonl_path = runs_dir / f"{run_id}.jsonl"
            assert jsonl_path.is_file() and jsonl_path.stat().st_size > 0, f"Missing replay log {jsonl_path}"
            run_index = await client.get_run_index(run_id)
            for aid in agent_ids:
                assert aid in run_index["agents"], f"{aid} missing from run_index.agents: {run_index['agents']}"

            all_events: list[dict[str, Any]] = []
            cursor = 0
            while True:
                page = await client.get_run_events(run_id, after_seq=cursor, limit=500, stride=1)
                all_events.extend(page["events"])
                if not page["has_more"] or page["next_seq"] <= cursor:
                    break
                cursor = int(page["next_seq"])

            saw_reservation = any(ev["kind"] == "reservation" for ev in all_events)
            saw_say = any(
                ev["kind"] == "agent_action" and ev.get("payload", {}).get("action") == "say"
                for ev in all_events
            )
            saw_chart_tag = any(
                ev["kind"] == "agent_action" and ev.get("payload", {}).get("action") == "add_chart_tag"
                for ev in all_events
            )
            saw_scout_parent = any(
                ev.get("agent_id") == "eng-1-scout" and ev.get("parent_agent_id") == "eng-1"
                for ev in all_events
            )
            assert saw_reservation, "Replay log missing reservation event"
            assert saw_say, "Replay log missing say event"
            assert saw_chart_tag, "Replay log missing add_chart_tag event"
            assert saw_scout_parent, "Replay log missing eng-1-scout parent_agent_id='eng-1'"

            report["checks"]["replay_log"] = {
                "ok": True,
                "jsonl_path": str(jsonl_path),
                "size_bytes": jsonl_path.stat().st_size,
                "event_count": len(all_events),
                "agents": run_index["agents"],
                "saw_reservation": saw_reservation,
                "saw_say": saw_say,
                "saw_chart_tag": saw_chart_tag,
                "saw_scout_parent": saw_scout_parent,
            }
            print(
                f"[STEP 5] Replay log PASS: {jsonl_path.name} ({len(all_events)} events, "
                f"agents={run_index['agents']})"
            )
        finally:
            await _cleanup_agents_and_reservations(client, agent_ids)

    report["ok"] = True
    return report


def run_verification(
    *,
    env_path: pathlib.Path,
    bridge_url: str | None,
    skip_reset: bool,
    perf_seconds: float,
    min_ups: float,
    max_rss_growth_mb: float,
) -> dict[str, Any]:
    if not skip_reset:
        print("Resetting world to deterministic seed=424242...")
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
        return asyncio.run(
            _run_async_verification(
                base_url=target_url,
                runs_dir=runs_dir,
                perf_seconds=perf_seconds,
                min_ups=min_ups,
                max_rss_growth_mb=max_rss_growth_mb,
                embedded=server_ctx is not None,
            )
        )
    finally:
        if server_ctx is not None:
            server_ctx.__exit__(None, None, None)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify PR-6 multi-agent coordination, concurrent iron+copper smelting, replay, UPS, and RSS."
    )
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument("--bridge-url", default=None, help="Connect to an already-running broker URL.")
    parser.add_argument("--skip-reset", action="store_true", help="Do not reset the Factorio world before running.")
    parser.add_argument("--perf-seconds", type=float, default=120.0)
    parser.add_argument("--min-ups", type=float, default=55.0)
    parser.add_argument("--max-rss-growth-mb", type=float, default=20.0)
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
            min_ups=args.min_ups,
            max_rss_growth_mb=args.max_rss_growth_mb,
        )
    except Exception as exc:
        traceback.print_exc(file=sys.stderr)
        print(f"FAIL: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
