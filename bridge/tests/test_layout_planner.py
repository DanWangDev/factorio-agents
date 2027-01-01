"""PR-11 unit tests: deterministic 5-district BaseLayoutPlanner invariants and DAG entity_names/RuntimeBlocker."""

from __future__ import annotations

import math
from typing import Any

import pytest

from factorio_bridge.actions import (
    BuildableParcel,
    Direction,
    ParcelArea,
    PatchBounds,
    ResourcePatch,
    WaterEdgePlacement,
)
from factorio_bridge.dag import (
    DagSnapshot,
    DoneRule,
    InvariantRule,
    MilestoneDagReconciler,
    MilestoneNode,
    RuntimeBlocker,
)
from factorio_bridge.layout import (
    DEFAULT_CLEARANCE_MARGIN,
    SMALL_POLE_SUPPLY_HALF,
    BaseLayoutPlanner,
    aabb_clearance_ok,
    furnace_overlaps_ore,
)
from factorio_bridge.models import Position


def _make_patch(resource: str, cx: float, cy: float, half: float = 5.0) -> ResourcePatch:
    return ResourcePatch(
        resource=resource,
        center=Position(x=cx, y=cy),
        nearest_tile=Position(x=cx - half + 0.5, y=cy),
        distance=math.hypot(cx, cy),
        tile_count=100,
        total_amount=100_000,
        bounds=PatchBounds(min_x=cx - half, min_y=cy - half, max_x=cx + half, max_y=cy + half),
        perimeter_clear_tiles=[
            Position(x=cx + half + 2.5, y=cy),
            Position(x=cx - half - 2.5, y=cy),
            Position(x=cx, y=cy + half + 2.5),
            Position(x=cx, y=cy - half - 2.5),
        ],
    )


def _make_water_edge(px: float, py: float, direction: Direction, depth: int = 10) -> WaterEdgePlacement:
    vecs: dict[Direction, tuple[float, float, Direction]] = {
        "north": (0.0, 1.0, "south"),
        "south": (0.0, -1.0, "north"),
        "east": (-1.0, 0.0, "west"),
        "west": (1.0, 0.0, "east"),
    }
    ox, oy, inland = vecs[direction]
    return WaterEdgePlacement(
        position=Position(x=px, y=py),
        direction=direction,
        distance=math.hypot(px, py),
        output_position=Position(x=px + ox, y=py + oy),
        inland_dir=inland,
        inland_clear_depth=depth,
    )


def _boiler_water_ports(bx: float, by: float, bdir: Direction) -> set[tuple[float, float]]:
    if bdir == "north":
        return {(round(bx - 2.0, 2), round(by + 0.5, 2)), (round(bx + 2.0, 2), round(by + 0.5, 2))}
    if bdir == "south":
        return {(round(bx + 2.0, 2), round(by - 0.5, 2)), (round(bx - 2.0, 2), round(by - 0.5, 2))}
    if bdir == "east":
        return {(round(bx - 0.5, 2), round(by - 2.0, 2)), (round(bx - 0.5, 2), round(by + 2.0, 2))}
    return {(round(bx + 0.5, 2), round(by + 2.0, 2)), (round(bx + 0.5, 2), round(by - 2.0, 2))}


SYNTHETIC_MAPS: list[tuple[str, dict[str, Any]]] = [
    ("seed424242_like_west_shore", {"iron": (33.5, 28.5), "copper": (-41.5, 25.5), "coal": (23.0, -53.0), "water": (-34.5, -25.5, "west")}),
    ("north_shore_compact", {"iron": (20.5, 18.5), "copper": (-22.5, 16.5), "coal": (2.5, 34.5), "water": (-4.5, -28.5, "north")}),
    ("south_shore_spread", {"iron": (-28.5, -24.5), "copper": (30.5, -20.5), "coal": (0.5, -45.5), "water": (8.5, 32.5, "south")}),
    ("east_shore_adjacent_ores", {"iron": (-18.5, -14.5), "copper": (-18.5, 6.5), "coal": (-38.5, -4.5), "water": (28.5, 0.5, "east")}),
    ("iron_copper_very_close", {"iron": (14.5, 0.5), "copper": (14.5, 16.5), "coal": (-20.5, -18.5), "water": (-30.5, 12.5, "west")}),
    ("all_north_quadrant", {"iron": (18.5, -22.5), "copper": (-18.5, -22.5), "coal": (0.5, -40.5), "water": (0.5, 25.5, "south")}),
    ("all_south_quadrant", {"iron": (24.5, 26.5), "copper": (-24.5, 26.5), "coal": (0.5, 42.5), "water": (0.5, -26.5, "north")}),
    ("tight_origin_ores", {"iron": (10.5, 10.5), "copper": (-10.5, -10.5), "coal": (12.5, -12.5), "water": (-26.5, 14.5, "west")}),
    ("east_shore_south_ores", {"iron": (8.5, 30.5), "copper": (-22.5, 28.5), "coal": (-6.5, -24.5), "water": (32.5, -8.5, "east")}),
    ("west_shore_far_water", {"iron": (35.5, -15.5), "copper": (25.5, 25.5), "coal": (-10.5, -30.5), "water": (-50.5, 5.5, "west")}),
]


@pytest.mark.unit
@pytest.mark.parametrize("case_name,cfg", SYNTHETIC_MAPS, ids=[c[0] for c in SYNTHETIC_MAPS])
def test_base_layout_planner_invariants_across_10_maps(case_name: str, cfg: dict[str, Any]) -> None:
    del case_name
    iron = _make_patch("iron-ore", *cfg["iron"])
    copper = _make_patch("copper-ore", *cfg["copper"])
    coal = _make_patch("coal", *cfg["coal"])
    water_edge = _make_water_edge(*cfg["water"])

    parcels = [
        BuildableParcel(
            center=Position(x=0.0, y=0.0),
            area=ParcelArea(left_top=Position(x=-3.0, y=-3.0), right_bottom=Position(x=3.0, y=3.0)),
            distance=0.0,
            tree_count=0,
        )
    ]

    planner = BaseLayoutPlanner(clearance_margin=DEFAULT_CLEARANCE_MARGIN)
    plan = planner.plan(
        resources={"iron-ore": iron, "copper-ore": copper, "coal": coal},
        water_edges=[water_edge],
        buildable_parcels=parcels,
    )

    # 1. All 5 districts exist and are strictly pairwise disjoint by >= 2.0 tiles
    names = ["depot", "iron", "copper", "power", "science"]
    assert set(plan.districts.keys()) == set(names)
    for i, a in enumerate(names):
        for b in names[i + 1 :]:
            assert aabb_clearance_ok(
                plan.districts[a].area,
                plan.districts[b].area,
                margin=DEFAULT_CLEARANCE_MARGIN,
            ), f"Districts {a} and {b} violated >=2-tile clearance!"

    # 2. ZERO iron or copper furnaces overlap their own ore bounds
    assert len(plan.iron.furnace_positions) == 4
    assert len(plan.copper.furnace_positions) == 4
    for fp in plan.iron.furnace_positions:
        assert not furnace_overlaps_ore(fp, iron.bounds)
    for fp in plan.copper.furnace_positions:
        assert not furnace_overlaps_ore(fp, copper.bounds)

    # 3. Power strip extends strictly perpendicular inland, uses 1 straight pipe connecting exact boiler water port
    assert plan.power.boiler_dir == plan.power.inland_dir
    assert len(plan.power.steam_engine_positions) == 2
    assert len(plan.power.pipe_positions) == 1
    pipe_tile = (round(plan.power.pipe_positions[0].x, 2), round(plan.power.pipe_positions[0].y, 2))
    ports = _boiler_water_ports(plan.power.boiler_pos.x, plan.power.boiler_pos.y, plan.power.boiler_dir)
    assert pipe_tile in ports, f"Pipe {pipe_tile} did not align with Factorio 2.1 boiler water ports {ports}"

    # 3b. primary_pole lies inside power.area AND its 5x5 supply box strictly overlaps BOTH steam engines
    pole = plan.power.primary_pole_pos
    assert (
        plan.power.area.left_top.x <= pole.x - 0.5 + 1e-6
        and pole.x + 0.5 <= plan.power.area.right_bottom.x + 1e-6
        and plan.power.area.left_top.y <= pole.y - 0.5 + 1e-6
        and pole.y + 0.5 <= plan.power.area.right_bottom.y + 1e-6
    ), f"primary_pole {pole} not enclosed by power.area {plan.power.area}"
    eng_half_x = 2.5 if plan.power.inland_dir in ("east", "west") else 1.5
    eng_half_y = 1.5 if plan.power.inland_dir in ("east", "west") else 2.5
    for eng_pos in plan.power.steam_engine_positions:
        assert abs(eng_pos.x - pole.x) < SMALL_POLE_SUPPLY_HALF + eng_half_x, (
            f"Steam engine {eng_pos} X footprint does not overlap primary_pole {pole} 5x5 supply"
        )
        assert abs(eng_pos.y - pole.y) < SMALL_POLE_SUPPLY_HALF + eng_half_y, (
            f"Steam engine {eng_pos} Y footprint does not overlap primary_pole {pole} 5x5 supply"
        )

    # 4. Every consecutive pole in pole_trunk has Euclidean hop <= 7.0 (strictly under 7.5 wire limit)
    assert len(plan.pole_trunk) >= 2
    for prev, nxt in zip(plan.pole_trunk, plan.pole_trunk[1:], strict=False):
        hop = math.hypot(nxt.x - prev.x, nxt.y - prev.y)
        assert hop <= 7.0, f"Power trunk hop {hop:.2f} exceeds 7.0-tile safety margin!"

    # 4b. Full pole graph (trunk + local science poles) is a single connected component under <= 7.0 reach
    visited = {0}
    queue = [0]
    while queue:
        cur = queue.pop(0)
        p_cur = plan.all_poles[cur]
        for idx, p_other in enumerate(plan.all_poles):
            if idx not in visited and math.hypot(p_other.x - p_cur.x, p_other.y - p_cur.y) <= 7.0:
                visited.add(idx)
                queue.append(idx)
    assert len(visited) == len(plan.all_poles), "Not all poles in plan.all_poles form a connected electric graph!"

    # 5. Every lab & assembler (3x3 footprint) sits on exact .5 centers with 4.0 pitch,
    # lies inside science.area, and strictly overlaps at least one local pole's 5x5 supply area
    assert len(plan.science.lab_positions) == 4
    assert len(plan.science.assembler_positions) == 8
    lab_xs = [p.x for p in plan.science.lab_positions]
    assert all(abs((b - a) - 4.0) < 1e-6 for a, b in zip(lab_xs, lab_xs[1:], strict=False))
    for ent_pos in [*plan.science.lab_positions, *plan.science.assembler_positions]:
        assert abs((ent_pos.x % 1.0) - 0.5) < 1e-6, f"Non-.5 X center: {ent_pos}"
        assert abs((ent_pos.y % 1.0) - 0.5) < 1e-6, f"Non-.5 Y center: {ent_pos}"
        assert (
            plan.science.area.left_top.x <= ent_pos.x - 1.5 + 1e-6
            and ent_pos.x + 1.5 <= plan.science.area.right_bottom.x + 1e-6
            and plan.science.area.left_top.y <= ent_pos.y - 1.5 + 1e-6
            and ent_pos.y + 1.5 <= plan.science.area.right_bottom.y + 1e-6
        ), f"Science entity {ent_pos} extends outside science.area {plan.science.area}"
        covered = any(
            abs(ent_pos.x - lp.x) < SMALL_POLE_SUPPLY_HALF + 1.5
            and abs(ent_pos.y - lp.y) < SMALL_POLE_SUPPLY_HALF + 1.5
            for lp in plan.science.local_poles
        )
        assert covered, f"Science entity at {ent_pos} not covered by any local pole!"


@pytest.mark.unit
def test_dag_done_rule_entity_names_and_runtime_blocker_serialization() -> None:
    node = MilestoneNode(
        id="M4_labs",
        title="Build 4 Labs",
        status="READY",
        done_rule=DoneRule(kind="owned_entities", entity_names=["lab"], min_value=4),
        blocker=RuntimeBlocker(
            code="PATH_NOT_FOUND",
            message="Blocked walking to Science District",
            agent_id="science-1",
            since_ts_ms=1735400000000,
            retry_count=3,
        ),
    )
    reconciler = MilestoneDagReconciler(
        goal="Red + Green Science",
        nodes=[node],
    )

    # 10 stone-furnaces do NOT satisfy entity_names=["lab"] >= 4
    reconciler.reconcile(
        {"tick": 100, "map_seed": 424242},
        owned_entity_counts={"stone-furnace": 10, "lab": 2},
    )
    assert reconciler.nodes["M4_labs"].status != "DONE"

    # Once lab count reaches 4, node transitions to DONE
    reconciler.reconcile(
        {"tick": 120, "map_seed": 424242},
        owned_entity_counts={"stone-furnace": 10, "lab": 4},
    )
    assert reconciler.nodes["M4_labs"].status == "DONE"

    snap = reconciler.snapshot(
        tick=120,
        preset="green_science",
        mode="gemini",
        runner_state="running",
    )
    assert isinstance(snap, DagSnapshot)
    assert snap.preset == "green_science"
    assert snap.mode == "gemini"
    assert snap.map_seed == 424242
    assert snap.runner_state == "running"
    assert snap.nodes[0].blocker is not None
    assert snap.nodes[0].blocker.code == "PATH_NOT_FOUND"
    assert snap.nodes[0].blocker.retry_count == 3


@pytest.mark.unit
def test_dag_invariant_rule_owned_entities_respects_entity_names_and_all_of() -> None:
    power_node = MilestoneNode(
        id="M3_power",
        title="Steam Power",
        status="DONE",
        done_rule=DoneRule(kind="owned_entities", entity_names=["boiler", "steam-engine"], min_value=2),
        invariant_rule=InvariantRule(
            kind="owned_entities",
            entity_names=["boiler", "steam-engine"],
            min_value=2,
            degrade_after_s=0.0,
        ),
    )
    nested_node = MilestoneNode(
        id="M3_power_all_of",
        title="Steam Power Nested",
        status="DONE",
        done_rule=DoneRule(kind="owned_entities", entity_names=["boiler", "steam-engine"], min_value=2),
        invariant_rule=InvariantRule(
            kind="all_of",
            degrade_after_s=0.0,
            sub_rules=[
                InvariantRule(
                    kind="owned_entities",
                    entity_names=["boiler", "steam-engine"],
                    min_value=2,
                )
            ],
        ),
    )
    reconciler = MilestoneDagReconciler(goal="Steam Power", nodes=[power_node, nested_node])

    # Healthy when boiler + steam-engine >= 2
    reconciler.reconcile(
        {"tick": 200, "agents": [{"id": "power-1", "owned_entities": 12}]},
        owned_entity_counts={"stone-furnace": 10, "boiler": 1, "steam-engine": 1},
    )
    assert reconciler.nodes["M3_power"].status == "DONE"
    assert reconciler.nodes["M3_power_all_of"].status == "DONE"

    # Must DEGRADE when boiler + steam-engine drops to 1 even though unrelated stone-furnace count is 10!
    reconciler.reconcile(
        {"tick": 260, "agents": [{"id": "power-1", "owned_entities": 11}]},
        owned_entity_counts={"stone-furnace": 10, "boiler": 1, "steam-engine": 0},
    )
    assert reconciler.nodes["M3_power"].status == "DEGRADED"
    assert "boiler,steam-engine" in (reconciler.nodes["M3_power"].degraded_reason or "")
    assert reconciler.nodes["M3_power_all_of"].status == "DEGRADED"
