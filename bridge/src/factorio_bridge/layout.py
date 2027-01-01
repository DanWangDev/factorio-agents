"""Deterministic pure-Python upfront terrain and base layout planner (PR-11).

Computes 5 guaranteed pairwise-disjoint districts with >= 2-tile clearance margins:
1. `depot`   (6x6 shared logistics hub near weighted centroid of resources + water)
2. `iron`    (off-ore iron smelting row: drills on patch edge, furnaces strictly off ore)
3. `copper`  (off-ore copper smelting row: drills on patch edge, furnaces strictly off ore)
4. `power`   (coastal steam power strip preferring perpendicular inland orientation)
5. `science` (18x14 science & assembly district + planned power pole trunk with hops <= 6.8)
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import BaseModel, Field

from factorio_bridge.actions import (
    BuildableParcel,
    Direction,
    ParcelArea,
    PatchBounds,
    ResourcePatch,
    WaterEdgePlacement,
)
from factorio_bridge.models import Position

DEFAULT_CLEARANCE_MARGIN = 2.0
MAX_TRUNK_HOP = 6.8
SMALL_POLE_WIRE_LIMIT = 7.5
SMALL_POLE_SUPPLY_HALF = 2.5

_DIR_VECTOR: dict[Direction, tuple[float, float]] = {
    "north": (0.0, -1.0),
    "east": (1.0, 0.0),
    "south": (0.0, 1.0),
    "west": (-1.0, 0.0),
}

_OPPOSITE_DIR: dict[Direction, Direction] = {
    "north": "south",
    "south": "north",
    "east": "west",
    "west": "east",
}

_PERP_VECTOR: dict[Direction, tuple[float, float]] = {
    "north": (1.0, 0.0),
    "south": (1.0, 0.0),
    "east": (0.0, 1.0),
    "west": (0.0, 1.0),
}


def _round_half(val: float) -> float:
    return round(val * 2.0) / 2.0


def _dist(a: Position, b: Position) -> float:
    return math.hypot(a.x - b.x, a.y - b.y)


def _area_from_bounds(min_x: float, min_y: float, max_x: float, max_y: float) -> ParcelArea:
    return ParcelArea(
        left_top=Position(x=round(min_x, 2), y=round(min_y, 2)),
        right_bottom=Position(x=round(max_x, 2), y=round(max_y, 2)),
    )


def _area_center(area: ParcelArea) -> Position:
    return Position(
        x=round((area.left_top.x + area.right_bottom.x) / 2.0, 2),
        y=round((area.left_top.y + area.right_bottom.y) / 2.0, 2),
    )


def _area_from_center(cx: float, cy: float, width: float, height: float) -> ParcelArea:
    half_w = width / 2.0
    half_h = height / 2.0
    return _area_from_bounds(cx - half_w, cy - half_h, cx + half_w, cy + half_h)


def aabb_clearance_ok(a: ParcelArea, b: ParcelArea, margin: float = DEFAULT_CLEARANCE_MARGIN) -> bool:
    """Return True iff axis-aligned boxes `a` and `b` are disjoint by at least `margin` tiles."""
    eps = 1e-6
    return (
        a.right_bottom.x + margin <= b.left_top.x + eps
        or b.right_bottom.x + margin <= a.left_top.x + eps
        or a.right_bottom.y + margin <= b.left_top.y + eps
        or b.right_bottom.y + margin <= a.left_top.y + eps
    )


def aabb_overlaps_ore(area: ParcelArea, bounds: PatchBounds, pad: float = 0.5) -> bool:
    """Return True iff `area` overlaps the ore patch footprint `[min-pad, max+pad]`."""
    ore_box = _area_from_bounds(
        bounds.min_x - pad,
        bounds.min_y - pad,
        bounds.max_x + pad,
        bounds.max_y + pad,
    )
    return not aabb_clearance_ok(area, ore_box, margin=0.0)


def furnace_overlaps_ore(pos: Position, bounds: PatchBounds) -> bool:
    """Return True iff a 2x2 stone-furnace centered at `pos` overlaps ore bounds."""
    furnace_box = _area_from_bounds(pos.x - 1.0, pos.y - 1.0, pos.x + 1.0, pos.y + 1.0)
    return aabb_overlaps_ore(furnace_box, bounds, pad=0.5)


class DistrictPlan(BaseModel):
    """Named district bounding box with center."""

    name: str
    area: ParcelArea
    center: Position


class DepotPlan(BaseModel):
    """6x6 shared logistics hub centered near resources and water."""

    area: ParcelArea
    center: Position
    chest_pos: Position


class SmeltingPlan(BaseModel):
    """Off-ore smelting row anchored to one cardinal edge of an ore patch."""

    resource: str
    side: Direction
    area: ParcelArea
    center: Position
    ore_bounds: PatchBounds
    drill_direction: Direction
    drill_positions: list[Position] = Field(default_factory=list)
    furnace_positions: list[Position] = Field(default_factory=list)


class PowerPlan(BaseModel):
    """Coastal steam power strip extending perpendicular inland from shoreline."""

    area: ParcelArea
    center: Position
    pump_pos: Position
    pump_dir: Direction
    inland_dir: Direction
    direct_coupled: bool = False
    pipe_positions: list[Position] = Field(default_factory=list)
    boiler_pos: Position
    boiler_dir: Direction
    steam_engine_positions: list[Position] = Field(default_factory=list)
    primary_pole_pos: Position


class SciencePlan(BaseModel):
    """18x14 science & assembly district with verified electric pole coverage."""

    area: ParcelArea
    center: Position
    lab_positions: list[Position] = Field(default_factory=list)
    assembler_positions: list[Position] = Field(default_factory=list)
    science_pole_pos: Position
    local_poles: list[Position] = Field(default_factory=list)


class BaseLayoutPlan(BaseModel):
    """Complete deterministic 5-district base layout and pole trunk plan."""

    clearance_margin: float = DEFAULT_CLEARANCE_MARGIN
    districts: dict[str, DistrictPlan] = Field(default_factory=dict)
    depot: DepotPlan
    iron: SmeltingPlan
    copper: SmeltingPlan
    power: PowerPlan
    science: SciencePlan
    pole_trunk: list[Position] = Field(default_factory=list)
    all_poles: list[Position] = Field(default_factory=list)


def _coerce_resources(
    resources: Mapping[str, ResourcePatch | Mapping[str, Any]] | Sequence[ResourcePatch | Mapping[str, Any]],
) -> dict[str, ResourcePatch]:
    result: dict[str, ResourcePatch] = {}
    if isinstance(resources, Mapping):
        for rname, raw in resources.items():
            patch = raw if isinstance(raw, ResourcePatch) else ResourcePatch.model_validate(raw)
            result[str(rname)] = patch
    else:
        for raw in resources:
            patch = raw if isinstance(raw, ResourcePatch) else ResourcePatch.model_validate(raw)
            if patch.resource not in result:
                result[patch.resource] = patch
    return result


def _coerce_water_edges(
    water_edges: Sequence[WaterEdgePlacement | Mapping[str, Any]],
) -> list[WaterEdgePlacement]:
    out: list[WaterEdgePlacement] = []
    for raw in water_edges:
        out.append(
            raw if isinstance(raw, WaterEdgePlacement) else WaterEdgePlacement.model_validate(raw)
        )
    return out


def _coerce_parcels(
    buildable_parcels: Sequence[BuildableParcel | Mapping[str, Any]],
) -> list[BuildableParcel]:
    out: list[BuildableParcel] = []
    for raw in buildable_parcels:
        out.append(
            raw if isinstance(raw, BuildableParcel) else BuildableParcel.model_validate(raw)
        )
    return out


def compute_pole_trunk(start: Position, end: Position, *, max_hop: float = MAX_TRUNK_HOP) -> list[Position]:
    """Compute a straight power pole trunk from `start` to `end` with every hop <= `max_hop`."""
    total = _dist(start, end)
    if total <= max_hop:
        if total < 1e-6:
            return [Position(x=start.x, y=start.y)]
        return [Position(x=start.x, y=start.y), Position(x=end.x, y=end.y)]

    # Use conservative step before 0.5-tile rounding so rounding never pushes any hop > max_hop.
    target_step = min(6.0, max_hop - 0.75)
    segments = max(2, math.ceil(total / target_step))
    points: list[Position] = [Position(x=start.x, y=start.y)]
    for i in range(1, segments):
        t = i / segments
        px = _round_half(start.x + (end.x - start.x) * t)
        py = _round_half(start.y + (end.y - start.y) * t)
        points.append(Position(x=px, y=py))
    points.append(Position(x=end.x, y=end.y))

    # Defensive subdivision pass guaranteeing every single hop strictly <= max_hop.
    refined: list[Position] = [points[0]]
    for nxt in points[1:]:
        while _dist(refined[-1], nxt) > max_hop:
            prev = refined[-1]
            mid = Position(
                x=_round_half((prev.x + nxt.x) / 2.0),
                y=_round_half((prev.y + nxt.y) / 2.0),
            )
            if _dist(prev, mid) < 0.1 or _dist(mid, nxt) < 0.1:
                mid = Position(
                    x=round((prev.x + nxt.x) / 2.0, 2),
                    y=round((prev.y + nxt.y) / 2.0, 2),
                )
            refined.append(mid)
        refined.append(nxt)
    return refined


class BaseLayoutPlanner:
    """Deterministic upfront terrain and 5-district base layout planner."""

    def __init__(self, *, clearance_margin: float = DEFAULT_CLEARANCE_MARGIN) -> None:
        if clearance_margin < 0.0:
            raise ValueError("clearance_margin must be >= 0")
        self.clearance_margin = float(clearance_margin)

    def _compute_weighted_centroid(
        self,
        res_map: dict[str, ResourcePatch],
        water_edges: list[WaterEdgePlacement],
        origin: Position,
    ) -> Position:
        weights: list[tuple[Position, float]] = []
        if "iron-ore" in res_map:
            weights.append((res_map["iron-ore"].center, 0.35))
        if "copper-ore" in res_map:
            weights.append((res_map["copper-ore"].center, 0.25))
        if "coal" in res_map:
            weights.append((res_map["coal"].center, 0.25))
        if water_edges:
            weights.append((water_edges[0].position, 0.15))
        if not weights:
            return Position(x=origin.x, y=origin.y)
        total_w = sum(w for _, w in weights)
        cx = sum(p.x * w for p, w in weights) / total_w
        cy = sum(p.y * w for p, w in weights) / total_w
        return Position(x=round(cx, 2), y=round(cy, 2))

    def _build_power_candidate(
        self,
        edge: WaterEdgePlacement,
        perp_sign: float,
    ) -> PowerPlan:
        inland_dir: Direction = edge.inland_dir or _OPPOSITE_DIR[edge.direction]
        ix, iy = _DIR_VECTOR[inland_dir]
        px_v, py_v = _PERP_VECTOR[inland_dir]
        px_v *= perp_sign
        py_v *= perp_sign

        pump_pos = Position(x=round(edge.position.x, 2), y=round(edge.position.y, 2))
        out_pos = Position(
            x=round(pump_pos.x + ix, 2),
            y=round(pump_pos.y + iy, 2),
        )

        # Single straight elbow pipe at output_position feeds boiler water port while
        # boiler + 2x steam-engine extend strictly perpendicular inland (never blocking shore).
        pipe_positions = [out_pos]
        boiler_pos = Position(
            x=round(pump_pos.x + ix * 1.5 + px_v * 2.0, 2),
            y=round(pump_pos.y + iy * 1.5 + py_v * 2.0, 2),
        )
        engine_1 = Position(
            x=round(pump_pos.x + ix * 5.0 + px_v * 2.0, 2),
            y=round(pump_pos.y + iy * 5.0 + py_v * 2.0, 2),
        )
        engine_2 = Position(
            x=round(pump_pos.x + ix * 10.0 + px_v * 2.0, 2),
            y=round(pump_pos.y + iy * 10.0 + py_v * 2.0, 2),
        )
        primary_pole = Position(
            x=round(pump_pos.x + ix * 8.0, 2),
            y=round(pump_pos.y + iy * 8.0, 2),
        )

        # Compute exact bounding box enclosing pump, pipe, pole, boiler (2x3), and 2x engines (5x3).
        if inland_dir in ("east", "west"):
            xs = [
                pump_pos.x - 0.5,
                pump_pos.x + 0.5,
                boiler_pos.x - 1.0,
                boiler_pos.x + 1.0,
                engine_1.x - 2.5,
                engine_1.x + 2.5,
                engine_2.x - 2.5,
                engine_2.x + 2.5,
                primary_pole.x - 0.5,
                primary_pole.x + 0.5,
            ]
            ys = [
                pump_pos.y - 0.5,
                pump_pos.y + 0.5,
                boiler_pos.y - 1.5,
                boiler_pos.y + 1.5,
                engine_2.y - 1.5,
                engine_2.y + 1.5,
                primary_pole.y - 0.5,
                primary_pole.y + 0.5,
            ]
        else:
            xs = [
                pump_pos.x - 0.5,
                pump_pos.x + 0.5,
                boiler_pos.x - 1.5,
                boiler_pos.x + 1.5,
                engine_2.x - 1.5,
                engine_2.x + 1.5,
                primary_pole.x - 0.5,
                primary_pole.x + 0.5,
            ]
            ys = [
                pump_pos.y - 0.5,
                pump_pos.y + 0.5,
                boiler_pos.y - 1.0,
                boiler_pos.y + 1.0,
                engine_1.y - 2.5,
                engine_1.y + 2.5,
                engine_2.y - 2.5,
                engine_2.y + 2.5,
                primary_pole.y - 0.5,
                primary_pole.y + 0.5,
            ]

        area = _area_from_bounds(min(xs), min(ys), max(xs), max(ys))
        return PowerPlan(
            area=area,
            center=_area_center(area),
            pump_pos=pump_pos,
            pump_dir=edge.direction,
            inland_dir=inland_dir,
            direct_coupled=False,
            pipe_positions=pipe_positions,
            boiler_pos=boiler_pos,
            boiler_dir=inland_dir,
            steam_engine_positions=[engine_1, engine_2],
            primary_pole_pos=primary_pole,
        )

    def _plan_power(
        self,
        water_edges: list[WaterEdgePlacement],
        all_ores: list[PatchBounds],
        centroid: Position,
    ) -> PowerPlan:
        if not water_edges:
            # Deterministic synthetic coastal fallback if no water edges were supplied.
            fallback_edge = WaterEdgePlacement(
                position=Position(x=round(centroid.x - 30.5, 2), y=round(centroid.y, 2)),
                direction="west",
                distance=30.5,
                output_position=Position(x=round(centroid.x - 29.5, 2), y=round(centroid.y, 2)),
                inland_dir="east",
                inland_clear_depth=10,
            )
            return self._build_power_candidate(fallback_edge, 1.0)

        best_plan: PowerPlan | None = None
        best_score = -1e18

        for edge in water_edges:
            depth = edge.inland_clear_depth if edge.inland_clear_depth is not None else 8
            for perp_sign in (1.0, -1.0):
                cand = self._build_power_candidate(edge, perp_sign)
                ore_penalties = sum(1 for ob in all_ores if aabb_overlaps_ore(cand.area, ob, pad=0.5))
                dist_to_centroid = _dist(cand.center, centroid)
                # Strongly favor deep inland clearance, zero ore overlap, short pipe run, and proximity.
                score = (
                    (depth * 25.0)
                    - (ore_penalties * 500.0)
                    - (len(cand.pipe_positions) * 5.0)
                    - (dist_to_centroid * 0.5)
                    - (edge.distance * 0.2)
                )
                if score > best_score:
                    best_score = score
                    best_plan = cand

        assert best_plan is not None
        return best_plan

    def _build_smelting_candidate(
        self,
        patch: ResourcePatch,
        side: Direction,
        extra_offset: float = 0.0,
    ) -> SmeltingPlan:
        b = patch.bounds
        cx = _round_half(patch.center.x)
        cy = _round_half(patch.center.y)

        # Place 2 drills on the ore edge facing `side` and 4 furnaces strictly OUTSIDE `ore_bounds`.
        # Furnace center >= 2.5 tiles past ore bound guarantees 2x2 furnace [c-1, c+1] is strictly
        # disjoint from ore footprint [min-0.5, max+0.5] with >= 1.0 tile clearance.
        furnace_offsets = (-4.5, -1.5, 1.5, 4.5)
        drill_offsets = (-1.5, 1.5)

        if side == "east":
            drill_x = _round_half(b.max_x - 0.5)
            furnace_x = _round_half(b.max_x + 2.5 + extra_offset)
            drills = [Position(x=drill_x, y=_round_half(cy + dy)) for dy in drill_offsets]
            furnaces = [Position(x=furnace_x, y=_round_half(cy + dy)) for dy in furnace_offsets]
            area = _area_from_bounds(furnace_x - 1.5, cy - 6.0, furnace_x + 1.5, cy + 6.0)
        elif side == "west":
            drill_x = _round_half(b.min_x + 0.5)
            furnace_x = _round_half(b.min_x - 2.5 - extra_offset)
            drills = [Position(x=drill_x, y=_round_half(cy + dy)) for dy in drill_offsets]
            furnaces = [Position(x=furnace_x, y=_round_half(cy + dy)) for dy in furnace_offsets]
            area = _area_from_bounds(furnace_x - 1.5, cy - 6.0, furnace_x + 1.5, cy + 6.0)
        elif side == "south":
            drill_y = _round_half(b.max_y - 0.5)
            furnace_y = _round_half(b.max_y + 2.5 + extra_offset)
            drills = [Position(x=_round_half(cx + dx), y=drill_y) for dx in drill_offsets]
            furnaces = [Position(x=_round_half(cx + dx), y=furnace_y) for dx in furnace_offsets]
            area = _area_from_bounds(cx - 6.0, furnace_y - 1.5, cx + 6.0, furnace_y + 1.5)
        else:  # north
            drill_y = _round_half(b.min_y + 0.5)
            furnace_y = _round_half(b.min_y - 2.5 - extra_offset)
            drills = [Position(x=_round_half(cx + dx), y=drill_y) for dx in drill_offsets]
            furnaces = [Position(x=_round_half(cx + dx), y=furnace_y) for dx in furnace_offsets]
            area = _area_from_bounds(cx - 6.0, furnace_y - 1.5, cx + 6.0, furnace_y + 1.5)

        return SmeltingPlan(
            resource=patch.resource,
            side=side,
            area=area,
            center=_area_center(area),
            ore_bounds=b,
            drill_direction=side,
            drill_positions=drills,
            furnace_positions=furnaces,
        )

    def _plan_smelting(
        self,
        patch: ResourcePatch,
        centroid: Position,
        existing_areas: list[ParcelArea],
        all_ores: list[PatchBounds],
    ) -> SmeltingPlan:
        sides: tuple[Direction, ...] = ("east", "west", "south", "north")
        best_plan: SmeltingPlan | None = None
        best_score = -1e18

        for extra_offset in (0.0, 2.0, 5.0, 9.0, 14.0):
            valid_plans: list[tuple[float, SmeltingPlan]] = []
            for side in sides:
                cand = self._build_smelting_candidate(patch, side, extra_offset=extra_offset)
                if not all(aabb_clearance_ok(cand.area, ex, self.clearance_margin) for ex in existing_areas):
                    continue
                if any(furnace_overlaps_ore(fp, patch.bounds) for fp in cand.furnace_positions):
                    continue
                other_ore_overlaps = sum(
                    1
                    for ob in all_ores
                    if ob != patch.bounds and any(furnace_overlaps_ore(fp, ob) for fp in cand.furnace_positions)
                )
                perimeter_hits = 0
                for pt in patch.perimeter_clear_tiles:
                    if (
                        cand.area.left_top.x - 2.0 <= pt.x <= cand.area.right_bottom.x + 2.0
                        and cand.area.left_top.y - 2.0 <= pt.y <= cand.area.right_bottom.y + 2.0
                    ):
                        perimeter_hits += 1
                dist_to_centroid = _dist(cand.center, centroid)
                score = (
                    (perimeter_hits * 8.0)
                    - (other_ore_overlaps * 300.0)
                    - (extra_offset * 3.0)
                    - dist_to_centroid
                )
                valid_plans.append((score, cand))
            if valid_plans:
                valid_plans.sort(key=lambda item: -item[0])
                if valid_plans[0][0] > best_score:
                    best_score = valid_plans[0][0]
                    best_plan = valid_plans[0][1]
                if extra_offset == 0.0 and not any(
                    aabb_overlaps_ore(best_plan.area, ob, pad=0.5) for ob in all_ores
                ):
                    break

        if best_plan is None:
            # Guaranteed disjoint fallback pushing outward along east axis
            offset = 18.0
            while True:
                cand = self._build_smelting_candidate(patch, "east", extra_offset=offset)
                if all(aabb_clearance_ok(cand.area, ex, self.clearance_margin) for ex in existing_areas):
                    best_plan = cand
                    break
                offset += 4.0

        return best_plan

    def _find_disjoint_box(
        self,
        *,
        width: float,
        height: float,
        target: Position,
        parcels: list[BuildableParcel],
        existing_areas: list[ParcelArea],
        all_ores: list[PatchBounds],
    ) -> ParcelArea:
        best_area: ParcelArea | None = None
        best_cost = 1e18

        # 1. Check supplied buildable parcels first (exact centers & sub-windows)
        for parcel in parcels:
            cand_area = _area_from_center(
                _round_half(parcel.center.x),
                _round_half(parcel.center.y),
                width,
                height,
            )
            if any(aabb_overlaps_ore(cand_area, ob, pad=0.5) for ob in all_ores):
                continue
            if not all(aabb_clearance_ok(cand_area, ex, self.clearance_margin) for ex in existing_areas):
                continue
            cost = _dist(_area_center(cand_area), target) + (parcel.tree_count * 0.5)
            if cost < best_cost:
                best_cost = cost
                best_area = cand_area

        if best_area is not None:
            return best_area

        # 2. Deterministic spiral search around target guaranteeing >= clearance_margin & off-ore
        tx = _round_half(target.x)
        ty = _round_half(target.y)
        for ring in range(0, 40):
            step = 2.0
            r = ring * step
            candidates: list[tuple[float, float]] = []
            if ring == 0:
                candidates.append((tx, ty))
            else:
                steps_per_side = ring * 2
                for k in range(-ring, ring + 1):
                    candidates.append((tx + k * step, ty - r))
                    candidates.append((tx + k * step, ty + r))
                for k in range(-ring + 1, ring):
                    candidates.append((tx - r, ty + k * step))
                    candidates.append((tx + r, ty + k * step))
                del steps_per_side

            ring_best: ParcelArea | None = None
            ring_best_cost = 1e18
            for cx, cy in candidates:
                cand_area = _area_from_center(cx, cy, width, height)
                if any(aabb_overlaps_ore(cand_area, ob, pad=0.5) for ob in all_ores):
                    continue
                if not all(aabb_clearance_ok(cand_area, ex, self.clearance_margin) for ex in existing_areas):
                    continue
                cost = _dist(_area_center(cand_area), target)
                if cost < ring_best_cost:
                    ring_best_cost = cost
                    ring_best = cand_area
            if ring_best is not None:
                return ring_best

        # 3. Unbounded east push fallback (should never be hit on realistic maps)
        push_x = tx + 80.0
        while True:
            cand_area = _area_from_center(push_x, ty, width, height)
            if not any(aabb_overlaps_ore(cand_area, ob, pad=0.5) for ob in all_ores) and all(
                aabb_clearance_ok(cand_area, ex, self.clearance_margin) for ex in existing_areas
            ):
                return cand_area
            push_x += 4.0

    def _plan_science(
        self,
        depot_center: Position,
        power_center: Position,
        parcels: list[BuildableParcel],
        existing_areas: list[ParcelArea],
        all_ores: list[PatchBounds],
    ) -> SciencePlan:
        midpoint = Position(
            x=round((depot_center.x + power_center.x) / 2.0, 2),
            y=round((depot_center.y + power_center.y) / 2.0, 2),
        )
        area = self._find_disjoint_box(
            width=18.0,
            height=14.0,
            target=midpoint,
            parcels=parcels,
            existing_areas=existing_areas,
            all_ores=all_ores,
        )
        lx = float(math.ceil(area.left_top.x))
        ly = float(math.ceil(area.left_top.y))

        # 4 Lab slots (3x3) on uniform 4.0-tile pitch with exact .5 tile centers (y = ly + 1.5)
        lab_xs = (lx + 2.5, lx + 6.5, lx + 10.5, lx + 14.5)
        labs = [Position(x=round(x, 2), y=round(ly + 1.5, 2)) for x in lab_xs]

        # 8 Assembler slots (3x3) on exact .5 tile centers across 2 rows (y = ly + 6.5 and y = ly + 10.5)
        assemblers = [
            Position(x=round(x, 2), y=round(ly + 6.5, 2)) for x in lab_xs
        ] + [
            Position(x=round(x, 2), y=round(ly + 10.5, 2)) for x in lab_xs
        ]

        # 6 Local small-electric-poles (3 columns x 2 rows) on exact .5 centers;
        # all adjacent hops = 4.0 <= 6.8 and 5x5 supply strictly covers every lab & assembler.
        pole_a1 = Position(x=round(lx + 4.5, 2), y=round(ly + 4.5, 2))
        pole_a2 = Position(x=round(lx + 8.5, 2), y=round(ly + 4.5, 2))
        pole_a3 = Position(x=round(lx + 12.5, 2), y=round(ly + 4.5, 2))
        pole_b1 = Position(x=round(lx + 4.5, 2), y=round(ly + 8.5, 2))
        pole_b2 = Position(x=round(lx + 8.5, 2), y=round(ly + 8.5, 2))
        pole_b3 = Position(x=round(lx + 12.5, 2), y=round(ly + 8.5, 2))

        return SciencePlan(
            area=area,
            center=_area_center(area),
            lab_positions=labs,
            assembler_positions=assemblers,
            science_pole_pos=pole_a1,
            local_poles=[pole_a1, pole_a2, pole_a3, pole_b1, pole_b2, pole_b3],
        )

    def plan(
        self,
        *,
        resources: Mapping[str, ResourcePatch | Mapping[str, Any]] | Sequence[ResourcePatch | Mapping[str, Any]],
        water_edges: Sequence[WaterEdgePlacement | Mapping[str, Any]] = (),
        buildable_parcels: Sequence[BuildableParcel | Mapping[str, Any]] = (),
        origin: Position | Mapping[str, float] | None = None,
    ) -> BaseLayoutPlan:
        """Compute deterministic 5-district layout plan with guaranteed >= 2-tile disjointness."""
        res_map = _coerce_resources(resources)
        edges = _coerce_water_edges(water_edges)
        parcels = _coerce_parcels(buildable_parcels)

        if origin is None:
            origin_pos = Position(x=0.0, y=0.0)
        elif isinstance(origin, Position):
            origin_pos = origin
        else:
            origin_pos = Position.model_validate(origin)

        # Ensure iron-ore and copper-ore patches exist (synthesize safe fallback if absent)
        iron_patch = res_map.get("iron-ore") or ResourcePatch(
            resource="iron-ore",
            center=Position(x=origin_pos.x + 20.0, y=origin_pos.y - 12.0),
            nearest_tile=Position(x=origin_pos.x + 16.0, y=origin_pos.y - 10.0),
            distance=20.0,
            tile_count=64,
            total_amount=50000,
            bounds=PatchBounds(
                min_x=origin_pos.x + 16.0,
                min_y=origin_pos.y - 16.0,
                max_x=origin_pos.x + 24.0,
                max_y=origin_pos.y - 8.0,
            ),
        )
        copper_patch = res_map.get("copper-ore") or ResourcePatch(
            resource="copper-ore",
            center=Position(x=origin_pos.x - 20.0, y=origin_pos.y + 12.0),
            nearest_tile=Position(x=origin_pos.x - 16.0, y=origin_pos.y + 10.0),
            distance=20.0,
            tile_count=64,
            total_amount=50000,
            bounds=PatchBounds(
                min_x=origin_pos.x - 24.0,
                min_y=origin_pos.y + 8.0,
                max_x=origin_pos.x - 16.0,
                max_y=origin_pos.y + 16.0,
            ),
        )
        res_map.setdefault("iron-ore", iron_patch)
        res_map.setdefault("copper-ore", copper_patch)

        all_ores = [p.bounds for p in res_map.values()]
        centroid = self._compute_weighted_centroid(res_map, edges, origin_pos)

        placed_areas: list[ParcelArea] = []

        # 1. Power (anchored to shoreline)
        power_plan = self._plan_power(edges, all_ores, centroid)
        placed_areas.append(power_plan.area)

        # 2. Iron smelting row (strictly off iron-ore, disjoint from power)
        iron_plan = self._plan_smelting(iron_patch, centroid, placed_areas, all_ores)
        placed_areas.append(iron_plan.area)

        # 3. Copper smelting row (strictly off copper-ore, disjoint from power & iron)
        copper_plan = self._plan_smelting(copper_patch, centroid, placed_areas, all_ores)
        placed_areas.append(copper_plan.area)

        # 4. Depot (6x6 shared logistics hub near weighted centroid, off-ore & disjoint)
        depot_area = self._find_disjoint_box(
            width=6.0,
            height=6.0,
            target=centroid,
            parcels=parcels,
            existing_areas=placed_areas,
            all_ores=all_ores,
        )
        depot_center = _area_center(depot_area)
        depot_plan = DepotPlan(
            area=depot_area,
            center=depot_center,
            chest_pos=Position(x=_round_half(depot_center.x), y=_round_half(depot_center.y)),
        )
        placed_areas.append(depot_plan.area)

        # 5. Science & Assembly (18x14 near midpoint of depot and power, off-ore & disjoint)
        science_plan = self._plan_science(
            depot_plan.center,
            power_plan.center,
            parcels,
            placed_areas,
            all_ores,
        )
        placed_areas.append(science_plan.area)

        # 6. Power pole trunk from power.primary_pole_pos to science.science_pole_pos (hops <= 6.8)
        pole_trunk = compute_pole_trunk(
            power_plan.primary_pole_pos,
            science_plan.science_pole_pos,
            max_hop=MAX_TRUNK_HOP,
        )
        all_poles: list[Position] = list(pole_trunk)
        for lp in science_plan.local_poles:
            if not any(_dist(lp, existing) < 0.1 for existing in all_poles):
                all_poles.append(lp)

        districts = {
            "depot": DistrictPlan(name="depot", area=depot_plan.area, center=depot_plan.center),
            "iron": DistrictPlan(name="iron", area=iron_plan.area, center=iron_plan.center),
            "copper": DistrictPlan(name="copper", area=copper_plan.area, center=copper_plan.center),
            "power": DistrictPlan(name="power", area=power_plan.area, center=power_plan.center),
            "science": DistrictPlan(name="science", area=science_plan.area, center=science_plan.center),
        }

        return BaseLayoutPlan(
            clearance_margin=self.clearance_margin,
            districts=districts,
            depot=depot_plan,
            iron=iron_plan,
            copper=copper_plan,
            power=power_plan,
            science=science_plan,
            pole_trunk=pole_trunk,
            all_poles=all_poles,
        )
