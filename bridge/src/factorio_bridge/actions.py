"""Single-source-of-truth Pydantic v2 action registry for Factorio 2.1 agent actions."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from factorio_bridge.models import (
    EmptyDictAsList,
    ErrorDetail,
    InspectEntityResult as InspectEntityResult,
    Position,
)

Direction = Literal["north", "east", "south", "west"]
ActionCategory = Literal[
    "movement",
    "gathering",
    "crafting",
    "building",
    "inventory",
    "factory",
    "task",
    "inspection",
    "coordination",
]

VALID_DIRECTIONS: tuple[str, ...] = ("north", "east", "south", "west")


class ActionParams(BaseModel):
    """Base parameters shared by every agent action."""

    model_config = ConfigDict(extra="forbid")

    thought: str | None = Field(
        default=None,
        max_length=48,
        description="Optional short status note mirrored onto the in-game overlay (<= 48 chars).",
    )


class AsyncActionParams(ActionParams):
    """Base parameters for non-blocking multi-tick actions supporting await_completion."""

    await_completion: bool = Field(
        default=True,
        description="Wait asynchronously for the multi-tick task to finish before returning.",
    )
    timeout_s: float = Field(
        default=20.0,
        gt=0.0,
        le=300.0,
        description="Max seconds to poll when await_completion=True before returning a non-error progress snapshot.",
    )


class TargetEntityParams(ActionParams):
    """Shared target selector requiring either unit_number or (x, y) coordinates."""

    unit_number: int | None = Field(
        default=None,
        ge=1,
        description="Exact Factorio entity unit_number returned by scan_entities or place_entity.",
    )
    x: float | None = Field(default=None, description="Target tile X coordinate (if unit_number omitted).")
    y: float | None = Field(default=None, description="Target tile Y coordinate (if unit_number omitted).")

    @model_validator(mode="after")
    def _require_target(self) -> TargetEntityParams:
        if self.unit_number is None and (self.x is None or self.y is None):
            raise ValueError("Provide either 'unit_number' or both 'x' and 'y' coordinates.")
        return self


# --- Movement & Gathering ---


class MoveToParams(AsyncActionParams):
    x: float = Field(description="Destination X coordinate.")
    y: float = Field(description="Destination Y coordinate.")
    radius: float = Field(
        default=1.0,
        ge=0.2,
        le=16.0,
        description="Acceptable arrival radius around (x, y) in tiles.",
    )


class MineNearestParams(AsyncActionParams):
    resource: str | None = Field(
        default=None,
        min_length=1,
        description="Resource prototype name to mine (e.g. 'iron-ore', 'coal', 'copper-ore', 'stone').",
    )
    name: str | None = Field(
        default=None,
        min_length=1,
        description="Optional non-resource minable entity name (e.g. tree or rock).",
    )
    entity_type: Literal["resource", "tree", "simple-entity"] | None = Field(
        default=None,
        description="Optional natural entity type filter ('resource', 'tree', or 'simple-entity' for rocks).",
    )
    count: int = Field(
        default=1,
        ge=1,
        le=100,
        description="Number of harvest cycles to perform.",
    )
    radius: float = Field(
        default=10.0,
        gt=0.0,
        le=32.0,
        description="Search radius around the agent in tiles.",
    )


# --- Crafting & Building ---


class CraftItemParams(AsyncActionParams):
    recipe: str = Field(min_length=1, description="Unlocked hand-craftable recipe name.")
    count: int = Field(default=1, ge=1, le=100, description="Number of recipe crafts to perform.")


class PlaceEntityParams(ActionParams):
    name: str = Field(min_length=1, description="Entity prototype name to build.")
    x: float = Field(description="Build X coordinate.")
    y: float = Field(description="Build Y coordinate.")
    direction: Direction = Field(
        default="north",
        description="Cardinal facing direction: 'north', 'east', 'south', or 'west'.",
    )


class RotateEntityParams(TargetEntityParams):
    direction: Direction | None = Field(
        default=None,
        description="Explicit cardinal direction ('north', 'east', 'south', 'west').",
    )
    reverse: bool = Field(
        default=False,
        description="When direction is omitted, rotate counter-clockwise if True else clockwise.",
    )


class PickUpEntityParams(TargetEntityParams):
    pass


class RepairEntityParams(TargetEntityParams):
    amount: float | None = Field(
        default=None,
        gt=0.0,
        le=100000.0,
        description="Optional max HP to restore (defaults to full max_health, bounded by repair-pack durability).",
    )


# --- Inventory & Factory Control ---


class InsertItemsParams(TargetEntityParams):
    item: str = Field(min_length=1, description="Item prototype name to insert.")
    count: int = Field(default=1, ge=1, le=10000, description="Number of items to transfer.")
    inventory: Literal["auto", "fuel", "input", "chest", "ammo"] = Field(
        default="auto",
        description="Target inventory slot kind ('auto' routes fuel/input/chest automatically).",
    )


class TakeItemsParams(TargetEntityParams):
    item: str = Field(min_length=1, description="Item prototype name to withdraw.")
    count: int = Field(default=50, ge=1, le=10000, description="Max items to withdraw.")
    inventory: Literal["auto", "output", "fuel", "input", "chest", "ammo"] = Field(
        default="auto",
        description="Source inventory slot kind ('auto' checks output, chest, fuel, input, then ammo).",
    )


class SetRecipeParams(TargetEntityParams):
    recipe: str | None = Field(
        default=None,
        description="Recipe name to assign (or null/empty to clear).",
    )


class SetResearchParams(ActionParams):
    technology: str = Field(min_length=1, description="Technology name to queue/start researching.")


# --- Task Control ---


class CancelTaskParams(ActionParams):
    pass


class GetTaskStatusParams(ActionParams):
    task_id: str | None = Field(
        default=None,
        description="Task ID to query (defaults to the agent's current active task).",
    )


class WaitTicksParams(AsyncActionParams):
    ticks: int = Field(default=60, ge=1, le=3600, description="Number of simulation ticks to wait (60 ticks = 1s).")


# --- Hybrid Bounded Inspection ---


class ScanResourcesParams(ActionParams):
    radius: float = Field(default=48.0, gt=0.0, le=64.0, description="Scan radius in tiles (<= 64).")
    resource: str | None = Field(default=None, min_length=1, description="Optional resource name filter.")
    limit: int = Field(default=10, ge=1, le=20, description="Max contiguous patches to return (<= 20).")
    x: float | None = Field(default=None, description="Optional scan center X (defaults to agent position).")
    y: float | None = Field(default=None, description="Optional scan center Y (defaults to agent position).")


class ScanEntitiesParams(ActionParams):
    radius: float = Field(default=32.0, gt=0.0, le=64.0, description="Scan radius in tiles (<= 64).")
    name: str | None = Field(default=None, min_length=1, description="Optional entity prototype name filter.")
    type: str | None = Field(default=None, min_length=1, description="Optional entity type filter.")
    force: str | None = Field(default=None, min_length=1, description="Optional force name filter.")
    limit: int = Field(default=25, ge=1, le=50, description="Max entities to return (<= 50).")
    offset: int = Field(default=0, ge=0, description="Pagination offset into sorted matches.")
    x: float | None = Field(default=None, description="Optional scan center X (defaults to agent position).")
    y: float | None = Field(default=None, description="Optional scan center Y (defaults to agent position).")


class ScanHostilesParams(ActionParams):
    radius: float = Field(default=48.0, gt=0.0, le=64.0, description="Scan radius in tiles (<= 64).")
    limit: int = Field(default=20, ge=1, le=30, description="Max hostiles to return (<= 30).")
    x: float | None = Field(default=None, description="Optional scan center X (defaults to agent position).")
    y: float | None = Field(default=None, description="Optional scan center Y (defaults to agent position).")


class ScanWaterEdgesParams(ActionParams):
    radius: float = Field(default=48.0, gt=0.0, le=64.0, description="Scan radius in tiles (<= 64).")
    limit: int = Field(default=8, ge=1, le=20, description="Max valid offshore-pump shoreline placements (<= 20).")
    x: float | None = Field(default=None, description="Optional scan center X (defaults to agent position).")
    y: float | None = Field(default=None, description="Optional scan center Y (defaults to agent position).")


class ScanBuildableAreaParams(ActionParams):
    radius: float = Field(default=32.0, gt=0.0, le=48.0, description="Scan radius in tiles (<= 48).")
    width: int = Field(default=8, ge=1, le=16, description="Parcel width in tiles (1..16).")
    height: int = Field(default=8, ge=1, le=16, description="Parcel height in tiles (1..16).")
    avoid_resources: bool = Field(default=True, description="Exclude rectangles overlapping resource tiles.")
    max_results: int = Field(default=6, ge=1, le=12, description="Max sorted buildable parcels to return (<= 12).")
    origin: Position | None = Field(default=None, description="Optional scan center {x, y} (defaults to agent position).")
    x: float | None = Field(default=None, allow_inf_nan=False, description="Optional scan center X (defaults to agent position).")
    y: float | None = Field(default=None, allow_inf_nan=False, description="Optional scan center Y (defaults to agent position).")

    @field_validator("origin")
    @classmethod
    def _validate_origin_finite(cls, value: Position | None) -> Position | None:
        if value is not None and not (math.isfinite(value.x) and math.isfinite(value.y)):
            raise ValueError("origin coordinates must be finite numbers.")
        return value


class InspectEntityParams(TargetEntityParams):
    pass


class CheckPlacementParams(ActionParams):
    name: str = Field(min_length=1, description="Entity prototype name to dry-run check.")
    x: float = Field(description="Candidate X coordinate.")
    y: float = Field(description="Candidate Y coordinate.")
    direction: Direction = Field(
        default="north",
        description="Cardinal facing direction: 'north', 'east', 'south', or 'west'.",
    )


class GetRecipesParams(ActionParams):
    category: str | None = Field(default=None, min_length=1, description="Optional recipe category filter.")
    craftable_only: bool = Field(default=False, description="Return only currently hand-craftable recipes.")
    search: str | None = Field(default=None, min_length=1, description="Case-insensitive substring filter.")
    limit: int = Field(default=20, ge=1, le=30, description="Max recipes to return (<= 30).")
    offset: int = Field(default=0, ge=0, description="Pagination offset.")


class GetTechnologiesParams(ActionParams):
    researchable_only: bool = Field(
        default=True,
        description="Return only unresearched technologies whose prerequisites are satisfied.",
    )
    search: str | None = Field(default=None, min_length=1, description="Case-insensitive substring filter.")
    limit: int = Field(default=20, ge=1, le=30, description="Max technologies to return (<= 30).")
    offset: int = Field(default=0, ge=0, description="Pagination offset.")


# --- Multi-Agent Coordination ---


class SayParams(ActionParams):
    message: str = Field(
        min_length=1,
        max_length=200,
        description="In-game chat broadcast message printed via game.print (<= 200 chars).",
    )


class MessageAgentParams(ActionParams):
    to_agent_id: str = Field(
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9_-]+$",
        description="Target agent_id to message directly (letters, digits, _, -).",
    )
    message: str = Field(
        min_length=1,
        max_length=160,
        description="Direct inter-bot message displayed as a speech bubble and 3s comm line (<= 160 chars).",
    )


class MessageAgentResult(BaseModel):
    sent: bool = True
    from_agent_id: str
    to_agent_id: str
    message: str
    from_position: Position = Field(default_factory=Position)
    to_position: Position = Field(default_factory=Position)
    tick: int = 0


class AddChartTagParams(ActionParams):
    x: float = Field(description="World X coordinate for the map chart tag.")
    y: float = Field(description="World Y coordinate for the map chart tag.")
    text: str = Field(
        default="",
        max_length=80,
        description="Chart tag text label (<= 80 chars).",
    )
    icon: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        description="Optional Factorio item, fluid, or virtual signal name (e.g. 'iron-plate', 'copper-ore').",
    )

    @model_validator(mode="after")
    def _require_text_or_icon(self) -> AddChartTagParams:
        if not self.text.strip() and not self.icon:
            raise ValueError("Provide non-empty 'text' or a valid 'icon' (or both).")
        return self


# --- Typed Inspection & Task Response Models (EmptyDictAsList coercion) ---


class PatchBounds(BaseModel):
    min_x: float
    min_y: float
    max_x: float
    max_y: float


class ResourcePatch(BaseModel):
    resource: str
    center: Position
    nearest_tile: Position
    distance: float
    tile_count: int
    total_amount: int
    bounds: PatchBounds
    perimeter_clear_tiles: EmptyDictAsList[Position] = Field(default_factory=list)


class ScanResourcesResult(BaseModel):
    origin: Position
    radius: float
    total_patches: int = 0
    patches: EmptyDictAsList[ResourcePatch] = Field(default_factory=list)


class ScannedEntity(BaseModel):
    unit_number: int | None = None
    name: str
    type: str
    position: Position
    distance: float
    direction: Direction = "north"
    force: str = "neutral"
    owner_agent_id: str | None = None


class ScanEntitiesResult(BaseModel):
    origin: Position
    radius: float
    total: int = 0
    offset: int = 0
    limit: int = 25
    entities: EmptyDictAsList[ScannedEntity] = Field(default_factory=list)


class HostileEntity(BaseModel):
    unit_number: int | None = None
    name: str
    type: str
    position: Position
    distance: float
    health: float | None = None
    max_health: float | None = None


class ScanHostilesResult(BaseModel):
    center: Position
    radius: float
    total: int = 0
    hostiles: EmptyDictAsList[HostileEntity] = Field(default_factory=list)


class WaterEdgePlacement(BaseModel):
    position: Position
    direction: Direction = "north"
    distance: float
    output_position: Position
    inland_dir: Direction | None = None
    inland_clear_depth: int | None = None


class ScanWaterEdgesResult(BaseModel):
    origin: Position
    radius: float
    total: int = 0
    placements: EmptyDictAsList[WaterEdgePlacement] = Field(default_factory=list)


class ParcelArea(BaseModel):
    left_top: Position
    right_bottom: Position


class BuildableParcel(BaseModel):
    center: Position
    area: ParcelArea
    distance: float
    tree_count: int = 0


class ScanBuildableAreaResult(BaseModel):
    origin: Position
    radius: float
    width: int
    height: int
    avoid_resources: bool = True
    total_candidates: int = 0
    candidates: EmptyDictAsList[BuildableParcel] = Field(default_factory=list)


class RecipeItemAmount(BaseModel):
    name: str
    amount: float = 1


class RecipeSummary(BaseModel):
    name: str
    category: str = "crafting"
    energy: float = 0.5
    ingredients: EmptyDictAsList[RecipeItemAmount] = Field(default_factory=list)
    products: EmptyDictAsList[RecipeItemAmount] = Field(default_factory=list)


class GetRecipesResult(BaseModel):
    total: int = 0
    offset: int = 0
    limit: int = 20
    recipes: EmptyDictAsList[RecipeSummary] = Field(default_factory=list)


class TechnologySummary(BaseModel):
    name: str
    researched: bool = False
    researchable: bool = False
    count: int = 1
    ingredients: EmptyDictAsList[RecipeItemAmount] = Field(default_factory=list)
    prerequisites: EmptyDictAsList[str] = Field(default_factory=list)
    unlocks: EmptyDictAsList[str] = Field(default_factory=list)


class GetTechnologiesResult(BaseModel):
    current_research: str | None = None
    research_progress: float = 0.0
    total: int = 0
    offset: int = 0
    limit: int = 20
    technologies: EmptyDictAsList[TechnologySummary] = Field(default_factory=list)


class TaskStatusResult(BaseModel):
    task_id: str | None = None
    kind: str = "idle"
    status: str = "idle"
    path_state: str | None = None
    craft_mode: str | None = None
    progress: float = 0.0
    eta_ticks: int = 0
    position: Position = Field(default_factory=Position)
    completed_tick: int | None = None
    result: Any = None
    error: ErrorDetail | None = None
    paused: bool = False
    timed_out: bool = False
    hint: str | None = None


# --- Registry ---


@dataclass(frozen=True)
class ActionSpec:
    name: str
    description: str
    category: ActionCategory
    params_model: type[ActionParams]
    is_async: bool = False
    allow_when_paused: bool = False
    response_model: type[BaseModel] | None = None


_SPECS: tuple[ActionSpec, ...] = (
    ActionSpec(
        name="move_to",
        description="Pathfind around obstacles using request_path and walk the character to (x, y).",
        category="movement",
        params_model=MoveToParams,
        is_async=True,
    ),
    ActionSpec(
        name="mine_nearest",
        description="Hand-mine the nearest reachable resource tile, tree, or rock over real mining time.",
        category="gathering",
        params_model=MineNearestParams,
        is_async=True,
    ),
    ActionSpec(
        name="craft_item",
        description="Hand-craft an unlocked recipe over real crafting time using character inventory items.",
        category="crafting",
        params_model=CraftItemParams,
        is_async=True,
    ),
    ActionSpec(
        name="place_entity",
        description="Place a building from character inventory at (x, y) facing a cardinal string direction.",
        category="building",
        params_model=PlaceEntityParams,
    ),
    ActionSpec(
        name="rotate_entity",
        description="Rotate an existing reachable entity by unit_number or (x, y) to a cardinal string direction.",
        category="building",
        params_model=RotateEntityParams,
    ),
    ActionSpec(
        name="pick_up_entity",
        description="Deconstruct and pick up a reachable entity into character inventory.",
        category="building",
        params_model=PickUpEntityParams,
    ),
    ActionSpec(
        name="repair_entity",
        description="Repair a damaged reachable friendly entity using repair-packs from character inventory.",
        category="building",
        params_model=RepairEntityParams,
    ),
    ActionSpec(
        name="insert_items",
        description="Insert items from character inventory into a reachable machine, furnace, or chest.",
        category="inventory",
        params_model=InsertItemsParams,
    ),
    ActionSpec(
        name="take_items",
        description="Withdraw items from a reachable machine, furnace, or chest into character inventory.",
        category="inventory",
        params_model=TakeItemsParams,
    ),
    ActionSpec(
        name="set_recipe",
        description="Assign or clear the recipe on a reachable assembling machine.",
        category="factory",
        params_model=SetRecipeParams,
    ),
    ActionSpec(
        name="set_research",
        description="Start or queue a technology for the agent's force.",
        category="factory",
        params_model=SetResearchParams,
    ),
    ActionSpec(
        name="cancel_task",
        description="Cancel the agent's active walking, mining, crafting, or waiting task.",
        category="task",
        params_model=CancelTaskParams,
        allow_when_paused=True,
    ),
    ActionSpec(
        name="get_task_status",
        description="Inspect progress or terminal result of an active or recently completed task.",
        category="task",
        params_model=GetTaskStatusParams,
        allow_when_paused=True,
        response_model=TaskStatusResult,
    ),
    ActionSpec(
        name="wait_ticks",
        description="Wait for a bounded number of simulation ticks (60 ticks = 1s).",
        category="task",
        params_model=WaitTicksParams,
        is_async=True,
    ),
    ActionSpec(
        name="scan_resources",
        description="Scan contiguous resource patches within radius <= 64 around the agent or (x, y).",
        category="inspection",
        params_model=ScanResourcesParams,
        response_model=ScanResourcesResult,
    ),
    ActionSpec(
        name="scan_entities",
        description="Scan nearby non-resource entities within radius <= 64 with unit_number and owner info.",
        category="inspection",
        params_model=ScanEntitiesParams,
        response_model=ScanEntitiesResult,
    ),
    ActionSpec(
        name="scan_hostiles",
        description="Scan nearby enemy-force units, spawners, and turrets within radius <= 64 sorted by distance.",
        category="inspection",
        params_model=ScanHostilesParams,
        response_model=ScanHostilesResult,
    ),
    ActionSpec(
        name="scan_water_edges",
        description="Scan shoreline tiles within radius <= 64 for valid offshore-pump placements sorted by distance.",
        category="inspection",
        params_model=ScanWaterEdgesParams,
        response_model=ScanWaterEdgesResult,
    ),
    ActionSpec(
        name="scan_buildable_area",
        description="Scan bounded flat buildable rectangles avoiding water, cliffs, buildings, and optional ore patches.",
        category="inspection",
        params_model=ScanBuildableAreaParams,
        response_model=ScanBuildableAreaResult,
    ),
    ActionSpec(
        name="inspect_entity",
        description="Inspect inventories, recipe, status, energy, direction, and progress of one entity.",
        category="inspection",
        params_model=InspectEntityParams,
    ),
    ActionSpec(
        name="check_placement",
        description="Dry-run can_place_entity at (x, y) returning blocking entity and nearest_valid_position.",
        category="inspection",
        params_model=CheckPlacementParams,
    ),
    ActionSpec(
        name="get_recipes",
        description="List unlocked recipes with ingredients, products, category, and craft energy.",
        category="inspection",
        params_model=GetRecipesParams,
        response_model=GetRecipesResult,
    ),
    ActionSpec(
        name="get_technologies",
        description="List technologies with prerequisites, costs, and unlocked recipes.",
        category="inspection",
        params_model=GetTechnologiesParams,
        response_model=GetTechnologiesResult,
    ),
    ActionSpec(
        name="say",
        description="Broadcast a color-coded in-game chat message from this agent (<= 200 chars).",
        category="coordination",
        params_model=SayParams,
    ),
    ActionSpec(
        name="message_agent",
        description="Send a direct message to another agent with an in-game speech bubble and 3s comm line (<= 160 chars).",
        category="coordination",
        params_model=MessageAgentParams,
        response_model=MessageAgentResult,
    ),
    ActionSpec(
        name="add_chart_tag",
        description="Place a labeled map chart tag with optional item, fluid, or virtual signal icon.",
        category="coordination",
        params_model=AddChartTagParams,
    ),
)

ACTION_REGISTRY: dict[str, ActionSpec] = {spec.name: spec for spec in _SPECS}


def format_validation_error(action: str, exc: ValidationError) -> ErrorDetail:
    """Convert Pydantic ValidationError into a self-correcting ErrorDetail envelope."""
    errors = exc.errors(include_url=False)
    hints: list[str] = []
    compact_errors: list[dict[str, Any]] = []
    for err in errors:
        loc = ".".join(str(part) for part in err.get("loc", ()))
        msg = str(err.get("msg", "Invalid parameter"))
        compact_errors.append({"field": loc, "message": msg, "type": err.get("type", "")})
        if loc == "direction" or loc.endswith(".direction"):
            hints.append("Use string directions only: 'north', 'east', 'south', or 'west' (Factorio 2.0 16-way integers are rejected).")
        elif loc == "thought":
            hints.append("Keep thought concise (<= 48 characters).")

    if not hints:
        hints.append(f"Check required parameters and bounds for action '{action}'.")

    return ErrorDetail(
        code="INVALID_PARAMS",
        message=f"Invalid parameters for action '{action}': {compact_errors[0]['field'] or 'params'} — {compact_errors[0]['message']}",
        details={"action": action, "errors": compact_errors},
        hint=" ".join(dict.fromkeys(hints)),
    )


def validate_action_params(action: str, raw_params: dict[str, Any] | None) -> tuple[ActionSpec, ActionParams]:
    """Validate an action name and raw payload against ACTION_REGISTRY."""
    spec = ACTION_REGISTRY.get(action)
    if spec is None:
        raise KeyError(action)
    validated = spec.params_model.model_validate(raw_params or {})
    return spec, validated


def coerce_action_response(spec: ActionSpec, raw_data: Any) -> Any:
    """Apply EmptyDictAsList coercion via the action's response_model when present."""
    if spec.response_model is None or not isinstance(raw_data, dict):
        return raw_data
    return spec.response_model.model_validate(raw_data).model_dump(exclude_none=True)
