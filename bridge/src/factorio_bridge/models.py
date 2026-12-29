"""Pydantic v2 contracts and Lua empty-table coercion for the Factorio bridge."""

from __future__ import annotations

import math
from typing import Annotated, Any, Literal, TypeVar

from pydantic import BaseModel, BeforeValidator, Field, model_validator

T = TypeVar("T")


def _coerce_empty_dict_to_list(value: Any) -> Any:
    """Coerce Lua's `helpers.table_to_json({})` (`{}`) to an empty list `[]`."""
    if value == {}:
        return []
    return value


EmptyDictAsList = Annotated[list[T], BeforeValidator(_coerce_empty_dict_to_list)]


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)
    hint: str = ""


class RpcResponse(BaseModel):
    req_id: str = ""
    tick: int = 0
    ok: bool
    data: Any = None
    error: ErrorDetail | None = None


class Position(BaseModel):
    x: float = 0.0
    y: float = 0.0


class ActiveTask(BaseModel):
    task_id: str | None = None
    kind: str = "idle"
    status: str = "idle"
    target: Any = None
    started_tick: int = 0
    eta_tick: int | None = None
    progress: float | None = None
    path_state: str | None = None
    craft_mode: str | None = None


class CraftingQueueItem(BaseModel):
    recipe: str
    count: int = 1


class AgentStats(BaseModel):
    mined: int = 0
    crafted: int = 0
    placed: int = 0


class AgentSummary(BaseModel):
    id: str
    parent_agent_id: str | None = None
    role: str = "engineer"
    color: str = "#38BDF8"
    unit_number: int | None = None
    position: Position = Field(default_factory=Position)
    health: float = 0.0
    max_health: float = 250.0
    paused: bool = False
    active_task: ActiveTask = Field(default_factory=ActiveTask)
    path_waypoints: EmptyDictAsList[Position] = Field(default_factory=list)
    thought_summary: str = ""
    inventory: dict[str, int] = Field(default_factory=dict)
    crafting_queue: EmptyDictAsList[CraftingQueueItem] = Field(default_factory=list)
    stats: AgentStats = Field(default_factory=AgentStats)
    owned_entities: int = 0
    unacknowledged_directives: int = 0


class Landmark(BaseModel):
    kind: str
    name: str
    x: float
    y: float
    agent_id: str | None = None
    tick: int = 0


class ProductionStats(BaseModel):
    items_produced_total: dict[str, int] = Field(default_factory=dict)
    items_consumed_total: dict[str, int] = Field(default_factory=dict)
    items_produced_per_min: dict[str, float] = Field(default_factory=dict)
    items_consumed_per_min: dict[str, float] = Field(default_factory=dict)


class ElectricNetworkSummary(BaseModel):
    network_id: int
    production_watts: float = 0.0
    consumption_watts: float = 0.0
    produced_joules: float = 0.0
    consumed_joules: float = 0.0


class PowerStats(BaseModel):
    network_count: int = 0
    production_watts: float = 0.0
    consumption_watts: float = 0.0
    produced_joules: float = 0.0
    consumed_joules: float = 0.0
    accumulator_joules: float = 0.0
    networks: EmptyDictAsList[ElectricNetworkSummary] = Field(default_factory=list)


class ResearchStats(BaseModel):
    current_research: str | None = None
    research_progress: float = 0.0


class ReservationArea(BaseModel):
    left_top: Position
    right_bottom: Position

    @model_validator(mode="after")
    def _normalize_and_validate(self) -> ReservationArea:
        coords = (
            self.left_top.x,
            self.left_top.y,
            self.right_bottom.x,
            self.right_bottom.y,
        )
        if not all(math.isfinite(val) for val in coords):
            raise ValueError("Reservation area coordinates must be finite numbers")
        min_x = min(self.left_top.x, self.right_bottom.x)
        max_x = max(self.left_top.x, self.right_bottom.x)
        min_y = min(self.left_top.y, self.right_bottom.y)
        max_y = max(self.left_top.y, self.right_bottom.y)
        width = max_x - min_x
        height = max_y - min_y
        if width <= 0 or height <= 0:
            raise ValueError("Reservation area must have non-zero width and height.")
        if width > 512 or height > 512:
            raise ValueError("Reservation area width and height must each be <= 512 tiles.")
        self.left_top = Position(x=min_x, y=min_y)
        self.right_bottom = Position(x=max_x, y=max_y)
        return self


class ReservationRequest(BaseModel):
    agent_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    label: str = Field(default="zone", min_length=1, max_length=48)
    area: ReservationArea | None = None
    task_key: str | None = Field(default=None, min_length=1, max_length=64)
    strict: bool = False
    ttl_s: float = Field(default=120.0, ge=10.0, le=600.0)

    @model_validator(mode="after")
    def _require_area_or_task(self) -> ReservationRequest:
        if self.area is None and not self.task_key:
            raise ValueError("Provide either 'area' or 'task_key' (or both) for a reservation.")
        return self


class ReservationRenewRequest(BaseModel):
    ttl_s: float = Field(default=120.0, ge=10.0, le=600.0)


class ReservationRecord(BaseModel):
    reservation_id: str
    agent_id: str
    label: str
    color: str = "#38BDF8"
    area: ReservationArea | None = None
    task_key: str | None = None
    strict: bool = False
    ttl_s: float = 120.0
    created_ts_ms: int
    expires_ts_ms: int


class ReservationConflict(BaseModel):
    reservation_id: str
    agent_id: str
    label: str
    strict: bool = False
    reason: Literal["area_overlap", "task_key", "both"]
    task_key: str | None = None
    area: ReservationArea | None = None


class ReservationResponse(BaseModel):
    reservation: ReservationRecord
    conflicts: list[ReservationConflict] = Field(default_factory=list)


class TelemetrySnapshot(BaseModel):
    tick: int = 0
    ups: float = 60.0
    overlay_enabled: bool = True
    agents: EmptyDictAsList[AgentSummary] = Field(default_factory=list)
    landmarks: EmptyDictAsList[Landmark] = Field(default_factory=list)
    reservations: EmptyDictAsList[ReservationRecord] = Field(default_factory=list)
    production: ProductionStats = Field(default_factory=ProductionStats)
    power: PowerStats = Field(default_factory=PowerStats)
    research: ResearchStats = Field(default_factory=ResearchStats)


EventKind = Literal[
    "telemetry",
    "agent_action",
    "agent_thought",
    "control",
    "error",
    "map_landmark",
    "reservation",
]


class EventEnvelope(BaseModel):
    seq: int
    ts_ms: int
    tick: int
    kind: EventKind
    agent_id: str | None = None
    parent_agent_id: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)


class DirectiveRecord(BaseModel):
    directive_id: str
    agent_id: str
    text: str
    status: Literal["queued", "acknowledged", "failed"] = "queued"
    created_ts_ms: int
    updated_ts_ms: int
    ack_note: str | None = None


class DiscreteEventMarker(BaseModel):
    seq: int
    ts_ms: int
    tick: int
    kind: EventKind
    agent_id: str | None = None
    summary: str = ""


class RunSummary(BaseModel):
    run_id: str
    active: bool = False
    size_bytes: int = 0
    modified_ts_ms: int = 0


class RunIndex(BaseModel):
    run_id: str
    event_count: int = 0
    first_seq: int | None = None
    last_seq: int | None = None
    first_tick: int | None = None
    last_tick: int | None = None
    first_ts_ms: int | None = None
    last_ts_ms: int | None = None
    duration_ms: int = 0
    agents: list[str] = Field(default_factory=list)
    markers: list[DiscreteEventMarker] = Field(default_factory=list)


class RunEventsPage(BaseModel):
    run_id: str
    events: list[EventEnvelope] = Field(default_factory=list)
    next_seq: int = 0
    has_more: bool = False


class HealthStatus(BaseModel):
    bridge_ok: bool = True
    rcon_ok: bool = False
    rcon_error: ErrorDetail | None = None
    factorio_version: str | None = None
    active_mods: dict[str, str] = Field(default_factory=dict)
    run_id: str = ""
    tick: int = 0
    missed_polls: int = 0
    overlay_enabled: bool = True


class SpawnAgentRequest(BaseModel):
    agent_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    parent_agent_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9_-]+$",
    )
    role: str = Field(default="engineer", min_length=1, max_length=24)
    color: str | None = Field(default=None, pattern=r"^#[0-9A-Fa-f]{6}$")
    starter_kit: Literal["freeplay", "empty"] = "freeplay"
    position: Position | None = None
    force: str = "player"


class OverlayRequest(BaseModel):
    enabled: bool


class DirectiveRequest(BaseModel):
    text: str = Field(min_length=1, max_length=500)
    pause: bool = False


class DirectiveAckRequest(BaseModel):
    status: Literal["acknowledged", "failed"] = "acknowledged"
    note: str | None = Field(default=None, max_length=500)
