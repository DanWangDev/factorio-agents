"""Pydantic v2 contracts and Lua empty-table coercion for the Factorio bridge."""

from __future__ import annotations

import math
from typing import Annotated, Any, Literal, TypeVar
from urllib.parse import urlsplit

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator, model_validator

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
    reflex_retreat_on_damage: bool = True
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
    completed_technologies: EmptyDictAsList[str] = Field(default_factory=list)


ResearchStatus = ResearchStats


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


class WorldEventRecord(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: int
    tick: int = 0
    subtype: str
    agent_id: str | None = None
    owner_agent_id: str | None = None
    unit_number: int | None = None
    entity_name: str | None = None
    entity_type: str | None = None
    position: Position | None = None
    health: float | None = None
    max_health: float | None = None
    damage_amount: float | None = None
    cause_name: str | None = None
    cause_force: str | None = None
    is_agent: bool | None = None
    task_id: str | None = None
    kind: str | None = None
    code: str | None = None
    message: str | None = None
    from_pos: Position | None = Field(default=None, alias="from")
    retreat_target: Position | None = None
    details: dict[str, Any] = Field(default_factory=dict)


class InspectEntityResult(BaseModel):
    unit_number: int | None = None
    name: str
    type: str
    force: str = "neutral"
    position: Position
    distance: float
    in_reach: bool = False
    direction: Literal["north", "east", "south", "west"] = "north"
    health: float | None = None
    max_health: float | None = None
    status: str | None = None
    energy: float = 0.0
    electric_network_id: int | None = None
    recipe: str | None = None
    crafting_progress: float | None = None
    mining_progress: float | None = None
    owner_agent_id: str | None = None
    inventories: dict[str, dict[str, int]] = Field(default_factory=dict)


class BatchOpRequest(BaseModel):
    agent_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    action: str = Field(min_length=1, max_length=64)
    params: dict[str, Any] = Field(default_factory=dict)


class BatchRequest(BaseModel):
    ops: list[BatchOpRequest] = Field(min_length=1, max_length=16)


class BatchOpResult(BaseModel):
    index: int
    agent_id: str
    action: str
    ok: bool
    data: Any = None
    error: ErrorDetail | None = None


class BatchResponse(BaseModel):
    tick: int = 0
    results: EmptyDictAsList[BatchOpResult] = Field(default_factory=list)


class TelemetrySnapshot(BaseModel):
    tick: int = 0
    ups: float = 60.0
    map_seed: int | None = None
    overlay_enabled: bool = True
    agents: EmptyDictAsList[AgentSummary] = Field(default_factory=list)
    landmarks: EmptyDictAsList[Landmark] = Field(default_factory=list)
    reservations: EmptyDictAsList[ReservationRecord] = Field(default_factory=list)
    production: ProductionStats = Field(default_factory=ProductionStats)
    power: PowerStats = Field(default_factory=PowerStats)
    research: ResearchStats = Field(default_factory=ResearchStats)
    world_events: EmptyDictAsList[WorldEventRecord] = Field(default_factory=list)
    last_world_event_id: int = 0


EventKind = Literal[
    "telemetry",
    "agent_action",
    "agent_thought",
    "control",
    "error",
    "map_landmark",
    "reservation",
    "world_event",
    "alert",
    "dag_update",
    "llm_call",
    "comms",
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
    map_seed: int | None = None
    missed_polls: int = 0
    overlay_enabled: bool = True
    maintenance_mode: bool = False


HealthResponse = HealthStatus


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
    reflex_retreat_on_damage: bool = True


class OverlayRequest(BaseModel):
    enabled: bool


class DirectiveRequest(BaseModel):
    text: str = Field(min_length=1, max_length=500)
    pause: bool = False


class DirectiveAckRequest(BaseModel):
    status: Literal["acknowledged", "failed"] = "acknowledged"
    note: str | None = Field(default=None, max_length=500)


SwarmMode = Literal["auto", "gemini", "heuristic"]
SwarmRunnerStateKind = Literal[
    "idle",
    "starting",
    "running",
    "stopping",
    "completed",
    "failed",
]


class SwarmControlState(BaseModel):
    goal: str = Field(default="", max_length=500)
    goal_version: int = Field(default=1, ge=1)
    preset: str = Field(default="smelting", max_length=64)
    mode: str | None = Field(default=None, max_length=32)
    policy_mode: Literal["gemini", "heuristic"] = "heuristic"
    effective_policy_mode: str | None = Field(default=None, max_length=32)
    runner_state: str | None = Field(default=None, max_length=32)
    llm_frozen: bool = False
    auto_expand_phases: bool = True
    budget_cap_usd: float = Field(default=5.0, ge=0.0, allow_inf_nan=False)
    max_rpm: int = Field(default=30, ge=1)
    updated_ts_ms: int = 0


class GoalUpdateRequest(BaseModel):
    goal: str = Field(min_length=1, max_length=500)
    preset: str | None = Field(default=None, max_length=64)
    strategy: Literal["append", "replan_tail"] = "replan_tail"


class SwarmControlUpdateRequest(BaseModel):
    goal: str | None = Field(default=None, max_length=500)
    preset: str | None = Field(default=None, max_length=64)
    mode: str | None = Field(default=None, max_length=32)
    policy_mode: Literal["gemini", "heuristic"] | None = None
    effective_policy_mode: str | None = Field(default=None, max_length=32)
    runner_state: SwarmRunnerStateKind | None = None
    llm_frozen: bool | None = None
    auto_expand_phases: bool | None = None
    budget_cap_usd: float | None = Field(default=None, ge=0.0, allow_inf_nan=False)
    max_rpm: int | None = Field(default=None, ge=1)


SwarmCommandKind = Literal[
    "reset_bot",
    "retry_node",
    "force_replan",
    "inject_fault",
    "save_checkpoint",
    "stop_swarm",
]


class SwarmCommandRequest(BaseModel):
    command: SwarmCommandKind
    agent_id: str | None = Field(default=None, max_length=64)
    node_id: str | None = Field(default=None, max_length=64)
    note: str | None = Field(default=None, max_length=500)


class SwarmCommandAckRequest(BaseModel):
    status: Literal["acknowledged", "failed"] = "acknowledged"
    note: str | None = Field(default=None, max_length=500)


class SwarmCommandRecord(BaseModel):
    command_id: str
    command: SwarmCommandKind
    agent_id: str | None = None
    node_id: str | None = None
    note: str | None = None
    status: Literal["pending", "acknowledged", "failed"] = "pending"
    created_ts_ms: int
    updated_ts_ms: int
    ack_note: str | None = None


class LlmCallRecord(BaseModel):
    agent_id: str = Field(min_length=1, max_length=64)
    role: str = Field(default="worker", max_length=32)
    model: str = Field(default="gemini-2.5-flash", max_length=128)
    purpose: str = Field(default="step", max_length=128)
    latency_ms: float = Field(default=0.0, ge=0.0, allow_inf_nan=False)
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    cached_tokens: int = Field(default=0, ge=0)
    est_cost_usd: float = Field(default=0.0, ge=0.0, allow_inf_nan=False)
    status: Literal["ok", "error", "rate_limited", "fallback"] = "ok"
    digest_summary: str | None = Field(default=None, max_length=500)
    decision: str | None = Field(default=None, max_length=500)
    rationale: str | None = Field(default=None, max_length=500)
    error_code: str | None = Field(default=None, max_length=64)
    ts_ms: int = 0


class LlmSummary(BaseModel):
    total_calls: int = 0
    error_calls: int = 0
    rate_limited_calls: int = 0
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    total_cached_tokens: int = 0
    total_est_cost_usd: float = 0.0
    avg_latency_ms: float = 0.0
    calls_last_minute: int = 0
    by_agent: dict[str, int] = Field(default_factory=dict)
    by_model: dict[str, int] = Field(default_factory=dict)
    recent_calls: list[LlmCallRecord] = Field(default_factory=list)


class CheckpointRequest(BaseModel):
    name: str = Field(min_length=1, max_length=48, pattern=r"^[A-Za-z0-9_-]{1,48}$")


DrillKind = Literal["furnace_loss", "power_outage", "defense_drill"]


class DrillRequest(BaseModel):
    agent_id: str | None = Field(default=None, max_length=64)
    position: Position | None = None


class RunMetadataRequest(BaseModel):
    goal: str | None = Field(default=None, max_length=500)
    mode: str | None = Field(default=None, max_length=32)
    worker_model: str | None = Field(default=None, max_length=128)
    coordinator_model: str | None = Field(default=None, max_length=128)
    checkpoint_name: str | None = Field(default=None, max_length=64)
    tags: list[str] | None = None
    notes: str | None = Field(default=None, max_length=2000)

    @field_validator("tags")
    @classmethod
    def _validate_tags(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        if len(value) > 20:
            raise ValueError("tags may contain at most 20 items.")
        cleaned: list[str] = []
        for raw in value:
            tag = str(raw).strip()
            if not tag:
                raise ValueError("tags must contain non-empty strings.")
            if len(tag) > 64:
                raise ValueError("each tag must be at most 64 characters.")
            cleaned.append(tag)
        return cleaned


class RunMetadataRecord(BaseModel):
    run_id: str
    started_ts_ms: int = 0
    goal: str = ""
    mode: str = ""
    worker_model: str = ""
    coordinator_model: str = ""
    checkpoint_name: str = ""
    tags: list[str] = Field(default_factory=list)
    notes: str = ""
    updated_ts_ms: int = 0


SwarmPreset = Literal[
    "smelting",
    "steam_power",
    "red_science",
    "automation",
    "green_science",
]

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def _validate_loopback_broker_url(value: str | None) -> str | None:
    if value is None:
        return None
    if not value or any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in value):
        raise ValueError("broker_url must not contain whitespace or control characters.")
    if "?" in value or "#" in value:
        raise ValueError("broker_url must not contain query parameters or fragments.")
    parts = urlsplit(value)
    if parts.scheme != "http":
        raise ValueError("broker_url must use the http:// scheme.")
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise ValueError("broker_url must not contain credentials.")
    if parts.query or parts.fragment:
        raise ValueError("broker_url must not contain query parameters or fragments.")
    if parts.path not in ("", "/"):
        raise ValueError("broker_url must not include a non-root path.")
    if parts.hostname not in _LOOPBACK_HOSTS:
        raise ValueError("broker_url host must be a loopback host (127.0.0.1, localhost, or ::1).")
    try:
        port = parts.port
    except ValueError as exc:
        raise ValueError("broker_url port must be an integer between 1 and 65535.") from exc
    if port is None:
        if parts.netloc.endswith(":"):
            raise ValueError("broker_url port must be an integer between 1 and 65535.")
    elif not (1 <= port <= 65535):
        raise ValueError("broker_url port must be between 1 and 65535.")
    return value


def _validate_goal_text(value: str | None) -> str | None:
    if value is None:
        return None
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ValueError("goal must not contain NUL or ASCII control characters.")
    return value


class WorldResetRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seed: int | None = Field(default=None, ge=0, le=4_294_967_295)
    peaceful_mode: bool | None = None
    timeout_s: float = Field(default=90.0, ge=5.0, le=300.0, allow_inf_nan=False)
    stop_swarm: bool = True


class WorldResetResponse(BaseModel):
    ok: bool = True
    run_id: str
    tick: int = 0
    map_seed: int | None = None
    peaceful_mode: bool | None = None
    active_mods: dict[str, str] = Field(default_factory=dict)
    swarm_stopped: bool = False


class SwarmLaunchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: SwarmMode = "auto"
    preset: SwarmPreset = "smelting"
    goal: str | None = Field(default=None, max_length=500)
    model: str = Field(
        default="gemini-2.5-flash",
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$",
    )
    coordinator_model: str = Field(
        default="gemini-2.5-flash",
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$",
    )
    duration_s: float = Field(default=180.0, ge=0.0, le=86400.0, allow_inf_nan=False)
    inject_fault: bool = False
    skip_cleanup: bool = False
    budget_cap_usd: float | None = Field(default=None, ge=0.0, allow_inf_nan=False)
    max_rpm: int | None = Field(default=None, ge=1, le=1000)
    broker_url: str | None = Field(default=None, max_length=256)

    @field_validator("broker_url")
    @classmethod
    def _check_broker_url(cls, value: str | None) -> str | None:
        return _validate_loopback_broker_url(value)

    @field_validator("goal")
    @classmethod
    def _check_goal(cls, value: str | None) -> str | None:
        return _validate_goal_text(value)


class SwarmStopRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    timeout_s: float = Field(default=10.0, ge=0.5, le=120.0, allow_inf_nan=False)
    cleanup_agents: bool = True


class MacroStepStatus(BaseModel):
    step: str
    status: Literal["pending", "running", "completed", "failed", "skipped"] = "pending"
    started_ts_ms: int | None = None
    ended_ts_ms: int | None = None
    detail: str = ""
    error: str | None = None


class MacroStatus(BaseModel):
    macro_id: str
    kind: str = "reset_and_run"
    status: Literal["running", "completed", "failed"] = "running"
    current_step: str | None = None
    started_ts_ms: int = 0
    ended_ts_ms: int | None = None
    steps: list[MacroStepStatus] = Field(default_factory=list)
    result: dict[str, Any] | None = None
    error: ErrorDetail | None = None


class SwarmRunnerStatus(BaseModel):
    state: SwarmRunnerStateKind = "idle"
    pid: int | None = None
    started_ts_ms: int | None = None
    ended_ts_ms: int | None = None
    exit_code: int | None = None
    config: dict[str, Any] | None = None
    gemini_key_available: bool = False
    active_macro: MacroStatus | None = None
    recent_logs: list[str] = Field(default_factory=list)


class ResetAndRunMacroRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    seed: int | None = Field(default=None, ge=0, le=4_294_967_295)
    peaceful_mode: bool | None = None
    reset_timeout_s: float = Field(default=90.0, ge=5.0, le=300.0, allow_inf_nan=False)
    mode: SwarmMode = "auto"
    preset: SwarmPreset = "smelting"
    goal: str | None = Field(default=None, max_length=500)
    model: str = Field(
        default="gemini-2.5-flash",
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$",
    )
    coordinator_model: str = Field(
        default="gemini-2.5-flash",
        min_length=1,
        max_length=128,
        pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$",
    )
    duration_s: float = Field(default=180.0, ge=0.0, le=86400.0, allow_inf_nan=False)
    inject_fault: bool = False
    skip_cleanup: bool = False
    budget_cap_usd: float | None = Field(default=None, ge=0.0, allow_inf_nan=False)
    max_rpm: int | None = Field(default=None, ge=1, le=1000)
    llm_frozen: bool = False
    auto_expand_phases: bool = True
    broker_url: str | None = Field(default=None, max_length=256)

    @field_validator("broker_url")
    @classmethod
    def _check_broker_url(cls, value: str | None) -> str | None:
        return _validate_loopback_broker_url(value)

    @field_validator("goal")
    @classmethod
    def _check_goal(cls, value: str | None) -> str | None:
        return _validate_goal_text(value)
