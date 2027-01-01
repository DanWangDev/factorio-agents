"""Deterministic Milestone DAG reconciler, patch engine, cost-bid allocator, and escalation builder.

This module runs with zero LLM calls and provides ground-truth milestone reconciliation,
hysteresis windows, optimistic version locking, cycle detection, protected-state guards,
sub-millisecond worker assignment, and compact (< 1.5 KB) event-driven world digests.
"""

from __future__ import annotations

import collections
import json
import math
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

from pydantic import BaseModel, Field

from factorio_bridge.models import (
    AgentSummary,
    Position,
    ReservationRecord,
    TelemetrySnapshot,
)

MilestoneStatus = Literal["PENDING", "READY", "RUNNING", "DONE", "DEGRADED", "BLOCKED"]

PROTECTED_STATES: frozenset[str] = frozenset({"RUNNING", "DONE"})
MAX_PATCH_HISTORY = 20
MAX_DIGEST_BYTES = 1536


class DagPatchError(Exception):
    """Structured rejection error raised when a DagPatch violates safety invariants."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.message = message
        self.details = details or {}


class DoneRule(BaseModel):
    """Deterministic ground-truth predicate for milestone completion."""

    kind: Literal[
        "item_produced_total",
        "item_produced_per_min",
        "power_satisfaction",
        "research_complete",
        "owned_entities",
        "zone_clear_hostiles",
        "electric_connectivity",
        "manual",
        "all_of",
        "any_of",
    ] = "item_produced_total"
    item: str | None = None
    min_value: float = 0.0
    baseline_mode: Literal["delta", "lifetime"] = "delta"
    technology: str | None = None
    agent_id: str | None = None
    entity_names: list[str] | None = None
    zone: str | None = None
    anchor_key: str | None = None
    source_key: str | None = None
    min_production_watts: float = 0.0
    sub_rules: list[DoneRule] = Field(default_factory=list)
    description: str = ""


class InvariantRule(BaseModel):
    """Ongoing ground-truth health predicate with hysteresis and fast-trigger alert support."""

    kind: Literal[
        "item_produced_per_min",
        "power_satisfaction",
        "owned_entities",
        "no_active_alert",
        "electric_connectivity",
        "zone_clear_hostiles",
        "all_of",
    ] = "item_produced_per_min"
    item: str | None = None
    min_value: float = 0.0
    agent_id: str | None = None
    zone: str | None = None
    anchor_key: str | None = None
    source_key: str | None = None
    min_production_watts: float = 0.0
    alert_types: list[str] = Field(default_factory=lambda: ["SECTOR_ATTACKED", "ENTITY_LOST"])
    entity_names: list[str] = Field(default_factory=list)
    degrade_after_s: float = Field(default=15.0, ge=0.0)
    fast_trigger_on_alert: bool = True
    fast_degrade_after_s: float = Field(default=0.0, ge=0.0)
    sub_rules: list[InvariantRule] = Field(default_factory=list)
    description: str = ""


class RuntimeBlocker(BaseModel):
    """Structured runtime blocker recorded on a milestone node."""

    code: str = Field(min_length=1, max_length=64)
    message: str = Field(default="", max_length=300)
    agent_id: str | None = Field(default=None, max_length=64)
    since_ts_ms: int = Field(default=0, ge=0)
    retry_count: int = Field(default=0, ge=0)


class MilestoneNode(BaseModel):
    """A single node in the versioned Factorio milestone DAG."""

    id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_.-]+$")
    title: str = ""
    role: str = "engineer"
    zone: str = "origin"
    zone_center: Position | None = None
    zone_radius: float = Field(default=40.0, gt=0.0)
    priority: int = 50
    depends_on: list[str] = Field(default_factory=list)
    status: MilestoneStatus = "PENDING"
    assigned_agent_id: str | None = None
    done_rule: DoneRule = Field(default_factory=DoneRule)
    invariant_rule: InvariantRule | None = None
    required_items: list[str] = Field(default_factory=list)
    degraded_reason: str | None = None
    blocker: RuntimeBlocker | None = None
    blocked_by: list[str] = Field(default_factory=list)
    invariant_summary: str = ""


class DagPatchOp(BaseModel):
    """A single safe, bounded patch operation against the milestone DAG."""

    op: Literal[
        "add_node",
        "add_dependency",
        "replace_blocked_node",
        "remove_pending_node",
        "reprioritize",
        "assign_zone",
    ]
    node: MilestoneNode | None = None
    node_id: str | None = None
    depends_on_id: str | None = None
    priority: int | None = None
    zone: str | None = None
    zone_center: Position | None = None


class DagPatch(BaseModel):
    """Optimistically versioned, patch-only mutation request from a Coordinator."""

    base_dag_version: int = Field(ge=0)
    scope: str = Field(default="global", min_length=1, max_length=64)
    reason: str = Field(default="", max_length=240)
    author: str = Field(default="coord-1", max_length=64)
    critical_override: bool = False
    ops: list[DagPatchOp] = Field(min_length=1, max_length=20)


class DagPatchRecord(BaseModel):
    """Audit record of an applied DAG patch."""

    dag_version: int
    base_dag_version: int
    scope: str
    reason: str
    author: str
    critical_override: bool = False
    op_count: int
    summary: str
    applied_ts_ms: int


class WorkerBid(BaseModel):
    """Deterministic cost-bid assignment result for a milestone node."""

    node_id: str
    agent_id: str
    cost: float
    distance: float
    preemption_penalty: float
    inventory_bonus: float
    role_bonus: float = 0.0
    reservation_bonus: float = 0.0


class EscalationPacket(BaseModel):
    """Compact (< 1.5 KB) event-driven World Digest sent to the Coordinator LLM."""

    trigger: Literal[
        "cold_start",
        "worker_escalation",
        "hostile_alert",
        "phase_complete",
        "goal_changed",
        "operator_replan",
    ]
    dag_version: int
    tick: int = 0
    reason: str
    operator_note: str | None = None
    degraded_nodes: list[dict[str, Any]] = Field(default_factory=list)
    blocked_nodes: list[str] = Field(default_factory=list)
    ready_nodes: list[str] = Field(default_factory=list)
    done_nodes: list[str] = Field(default_factory=list)
    active_alerts: list[dict[str, Any]] = Field(default_factory=list)
    agent_summary: list[dict[str, Any]] = Field(default_factory=list)
    production_totals: dict[str, int] = Field(default_factory=dict)
    power_summary: dict[str, Any] = Field(default_factory=dict)
    digest_bytes: int = 0


class DagSnapshot(BaseModel):
    """Serializable snapshot of the entire milestone DAG for REST, WS, Replay, and UI."""

    dag_version: int = Field(default=1, ge=0)
    goal: str = Field(default="", max_length=500)
    preset: str | None = Field(default=None, max_length=64)
    mode: str | None = Field(default=None, max_length=32)
    runner_state: str | None = Field(default=None, max_length=32)
    map_seed: int | None = None
    coordinator_llm_calls: int = Field(default=0, ge=0)
    tick: int = Field(default=0, ge=0)
    updated_ts_ms: int = Field(default=0, ge=0)
    status_counts: dict[str, int] = Field(default_factory=dict)
    nodes: list[MilestoneNode] = Field(default_factory=list, max_length=256)
    assignments: dict[str, str] = Field(default_factory=dict)
    patch_history: list[DagPatchRecord] = Field(default_factory=list, max_length=50)


DoneRule.model_rebuild()
InvariantRule.model_rebuild()


def _coerce_telemetry(telemetry: TelemetrySnapshot | Mapping[str, Any]) -> TelemetrySnapshot:
    if isinstance(telemetry, TelemetrySnapshot):
        return telemetry
    return TelemetrySnapshot.model_validate(telemetry)


def _coerce_agents(agents: Sequence[AgentSummary | Mapping[str, Any]]) -> list[AgentSummary]:
    result: list[AgentSummary] = []
    for agent in agents:
        if isinstance(agent, AgentSummary):
            result.append(agent)
        else:
            result.append(AgentSummary.model_validate(agent))
    return result


def _coerce_reservations(
    reservations: Sequence[ReservationRecord | Mapping[str, Any]],
) -> list[ReservationRecord]:
    result: list[ReservationRecord] = []
    for res in reservations:
        if isinstance(res, ReservationRecord):
            result.append(res)
        else:
            result.append(ReservationRecord.model_validate(res))
    return result


def _topological_order(nodes: Mapping[str, MilestoneNode]) -> list[str]:
    """Return a deterministic topological ordering or raise DagPatchError on cycles."""
    in_degree: dict[str, int] = {nid: 0 for nid in nodes}
    dependents: dict[str, list[str]] = {nid: [] for nid in nodes}

    for nid, node in nodes.items():
        for dep in node.depends_on:
            if dep not in nodes:
                raise DagPatchError(
                    "NODE_NOT_FOUND",
                    f"Node {nid!r} depends on unknown node {dep!r}",
                    details={"node_id": nid, "missing_dependency": dep},
                )
            dependents[dep].append(nid)
            in_degree[nid] += 1

    ready = collections.deque(sorted(nid for nid, deg in in_degree.items() if deg == 0))
    order: list[str] = []
    while ready:
        current = ready.popleft()
        order.append(current)
        next_ready: list[str] = []
        for child in dependents[current]:
            in_degree[child] -= 1
            if in_degree[child] == 0:
                next_ready.append(child)
        if next_ready:
            merged = sorted(list(ready) + next_ready)
            ready = collections.deque(merged)

    if len(order) != len(nodes):
        cyclic = sorted(nid for nid, deg in in_degree.items() if deg > 0)
        raise DagPatchError(
            "DAG_CYCLE_DETECTED",
            f"Patch introduces a dependency cycle involving: {', '.join(cyclic)}",
            details={"cyclic_nodes": cyclic},
        )
    return order


def _power_satisfaction(telemetry: TelemetrySnapshot) -> float:
    power = telemetry.power
    if power.network_count <= 0 or power.production_watts <= 0:
        return 0.0
    if power.consumption_watts <= 0:
        return 1.0
    return min(1.0, power.production_watts / power.consumption_watts)


def _check_electric_connectivity(
    anchor_key: str | None,
    source_key: str | None,
    connectivity: Mapping[str, int | None] | None,
) -> tuple[bool, str]:
    if not anchor_key or not source_key:
        return True, "no connectivity keys"
    if connectivity is None:
        return False, f"missing electric_network_connectivity for {anchor_key} <-> {source_key}"
    anchor_id = connectivity.get(anchor_key)
    source_id = connectivity.get(source_key)
    if anchor_id is None or source_id is None:
        return (
            False,
            f"disconnected grid ({anchor_key}={anchor_id}, {source_key}={source_id})",
        )
    if anchor_id != source_id:
        return (
            False,
            f"isolated power island ({anchor_key}={anchor_id} != {source_key}={source_id})",
        )
    return True, f"grid #{anchor_id} connected"


def _alert_matches_node(
    alert: Mapping[str, Any],
    node: MilestoneNode,
    inv: InvariantRule,
) -> bool:
    incident_type = str(alert.get("incident_type") or "")
    if inv.alert_types and incident_type not in inv.alert_types:
        return False

    target_zone = inv.zone or node.zone
    alert_zone = alert.get("zone")
    if isinstance(alert_zone, str) and alert_zone:
        if alert_zone == target_zone:
            return True
        return False

    target_agent = inv.agent_id or node.assigned_agent_id
    if target_agent and (
        alert.get("agent_id") == target_agent or alert.get("owner_agent_id") == target_agent
    ):
        return True

    if inv.entity_names:
        entity_name = alert.get("entity_name")
        entity_names = alert.get("entity_names")
        if isinstance(entity_name, str) and entity_name in inv.entity_names:
            return True
        if isinstance(entity_names, list) and any(name in inv.entity_names for name in entity_names):
            return True

    pos = alert.get("position")
    if node.zone_center is not None and isinstance(pos, Mapping):
        px = pos.get("x")
        py = pos.get("y")
        if isinstance(px, (int, float)) and isinstance(py, (int, float)):
            dist = math.hypot(float(px) - node.zone_center.x, float(py) - node.zone_center.y)
            if dist <= node.zone_radius:
                return True

    return False


class MilestoneDagReconciler:
    """Deterministic Milestone DAG engine with hysteresis, patch locks, and cost-bid assignment."""

    def __init__(
        self,
        nodes: Sequence[MilestoneNode] = (),
        *,
        goal: str = "",
        dag_version: int = 1,
        cooldown_s: float = 30.0,
        alert_ttl_s: float = 15.0,
        production_baseline: Mapping[str, int] | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        if dag_version < 0:
            raise ValueError("dag_version must be >= 0")
        if cooldown_s < 0:
            raise ValueError("cooldown_s must be >= 0")
        if alert_ttl_s < 0:
            raise ValueError("alert_ttl_s must be >= 0")
        self.goal = goal
        self._dag_version = int(dag_version)
        self.cooldown_s = float(cooldown_s)
        self.alert_ttl_s = float(alert_ttl_s)
        self.production_baseline: dict[str, int] = {
            str(k): int(v) for k, v in (production_baseline or {}).items()
        }
        self._clock = clock
        self._wall_clock = wall_clock
        self.coordinator_llm_calls: int = 0
        self._last_tick: int = 0

        self._nodes: dict[str, MilestoneNode] = {}
        for node in nodes:
            if node.id in self._nodes:
                raise ValueError(f"Duplicate milestone node id: {node.id!r}")
            self._nodes[node.id] = node.model_copy(deep=True)
        if self._nodes:
            _topological_order(self._nodes)

        self._breach_started_at: dict[str, float] = {}
        self._scope_cooldowns: dict[str, float] = {}
        self._patch_history: list[DagPatchRecord] = []
        self._last_phase_complete_version: int | None = None

    @property
    def dag_version(self) -> int:
        return self._dag_version

    @property
    def nodes(self) -> dict[str, MilestoneNode]:
        return self._nodes

    @property
    def patch_history(self) -> list[DagPatchRecord]:
        return list(self._patch_history)

    def get_node(self, node_id: str) -> MilestoneNode | None:
        return self._nodes.get(node_id)

    def capture_production_baseline(
        self,
        telemetry: TelemetrySnapshot | Mapping[str, Any],
    ) -> dict[str, int]:
        """Snapshot current lifetime production totals so delta-mode DoneRules track new output."""
        snap = _coerce_telemetry(telemetry)
        self.production_baseline = {
            str(k): int(v) for k, v in snap.production.items_produced_total.items()
        }
        return dict(self.production_baseline)

    def set_goal(self, goal: str) -> str:
        """Update the high-level DAG goal and allow phase_complete re-evaluation."""
        self.goal = str(goal).strip()[:500]
        self._last_phase_complete_version = None
        return self.goal

    def reset_node(self, node_id: str) -> MilestoneNode:
        """Reset a DEGRADED, BLOCKED, or RUNNING node back to READY (or PENDING if deps unmet) and clear breach/assignment."""
        node = self._nodes.get(node_id)
        if node is None:
            raise KeyError(f"Unknown milestone node: {node_id!r}")
        if node.status in ("DEGRADED", "BLOCKED", "RUNNING", "PENDING"):
            deps_done = all(
                (dep := self._nodes.get(dep_id)) is not None and dep.status == "DONE"
                for dep_id in node.depends_on
            )
            node.status = "READY" if deps_done else "PENDING"
        node.assigned_agent_id = None
        node.degraded_reason = None
        node.blocked_by = []
        self._breach_started_at.pop(node_id, None)
        return node.model_copy(deep=True)

    def _filter_active_alerts(
        self,
        active_alerts: Sequence[Mapping[str, Any]],
    ) -> list[dict[str, Any]]:
        """Expire stale alerts (> alert_ttl_s) and deduplicate by seq/id/world_event_id."""
        now_mono = float(self._clock())
        now_wall_ms = int(self._wall_clock() * 1000)
        ttl_s = self.alert_ttl_s
        ttl_ms = ttl_s * 1000.0

        seen_keys: set[tuple[Any, ...]] = set()
        filtered: list[dict[str, Any]] = []
        for raw in active_alerts:
            if not isinstance(raw, Mapping):
                continue
            rec_at = raw.get("received_at")
            if isinstance(rec_at, (int, float)) and (now_mono - float(rec_at)) > ttl_s:
                continue
            ts_ms = raw.get("ts_ms")
            if isinstance(ts_ms, (int, float)) and (now_wall_ms - float(ts_ms)) > ttl_ms:
                continue

            dedup_id = raw.get("seq")
            if dedup_id is None:
                dedup_id = raw.get("id")
            if dedup_id is None:
                dedup_id = raw.get("world_event_id")
            if dedup_id is not None:
                key: tuple[Any, ...] = ("id", dedup_id)
            else:
                chunk = raw.get("chunk")
                chunk_key = (
                    (chunk.get("x"), chunk.get("y")) if isinstance(chunk, Mapping) else None
                )
                key = (
                    "sig",
                    raw.get("incident_type"),
                    raw.get("unit_number"),
                    raw.get("entity_name"),
                    raw.get("zone"),
                    raw.get("agent_id"),
                    raw.get("owner_agent_id"),
                    chunk_key,
                )
            if key in seen_keys:
                continue
            seen_keys.add(key)
            filtered.append(dict(raw))
        return filtered

    def _is_relevant_hostile_alert(
        self,
        alert: Mapping[str, Any],
        snap: TelemetrySnapshot,
    ) -> bool:
        """Return True iff a hostile/loss alert matches an active agent, owned entity, or active zone."""
        active_agent_ids = {a.id for a in snap.agents}
        alert_agent = alert.get("agent_id")
        owner_agent = alert.get("owner_agent_id")
        if isinstance(alert_agent, str) and alert_agent and (
            alert_agent in active_agent_ids or not active_agent_ids
        ):
            return True
        if isinstance(owner_agent, str) and owner_agent:
            return True

        active_zones = {n.zone for n in self._nodes.values() if n.zone}
        for n in self._nodes.values():
            if n.invariant_rule is not None and n.invariant_rule.zone:
                active_zones.add(n.invariant_rule.zone)

        alert_zone = alert.get("zone")
        if isinstance(alert_zone, str) and alert_zone and alert_zone in active_zones:
            return True

        pos = alert.get("position")
        if isinstance(pos, Mapping):
            px = pos.get("x")
            py = pos.get("y")
            if isinstance(px, (int, float)) and isinstance(py, (int, float)):
                for n in self._nodes.values():
                    if n.zone_center is not None:
                        if math.hypot(float(px) - n.zone_center.x, float(py) - n.zone_center.y) <= n.zone_radius:
                            return True

        for n in self._nodes.values():
            if n.invariant_rule is not None and _alert_matches_node(alert, n, n.invariant_rule):
                return True
        return False

    def mark_manual_done(self, node_id: str) -> None:
        """Mark a manual-predicate milestone as satisfied."""
        node = self._nodes.get(node_id)
        if node is None:
            raise KeyError(f"Unknown milestone node: {node_id!r}")
        if node.done_rule.kind == "manual":
            node.done_rule.min_value = 1.0

    def _evaluate_done_rule(
        self,
        rule: DoneRule,
        node: MilestoneNode,
        telemetry: TelemetrySnapshot,
        *,
        active_alerts: Sequence[Mapping[str, Any]],
        electric_network_connectivity: Mapping[str, int | None] | None,
        zone_hostiles: Mapping[str, int] | None,
        completed_technologies: set[str],
        manual_completions: set[str],
        owned_entity_counts: Mapping[str, int] | None = None,
    ) -> tuple[bool, str]:
        if rule.kind == "all_of":
            if not rule.sub_rules:
                return True, "empty all_of"
            reasons: list[str] = []
            for sub in rule.sub_rules:
                ok, reason = self._evaluate_done_rule(
                    sub,
                    node,
                    telemetry,
                    active_alerts=active_alerts,
                    electric_network_connectivity=electric_network_connectivity,
                    zone_hostiles=zone_hostiles,
                    completed_technologies=completed_technologies,
                    manual_completions=manual_completions,
                    owned_entity_counts=owned_entity_counts,
                )
                if not ok:
                    return False, reason
                reasons.append(reason)
            return True, "; ".join(reasons)

        if rule.kind == "any_of":
            if not rule.sub_rules:
                return False, "empty any_of"
            last_reason = "no sub_rule satisfied"
            for sub in rule.sub_rules:
                ok, reason = self._evaluate_done_rule(
                    sub,
                    node,
                    telemetry,
                    active_alerts=active_alerts,
                    electric_network_connectivity=electric_network_connectivity,
                    zone_hostiles=zone_hostiles,
                    completed_technologies=completed_technologies,
                    manual_completions=manual_completions,
                    owned_entity_counts=owned_entity_counts,
                )
                if ok:
                    return True, reason
                last_reason = reason
            return False, last_reason

        if rule.kind == "item_produced_total":
            item = rule.item or ""
            current_total = int(telemetry.production.items_produced_total.get(item, 0))
            if rule.baseline_mode == "delta":
                baseline_total = int(self.production_baseline.get(item, 0))
                actual = max(0, current_total - baseline_total)
            else:
                actual = current_total
            ok = actual >= rule.min_value
            return ok, f"{item}: {actual}/{int(rule.min_value)}"

        if rule.kind == "item_produced_per_min":
            item = rule.item or ""
            actual = float(telemetry.production.items_produced_per_min.get(item, 0.0))
            ok = actual >= rule.min_value
            return ok, f"{item}: {actual:.1f}/{rule.min_value:.1f}/min"

        if rule.kind == "power_satisfaction":
            sat = _power_satisfaction(telemetry)
            watts_ok = telemetry.power.production_watts >= rule.min_production_watts
            conn_ok, conn_msg = _check_electric_connectivity(
                rule.anchor_key,
                rule.source_key,
                electric_network_connectivity,
            )
            ok = sat >= rule.min_value and watts_ok and conn_ok
            detail = f"power {sat * 100:.0f}% ({telemetry.power.production_watts / 1000.0:.0f} kW)"
            if not conn_ok:
                detail = f"{detail}, {conn_msg}"
            return ok, detail

        if rule.kind == "electric_connectivity":
            conn_ok, conn_msg = _check_electric_connectivity(
                rule.anchor_key,
                rule.source_key,
                electric_network_connectivity,
            )
            watts_ok = telemetry.power.production_watts >= rule.min_production_watts
            if not conn_ok:
                return False, conn_msg
            if not watts_ok:
                return (
                    False,
                    f"power {telemetry.power.production_watts:.0f}W < {rule.min_production_watts:.0f}W",
                )
            return True, conn_msg

        if rule.kind == "research_complete":
            tech = rule.technology or ""
            done = (
                tech in completed_technologies
                or tech in telemetry.research.completed_technologies
                or (
                    telemetry.research.current_research == tech
                    and telemetry.research.research_progress >= 1.0
                )
            )
            return done, f"research {tech}: {'done' if done else f'{telemetry.research.research_progress * 100:.0f}%'}"

        if rule.kind == "owned_entities":
            if rule.entity_names:
                wanted = set(rule.entity_names)
                if owned_entity_counts is not None:
                    actual = sum(int(owned_entity_counts.get(name, 0)) for name in wanted)
                else:
                    actual = sum(
                        1
                        for lm in telemetry.landmarks
                        if lm.kind == "entity_placed"
                        and lm.name in wanted
                        and (not rule.agent_id or lm.agent_id == rule.agent_id)
                    )
                ok = actual >= rule.min_value
                names_lbl = ",".join(rule.entity_names)
                return ok, f"owned_entities({names_lbl})={actual}/{int(rule.min_value)}"
            if rule.agent_id:
                agent = next((a for a in telemetry.agents if a.id == rule.agent_id), None)
                actual = agent.owned_entities if agent is not None else 0
            else:
                actual = sum(a.owned_entities for a in telemetry.agents)
            ok = actual >= rule.min_value
            return ok, f"owned_entities={actual}/{int(rule.min_value)}"

        if rule.kind == "zone_clear_hostiles":
            zone = rule.zone or node.zone
            hostile_count = int((zone_hostiles or {}).get(zone, 0))
            attack_active = any(
                str(a.get("incident_type") or "") == "SECTOR_ATTACKED"
                and (a.get("zone") == zone or a.get("zone") is None)
                for a in active_alerts
            )
            ok = hostile_count == 0 and not attack_active
            return ok, f"zone {zone} hostiles={hostile_count}"

        if rule.kind == "manual":
            ok = node.id in manual_completions or rule.min_value >= 1.0
            return ok, rule.description or ("complete" if ok else "pending")

        return False, f"unsupported rule {rule.kind}"

    def _evaluate_invariant_rule(
        self,
        inv: InvariantRule,
        node: MilestoneNode,
        telemetry: TelemetrySnapshot,
        *,
        active_alerts: Sequence[Mapping[str, Any]],
        electric_network_connectivity: Mapping[str, int | None] | None,
        zone_hostiles: Mapping[str, int] | None,
        owned_entity_counts: Mapping[str, int] | None = None,
    ) -> tuple[bool, bool, str]:
        """Return (is_healthy, is_fast_alert_trigger, summary_or_reason)."""
        matching_alerts = [
            alert for alert in active_alerts if _alert_matches_node(alert, node, inv)
        ]
        if inv.fast_trigger_on_alert and matching_alerts:
            first = matching_alerts[0]
            itype = str(first.get("incident_type") or "ALERT")
            entity = first.get("entity_name")
            reason = f"{itype} ({entity})" if entity else itype
            return False, True, reason

        if inv.kind == "all_of":
            summaries: list[str] = []
            for sub in inv.sub_rules:
                healthy, fast, msg = self._evaluate_invariant_rule(
                    sub,
                    node,
                    telemetry,
                    active_alerts=active_alerts,
                    electric_network_connectivity=electric_network_connectivity,
                    zone_hostiles=zone_hostiles,
                    owned_entity_counts=owned_entity_counts,
                )
                if not healthy:
                    return False, fast, msg
                summaries.append(msg)
            return True, False, "; ".join(summaries)

        if inv.kind == "no_active_alert":
            if matching_alerts:
                itype = str(matching_alerts[0].get("incident_type") or "ALERT")
                return False, True, itype
            return True, False, "no active alerts"

        if inv.kind == "item_produced_per_min":
            item = inv.item or ""
            actual = float(telemetry.production.items_produced_per_min.get(item, 0.0))
            ok = actual >= inv.min_value
            return ok, False, f"{item} {actual:.1f}/{inv.min_value:.1f}/min"

        if inv.kind == "power_satisfaction":
            sat = _power_satisfaction(telemetry)
            watts_ok = telemetry.power.production_watts >= inv.min_production_watts
            conn_ok, conn_msg = _check_electric_connectivity(
                inv.anchor_key,
                inv.source_key,
                electric_network_connectivity,
            )
            ok = sat >= inv.min_value and watts_ok and conn_ok
            detail = f"power {sat * 100:.0f}% ({telemetry.power.production_watts / 1000.0:.0f} kW)"
            if not conn_ok:
                return False, False, conn_msg
            if not ok:
                return False, False, f"{detail} < {inv.min_value * 100:.0f}%"
            return True, False, detail

        if inv.kind == "electric_connectivity":
            conn_ok, conn_msg = _check_electric_connectivity(
                inv.anchor_key,
                inv.source_key,
                electric_network_connectivity,
            )
            watts_ok = telemetry.power.production_watts >= inv.min_production_watts
            if not conn_ok:
                return False, False, conn_msg
            if not watts_ok:
                return (
                    False,
                    False,
                    f"power {telemetry.power.production_watts:.0f}W < {inv.min_production_watts:.0f}W",
                )
            return True, False, conn_msg

        if inv.kind == "owned_entities":
            if inv.entity_names:
                wanted = set(inv.entity_names)
                if owned_entity_counts is not None:
                    actual = sum(int(owned_entity_counts.get(name, 0)) for name in wanted)
                else:
                    actual = sum(
                        1
                        for lm in telemetry.landmarks
                        if lm.kind == "entity_placed"
                        and lm.name in wanted
                        and (not inv.agent_id or lm.agent_id == inv.agent_id)
                    )
                ok = actual >= inv.min_value
                names_lbl = ",".join(inv.entity_names)
                return ok, False, f"owned_entities({names_lbl})={actual}/{int(inv.min_value)}"
            if inv.agent_id:
                agent = next((a for a in telemetry.agents if a.id == inv.agent_id), None)
                actual = agent.owned_entities if agent is not None else 0
            else:
                actual = sum(a.owned_entities for a in telemetry.agents)
            ok = actual >= inv.min_value
            return ok, False, f"owned_entities {actual}/{int(inv.min_value)}"

        if inv.kind == "zone_clear_hostiles":
            zone = inv.zone or node.zone
            hostile_count = int((zone_hostiles or {}).get(zone, 0))
            ok = hostile_count == 0
            return ok, False, f"zone {zone} hostiles={hostile_count}"

        return True, False, "ok"

    def reconcile(
        self,
        telemetry: TelemetrySnapshot | Mapping[str, Any],
        *,
        active_alerts: Sequence[Mapping[str, Any]] = (),
        electric_network_connectivity: Mapping[str, int | None] | None = None,
        zone_hostiles: Mapping[str, int] | None = None,
        completed_technologies: Sequence[str] = (),
        manual_completions: Sequence[str] = (),
        owned_entity_counts: Mapping[str, int] | None = None,
    ) -> DagSnapshot:
        """Deterministically evaluate all nodes against ground-truth telemetry (0 LLM calls)."""
        snap = _coerce_telemetry(telemetry)
        self._last_tick = snap.tick
        if snap.map_seed is not None:
            self._last_map_seed = snap.map_seed
        now = float(self._clock())
        tech_set = set(completed_technologies) | set(snap.research.completed_technologies)
        manual_set = set(manual_completions)
        filtered_alerts = self._filter_active_alerts(active_alerts)

        order = _topological_order(self._nodes) if self._nodes else []

        for nid in order:
            node = self._nodes[nid]

            # 1. Inspect upstream dependency statuses
            unhealthy_deps = [
                dep
                for dep in node.depends_on
                if self._nodes[dep].status in ("DEGRADED", "BLOCKED")
            ]
            incomplete_deps = [
                dep for dep in node.depends_on if self._nodes[dep].status != "DONE"
            ]

            # 2. Evaluate ground-truth done_rule and invariant_rule
            done_ok, done_summary = self._evaluate_done_rule(
                node.done_rule,
                node,
                snap,
                active_alerts=filtered_alerts,
                electric_network_connectivity=electric_network_connectivity,
                zone_hostiles=zone_hostiles,
                completed_technologies=tech_set,
                manual_completions=manual_set,
                owned_entity_counts=owned_entity_counts,
            )

            inv_ok = True
            inv_fast = False
            inv_summary = done_summary
            if node.invariant_rule is not None:
                inv_ok, inv_fast, inv_summary = self._evaluate_invariant_rule(
                    node.invariant_rule,
                    node,
                    snap,
                    active_alerts=filtered_alerts,
                    electric_network_connectivity=electric_network_connectivity,
                    zone_hostiles=zone_hostiles,
                    owned_entity_counts=owned_entity_counts,
                )
            node.invariant_summary = inv_summary

            # 3. Apply state transitions with hysteresis & selective upstream blocking
            if unhealthy_deps:
                node.blocked_by = unhealthy_deps
                node.assigned_agent_id = None
                if node.status != "DEGRADED":
                    node.status = "BLOCKED"
                continue

            if incomplete_deps:
                node.blocked_by = []
                node.assigned_agent_id = None
                if node.status == "DEGRADED":
                    # Remain DEGRADED while recovery dependencies (e.g. M1a -> M1b) execute,
                    # releasing any pinned worker so it can execute the recovery prerequisite.
                    continue
                if node.status != "PENDING":
                    node.status = "PENDING"
                continue

            # All upstream dependencies are DONE.
            node.blocked_by = []

            if node.status == "DONE":
                if node.invariant_rule is not None:
                    if inv_ok:
                        self._breach_started_at.pop(nid, None)
                        node.degraded_reason = None
                    else:
                        breach_start = self._breach_started_at.setdefault(nid, now)
                        window = (
                            node.invariant_rule.fast_degrade_after_s
                            if inv_fast
                            else node.invariant_rule.degrade_after_s
                        )
                        if (now - breach_start) >= window:
                            node.status = "DEGRADED"
                            node.degraded_reason = inv_summary
                            node.assigned_agent_id = None
                continue

            if node.status == "DEGRADED":
                if done_ok and inv_ok:
                    self._breach_started_at.pop(nid, None)
                    node.status = "DONE"
                    node.degraded_reason = None
                    node.assigned_agent_id = None
                elif not inv_ok:
                    node.degraded_reason = inv_summary
                continue

            # Node is PENDING, READY, RUNNING, or BLOCKED with all dependencies DONE
            if done_ok and inv_ok:
                self._breach_started_at.pop(nid, None)
                node.status = "DONE"
                node.degraded_reason = None
                node.assigned_agent_id = None
            elif node.status == "RUNNING":
                # Keep RUNNING while assigned worker executes
                pass
            else:
                node.status = "READY"

        return self.snapshot(tick=snap.tick)

    def apply_patch(self, patch: DagPatch | Mapping[str, Any]) -> DagPatchRecord:
        """Apply a versioned, patch-only mutation with concurrency, cooldown, state, and cycle locks."""
        parsed = patch if isinstance(patch, DagPatch) else DagPatch.model_validate(patch)
        now = float(self._clock())

        if parsed.base_dag_version != self._dag_version:
            raise DagPatchError(
                "STALE_DAG_VERSION",
                f"Patch targets dag_version={parsed.base_dag_version}, current is {self._dag_version}",
                details={
                    "base_dag_version": parsed.base_dag_version,
                    "current_dag_version": self._dag_version,
                },
            )

        if not parsed.critical_override:
            last_scope_patch = self._scope_cooldowns.get(parsed.scope)
            if last_scope_patch is not None:
                elapsed = now - last_scope_patch
                if elapsed < self.cooldown_s:
                    remaining = round(self.cooldown_s - elapsed, 2)
                    raise DagPatchError(
                        "COOLDOWN_ACTIVE",
                        f"Scope {parsed.scope!r} is on patch cooldown ({remaining}s remaining)",
                        details={
                            "scope": parsed.scope,
                            "cooldown_s": self.cooldown_s,
                            "remaining_s": remaining,
                        },
                    )

        # Clone all nodes so any validation/cycle failure leaves live DAG untouched.
        candidate: dict[str, MilestoneNode] = {
            nid: node.model_copy(deep=True) for nid, node in self._nodes.items()
        }
        summaries: list[str] = []
        breach_ids_to_clear: set[str] = set()

        def _sanitize_patched_node(node: MilestoneNode) -> MilestoneNode:
            return node.model_copy(
                deep=True,
                update={
                    "status": "PENDING",
                    "assigned_agent_id": None,
                    "degraded_reason": None,
                    "blocked_by": [],
                    "invariant_summary": "",
                },
            )

        for op in parsed.ops:
            if op.op == "add_node":
                if op.node is None:
                    raise DagPatchError("INVALID_PATCH_OP", "add_node requires 'node'")
                new_node = _sanitize_patched_node(op.node)
                existing = candidate.get(new_node.id)
                if existing is not None:
                    if existing.status in PROTECTED_STATES:
                        raise DagPatchError(
                            "PROTECTED_NODE_STATE",
                            f"Cannot overwrite {existing.status} node {existing.id!r}",
                            details={"node_id": existing.id, "status": existing.status},
                        )
                    raise DagPatchError(
                        "NODE_ALREADY_EXISTS",
                        f"Node {new_node.id!r} already exists",
                        details={"node_id": new_node.id},
                    )
                candidate[new_node.id] = new_node
                breach_ids_to_clear.add(new_node.id)
                summaries.append(f"+{new_node.id}")

            elif op.op == "add_dependency":
                if not op.node_id or not op.depends_on_id:
                    raise DagPatchError(
                        "INVALID_PATCH_OP",
                        "add_dependency requires 'node_id' and 'depends_on_id'",
                    )
                target = candidate.get(op.node_id)
                if target is None:
                    raise DagPatchError(
                        "NODE_NOT_FOUND",
                        f"Unknown target node {op.node_id!r}",
                        details={"node_id": op.node_id},
                    )
                if target.status in PROTECTED_STATES:
                    raise DagPatchError(
                        "PROTECTED_NODE_STATE",
                        f"Cannot mutate {target.status} node {target.id!r}",
                        details={"node_id": target.id, "status": target.status},
                    )
                if op.depends_on_id not in target.depends_on:
                    target.depends_on.append(op.depends_on_id)
                dep_node = candidate.get(op.depends_on_id)
                if dep_node is None or dep_node.status != "DONE":
                    target.assigned_agent_id = None
                summaries.append(f"{op.node_id}<-{op.depends_on_id}")

            elif op.op == "replace_blocked_node":
                if not op.node_id or op.node is None:
                    raise DagPatchError(
                        "INVALID_PATCH_OP",
                        "replace_blocked_node requires 'node_id' and 'node'",
                    )
                existing = candidate.get(op.node_id)
                if existing is None:
                    raise DagPatchError(
                        "NODE_NOT_FOUND",
                        f"Unknown node {op.node_id!r}",
                        details={"node_id": op.node_id},
                    )
                if existing.status in PROTECTED_STATES:
                    raise DagPatchError(
                        "PROTECTED_NODE_STATE",
                        f"Cannot replace {existing.status} node {existing.id!r}",
                        details={"node_id": existing.id, "status": existing.status},
                    )
                replacement = _sanitize_patched_node(op.node)
                if replacement.id != op.node_id:
                    if replacement.id in candidate:
                        raise DagPatchError(
                            "NODE_ALREADY_EXISTS",
                            f"Replacement node id {replacement.id!r} already exists",
                            details={"node_id": replacement.id},
                        )
                    del candidate[op.node_id]
                    candidate[replacement.id] = replacement
                    for other in candidate.values():
                        other.depends_on = [
                            replacement.id if dep == op.node_id else dep
                            for dep in other.depends_on
                        ]
                else:
                    candidate[op.node_id] = replacement
                breach_ids_to_clear.add(op.node_id)
                breach_ids_to_clear.add(replacement.id)
                summaries.append(f"replace:{op.node_id}->{replacement.id}")

            elif op.op == "remove_pending_node":
                if not op.node_id:
                    raise DagPatchError(
                        "INVALID_PATCH_OP",
                        "remove_pending_node requires 'node_id'",
                    )
                existing = candidate.get(op.node_id)
                if existing is None:
                    raise DagPatchError(
                        "NODE_NOT_FOUND",
                        f"Unknown node {op.node_id!r}",
                        details={"node_id": op.node_id},
                    )
                if existing.status in ("RUNNING", "DONE", "DEGRADED"):
                    raise DagPatchError(
                        "PROTECTED_NODE_STATE",
                        f"Cannot remove {existing.status} node {existing.id!r}",
                        details={"node_id": existing.id, "status": existing.status},
                    )
                dependents = [
                    other.id
                    for other in candidate.values()
                    if other.id != op.node_id and op.node_id in other.depends_on
                ]
                if dependents:
                    raise DagPatchError(
                        "NODE_HAS_DEPENDENTS",
                        f"Cannot remove node {op.node_id!r} because other nodes depend on it: {', '.join(sorted(dependents))}",
                        details={"node_id": op.node_id, "dependents": sorted(dependents)},
                    )
                del candidate[op.node_id]
                breach_ids_to_clear.add(op.node_id)
                summaries.append(f"-{op.node_id}")

            elif op.op == "reprioritize":
                if not op.node_id or op.priority is None:
                    raise DagPatchError(
                        "INVALID_PATCH_OP",
                        "reprioritize requires 'node_id' and 'priority'",
                    )
                target = candidate.get(op.node_id)
                if target is None:
                    raise DagPatchError(
                        "NODE_NOT_FOUND",
                        f"Unknown node {op.node_id!r}",
                        details={"node_id": op.node_id},
                    )
                if target.status in PROTECTED_STATES:
                    raise DagPatchError(
                        "PROTECTED_NODE_STATE",
                        f"Cannot reprioritize {target.status} node {target.id!r}",
                        details={"node_id": target.id, "status": target.status},
                    )
                target.priority = int(op.priority)
                summaries.append(f"prio:{op.node_id}={target.priority}")

            elif op.op == "assign_zone":
                if not op.node_id or not op.zone:
                    raise DagPatchError(
                        "INVALID_PATCH_OP",
                        "assign_zone requires 'node_id' and 'zone'",
                    )
                target = candidate.get(op.node_id)
                if target is None:
                    raise DagPatchError(
                        "NODE_NOT_FOUND",
                        f"Unknown node {op.node_id!r}",
                        details={"node_id": op.node_id},
                    )
                if target.status in PROTECTED_STATES:
                    raise DagPatchError(
                        "PROTECTED_NODE_STATE",
                        f"Cannot reassign zone on {target.status} node {target.id!r}",
                        details={"node_id": target.id, "status": target.status},
                    )
                target.zone = op.zone
                if op.zone_center is not None:
                    target.zone_center = op.zone_center.model_copy(deep=True)
                summaries.append(f"zone:{op.node_id}={target.zone}")

        # Validate dependency referential integrity and acyclicity across the whole DAG.
        _topological_order(candidate)

        self._nodes = candidate
        for cleared_id in breach_ids_to_clear:
            self._breach_started_at.pop(cleared_id, None)
        self._dag_version += 1
        self._scope_cooldowns[parsed.scope] = now
        self._last_phase_complete_version = None

        record = DagPatchRecord(
            dag_version=self._dag_version,
            base_dag_version=parsed.base_dag_version,
            scope=parsed.scope,
            reason=parsed.reason,
            author=parsed.author,
            critical_override=parsed.critical_override,
            op_count=len(parsed.ops),
            summary=", ".join(summaries)[:160],
            applied_ts_ms=int(self._wall_clock() * 1000),
        )
        self._patch_history.append(record)
        if len(self._patch_history) > MAX_PATCH_HISTORY:
            self._patch_history = self._patch_history[-MAX_PATCH_HISTORY:]
        return record

    def assign_workers(
        self,
        agents: Sequence[AgentSummary | Mapping[str, Any]],
        reservations: Sequence[ReservationRecord | Mapping[str, Any]] = (),
    ) -> list[WorkerBid]:
        """Deterministically assign available workers to DEGRADED and READY milestones (< 1 ms)."""
        parsed_agents = _coerce_agents(agents)
        parsed_res = _coerce_reservations(reservations)
        agents_by_id = {a.id: a for a in parsed_agents}

        # Clear assignments referencing missing or paused agents
        for node in self._nodes.values():
            if node.assigned_agent_id is not None:
                assigned = agents_by_id.get(node.assigned_agent_id)
                if assigned is None or assigned.paused:
                    node.assigned_agent_id = None
                    if node.status == "RUNNING":
                        node.status = "READY"

        # Map currently busy agents -> their running node
        busy_node_by_agent: dict[str, MilestoneNode] = {}
        for node in self._nodes.values():
            if node.assigned_agent_id and node.status in ("RUNNING", "DEGRADED"):
                busy_node_by_agent[node.assigned_agent_id] = node

        # Actionable nodes: DEGRADED or READY whose dependencies are all DONE and not already assigned
        actionable: list[MilestoneNode] = []
        for node in self._nodes.values():
            if node.status not in ("DEGRADED", "READY"):
                continue
            if node.assigned_agent_id is not None:
                continue
            if any(self._nodes[dep].status != "DONE" for dep in node.depends_on):
                continue
            actionable.append(node)

        # DEGRADED nodes always outrank READY nodes; then highest priority, then node id.
        actionable.sort(key=lambda n: (0 if n.status == "DEGRADED" else 1, -n.priority, n.id))

        claimed_this_pass: set[str] = set()
        bids: list[WorkerBid] = []

        for node in actionable:
            best_bid: WorkerBid | None = None
            for agent in sorted(parsed_agents, key=lambda a: a.id):
                if agent.paused or agent.id in claimed_this_pass:
                    continue
                if agent.role == "coordinator" and node.role != "coordinator":
                    continue

                current_node = busy_node_by_agent.get(agent.id)
                if current_node is not None:
                    # Never preempt another DEGRADED node or a higher/equal priority node
                    if current_node.status == "DEGRADED":
                        continue
                    if node.status != "DEGRADED" and current_node.priority >= node.priority:
                        continue
                    preemption_penalty = 25.0
                else:
                    preemption_penalty = 0.0

                if node.zone_center is not None:
                    distance = math.hypot(
                        agent.position.x - node.zone_center.x,
                        agent.position.y - node.zone_center.y,
                    )
                else:
                    distance = 0.0

                inv_bonus = 0.0
                if node.required_items:
                    matched_items = sum(
                        1 for item in node.required_items if agent.inventory.get(item, 0) > 0
                    )
                    inv_bonus = min(20.0, matched_items * 5.0)

                role_bonus = 10.0 if agent.role == node.role else 0.0

                res_bonus = 0.0
                for res in parsed_res:
                    if res.agent_id == agent.id and (
                        res.task_key == node.id or res.label.lower() == node.zone.lower()
                    ):
                        res_bonus = 5.0
                        break

                cost = round(distance + preemption_penalty - inv_bonus - role_bonus - res_bonus, 4)
                candidate_bid = WorkerBid(
                    node_id=node.id,
                    agent_id=agent.id,
                    cost=cost,
                    distance=round(distance, 3),
                    preemption_penalty=preemption_penalty,
                    inventory_bonus=inv_bonus,
                    role_bonus=role_bonus,
                    reservation_bonus=res_bonus,
                )
                if best_bid is None or (candidate_bid.cost, candidate_bid.agent_id) < (
                    best_bid.cost,
                    best_bid.agent_id,
                ):
                    best_bid = candidate_bid

            if best_bid is not None:
                # If agent was preempted from a lower-priority RUNNING node, release it to READY
                prev_node = busy_node_by_agent.get(best_bid.agent_id)
                if prev_node is not None and prev_node.id != node.id:
                    prev_node.assigned_agent_id = None
                    if prev_node.status == "RUNNING":
                        prev_node.status = "READY"

                node.assigned_agent_id = best_bid.agent_id
                if node.status == "READY":
                    node.status = "RUNNING"
                busy_node_by_agent[best_bid.agent_id] = node
                claimed_this_pass.add(best_bid.agent_id)
                bids.append(best_bid)

        return bids

    def build_escalation_if_needed(
        self,
        telemetry: TelemetrySnapshot | Mapping[str, Any],
        *,
        active_alerts: Sequence[Mapping[str, Any]] = (),
        worker_escalations: Sequence[str] = (),
        cold_start: bool = False,
        goal_changed: bool = False,
        operator_replan: bool = False,
        operator_note: str | None = None,
    ) -> EscalationPacket | None:
        """Build a compact (< 1.5 KB) EscalationPacket ONLY on cold_start, crisis/escalation, goal/operator replan, or phase_complete."""
        snap = _coerce_telemetry(telemetry)
        filtered_alerts = self._filter_active_alerts(active_alerts)

        degraded_without_recovery = [
            node
            for node in self._nodes.values()
            if node.status == "DEGRADED"
            and all(self._nodes[dep].status == "DONE" for dep in node.depends_on)
        ]
        critical_alerts = [
            alert
            for alert in filtered_alerts
            if str(alert.get("incident_type") or "") in ("SECTOR_ATTACKED", "ENTITY_LOST")
            and self._is_relevant_hostile_alert(alert, snap)
        ]

        trigger: Literal[
            "cold_start",
            "worker_escalation",
            "hostile_alert",
            "phase_complete",
            "goal_changed",
            "operator_replan",
        ] | None = None
        reason = ""

        if cold_start or not self._nodes:
            trigger = "cold_start"
            reason = "Initial DAG bootstrap required"
        elif operator_replan:
            trigger = "operator_replan"
            reason = (operator_note or "Operator requested DAG replan")[:160]
        elif goal_changed:
            trigger = "goal_changed"
            reason = (operator_note or f"Goal changed: {self.goal}")[:160]
        elif worker_escalations:
            trigger = "worker_escalation"
            reason = "; ".join(worker_escalations)[:160]
        elif degraded_without_recovery or critical_alerts:
            trigger = "hostile_alert" if critical_alerts else "worker_escalation"
            parts: list[str] = []
            if degraded_without_recovery:
                parts.append(
                    "degraded=" + ",".join(n.id for n in degraded_without_recovery[:4])
                )
            if critical_alerts:
                parts.append(
                    "alerts="
                    + ",".join(
                        str(a.get("incident_type") or "ALERT") for a in critical_alerts[:3]
                    )
                )
            reason = "; ".join(parts)[:160]
        elif (
            self._nodes
            and all(node.status == "DONE" for node in self._nodes.values())
            and self._last_phase_complete_version != self._dag_version
        ):
            trigger = "phase_complete"
            reason = f"All {len(self._nodes)} milestones in DAG v{self._dag_version} reached DONE"
            self._last_phase_complete_version = self._dag_version

        if trigger is None:
            return None

        degraded_summary = [
            {
                "id": n.id,
                "zone": n.zone,
                "reason": (n.degraded_reason or n.invariant_summary)[:80],
            }
            for n in sorted(self._nodes.values(), key=lambda x: x.id)
            if n.status == "DEGRADED"
        ][:6]
        blocked_ids = sorted(n.id for n in self._nodes.values() if n.status == "BLOCKED")[:8]
        ready_ids = sorted(n.id for n in self._nodes.values() if n.status == "READY")[:8]
        done_ids = sorted(n.id for n in self._nodes.values() if n.status == "DONE")[:8]

        compact_alerts = [
            {
                "type": str(a.get("incident_type") or "ALERT"),
                "zone": a.get("zone"),
                "entity": a.get("entity_name"),
            }
            for a in critical_alerts[:4]
        ]
        compact_agents = [
            {
                "id": a.id,
                "role": a.role,
                "paused": a.paused,
                "owned": a.owned_entities,
            }
            for a in sorted(snap.agents, key=lambda x: x.id)[:6]
        ]
        top_prod = dict(
            sorted(
                snap.production.items_produced_total.items(),
                key=lambda kv: (-kv[1], kv[0]),
            )[:6]
        )
        power_summary = {
            "grids": snap.power.network_count,
            "prod_kw": round(snap.power.production_watts / 1000.0, 1),
            "cons_kw": round(snap.power.consumption_watts / 1000.0, 1),
        }

        packet = EscalationPacket(
            trigger=trigger,
            dag_version=self._dag_version,
            tick=snap.tick,
            reason=reason,
            operator_note=operator_note[:120] if operator_note else None,
            degraded_nodes=degraded_summary,
            blocked_nodes=blocked_ids,
            ready_nodes=ready_ids,
            done_nodes=done_ids,
            active_alerts=compact_alerts,
            agent_summary=compact_agents,
            production_totals=top_prod,
            power_summary=power_summary,
            digest_bytes=0,
        )

        # Enforce strict < 1.5 KB (< 1536 bytes) digest budget.
        def _byte_len(pkt: EscalationPacket) -> int:
            return len(json.dumps(pkt.model_dump(), separators=(",", ":")).encode("utf-8"))

        # Reserve 4-digit width for digest_bytes during trimming so final field assignment stays < MAX_DIGEST_BYTES.
        packet.digest_bytes = MAX_DIGEST_BYTES - 1

        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.production_totals = {}
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.agent_summary = packet.agent_summary[:3]
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.done_nodes = packet.done_nodes[:4]
            packet.ready_nodes = packet.ready_nodes[:4]
            packet.blocked_nodes = packet.blocked_nodes[:4]
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.agent_summary = []
            packet.power_summary = {}
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.done_nodes = []
            packet.ready_nodes = []
            packet.blocked_nodes = packet.blocked_nodes[:2]
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.blocked_nodes = []
            packet.active_alerts = [
                {
                    "type": str(a.get("type") or "ALERT")[:24],
                    "zone": str(a["zone"])[:24] if a.get("zone") is not None else None,
                    "entity": str(a["entity"])[:24] if a.get("entity") is not None else None,
                }
                for a in packet.active_alerts[:2]
            ]
        while _byte_len(packet) >= MAX_DIGEST_BYTES and packet.active_alerts:
            packet.active_alerts.pop()
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.degraded_nodes = [
                {
                    "id": str(d.get("id") or "")[:32],
                    "zone": str(d.get("zone") or "")[:24],
                    "reason": str(d.get("reason") or "")[:40],
                }
                for d in packet.degraded_nodes
            ]
        while _byte_len(packet) >= MAX_DIGEST_BYTES and len(packet.degraded_nodes) > 1:
            packet.degraded_nodes.pop()
        if _byte_len(packet) >= MAX_DIGEST_BYTES and packet.degraded_nodes:
            packet.degraded_nodes = [
                {"id": str(packet.degraded_nodes[0].get("id") or "")[:32]}
            ]
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.reason = packet.reason[:80]
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.reason = packet.reason[:32]
        if _byte_len(packet) >= MAX_DIGEST_BYTES:
            packet.degraded_nodes = []
            packet.reason = packet.reason[:16]

        size = _byte_len(packet)
        packet.digest_bytes = size
        size = _byte_len(packet)
        packet.digest_bytes = size
        return packet

    def snapshot(
        self,
        *,
        tick: int | None = None,
        preset: str | None = None,
        mode: str | None = None,
        map_seed: int | None = None,
        runner_state: str | None = None,
    ) -> DagSnapshot:
        """Return a deterministic, JSON-serializable DagSnapshot."""
        counts: dict[str, int] = {
            "PENDING": 0,
            "READY": 0,
            "RUNNING": 0,
            "DONE": 0,
            "DEGRADED": 0,
            "BLOCKED": 0,
        }
        ordered_ids = _topological_order(self._nodes) if self._nodes else []
        ordered_nodes: list[MilestoneNode] = []
        assignments: dict[str, str] = {}
        for nid in ordered_ids:
            node = self._nodes[nid].model_copy(deep=True)
            counts[node.status] = counts.get(node.status, 0) + 1
            if node.assigned_agent_id:
                assignments[node.id] = node.assigned_agent_id
            ordered_nodes.append(node)

        resolved_seed = map_seed if map_seed is not None else getattr(self, "_last_map_seed", None)
        return DagSnapshot(
            dag_version=self._dag_version,
            goal=self.goal,
            preset=preset,
            mode=mode,
            map_seed=resolved_seed,
            runner_state=runner_state,
            coordinator_llm_calls=self.coordinator_llm_calls,
            tick=self._last_tick if tick is None else tick,
            updated_ts_ms=int(self._wall_clock() * 1000),
            status_counts=counts,
            nodes=ordered_nodes,
            assignments=assignments,
            patch_history=list(self._patch_history),
        )
