"""Alert coalescing for Factorio world events into deduplicated structured incidents."""

from __future__ import annotations

import dataclasses
import math
import time
from collections.abc import Callable, Iterable
from typing import Any

from factorio_bridge.models import WorldEventRecord


@dataclasses.dataclass
class _IncidentBucket:
    incident_type: str
    opened_at: float
    expires_at: float
    event_count: int = 1
    unit_numbers: set[int] = dataclasses.field(default_factory=set)
    entity_names: set[str] = dataclasses.field(default_factory=set)
    total_damage: float = 0.0
    escalated_attack: bool = False


class AlertCoalescer:
    """Coalesce bursts of noisy world events into deduplicated structured incidents.

    Events in the same chunk cluster within ``window_s`` collapse into a single
    leading-edge incident (e.g. 7 damage hits in 2 seconds -> 1 ``SECTOR_ATTACKED``),
    while events in separate chunks or after window expiry emit new incidents.
    """

    def __init__(
        self,
        *,
        window_s: float = 2.0,
        chunk_size: int = 32,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if window_s <= 0:
            raise ValueError("window_s must be positive")
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.window_s = float(window_s)
        self.chunk_size = int(chunk_size)
        self._clock = clock
        self._buckets: dict[tuple[Any, ...], _IncidentBucket] = {}

    def clear(self) -> None:
        self._buckets.clear()

    def _chunk_coords(self, position: dict[str, Any] | None) -> tuple[int, int]:
        if not isinstance(position, dict):
            return (0, 0)
        x = float(position.get("x") or 0.0)
        y = float(position.get("y") or 0.0)
        return (math.floor(x / self.chunk_size), math.floor(y / self.chunk_size))

    def _prune_expired(self, now: float) -> None:
        stale = [key for key, bucket in self._buckets.items() if now >= bucket.expires_at]
        for key in stale:
            del self._buckets[key]

    @staticmethod
    def _is_hostile_cause(cause_force: str | None) -> bool:
        if not cause_force:
            return False
        return cause_force == "enemy" or cause_force not in ("player", "neutral")

    def _normalize_event(self, event: WorldEventRecord | dict[str, Any]) -> dict[str, Any]:
        if isinstance(event, WorldEventRecord):
            return event.model_dump(by_alias=True, exclude_none=True)
        return dict(event)

    def ingest(self, event: WorldEventRecord | dict[str, Any]) -> dict[str, Any] | None:
        """Ingest one world event and return a coalesced alert payload, or None if suppressed."""
        now = float(self._clock())
        self._prune_expired(now)

        data = self._normalize_event(event)
        subtype = str(data.get("subtype") or "")
        pos = data.get("position") or data.get("from")
        cx, cy = self._chunk_coords(pos if isinstance(pos, dict) else None)
        chunk = {"x": cx, "y": cy}

        if subtype == "entity_damaged":
            cause_force = data.get("cause_force")
            is_hostile = self._is_hostile_cause(str(cause_force) if cause_force is not None else None)
            unit_num = data.get("unit_number")
            entity_name = data.get("entity_name")
            owner_agent_id = data.get("owner_agent_id")
            damage = float(data.get("damage_amount") or 0.0)
            if damage <= 0.0:
                return None
            if (
                owner_agent_id is None
                and isinstance(entity_name, str)
                and entity_name.startswith("crash-site-")
            ):
                return None

            bucket_key = ("DAMAGE", cx, cy)
            existing = self._buckets.get(bucket_key)
            if existing is not None and now < existing.expires_at:
                existing.event_count += 1
                existing.total_damage += damage
                if isinstance(unit_num, int):
                    existing.unit_numbers.add(unit_num)
                if isinstance(entity_name, str) and entity_name:
                    existing.entity_names.add(entity_name)

                # Escalate once from non-hostile single hit to SECTOR_ATTACKED if hostile or multiple entities hit.
                if not existing.escalated_attack and (is_hostile or len(existing.unit_numbers) >= 2):
                    existing.escalated_attack = True
                    existing.incident_type = "SECTOR_ATTACKED"
                    return {
                        "incident_type": "SECTOR_ATTACKED",
                        "severity": "warning",
                        "chunk": chunk,
                        "position": pos,
                        "event_count": existing.event_count,
                        "window_s": self.window_s,
                        "entity_name": entity_name,
                        "unit_number": unit_num,
                        "unit_numbers": sorted(existing.unit_numbers),
                        "entity_names": sorted(existing.entity_names),
                        "damage_amount": round(existing.total_damage, 2),
                        "cause_name": data.get("cause_name"),
                        "cause_force": cause_force,
                        "agent_id": data.get("agent_id"),
                        "owner_agent_id": data.get("owner_agent_id"),
                        "world_event_id": data.get("id"),
                    }
                return None

            incident_type = "SECTOR_ATTACKED" if is_hostile else "ENTITY_DAMAGED"
            bucket = _IncidentBucket(
                incident_type=incident_type,
                opened_at=now,
                expires_at=now + self.window_s,
                event_count=1,
                unit_numbers={unit_num} if isinstance(unit_num, int) else set(),
                entity_names={entity_name} if isinstance(entity_name, str) and entity_name else set(),
                total_damage=damage,
                escalated_attack=(incident_type == "SECTOR_ATTACKED"),
            )
            self._buckets[bucket_key] = bucket
            return {
                "incident_type": incident_type,
                "severity": "warning",
                "chunk": chunk,
                "position": pos,
                "event_count": 1,
                "window_s": self.window_s,
                "entity_name": entity_name,
                "unit_number": unit_num,
                "unit_numbers": sorted(bucket.unit_numbers),
                "entity_names": sorted(bucket.entity_names),
                "damage_amount": round(damage, 2),
                "cause_name": data.get("cause_name"),
                "cause_force": cause_force,
                "agent_id": data.get("agent_id"),
                "owner_agent_id": data.get("owner_agent_id"),
                "world_event_id": data.get("id"),
            }

        if subtype == "entity_died":
            is_agent = bool(data.get("is_agent"))
            unit_num = data.get("unit_number")
            entity_name = data.get("entity_name")
            # Separate agent deaths from building losses so agent death is never swallowed.
            bucket_key = ("ENTITY_LOST", cx, cy, is_agent, data.get("agent_id") if is_agent else None)
            existing = self._buckets.get(bucket_key)
            if existing is not None and now < existing.expires_at:
                existing.event_count += 1
                if isinstance(unit_num, int):
                    existing.unit_numbers.add(unit_num)
                if isinstance(entity_name, str) and entity_name:
                    existing.entity_names.add(entity_name)
                return None

            bucket = _IncidentBucket(
                incident_type="ENTITY_LOST",
                opened_at=now,
                expires_at=now + self.window_s,
                event_count=1,
                unit_numbers={unit_num} if isinstance(unit_num, int) else set(),
                entity_names={entity_name} if isinstance(entity_name, str) and entity_name else set(),
            )
            self._buckets[bucket_key] = bucket
            return {
                "incident_type": "ENTITY_LOST",
                "severity": "critical" if is_agent else "error",
                "chunk": chunk,
                "position": pos,
                "event_count": 1,
                "window_s": self.window_s,
                "entity_name": entity_name,
                "entity_type": data.get("entity_type"),
                "unit_number": unit_num,
                "is_agent": is_agent,
                "agent_id": data.get("agent_id"),
                "owner_agent_id": data.get("owner_agent_id"),
                "cause_name": data.get("cause_name"),
                "cause_force": data.get("cause_force"),
                "world_event_id": data.get("id"),
            }

        if subtype == "reflex_retreat":
            agent_id = data.get("agent_id")
            bucket_key = ("REFLEX_RETREAT", agent_id)
            existing = self._buckets.get(bucket_key)
            if existing is not None and now < existing.expires_at:
                existing.event_count += 1
                return None

            self._buckets[bucket_key] = _IncidentBucket(
                incident_type="REFLEX_RETREAT",
                opened_at=now,
                expires_at=now + self.window_s,
                event_count=1,
            )
            return {
                "incident_type": "REFLEX_RETREAT",
                "severity": "warning",
                "chunk": chunk,
                "agent_id": agent_id,
                "from": data.get("from"),
                "retreat_target": data.get("retreat_target"),
                "cause_name": data.get("cause_name"),
                "cause_force": data.get("cause_force"),
                "health": data.get("health"),
                "max_health": data.get("max_health"),
                "event_count": 1,
                "window_s": self.window_s,
                "world_event_id": data.get("id"),
            }

        if subtype == "task_failed":
            agent_id = data.get("agent_id")
            code = str(data.get("code") or "TASK_FAILED")
            bucket_key = ("TASK_FAILED", agent_id, code)
            existing = self._buckets.get(bucket_key)
            if existing is not None and now < existing.expires_at:
                existing.event_count += 1
                return None

            self._buckets[bucket_key] = _IncidentBucket(
                incident_type="TASK_FAILED",
                opened_at=now,
                expires_at=now + self.window_s,
                event_count=1,
            )
            return {
                "incident_type": "TASK_FAILED",
                "severity": "warning",
                "chunk": chunk,
                "agent_id": agent_id,
                "task_id": data.get("task_id"),
                "kind": data.get("kind"),
                "code": code,
                "message": data.get("message"),
                "position": pos,
                "details": data.get("details") or {},
                "event_count": 1,
                "window_s": self.window_s,
                "world_event_id": data.get("id"),
            }

        return None

    def coalesce_batch(self, events: Iterable[WorldEventRecord | dict[str, Any]]) -> list[dict[str, Any]]:
        incidents: list[dict[str, Any]] = []
        for event in events:
            alert = self.ingest(event)
            if alert is not None:
                incidents.append(alert)
        return incidents
