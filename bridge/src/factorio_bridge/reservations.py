"""Bridge-level multi-agent spatial zone and task reservation manager with TTL auto-expiry."""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass

from factorio_bridge.models import (
    ErrorDetail,
    ReservationArea,
    ReservationConflict,
    ReservationRecord,
    ReservationRequest,
)


class ReservationConflictError(Exception):
    """Raised when a strict reservation conflicts with an active reservation owned by another agent."""

    def __init__(self, conflicts: list[ReservationConflict], message: str | None = None) -> None:
        self.conflicts = conflicts
        holders = ", ".join(sorted({f"{c.agent_id} ({c.label})" for c in conflicts}))
        self.message = message or f"Strict reservation conflict with active reservation(s): {holders}"
        super().__init__(self.message)

    def to_error_detail(self) -> ErrorDetail:
        return ErrorDetail(
            code="RESERVATION_CONFLICT",
            message=self.message,
            details={"conflicts": [c.model_dump() for c in self.conflicts]},
            hint="Choose a non-overlapping area or task_key, use strict=false for advisory claims, or wait for TTL expiration.",
        )


class ReservationNotFoundError(Exception):
    """Raised when renewing or releasing an unknown or already expired reservation_id."""

    def __init__(self, reservation_id: str) -> None:
        self.reservation_id = reservation_id
        super().__init__(f"Reservation {reservation_id!r} not found or already expired")

    def to_error_detail(self) -> ErrorDetail:
        return ErrorDetail(
            code="RESERVATION_NOT_FOUND",
            message=f"Reservation {self.reservation_id!r} not found or already expired",
            details={"reservation_id": self.reservation_id},
            hint="List active reservations via GET /api/reservations.",
        )


def areas_overlap(a: ReservationArea, b: ReservationArea) -> bool:
    """Return True if two normalized axis-aligned bounding boxes have positive-area intersection."""
    return (
        a.left_top.x < b.right_bottom.x
        and a.right_bottom.x > b.left_top.x
        and a.left_top.y < b.right_bottom.y
        and a.right_bottom.y > b.left_top.y
    )


@dataclass
class _Entry:
    record: ReservationRecord
    expires_mono: float


class ReservationManager:
    """Manages spatial zone and task_key reservations with injectable clock and TTL expiry."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        default_ttl_s: float = 120.0,
    ) -> None:
        self._clock = clock
        self._wall_clock = wall_clock
        self.default_ttl_s = default_ttl_s
        self._entries: dict[str, _Entry] = {}

    def purge_expired(self) -> list[ReservationRecord]:
        now = self._clock()
        expired: list[ReservationRecord] = []
        for res_id in [k for k, entry in self._entries.items() if now >= entry.expires_mono]:
            expired.append(self._entries.pop(res_id).record)
        return expired

    def reserve(
        self,
        request: ReservationRequest,
        *,
        color: str = "#38BDF8",
    ) -> tuple[ReservationRecord, list[ReservationConflict]]:
        self.purge_expired()

        conflicts: list[ReservationConflict] = []
        for entry in self._entries.values():
            other = entry.record
            if other.agent_id == request.agent_id:
                continue
            area_hit = (
                request.area is not None
                and other.area is not None
                and areas_overlap(request.area, other.area)
            )
            task_hit = (
                request.task_key is not None
                and other.task_key is not None
                and request.task_key == other.task_key
            )
            if area_hit or task_hit:
                reason = "both" if (area_hit and task_hit) else ("area_overlap" if area_hit else "task_key")
                conflicts.append(
                    ReservationConflict(
                        reservation_id=other.reservation_id,
                        agent_id=other.agent_id,
                        label=other.label,
                        strict=other.strict,
                        reason=reason,
                        task_key=other.task_key,
                        area=other.area,
                    )
                )

        if conflicts and (request.strict or any(c.strict for c in conflicts)):
            raise ReservationConflictError(conflicts)

        now_mono = self._clock()
        now_ms = int(self._wall_clock() * 1000)
        ttl_s = float(request.ttl_s)
        record = ReservationRecord(
            reservation_id=f"res-{uuid.uuid4().hex[:8]}",
            agent_id=request.agent_id,
            label=request.label,
            color=color,
            area=request.area,
            task_key=request.task_key,
            strict=request.strict,
            ttl_s=ttl_s,
            created_ts_ms=now_ms,
            expires_ts_ms=now_ms + int(ttl_s * 1000),
        )
        self._entries[record.reservation_id] = _Entry(
            record=record,
            expires_mono=now_mono + ttl_s,
        )
        return record, conflicts

    def list_reservations(self, agent_id: str | None = None) -> list[ReservationRecord]:
        self.purge_expired()
        records = [
            entry.record
            for entry in self._entries.values()
            if agent_id is None or entry.record.agent_id == agent_id
        ]
        records.sort(key=lambda r: (r.created_ts_ms, r.reservation_id))
        return records

    def renew(self, reservation_id: str, *, ttl_s: float | None = None) -> ReservationRecord:
        self.purge_expired()
        entry = self._entries.get(reservation_id)
        if entry is None:
            raise ReservationNotFoundError(reservation_id)
        new_ttl = float(ttl_s if ttl_s is not None else entry.record.ttl_s)
        if new_ttl < 10.0 or new_ttl > 600.0:
            raise ValueError("ttl_s must be between 10.0 and 600.0 seconds")
        now_mono = self._clock()
        now_ms = int(self._wall_clock() * 1000)
        updated = entry.record.model_copy(
            update={
                "ttl_s": new_ttl,
                "expires_ts_ms": now_ms + int(new_ttl * 1000),
            }
        )
        self._entries[reservation_id] = _Entry(
            record=updated,
            expires_mono=now_mono + new_ttl,
        )
        return updated

    def release(self, reservation_id: str) -> ReservationRecord:
        self.purge_expired()
        entry = self._entries.pop(reservation_id, None)
        if entry is None:
            raise ReservationNotFoundError(reservation_id)
        return entry.record

    def release_for_agent(self, agent_id: str) -> list[ReservationRecord]:
        self.purge_expired()
        removed: list[ReservationRecord] = []
        for res_id in [k for k, e in self._entries.items() if e.record.agent_id == agent_id]:
            removed.append(self._entries.pop(res_id).record)
        return removed

    def clear(self) -> list[ReservationRecord]:
        removed = [entry.record for entry in self._entries.values()]
        self._entries.clear()
        return removed
