"""Pluggable EventSink protocol and stdlib SQLite WAL event store for evaluation queries."""

from __future__ import annotations

import asyncio
import json
import pathlib
import sqlite3
import threading
from collections.abc import Callable
from typing import Any, Protocol, runtime_checkable

from factorio_bridge.models import EventEnvelope


@runtime_checkable
class EventSink(Protocol):
    """Async sink invoked by FactorioBroker whenever an EventEnvelope is emitted."""

    async def on_event(self, envelope: EventEnvelope) -> None: ...


class SqliteEventStore:
    """SQLite WAL-mode EventSink persisting Factorio EventEnvelopes for SQL analytics.

    Uses Python stdlib ``sqlite3`` (zero external dependencies). Writes execute off the
    asyncio event loop under a lock so broker tick/telemetry polling never stalls.
    """

    def __init__(
        self,
        db_path: pathlib.Path | str,
        *,
        run_id_provider: Callable[[], str] | None = None,
        default_run_id: str = "default",
    ) -> None:
        self.db_path = pathlib.Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._run_id_provider = run_id_provider
        self._default_run_id = default_run_id
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(
            str(self.db_path),
            check_same_thread=False,
            timeout=5.0,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    ts_ms INTEGER NOT NULL,
                    tick INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    agent_id TEXT,
                    parent_agent_id TEXT,
                    payload_json TEXT NOT NULL,
                    UNIQUE(run_id, seq)
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_run_kind ON events(run_id, kind, seq)"
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_run_agent ON events(run_id, agent_id, seq)"
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_run_tick ON events(run_id, tick)"
            )
            self._conn.commit()

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row is not None else ""

    def _resolve_run_id(self, run_id: str | None) -> str:
        if run_id:
            return run_id
        if self._run_id_provider is not None:
            resolved = self._run_id_provider()
            if resolved:
                return resolved
        return self._default_run_id

    def _insert_sync(self, run_id: str, envelope: EventEnvelope) -> None:
        payload_json = json.dumps(envelope.payload, separators=(",", ":"), ensure_ascii=False)
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO events (
                    run_id, seq, ts_ms, tick, kind, agent_id, parent_agent_id, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    envelope.seq,
                    envelope.ts_ms,
                    envelope.tick,
                    envelope.kind,
                    envelope.agent_id,
                    envelope.parent_agent_id,
                    payload_json,
                ),
            )
            self._conn.commit()

    async def on_event(self, envelope: EventEnvelope, *, run_id: str | None = None) -> None:
        rid = self._resolve_run_id(run_id)
        await asyncio.to_thread(self._insert_sync, rid, envelope)

    def query_events(
        self,
        run_id: str,
        *,
        kind: str | None = None,
        agent_id: str | None = None,
        since_seq: int = 0,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        clauses = ["run_id = ?", "seq > ?"]
        params: list[Any] = [run_id, int(since_seq)]
        if kind is not None:
            clauses.append("kind = ?")
            params.append(kind)
        if agent_id is not None:
            clauses.append("agent_id = ?")
            params.append(agent_id)
        params.append(max(1, int(limit)))

        sql = (
            "SELECT run_id, seq, ts_ms, tick, kind, agent_id, parent_agent_id, payload_json "
            f"FROM events WHERE {' AND '.join(clauses)} ORDER BY seq ASC LIMIT ?"
        )
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()

        results: list[dict[str, Any]] = []
        for row in rows:
            try:
                payload = json.loads(row["payload_json"])
            except ValueError:
                payload = {}
            results.append(
                {
                    "run_id": row["run_id"],
                    "seq": row["seq"],
                    "ts_ms": row["ts_ms"],
                    "tick": row["tick"],
                    "kind": row["kind"],
                    "agent_id": row["agent_id"],
                    "parent_agent_id": row["parent_agent_id"],
                    "payload": payload,
                }
            )
        return results

    def summarize_run(self, run_id: str) -> dict[str, Any]:
        with self._lock:
            agg = self._conn.execute(
                """
                SELECT
                    COUNT(*) AS event_count,
                    MIN(seq) AS first_seq,
                    MAX(seq) AS last_seq,
                    MIN(tick) AS first_tick,
                    MAX(tick) AS last_tick,
                    MIN(ts_ms) AS first_ts_ms,
                    MAX(ts_ms) AS last_ts_ms
                FROM events
                WHERE run_id = ?
                """,
                (run_id,),
            ).fetchone()
            kind_rows = self._conn.execute(
                """
                SELECT kind, COUNT(*) AS cnt
                FROM events
                WHERE run_id = ?
                GROUP BY kind
                ORDER BY kind ASC
                """,
                (run_id,),
            ).fetchall()
            agent_rows = self._conn.execute(
                """
                SELECT DISTINCT agent_id
                FROM events
                WHERE run_id = ? AND agent_id IS NOT NULL AND agent_id != ''
                ORDER BY agent_id ASC
                """,
                (run_id,),
            ).fetchall()

        counts_by_kind = {str(r["kind"]): int(r["cnt"]) for r in kind_rows}
        agents = [str(r["agent_id"]) for r in agent_rows]
        first_ts = agg["first_ts_ms"] if agg is not None else None
        last_ts = agg["last_ts_ms"] if agg is not None else None
        duration_ms = max(0, int(last_ts - first_ts)) if (first_ts is not None and last_ts is not None) else 0

        return {
            "run_id": run_id,
            "event_count": int(agg["event_count"]) if agg is not None else 0,
            "first_seq": agg["first_seq"] if agg is not None else None,
            "last_seq": agg["last_seq"] if agg is not None else None,
            "first_tick": agg["first_tick"] if agg is not None else None,
            "last_tick": agg["last_tick"] if agg is not None else None,
            "first_ts_ms": first_ts,
            "last_ts_ms": last_ts,
            "duration_ms": duration_ms,
            "counts_by_kind": counts_by_kind,
            "agents": agents,
            "world_event_count": counts_by_kind.get("world_event", 0),
            "alert_count": counts_by_kind.get("alert", 0),
            "error_count": counts_by_kind.get("error", 0),
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()
