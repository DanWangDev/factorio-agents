"""Single-writer Factorio broker, JSONL RunLogger, and bounded WebSocket fan-out."""

from __future__ import annotations

import asyncio
import collections
import contextlib
import json
import logging
import pathlib
import re
import time
import uuid
from collections.abc import Sequence
from typing import Any, Protocol

from pydantic import ValidationError

from factorio_bridge.actions import (
    ACTION_REGISTRY,
    AsyncActionParams,
    TaskStatusResult,
    coerce_action_response,
    format_validation_error,
    validate_action_params,
)
from factorio_bridge.alerts import AlertCoalescer
from factorio_bridge.dag import DagSnapshot
from factorio_bridge.event_store import EventSink, SqliteEventStore
from factorio_bridge.models import (
    AgentSummary,
    BatchOpResult,
    BatchRequest,
    BatchResponse,
    CheckpointRequest,
    DirectiveRecord,
    DiscreteEventMarker,
    DrillKind,
    DrillRequest,
    ErrorDetail,
    EventEnvelope,
    EventKind,
    GoalUpdateRequest,
    HealthStatus,
    LlmCallRecord,
    LlmSummary,
    Position,
    ReservationRecord,
    ReservationRequest,
    ReservationResponse,
    RpcResponse,
    RunEventsPage,
    RunIndex,
    RunMetadataRecord,
    RunMetadataRequest,
    RunSummary,
    SwarmCommandRecord,
    SwarmCommandRequest,
    SwarmControlState,
    SwarmControlUpdateRequest,
    TelemetrySnapshot,
    WorldEventRecord,
)
from factorio_bridge.rcon_client import (
    PRIORITY_ACTION,
    PRIORITY_CONTROL,
    PRIORITY_TELEMETRY,
    PriorityRconClient,
    RconError,
)
from factorio_bridge.reservations import (
    ReservationConflictError,
    ReservationManager,
    ReservationNotFoundError,
)

RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
WS_QUEUE_MAXSIZE = 64
WS_SEND_TIMEOUT_S = 5.0
WS_CLOSE_POLICY_VIOLATION = 1008
SPARSE_INDEX_INTERVAL = 250

logger = logging.getLogger(__name__)


def now_ms() -> int:
    return int(time.time() * 1000)


def validate_run_id(run_id: str) -> str:
    if not RUN_ID_RE.fullmatch(run_id):
        raise ValueError(
            f"Invalid run_id {run_id!r}: must match {RUN_ID_RE.pattern}"
        )
    return run_id


def generate_run_id() -> str:
    stamp = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    return f"run-{stamp}-{uuid.uuid4().hex[:6]}"


def _rcon_error_detail(exc: RconError | TimeoutError) -> ErrorDetail:
    if isinstance(exc, RconError):
        return exc.to_error_detail()
    return ErrorDetail(
        code="RCON_TIMEOUT",
        message=str(exc) or "RCON command timed out",
        details={},
        hint="Factorio may be busy saving or stalled; retry or run `python scripts/dev.py doctor`.",
    )


class BrokerError(Exception):
    """Domain error translated to HTTP error responses by FastAPI."""

    def __init__(self, status_code: int, error: ErrorDetail) -> None:
        super().__init__(error.message)
        self.status_code = status_code
        self.error = error


class WebSocketLike(Protocol):
    async def accept(self) -> None: ...
    async def send_text(self, data: str) -> None: ...
    async def close(self, code: int = 1000, reason: str = "") -> None: ...


class RunLogger:
    """Thread/async-safe JSONL event recorder and cursor-paged replay reader."""

    def __init__(
        self,
        runs_dir: pathlib.Path,
        *,
        run_id: str | None = None,
    ) -> None:
        self._runs_dir = runs_dir
        self._runs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = asyncio.Lock()
        self._run_id = validate_run_id(run_id) if run_id else generate_run_id()
        self._seq = 0
        self._sparse_offsets: dict[str, tuple[int, list[tuple[int, int, int]]]] = {}
        self._ensure_active_file()

    @property
    def runs_dir(self) -> pathlib.Path:
        return self._runs_dir

    @property
    def run_id(self) -> str:
        return self._run_id

    @property
    def active_path(self) -> pathlib.Path:
        return self._runs_dir / f"{self._run_id}.jsonl"

    def _ensure_active_file(self) -> None:
        self._runs_dir.mkdir(parents=True, exist_ok=True)
        if not self.active_path.exists():
            self.active_path.write_bytes(b"")

    def _resolve_run_path(self, run_id: str) -> pathlib.Path:
        validated = validate_run_id(run_id)
        candidate = (self._runs_dir / f"{validated}.jsonl").resolve()
        if candidate.parent != self._runs_dir.resolve():
            raise ValueError(f"Invalid run_id path escape: {run_id!r}")
        if not candidate.is_file():
            raise FileNotFoundError(f"Run {validated!r} not found")
        return candidate

    async def append(
        self,
        kind: EventKind,
        tick: int,
        payload: dict[str, Any],
        *,
        agent_id: str | None = None,
        parent_agent_id: str | None = None,
    ) -> EventEnvelope:
        async with self._lock:
            self._seq += 1
            envelope = EventEnvelope(
                seq=self._seq,
                ts_ms=now_ms(),
                tick=tick,
                kind=kind,
                agent_id=agent_id,
                parent_agent_id=parent_agent_id,
                payload=payload,
            )
            line = (envelope.model_dump_json() + "\n").encode("utf-8")
            with self.active_path.open("ab") as handle:
                handle.write(line)
                handle.flush()
            self._sparse_offsets.pop(self._run_id, None)
            return envelope

    async def rotate(self, new_run_id: str | None = None) -> str:
        async with self._lock:
            candidate = validate_run_id(new_run_id) if new_run_id else generate_run_id()
            while (self._runs_dir / f"{candidate}.jsonl").exists() and new_run_id is None:
                candidate = generate_run_id()
            self._run_id = candidate
            self._seq = 0
            self._sparse_offsets.pop(candidate, None)
            self._ensure_active_file()
            return self._run_id

    def list_runs(self) -> list[RunSummary]:
        if not self._runs_dir.is_dir():
            return []
        summaries: list[RunSummary] = []
        for path in self._runs_dir.glob("*.jsonl"):
            stem = path.stem
            if not RUN_ID_RE.fullmatch(stem):
                continue
            stat = path.stat()
            summaries.append(
                RunSummary(
                    run_id=stem,
                    active=(stem == self._run_id),
                    size_bytes=stat.st_size,
                    modified_ts_ms=int(stat.st_mtime * 1000),
                )
            )
        summaries.sort(key=lambda item: (not item.active, -item.modified_ts_ms, item.run_id))
        return summaries

    def _iter_complete_lines(
        self,
        path: pathlib.Path,
        *,
        start_offset: int = 0,
    ) -> list[tuple[int, bytes]]:
        lines: list[tuple[int, bytes]] = []
        with path.open("rb") as handle:
            handle.seek(start_offset)
            while True:
                offset = handle.tell()
                raw = handle.readline()
                if not raw:
                    break
                if not raw.endswith(b"\n"):
                    break
                stripped = raw.strip()
                if stripped:
                    lines.append((offset, stripped))
        return lines

    def _get_sparse_index(self, run_id: str, path: pathlib.Path) -> list[tuple[int, int, int]]:
        size = path.stat().st_size
        cached = self._sparse_offsets.get(run_id)
        if cached is not None and cached[0] == size:
            return cached[1]
        index: list[tuple[int, int, int]] = []
        count = 0
        telemetry_count = 0
        with path.open("rb") as handle:
            while True:
                offset = handle.tell()
                raw = handle.readline()
                if not raw or not raw.endswith(b"\n"):
                    break
                stripped = raw.strip()
                if not stripped:
                    continue
                try:
                    parsed = json.loads(stripped)
                    if not isinstance(parsed, dict):
                        continue
                    seq = int(parsed["seq"])
                except (ValueError, KeyError, TypeError):
                    continue
                if count % SPARSE_INDEX_INTERVAL == 0:
                    index.append((seq, offset, telemetry_count))
                if parsed.get("kind") == "telemetry":
                    telemetry_count += 1
                count += 1
        self._sparse_offsets[run_id] = (size, index)
        return index

    def _seek_offset_for_seq(self, run_id: str, path: pathlib.Path, after_seq: int) -> tuple[int, int]:
        if after_seq <= 0:
            return 0, 0
        sparse = self._get_sparse_index(run_id, path)
        offset = 0
        telemetry_count = 0
        for seq, byte_pos, tel_count in sparse:
            if seq <= after_seq:
                offset = byte_pos
                telemetry_count = tel_count
            else:
                break
        return offset, telemetry_count

    def get_run_index(self, run_id: str) -> RunIndex:
        path = self._resolve_run_path(run_id)
        first_seq: int | None = None
        last_seq: int | None = None
        first_tick: int | None = None
        last_tick: int | None = None
        first_ts: int | None = None
        last_ts: int | None = None
        event_count = 0
        agents: set[str] = set()
        markers: list[DiscreteEventMarker] = []

        for _, raw_line in self._iter_complete_lines(path):
            try:
                env = EventEnvelope.model_validate_json(raw_line)
            except Exception:
                continue
            event_count += 1
            if first_seq is None:
                first_seq = env.seq
                first_tick = env.tick
                first_ts = env.ts_ms
            last_seq = env.seq
            last_tick = env.tick
            last_ts = env.ts_ms

            if env.agent_id:
                agents.add(env.agent_id)
            if env.kind == "telemetry":
                raw_agents = env.payload.get("agents")
                if isinstance(raw_agents, list):
                    for entry in raw_agents:
                        if isinstance(entry, dict) and entry.get("id"):
                            agents.add(str(entry["id"]))
            else:
                if env.kind == "dag_update":
                    summary = f"DAG v{env.payload.get('dag_version', '?')}"
                elif env.kind == "comms":
                    to_id = env.payload.get("to_agent_id")
                    msg = str(env.payload.get("message") or "")
                    summary = f"-> {to_id}: {msg}" if to_id else msg
                else:
                    summary = str(
                        env.payload.get("action")
                        or env.payload.get("code")
                        or env.payload.get("name")
                        or env.kind
                    )
                markers.append(
                    DiscreteEventMarker(
                        seq=env.seq,
                        ts_ms=env.ts_ms,
                        tick=env.tick,
                        kind=env.kind,
                        agent_id=env.agent_id,
                        summary=summary[:80],
                    )
                )

        duration_ms = (last_ts - first_ts) if (first_ts is not None and last_ts is not None) else 0
        return RunIndex(
            run_id=run_id,
            event_count=event_count,
            first_seq=first_seq,
            last_seq=last_seq,
            first_tick=first_tick,
            last_tick=last_tick,
            first_ts_ms=first_ts,
            last_ts_ms=last_ts,
            duration_ms=max(0, duration_ms),
            agents=sorted(agents),
            markers=markers,
        )

    def get_run_events(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
        stride: int = 1,
    ) -> RunEventsPage:
        path = self._resolve_run_path(run_id)
        if limit < 1 or limit > 5000:
            raise ValueError("limit must be between 1 and 5000")
        if stride < 1:
            raise ValueError("stride must be >= 1")

        start_offset, telemetry_seen = self._seek_offset_for_seq(run_id, path, after_seq)
        events: list[EventEnvelope] = []
        has_more = False
        cursor_seq = after_seq

        with path.open("rb") as handle:
            handle.seek(start_offset)
            while True:
                raw = handle.readline()
                if not raw or not raw.endswith(b"\n"):
                    break
                stripped = raw.strip()
                if not stripped:
                    continue
                try:
                    env = EventEnvelope.model_validate_json(stripped)
                except Exception:
                    continue
                if env.seq <= after_seq:
                    if env.kind == "telemetry":
                        telemetry_seen += 1
                    continue

                if env.kind == "telemetry":
                    keep = (telemetry_seen % stride) == 0
                    telemetry_seen += 1
                    if not keep:
                        cursor_seq = env.seq
                        continue

                if len(events) < limit:
                    events.append(env)
                    cursor_seq = env.seq
                else:
                    has_more = True
                    break

        return RunEventsPage(
            run_id=run_id,
            events=events,
            next_seq=cursor_seq,
            has_more=has_more,
        )


class _BoundedWsBuffer:
    """Bounded per-client buffer that drops oldest telemetry before closing slow consumers."""

    def __init__(self, maxsize: int = WS_QUEUE_MAXSIZE) -> None:
        self._maxsize = maxsize
        self._items: collections.deque[tuple[EventKind, str]] = collections.deque()
        self._has_data = asyncio.Event()
        self._closed = False
        self.dropped_telemetry = 0

    def __len__(self) -> int:
        return len(self._items)

    def put(self, kind: EventKind, text: str) -> bool:
        """Enqueue a serialized event; returns False if slow consumer must be closed (1008)."""
        if self._closed:
            return False
        if len(self._items) < self._maxsize:
            self._items.append((kind, text))
            self._has_data.set()
            return True

        for idx, (existing_kind, _) in enumerate(self._items):
            if existing_kind == "telemetry":
                del self._items[idx]
                self.dropped_telemetry += 1
                self._items.append((kind, text))
                self._has_data.set()
                return True

        if kind == "telemetry":
            self.dropped_telemetry += 1
            return True

        return False

    async def get(self) -> str | None:
        while not self._items:
            if self._closed:
                return None
            self._has_data.clear()
            await self._has_data.wait()
        _, text = self._items.popleft()
        if not self._items:
            self._has_data.clear()
        return text

    def close(self) -> None:
        self._closed = True
        self._has_data.set()


class _WsClient:
    def __init__(self, ws: WebSocketLike, maxsize: int, send_timeout_s: float) -> None:
        self.ws = ws
        self.buffer = _BoundedWsBuffer(maxsize=maxsize)
        self.send_timeout_s = send_timeout_s
        self.writer_task: asyncio.Task[None] | None = None
        self.closed_code: int | None = None


class WsClientManager:
    """Isolated per-client WebSocket fan-out with bounded buffers and send timeouts."""

    def __init__(
        self,
        *,
        maxsize: int = WS_QUEUE_MAXSIZE,
        send_timeout_s: float = WS_SEND_TIMEOUT_S,
    ) -> None:
        self._maxsize = maxsize
        self._send_timeout_s = send_timeout_s
        self._clients: dict[int, _WsClient] = {}
        self._disconnect_tasks: set[asyncio.Task[None]] = set()

    @property
    def client_count(self) -> int:
        return len(self._clients)

    async def connect(self, ws: WebSocketLike) -> _WsClient:
        await ws.accept()
        client = _WsClient(ws, maxsize=self._maxsize, send_timeout_s=self._send_timeout_s)
        client_id = id(client)
        self._clients[client_id] = client
        client.writer_task = asyncio.create_task(self._writer_loop(client_id, client))
        return client

    async def disconnect(self, client: _WsClient, *, close_code: int | None = None) -> None:
        self._clients.pop(id(client), None)
        client.buffer.close()
        task = client.writer_task
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        if close_code is not None:
            client.closed_code = close_code
            with contextlib.suppress(Exception):
                await client.ws.close(code=close_code, reason="Slow consumer")

    async def _writer_loop(self, client_id: int, client: _WsClient) -> None:
        try:
            while True:
                text = await client.buffer.get()
                if text is None:
                    return
                try:
                    await asyncio.wait_for(
                        client.ws.send_text(text),
                        timeout=client.send_timeout_s,
                    )
                except TimeoutError:
                    client.closed_code = WS_CLOSE_POLICY_VIOLATION
                    with contextlib.suppress(Exception):
                        await client.ws.close(code=WS_CLOSE_POLICY_VIOLATION, reason="Slow consumer")
                    return
                except Exception:
                    return
        finally:
            self._clients.pop(client_id, None)
            client.buffer.close()

    def broadcast(self, envelope: EventEnvelope) -> None:
        if not self._clients:
            return
        text = envelope.model_dump_json()
        to_evict: list[_WsClient] = []
        for client in list(self._clients.values()):
            accepted = client.buffer.put(envelope.kind, text)
            if not accepted:
                to_evict.append(client)
        for client in to_evict:
            self._clients.pop(id(client), None)
            client.buffer.close()
            task = asyncio.create_task(
                self.disconnect(client, close_code=WS_CLOSE_POLICY_VIOLATION)
            )
            self._disconnect_tasks.add(task)
            task.add_done_callback(self._disconnect_tasks.discard)

    async def close_all(self) -> None:
        for client in list(self._clients.values()):
            await self.disconnect(client)
        if self._disconnect_tasks:
            await asyncio.gather(*list(self._disconnect_tasks), return_exceptions=True)


class FactorioBroker:
    """Single-writer broker owning RCON, Lua reconciliation, directives, telemetry, and logs."""

    def __init__(
        self,
        rcon: PriorityRconClient,
        run_logger: RunLogger,
        *,
        ws_manager: WsClientManager | None = None,
        reservations: ReservationManager | None = None,
        alert_coalescer: AlertCoalescer | None = None,
        event_sinks: Sequence[EventSink] | None = None,
        poll_interval_s: float = 0.5,
        task_poll_interval_s: float = 0.15,
    ) -> None:
        self.rcon = rcon
        self.run_logger = run_logger
        self.ws_manager = ws_manager or WsClientManager()
        self.reservations = reservations if reservations is not None else ReservationManager()
        self.alert_coalescer = alert_coalescer if alert_coalescer is not None else AlertCoalescer()
        self._event_sinks: list[EventSink] = list(event_sinks or ())
        self._owned_closers: list[Any] = []
        self._poll_interval_s = poll_interval_s
        self._task_poll_interval_s = task_poll_interval_s

        self._agents: dict[str, AgentSummary] = {}
        self._directives: dict[str, list[DirectiveRecord]] = {}
        self._pause_events: dict[str, asyncio.Event] = {}
        self._overlay_enabled: bool = True
        self._last_tick: int = 0
        self._last_poll_tick: int | None = None
        self._last_poll_mono: float | None = None
        self._last_ups: float = 60.0
        self._last_telemetry: TelemetrySnapshot | None = None
        self._dag_snapshot: dict[str, Any] | None = None
        self._swarm_control: SwarmControlState = SwarmControlState(updated_ts_ms=now_ms())
        self._swarm_commands: collections.deque[SwarmCommandRecord] = collections.deque(maxlen=200)
        self._llm_calls: collections.deque[LlmCallRecord] = collections.deque(maxlen=500)
        self._llm_total_calls: int = 0
        self._llm_error_calls: int = 0
        self._llm_rate_limited_calls: int = 0
        self._llm_input_tokens: int = 0
        self._llm_output_tokens: int = 0
        self._llm_cached_tokens: int = 0
        self._llm_cost_usd: float = 0.0
        self._llm_latency_sum_ms: float = 0.0
        self._llm_by_agent: dict[str, int] = {}
        self._llm_by_model: dict[str, int] = {}
        self._run_metadata: dict[str, RunMetadataRecord] = {}
        self._last_world_event_id: int = 0
        self._missed_polls: int = 0
        self._active_mods: dict[str, str] = {}
        self._factorio_version: str | None = None
        self._rcon_ok: bool = False
        self._rcon_error: ErrorDetail | None = None
        self._seen_landmarks: set[tuple[str, str, float, float, int]] = set()

        self._poller_task: asyncio.Task[None] | None = None
        self._stopping = False
        self._connect_lock = asyncio.Lock()
        self._world_event_lock = asyncio.Lock()
        self._run_metadata_lock = asyncio.Lock()

    def add_event_sink(self, sink: EventSink) -> None:
        """Register an async EventSink notified on every emitted EventEnvelope."""
        if sink not in self._event_sinks:
            self._event_sinks.append(sink)

    def remove_event_sink(self, sink: EventSink) -> None:
        """Unregister a previously attached EventSink."""
        with contextlib.suppress(ValueError):
            self._event_sinks.remove(sink)

    @property
    def agents(self) -> dict[str, AgentSummary]:
        return self._agents

    @property
    def overlay_enabled(self) -> bool:
        return self._overlay_enabled

    async def _emit(
        self,
        kind: EventKind,
        payload: dict[str, Any],
        *,
        tick: int | None = None,
        agent_id: str | None = None,
        parent_agent_id: str | None = None,
    ) -> EventEnvelope:
        resolved_tick = self._last_tick if tick is None else tick
        resolved_parent = parent_agent_id
        if resolved_parent is None and agent_id is not None:
            known = self._agents.get(agent_id)
            if known is not None:
                resolved_parent = known.parent_agent_id
        envelope = await self.run_logger.append(
            kind,
            resolved_tick,
            payload,
            agent_id=agent_id,
            parent_agent_id=resolved_parent,
        )
        self.ws_manager.broadcast(envelope)
        for sink in list(self._event_sinks):
            try:
                await sink.on_event(envelope)
            except Exception:
                logger.warning(
                    "EventSink %r failed on seq=%s kind=%s",
                    sink,
                    envelope.seq,
                    envelope.kind,
                    exc_info=True,
                )
        return envelope

    async def ensure_connected(self) -> None:
        if self.rcon.is_connected and self._rcon_ok:
            return
        async with self._connect_lock:
            if self.rcon.is_connected and self._rcon_ok:
                return
            try:
                await self.rcon.connect()
                mods, version, tick = await self.rcon.verify_mod_and_dlc()
                self._active_mods = mods
                self._factorio_version = version
                self._last_tick = tick
                self._rcon_ok = True
                self._rcon_error = None
                await self.reconcile_from_lua()
            except (RconError, TimeoutError) as exc:
                self._rcon_ok = False
                self._rcon_error = _rcon_error_detail(exc)
                raise BrokerError(503, self._rcon_error) from exc

    async def start(self, *, start_poller: bool = True) -> None:
        self._stopping = False
        with contextlib.suppress(BrokerError):
            await self.ensure_connected()
        if start_poller and self._poller_task is None:
            self._poller_task = asyncio.create_task(self._telemetry_loop())

    async def stop(self) -> None:
        self._stopping = True
        if self._poller_task is not None:
            self._poller_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._poller_task
            self._poller_task = None
        await self.ws_manager.close_all()
        await self.rcon.close()
        for closer in list(self._owned_closers):
            with contextlib.suppress(Exception):
                closer()
        self._owned_closers.clear()

    def _pending_directives_for(self, agent_id: str) -> list[DirectiveRecord]:
        return [
            d for d in self._directives.get(agent_id, []) if d.status == "queued"
        ]

    def _annotate_agent(self, agent: AgentSummary) -> AgentSummary:
        agent.unacknowledged_directives = len(self._pending_directives_for(agent.id))
        return agent

    async def _sync_zone_overlays_best_effort(self) -> None:
        if not (self.rcon.is_connected and self._rcon_ok):
            return
        zones = [
            {
                "reservation_id": r.reservation_id,
                "agent_id": r.agent_id,
                "label": r.label,
                "color": r.color,
                "strict": r.strict,
                "area": r.area.model_dump(),
            }
            for r in self.reservations.list_reservations()
            if r.area is not None
        ]
        with contextlib.suppress(RconError, TimeoutError, BrokerError):
            await self.rcon.send_rpc(
                "sync_zone_overlays",
                params={"zones": zones},
                priority=PRIORITY_CONTROL,
            )

    async def _emit_expired_reservations(self, expired: list[ReservationRecord]) -> None:
        if not expired:
            return
        has_spatial = False
        for record in expired:
            if record.area is not None:
                has_spatial = True
            await self._emit(
                "reservation",
                {
                    "action": "expired",
                    "reservation_id": record.reservation_id,
                    "reservation": record.model_dump(),
                },
                agent_id=record.agent_id,
            )
        if has_spatial:
            await self._sync_zone_overlays_best_effort()

    async def _release_reservations_for_removed_agents(
        self,
        removed_agent_ids: list[str],
        *,
        reason: str,
    ) -> None:
        released_any = False
        for aid in removed_agent_ids:
            removed_records = self.reservations.release_for_agent(aid)
            for record in removed_records:
                released_any = True
                await self._emit(
                    "reservation",
                    {
                        "action": "released",
                        "reason": reason,
                        "reservation_id": record.reservation_id,
                        "reservation": record.model_dump(),
                    },
                    agent_id=aid,
                )
        if released_any:
            await self._sync_zone_overlays_best_effort()

    def _prune_removed_agents(self, hydrated: dict[str, AgentSummary]) -> list[str]:
        """Prune stale per-agent directives and pause events for removed/dead agents."""
        removed_ids = [aid for aid in self._agents if aid not in hydrated]
        for stale_id in [aid for aid in self._directives if aid not in hydrated]:
            self._directives.pop(stale_id, None)
        for stale_id in [aid for aid in self._pause_events if aid not in hydrated]:
            self._pause_events.pop(stale_id, None)
        for aid, agent in hydrated.items():
            ev = self._pause_events.get(aid)
            if agent.paused:
                if ev is None:
                    ev = asyncio.Event()
                    self._pause_events[aid] = ev
                ev.set()
            elif ev is not None:
                ev.clear()
        return removed_ids

    async def _rpc_or_raise(
        self,
        action: str,
        *,
        agent_id: str | None = None,
        params: dict[str, Any] | None = None,
        priority: int = PRIORITY_ACTION,
    ) -> RpcResponse:
        await self.ensure_connected()
        try:
            resp = await self.rcon.send_rpc(
                action,
                agent_id=agent_id,
                params=params,
                priority=priority,
            )
        except (RconError, TimeoutError) as exc:
            self._rcon_ok = False
            self._rcon_error = _rcon_error_detail(exc)
            raise BrokerError(503, self._rcon_error) from exc

        self._last_tick = max(self._last_tick, resp.tick)
        if not resp.ok:
            err = resp.error or ErrorDetail(
                code="LUA_RPC_ERROR",
                message=f"Lua action {action!r} failed",
            )
            status = 404 if err.code == "AGENT_NOT_FOUND" else 409 if err.code in ("AGENT_ALREADY_EXISTS", "AGENT_PAUSED") else 400
            raise BrokerError(status, err)
        return resp

    async def reconcile_from_lua(self) -> list[AgentSummary]:
        """Hydrate bridge agent and pause state from authoritative Lua storage."""
        try:
            resp = await self.rcon.send_rpc("list_agents", priority=PRIORITY_CONTROL)
        except (RconError, TimeoutError) as exc:
            self._rcon_ok = False
            self._rcon_error = _rcon_error_detail(exc)
            raise BrokerError(503, self._rcon_error) from exc
        if not resp.ok:
            raise BrokerError(
                502,
                resp.error or ErrorDetail(code="RECONCILE_FAILED", message="list_agents failed"),
            )
        self._last_tick = max(self._last_tick, resp.tick)
        data = resp.data if isinstance(resp.data, dict) else {}
        if isinstance(data.get("overlay_enabled"), bool):
            self._overlay_enabled = data["overlay_enabled"]

        raw_agents = data.get("agents", [])
        if raw_agents == {}:
            raw_agents = []
        hydrated: dict[str, AgentSummary] = {}
        for item in raw_agents:
            summary = self._annotate_agent(AgentSummary.model_validate(item))
            hydrated[summary.id] = summary
        removed_ids = self._prune_removed_agents(hydrated)
        self._agents = hydrated
        if removed_ids:
            await self._release_reservations_for_removed_agents(removed_ids, reason="reconciled")
        await self._sync_zone_overlays_best_effort()
        return list(hydrated.values())

    async def _process_world_events(
        self,
        world_events: list[WorldEventRecord],
        last_world_event_id: int,
        fallback_tick: int,
        *,
        sent_after_id: int | None = None,
    ) -> None:
        async with self._world_event_lock:
            server_last_id = int(last_world_event_id or 0)
            effective_sent = (
                self._last_world_event_id
                if sent_after_id is None
                else int(sent_after_id)
            )
            if server_last_id < effective_sent:
                # Out-of-band Factorio server restart on a fresh save: reset cursor so 1..N are fetched next poll.
                if self._last_world_event_id >= effective_sent:
                    self._last_world_event_id = 0
                return

            prev_id = self._last_world_event_id
            to_emit = [we for we in world_events if we.id > prev_id]
            max_id = max(prev_id, server_last_id)
            for we in to_emit:
                if we.id > max_id:
                    max_id = we.id
            # Advance cursor synchronously before yielding on _emit so overlapping callers never duplicate events.
            self._last_world_event_id = max_id

            for we in to_emit:
                payload = we.model_dump(by_alias=True, exclude_none=True)
                we_agent = we.agent_id or we.owner_agent_id
                we_tick = we.tick or fallback_tick
                await self._emit(
                    "world_event",
                    payload,
                    tick=we_tick,
                    agent_id=we_agent,
                )
                alert = self.alert_coalescer.ingest(we)
                if alert is not None:
                    alert_agent = alert.get("agent_id") or alert.get("owner_agent_id") or we_agent
                    await self._emit(
                        "alert",
                        alert,
                        tick=we_tick,
                        agent_id=str(alert_agent) if alert_agent else None,
                    )

    async def poll_telemetry_once(self) -> TelemetrySnapshot | None:
        try:
            if not self.rcon.is_connected or not self._rcon_ok:
                await self.ensure_connected()
            after_id = self._last_world_event_id
            resp = await self.rcon.send_rpc(
                "get_telemetry",
                params={"after_world_event_id": after_id},
                priority=PRIORITY_TELEMETRY,
            )
            if not resp.ok or not isinstance(resp.data, dict):
                self._missed_polls += 1
                return None

            snap = TelemetrySnapshot.model_validate(resp.data)
            now_mono = time.monotonic()
            if self._last_poll_tick is not None and self._last_poll_mono is not None:
                dt = now_mono - self._last_poll_mono
                dticks = snap.tick - self._last_poll_tick
                if dt > 0.05 and dticks >= 0:
                    self._last_ups = round(dticks / dt, 2)
            self._last_poll_tick = snap.tick
            self._last_poll_mono = now_mono
            snap.ups = self._last_ups

            hydrated: dict[str, AgentSummary] = {}
            for agent in snap.agents:
                self._annotate_agent(agent)
                hydrated[agent.id] = agent
            removed_ids = self._prune_removed_agents(hydrated)
            self._agents = hydrated
            if removed_ids:
                await self._release_reservations_for_removed_agents(removed_ids, reason="agent_removed")
            expired = self.reservations.purge_expired()
            if expired:
                await self._emit_expired_reservations(expired)
            snap.reservations = self.reservations.list_reservations()
            self._overlay_enabled = snap.overlay_enabled
            self._last_tick = snap.tick
            self._last_telemetry = snap
            self._missed_polls = 0

            for landmark in snap.landmarks:
                key = (landmark.kind, landmark.name, landmark.x, landmark.y, landmark.tick)
                if key not in self._seen_landmarks:
                    self._seen_landmarks.add(key)
                    await self._emit(
                        "map_landmark",
                        landmark.model_dump(),
                        tick=landmark.tick or snap.tick,
                        agent_id=landmark.agent_id,
                    )

            await self._process_world_events(
                snap.world_events,
                snap.last_world_event_id,
                snap.tick,
                sent_after_id=after_id,
            )

            await self._emit("telemetry", snap.model_dump(), tick=snap.tick)
            return snap
        except (BrokerError, RconError, TimeoutError) as exc:
            self._missed_polls += 1
            if isinstance(exc, RconError):
                self._rcon_ok = False
                self._rcon_error = exc.to_error_detail()
            elif isinstance(exc, TimeoutError) and not self.rcon.is_connected:
                self._rcon_ok = False
                self._rcon_error = ErrorDetail(
                    code="RCON_TIMEOUT",
                    message="Telemetry RCON request timed out; socket closed for reconnect.",
                    hint="Check Factorio server responsiveness or autosave load.",
                )
            return None
        except Exception:
            self._missed_polls += 1
            logger.exception("Unexpected error during telemetry poll")
            return None

    async def _telemetry_loop(self) -> None:
        while not self._stopping:
            t0 = time.monotonic()
            await self.poll_telemetry_once()
            elapsed = time.monotonic() - t0
            sleep_s = max(0.0, self._poll_interval_s - elapsed)
            await asyncio.sleep(sleep_s)

    def get_health(self) -> HealthStatus:
        return HealthStatus(
            bridge_ok=True,
            rcon_ok=self._rcon_ok and self.rcon.is_connected,
            rcon_error=self._rcon_error,
            factorio_version=self._factorio_version,
            active_mods=dict(self._active_mods),
            run_id=self.run_logger.run_id,
            tick=self._last_tick,
            missed_polls=self._missed_polls,
            overlay_enabled=self._overlay_enabled,
        )

    async def list_agents(self) -> list[AgentSummary]:
        if self._rcon_ok and self.rcon.is_connected:
            try:
                return await self.reconcile_from_lua()
            except RconError as exc:
                self._rcon_ok = False
                self._rcon_error = exc.to_error_detail()
            except BrokerError:
                pass
        return [self._annotate_agent(a) for a in self._agents.values()]

    async def get_telemetry(self, *, fresh: bool = False) -> TelemetrySnapshot:
        """Return latest cached telemetry snapshot, or fetch one on demand over RCON."""
        expired = self.reservations.purge_expired()
        if expired:
            await self._emit_expired_reservations(expired)
        if not fresh and self._last_telemetry is not None:
            for agent in self._last_telemetry.agents:
                self._annotate_agent(agent)
            self._last_telemetry.reservations = self.reservations.list_reservations()
            return self._last_telemetry
        after_id = self._last_world_event_id
        resp = await self._rpc_or_raise(
            "get_telemetry",
            params={"after_world_event_id": after_id},
            priority=PRIORITY_TELEMETRY,
        )
        snap = TelemetrySnapshot.model_validate(resp.data if isinstance(resp.data, dict) else {})
        snap.ups = self._last_ups
        for agent in snap.agents:
            self._annotate_agent(agent)
        snap.reservations = self.reservations.list_reservations()
        self._last_telemetry = snap
        self._last_tick = max(self._last_tick, snap.tick)
        self._overlay_enabled = snap.overlay_enabled
        await self._process_world_events(
            snap.world_events,
            snap.last_world_event_id,
            snap.tick,
            sent_after_id=after_id,
        )
        return snap

    def get_dag_snapshot(self) -> dict[str, Any] | None:
        """Return the latest published Milestone DAG snapshot, if any."""
        return self._dag_snapshot

    async def publish_dag_snapshot(self, snapshot: dict[str, Any] | DagSnapshot) -> dict[str, Any]:
        """Validate, store, and emit a Milestone DAG snapshot as a `dag_update` event."""
        try:
            validated = (
                snapshot
                if isinstance(snapshot, DagSnapshot)
                else DagSnapshot.model_validate(snapshot)
            )
        except ValidationError as exc:
            err = ErrorDetail(
                code="INVALID_PARAMS",
                message=f"Invalid DagSnapshot payload: {exc}",
                details={"errors": exc.errors()},
                hint="Provide a valid DagSnapshot object matching bridge/src/factorio_bridge/dag.py.",
            )
            raise BrokerError(422, err) from exc

        payload = validated.model_dump()
        self._dag_snapshot = payload
        tick = validated.tick if validated.tick > 0 else self._last_tick
        await self._emit("dag_update", payload, tick=tick)
        return payload

    def get_swarm_control(self) -> SwarmControlState:
        return self._swarm_control.model_copy(deep=True)

    async def update_swarm_control(
        self,
        req: SwarmControlUpdateRequest,
    ) -> SwarmControlState:
        updates = req.model_dump(exclude_none=True)
        if "goal" in updates and updates["goal"] != self._swarm_control.goal:
            updates["goal_version"] = self._swarm_control.goal_version + 1
        updates["updated_ts_ms"] = now_ms()
        self._swarm_control = self._swarm_control.model_copy(update=updates)
        await self._emit(
            "control",
            {
                "action": "swarm_control_updated",
                "control": self._swarm_control.model_dump(),
            },
        )
        return self.get_swarm_control()

    async def update_goal(self, req: GoalUpdateRequest) -> dict[str, Any]:
        updates: dict[str, Any] = {
            "goal": req.goal,
            "goal_version": self._swarm_control.goal_version + 1,
            "updated_ts_ms": now_ms(),
        }
        if req.preset is not None:
            updates["preset"] = req.preset
        self._swarm_control = self._swarm_control.model_copy(update=updates)
        await self._emit(
            "control",
            {
                "action": "goal_updated",
                "goal": self._swarm_control.goal,
                "goal_version": self._swarm_control.goal_version,
                "preset": self._swarm_control.preset,
                "strategy": req.strategy,
                "control": self._swarm_control.model_dump(),
            },
        )
        return {
            "ok": True,
            "goal": self._swarm_control.goal,
            "goal_version": self._swarm_control.goal_version,
            "preset": self._swarm_control.preset,
            "strategy": req.strategy,
            "control": self._swarm_control.model_dump(),
        }

    def list_swarm_commands(
        self,
        *,
        status: str | None = None,
    ) -> list[SwarmCommandRecord]:
        items = list(self._swarm_commands)
        if status is not None:
            items = [c for c in items if c.status == status]
        return [c.model_copy(deep=True) for c in items]

    async def enqueue_swarm_command(
        self,
        req: SwarmCommandRequest,
    ) -> SwarmCommandRecord:
        ts = now_ms()
        record = SwarmCommandRecord(
            command_id=f"cmd-{uuid.uuid4().hex[:8]}",
            command=req.command,
            agent_id=req.agent_id,
            node_id=req.node_id,
            note=req.note,
            status="pending",
            created_ts_ms=ts,
            updated_ts_ms=ts,
        )
        self._swarm_commands.append(record)
        await self._emit(
            "control",
            {
                "action": "swarm_command_queued",
                "command_id": record.command_id,
                "command": record.command,
                "agent_id": record.agent_id,
                "node_id": record.node_id,
                "note": record.note,
            },
            agent_id=record.agent_id,
        )
        return record.model_copy(deep=True)

    async def ack_swarm_command(
        self,
        command_id: str,
        *,
        status: str = "acknowledged",
        note: str | None = None,
    ) -> SwarmCommandRecord:
        target = next((c for c in self._swarm_commands if c.command_id == command_id), None)
        if target is None:
            raise BrokerError(
                404,
                ErrorDetail(
                    code="COMMAND_NOT_FOUND",
                    message=f"Swarm command {command_id!r} not found",
                    details={"command_id": command_id},
                    hint="List active commands via GET /api/swarm/commands.",
                ),
            )
        target.status = status  # type: ignore[assignment]
        target.ack_note = note
        target.updated_ts_ms = now_ms()
        await self._emit(
            "control",
            {
                "action": f"swarm_command_{status}",
                "command_id": target.command_id,
                "command": target.command,
                "status": status,
                "note": note,
            },
            agent_id=target.agent_id,
        )
        return target.model_copy(deep=True)

    async def record_llm_call(self, record: LlmCallRecord) -> LlmCallRecord:
        ts = record.ts_ms if record.ts_ms > 0 else now_ms()
        stored = record.model_copy(update={"ts_ms": ts})
        self._llm_calls.append(stored)
        self._llm_total_calls += 1
        if stored.status == "error":
            self._llm_error_calls += 1
        elif stored.status == "rate_limited":
            self._llm_rate_limited_calls += 1
        self._llm_input_tokens += stored.input_tokens
        self._llm_output_tokens += stored.output_tokens
        self._llm_cached_tokens += stored.cached_tokens
        self._llm_cost_usd += stored.est_cost_usd
        self._llm_latency_sum_ms += stored.latency_ms
        self._llm_by_agent[stored.agent_id] = self._llm_by_agent.get(stored.agent_id, 0) + 1
        self._llm_by_model[stored.model] = self._llm_by_model.get(stored.model, 0) + 1
        await self._emit(
            "llm_call",
            stored.model_dump(exclude_none=True),
            agent_id=stored.agent_id,
        )
        return stored

    def get_llm_summary(self, *, recent_limit: int = 20) -> LlmSummary:
        cutoff_ms = now_ms() - 60_000
        calls_last_min = sum(1 for c in self._llm_calls if c.ts_ms >= cutoff_ms)
        avg_lat = (
            round(self._llm_latency_sum_ms / self._llm_total_calls, 2)
            if self._llm_total_calls > 0
            else 0.0
        )
        recent_slice = list(self._llm_calls)[-max(1, min(100, recent_limit)) :]
        recent_slice.reverse()
        return LlmSummary(
            total_calls=self._llm_total_calls,
            error_calls=self._llm_error_calls,
            rate_limited_calls=self._llm_rate_limited_calls,
            total_input_tokens=self._llm_input_tokens,
            total_output_tokens=self._llm_output_tokens,
            total_cached_tokens=self._llm_cached_tokens,
            total_est_cost_usd=round(self._llm_cost_usd, 6),
            avg_latency_ms=avg_lat,
            calls_last_minute=calls_last_min,
            by_agent=dict(sorted(self._llm_by_agent.items())),
            by_model=dict(sorted(self._llm_by_model.items())),
            recent_calls=[c.model_copy(deep=True) for c in recent_slice],
        )

    async def save_checkpoint(self, req: CheckpointRequest) -> dict[str, Any]:
        resp = await self._rpc_or_raise(
            "save_checkpoint",
            params={"name": req.name},
            priority=PRIORITY_CONTROL,
        )
        data = dict(resp.data) if isinstance(resp.data, dict) else {"saved": True, "name": req.name}
        data.setdefault("tick", resp.tick)
        await self._emit(
            "control",
            {"action": "save_checkpoint", **data},
            tick=resp.tick,
        )
        with contextlib.suppress(Exception):
            await self.upsert_run_metadata(
                self.run_logger.run_id,
                RunMetadataRequest(checkpoint_name=req.name),
            )
        return {"ok": True, **data}

    async def trigger_drill(
        self,
        kind: DrillKind,
        req: DrillRequest | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"kind": kind}
        if req is not None:
            if req.agent_id is not None:
                params["agent_id"] = req.agent_id
            if req.position is not None:
                params["position"] = {"x": req.position.x, "y": req.position.y}
        resp = await self._rpc_or_raise(
            "trigger_drill",
            params=params,
            priority=PRIORITY_CONTROL,
        )
        data = dict(resp.data) if isinstance(resp.data, dict) else {"triggered": True, "kind": kind}
        data.setdefault("tick", resp.tick)
        await self._emit(
            "control",
            {"action": "trigger_drill", **data},
            tick=resp.tick,
            agent_id=req.agent_id if req is not None else None,
        )
        return {"ok": True, **data}

    def _sqlite_stores(self) -> list[SqliteEventStore]:
        return [s for s in self._event_sinks if isinstance(s, SqliteEventStore)]

    def get_run_metadata(self, run_id: str) -> RunMetadataRecord:
        validated = validate_run_id(run_id)
        for store in self._sqlite_stores():
            row = store.get_run_metadata(validated)
            if row is not None:
                return RunMetadataRecord.model_validate(row)
        existing = self._run_metadata.get(validated)
        if existing is not None:
            return existing.model_copy(deep=True)
        return RunMetadataRecord(run_id=validated)

    async def get_run_metadata_async(self, run_id: str) -> RunMetadataRecord:
        validated = validate_run_id(run_id)
        for store in self._sqlite_stores():
            row = await asyncio.to_thread(store.get_run_metadata, validated)
            if row is not None:
                return RunMetadataRecord.model_validate(row)
        existing = self._run_metadata.get(validated)
        if existing is not None:
            return existing.model_copy(deep=True)
        return RunMetadataRecord(run_id=validated)

    async def upsert_run_metadata(
        self,
        run_id: str,
        req: RunMetadataRequest,
    ) -> RunMetadataRecord:
        validated = validate_run_id(run_id)
        updates = req.model_dump(exclude_none=True)
        async with self._run_metadata_lock:
            ts = now_ms()
            stores = self._sqlite_stores()
            merged: RunMetadataRecord | None = None
            if stores:
                for store in stores:
                    row = await asyncio.to_thread(
                        store.upsert_run_metadata,
                        validated,
                        updated_ts_ms=ts,
                        **updates,
                    )
                    merged = RunMetadataRecord.model_validate(row)
                assert merged is not None
                self._run_metadata[validated] = merged
            else:
                current = self._run_metadata.get(validated) or RunMetadataRecord(run_id=validated)
                started_ts = current.started_ts_ms if current.started_ts_ms > 0 else ts
                merged = current.model_copy(
                    update={
                        **updates,
                        "started_ts_ms": started_ts,
                        "updated_ts_ms": ts,
                    }
                )
                self._run_metadata[validated] = merged
            await self._emit(
                "control",
                {
                    "action": "run_metadata_updated",
                    "run_id": validated,
                    "metadata": merged.model_dump(),
                },
            )
            return merged.model_copy(deep=True)

    async def spawn_agent(
        self,
        agent_id: str,
        *,
        parent_agent_id: str | None = None,
        role: str = "engineer",
        color: str | None = None,
        starter_kit: str = "freeplay",
        position: Position | None = None,
        force: str = "player",
        reflex_retreat_on_damage: bool = True,
    ) -> AgentSummary:
        params: dict[str, Any] = {
            "starter_kit": starter_kit,
            "force": force,
            "role": role,
            "reflex_retreat_on_damage": reflex_retreat_on_damage,
        }
        if parent_agent_id is not None:
            params["parent_agent_id"] = parent_agent_id
        if color is not None:
            params["color"] = color
        if position is not None:
            params["position"] = {"x": position.x, "y": position.y}
        resp = await self._rpc_or_raise(
            "spawn_agent",
            agent_id=agent_id,
            params=params,
            priority=PRIORITY_CONTROL,
        )
        summary = self._annotate_agent(AgentSummary.model_validate(resp.data))
        self._agents[summary.id] = summary
        await self._emit(
            "control",
            {
                "action": "spawn_agent",
                "parent_agent_id": summary.parent_agent_id,
                "role": summary.role,
                "starter_kit": starter_kit,
                "color": summary.color,
                "unit_number": summary.unit_number,
            },
            tick=resp.tick,
            agent_id=summary.id,
            parent_agent_id=summary.parent_agent_id,
        )
        return summary

    async def despawn_agent(self, agent_id: str) -> dict[str, Any]:
        resp = await self._rpc_or_raise(
            "despawn_agent",
            agent_id=agent_id,
            priority=PRIORITY_CONTROL,
        )
        removed = self._agents.pop(agent_id, None)
        self._directives.pop(agent_id, None)
        self._pause_events.pop(agent_id, None)
        await self._release_reservations_for_removed_agents([agent_id], reason="despawned")
        await self._emit(
            "control",
            {"action": "despawn_agent"},
            tick=resp.tick,
            agent_id=agent_id,
            parent_agent_id=removed.parent_agent_id if removed else None,
        )
        return {"agent_id": agent_id, "despawned": True, "tick": resp.tick}

    async def get_agent_state(self, agent_id: str) -> dict[str, Any]:
        resp = await self._rpc_or_raise(
            "get_state",
            agent_id=agent_id,
            priority=PRIORITY_ACTION,
        )
        summary = self._annotate_agent(AgentSummary.model_validate(resp.data))
        self._agents[summary.id] = summary
        result = summary.model_dump()
        result["tick"] = resp.tick
        result["pending_directives"] = [
            d.model_dump() for d in self._pending_directives_for(agent_id)
        ]
        return result

    async def pause_agent(self, agent_id: str) -> dict[str, Any]:
        """Lua-first pause: commit bridge paused state only after Lua succeeds."""
        resp = await self._rpc_or_raise(
            "set_agent_paused",
            agent_id=agent_id,
            params={"paused": True},
            priority=PRIORITY_CONTROL,
        )
        if agent_id in self._agents:
            self._agents[agent_id].paused = True
        self._pause_events.setdefault(agent_id, asyncio.Event()).set()
        await self._emit(
            "control",
            {"action": "pause", "paused": True},
            tick=resp.tick,
            agent_id=agent_id,
        )
        return {"agent_id": agent_id, "paused": True, "tick": resp.tick}

    async def resume_agent(self, agent_id: str) -> dict[str, Any]:
        """Lua-first resume: commit bridge unpaused state only after Lua succeeds."""
        resp = await self._rpc_or_raise(
            "set_agent_paused",
            agent_id=agent_id,
            params={"paused": False},
            priority=PRIORITY_CONTROL,
        )
        if agent_id in self._agents:
            self._agents[agent_id].paused = False
        self._pause_events.setdefault(agent_id, asyncio.Event()).clear()
        await self._emit(
            "control",
            {"action": "resume", "paused": False},
            tick=resp.tick,
            agent_id=agent_id,
        )
        return {"agent_id": agent_id, "paused": False, "tick": resp.tick}

    async def add_directive(
        self,
        agent_id: str,
        text: str,
        *,
        pause: bool = False,
    ) -> DirectiveRecord:
        if agent_id not in self._agents:
            await self.ensure_connected()
            await self.reconcile_from_lua()
        if agent_id not in self._agents:
            raise BrokerError(
                404,
                ErrorDetail(
                    code="AGENT_NOT_FOUND",
                    message=f"Agent {agent_id!r} does not exist",
                    details={"agent_id": agent_id},
                    hint="Spawn the agent via POST /api/agents first.",
                ),
            )
        if pause:
            await self.pause_agent(agent_id)

        ts = now_ms()
        record = DirectiveRecord(
            directive_id=f"dir-{uuid.uuid4().hex[:8]}",
            agent_id=agent_id,
            text=text,
            status="queued",
            created_ts_ms=ts,
            updated_ts_ms=ts,
        )
        self._directives.setdefault(agent_id, []).append(record)
        self._annotate_agent(self._agents[agent_id])
        await self._emit(
            "control",
            {
                "action": "directive_queued",
                "directive_id": record.directive_id,
                "text": text,
                "pause": pause,
            },
            agent_id=agent_id,
        )
        return record

    async def ack_directive(
        self,
        agent_id: str,
        directive_id: str,
        *,
        status: str,
        note: str | None = None,
    ) -> DirectiveRecord:
        records = self._directives.get(agent_id, [])
        target = next((r for r in records if r.directive_id == directive_id), None)
        if target is None:
            raise BrokerError(
                404,
                ErrorDetail(
                    code="DIRECTIVE_NOT_FOUND",
                    message=f"Directive {directive_id!r} not found for agent {agent_id!r}",
                    details={"agent_id": agent_id, "directive_id": directive_id},
                    hint="Read pending_directives from GET /api/agents/{id}/state.",
                ),
            )
        target.status = status  # type: ignore[assignment]
        target.ack_note = note
        target.updated_ts_ms = now_ms()
        if agent_id in self._agents:
            self._annotate_agent(self._agents[agent_id])
        await self._emit(
            "control",
            {
                "action": f"directive_{status}",
                "directive_id": directive_id,
                "status": status,
                "note": note,
            },
            agent_id=agent_id,
        )
        return target

    async def set_overlay_enabled(self, enabled: bool) -> dict[str, Any]:
        resp = await self._rpc_or_raise(
            "set_overlay_enabled",
            params={"enabled": enabled},
            priority=PRIORITY_CONTROL,
        )
        self._overlay_enabled = bool(
            resp.data.get("enabled", enabled) if isinstance(resp.data, dict) else enabled
        )
        await self._emit(
            "control",
            {"action": "overlay", "enabled": self._overlay_enabled},
            tick=resp.tick,
        )
        return {"enabled": self._overlay_enabled}

    async def create_reservation(self, request: ReservationRequest) -> ReservationResponse:
        expired = self.reservations.purge_expired()
        if expired:
            await self._emit_expired_reservations(expired)
        agent = self._agents.get(request.agent_id)
        color = agent.color if agent is not None else "#38BDF8"
        try:
            record, conflicts = self.reservations.reserve(request, color=color)
        except ReservationConflictError as exc:
            err = exc.to_error_detail()
            await self._emit("error", err.model_dump(), agent_id=request.agent_id)
            raise BrokerError(409, err) from exc

        await self._emit(
            "reservation",
            {
                "action": "created",
                "reservation_id": record.reservation_id,
                "reservation": record.model_dump(),
                "conflicts": [c.model_dump() for c in conflicts],
            },
            agent_id=record.agent_id,
        )
        if record.area is not None:
            await self._sync_zone_overlays_best_effort()
        return ReservationResponse(reservation=record, conflicts=conflicts)

    async def list_reservations(self, *, agent_id: str | None = None) -> list[ReservationRecord]:
        expired = self.reservations.purge_expired()
        if expired:
            await self._emit_expired_reservations(expired)
        return self.reservations.list_reservations(agent_id=agent_id)

    async def renew_reservation(
        self,
        reservation_id: str,
        *,
        ttl_s: float | None = None,
    ) -> ReservationRecord:
        expired = self.reservations.purge_expired()
        if expired:
            await self._emit_expired_reservations(expired)
        try:
            record = self.reservations.renew(reservation_id, ttl_s=ttl_s)
        except ReservationNotFoundError as exc:
            raise BrokerError(404, exc.to_error_detail()) from exc

        await self._emit(
            "reservation",
            {
                "action": "renewed",
                "reservation_id": record.reservation_id,
                "reservation": record.model_dump(),
            },
            agent_id=record.agent_id,
        )
        return record

    async def release_reservation(self, reservation_id: str) -> dict[str, Any]:
        expired = self.reservations.purge_expired()
        if expired:
            await self._emit_expired_reservations(expired)
        try:
            record = self.reservations.release(reservation_id)
        except ReservationNotFoundError as exc:
            raise BrokerError(404, exc.to_error_detail()) from exc

        await self._emit(
            "reservation",
            {
                "action": "released",
                "reason": "manual",
                "reservation_id": record.reservation_id,
                "reservation": record.model_dump(),
            },
            agent_id=record.agent_id,
        )
        if record.area is not None:
            await self._sync_zone_overlays_best_effort()
        return {"reservation_id": reservation_id, "released": True}

    async def _await_task_completion(
        self,
        agent_id: str,
        action: str,
        task_id: str,
        initial_data: dict[str, Any],
        *,
        initial_tick: int,
        timeout_s: float,
    ) -> tuple[int, dict[str, Any]]:
        """Poll get_task_status asynchronously until terminal state, pause, or soft timeout."""
        pause_event = self._pause_events.setdefault(agent_id, asyncio.Event())
        deadline = time.monotonic() + timeout_s
        latest_tick = initial_tick
        latest_status = TaskStatusResult(
            task_id=task_id,
            kind=str(initial_data.get("kind") or action),
            status="running",
            path_state=initial_data.get("path_state"),
            craft_mode=initial_data.get("craft_mode"),
            progress=float(initial_data.get("progress") or 0.0),
            eta_ticks=int(initial_data.get("eta_ticks") or 0),
        )

        async def _raise_paused() -> None:
            err = ErrorDetail(
                code="AGENT_PAUSED",
                message=f"Agent {agent_id!r} was paused while task {task_id!r} ({action}) was running",
                details={"agent_id": agent_id, "action": action, "task_id": task_id},
                hint="Resume the agent via POST /api/agents/{id}/resume or call cancel_task.",
            )
            await self._emit("error", err.model_dump(), tick=latest_tick, agent_id=agent_id)
            raise BrokerError(409, err)

        while True:
            agent = self._agents.get(agent_id)
            if (agent is not None and agent.paused) or pause_event.is_set():
                await _raise_paused()

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                progress_payload = latest_status.model_dump(exclude_none=True)
                progress_payload["status"] = "running"
                progress_payload["timed_out"] = True
                progress_payload["hint"] = (
                    f"Task {task_id} is still running after {timeout_s:.1f}s. "
                    "Call get_task_status or wait_ticks to monitor, or cancel_task to abort."
                )
                return latest_tick, progress_payload

            wait_s = min(self._task_poll_interval_s, remaining)
            try:
                await asyncio.wait_for(pause_event.wait(), timeout=wait_s)
                await _raise_paused()
            except TimeoutError:
                pass

            agent = self._agents.get(agent_id)
            if (agent is not None and agent.paused) or pause_event.is_set():
                await _raise_paused()

            status_resp = await self._rpc_or_raise(
                "get_task_status",
                agent_id=agent_id,
                params={"task_id": task_id},
                priority=PRIORITY_ACTION,
            )
            latest_tick = status_resp.tick
            status_data = status_resp.data if isinstance(status_resp.data, dict) else {}
            latest_status = TaskStatusResult.model_validate(status_data)

            if latest_status.paused:
                if agent_id in self._agents:
                    self._agents[agent_id].paused = True
                pause_event.set()
                await _raise_paused()

            if latest_status.status == "completed":
                return latest_tick, latest_status.model_dump(exclude_none=True)

            if latest_status.status == "cancelled":
                return latest_tick, latest_status.model_dump(exclude_none=True)

            if latest_status.status == "failed":
                err = latest_status.error or ErrorDetail(
                    code="TASK_FAILED",
                    message=f"Task {task_id!r} ({action}) failed",
                    details={"task_id": task_id, "action": action},
                    hint="Inspect agent state and retry with corrected parameters.",
                )
                await self._emit(
                    "error",
                    {"action": action, "task_id": task_id, **err.model_dump()},
                    tick=latest_tick,
                    agent_id=agent_id,
                )
                raise BrokerError(400, err)

            if latest_status.status in ("unknown", "idle"):
                err = ErrorDetail(
                    code="TASK_NOT_FOUND",
                    message=(
                        f"Task {task_id!r} ({action}) is no longer tracked by agent "
                        f"{agent_id!r} (status={latest_status.status!r})"
                    ),
                    details={
                        "agent_id": agent_id,
                        "action": action,
                        "task_id": task_id,
                        "status": latest_status.status,
                    },
                    hint="Call get_state or get_task_status to inspect the agent's current task before retrying.",
                )
                await self._emit(
                    "error",
                    {"action": action, "task_id": task_id, **err.model_dump()},
                    tick=latest_tick,
                    agent_id=agent_id,
                )
                raise BrokerError(404, err)

    async def _emit_comms_event_if_applicable(
        self,
        agent_id: str,
        action: str,
        lua_params: dict[str, Any],
        final_data: Any,
        *,
        tick: int,
    ) -> None:
        if action == "say":
            sender = self._agents.get(agent_id)
            from_pos = (
                final_data.get("position")
                if isinstance(final_data, dict) and isinstance(final_data.get("position"), dict)
                else (sender.position.model_dump() if sender is not None else None)
            )
            message = str(
                (final_data.get("message") if isinstance(final_data, dict) else None)
                or lua_params.get("message")
                or ""
            )
            payload: dict[str, Any] = {
                "comm_kind": "broadcast",
                "from_agent_id": agent_id,
                "message": message,
            }
            if from_pos is not None:
                payload["from_position"] = from_pos
            await self._emit("comms", payload, tick=tick, agent_id=agent_id)
        elif action == "message_agent":
            sender = self._agents.get(agent_id)
            to_agent_id = str(
                (final_data.get("to_agent_id") if isinstance(final_data, dict) else None)
                or lua_params.get("to_agent_id")
                or ""
            )
            recipient = self._agents.get(to_agent_id)
            message = str(
                (final_data.get("message") if isinstance(final_data, dict) else None)
                or lua_params.get("message")
                or ""
            )
            from_pos = (
                final_data.get("from_position")
                if isinstance(final_data, dict) and isinstance(final_data.get("from_position"), dict)
                else (sender.position.model_dump() if sender is not None else None)
            )
            to_pos = (
                final_data.get("to_position")
                if isinstance(final_data, dict) and isinstance(final_data.get("to_position"), dict)
                else (recipient.position.model_dump() if recipient is not None else None)
            )
            payload = {
                "comm_kind": "direct",
                "from_agent_id": str(
                    (final_data.get("from_agent_id") if isinstance(final_data, dict) else None)
                    or agent_id
                ),
                "to_agent_id": to_agent_id,
                "message": message,
            }
            if from_pos is not None:
                payload["from_position"] = from_pos
            if to_pos is not None:
                payload["to_position"] = to_pos
            await self._emit("comms", payload, tick=tick, agent_id=agent_id)

    async def dispatch_action(
        self,
        agent_id: str,
        action: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        spec = ACTION_REGISTRY.get(action)
        allow_when_paused = action in ("get_state", "set_agent_thought") or (
            spec is not None and spec.allow_when_paused
        )

        agent = self._agents.get(agent_id)
        if agent is not None and agent.paused and not allow_when_paused:
            err = ErrorDetail(
                code="AGENT_PAUSED",
                message=f"Agent {agent_id!r} is currently paused",
                details={"agent_id": agent_id, "action": action},
                hint="Resume the agent via POST /api/agents/{id}/resume before dispatching actions.",
            )
            await self._emit("error", err.model_dump(), agent_id=agent_id)
            raise BrokerError(409, err)

        raw_params = dict(params or {})
        thought_text: str | None = None
        await_completion = False
        timeout_s = 20.0
        lua_params: dict[str, Any]

        if action in ("set_agent_thought", "get_state"):
            lua_params = raw_params
            if action == "set_agent_thought" and "thought" in raw_params:
                thought_text = str(raw_params.get("thought", ""))
        elif spec is None:
            err = ErrorDetail(
                code="UNKNOWN_ACTION",
                message=f"Unknown agent action: {action!r}",
                details={"action": action, "supported_actions": sorted(ACTION_REGISTRY.keys())},
                hint="Choose a valid action from ACTION_REGISTRY.",
            )
            await self._emit("error", err.model_dump(), agent_id=agent_id)
            raise BrokerError(400, err)
        else:
            try:
                _, validated = validate_action_params(action, raw_params)
            except ValidationError as exc:
                err = format_validation_error(action, exc)
                await self._emit("error", err.model_dump(), agent_id=agent_id)
                raise BrokerError(422, err) from exc

            thought_text = validated.thought
            if isinstance(validated, AsyncActionParams):
                await_completion = validated.await_completion
                timeout_s = validated.timeout_s
                lua_params = validated.model_dump(
                    exclude={"thought", "await_completion", "timeout_s"},
                    exclude_none=True,
                )
            else:
                lua_params = validated.model_dump(exclude={"thought"}, exclude_none=True)

        if action != "set_agent_thought" and isinstance(thought_text, str) and thought_text.strip():
            with contextlib.suppress(BrokerError):
                await self._rpc_or_raise(
                    "set_agent_thought",
                    agent_id=agent_id,
                    params={"thought": thought_text},
                    priority=PRIORITY_ACTION,
                )
                await self._emit(
                    "agent_thought",
                    {"thought": thought_text},
                    agent_id=agent_id,
                )

        try:
            resp = await self._rpc_or_raise(
                action,
                agent_id=agent_id,
                params=lua_params,
                priority=PRIORITY_ACTION,
            )
        except BrokerError as exc:
            await self._emit(
                "error",
                {"action": action, **exc.error.model_dump()},
                agent_id=agent_id,
            )
            raise

        final_tick = resp.tick
        final_data: Any = resp.data

        if (
            spec is not None
            and spec.is_async
            and await_completion
            and isinstance(resp.data, dict)
            and resp.data.get("status") == "running"
            and resp.data.get("task_id")
        ):
            final_tick, final_data = await self._await_task_completion(
                agent_id,
                action,
                str(resp.data["task_id"]),
                resp.data,
                initial_tick=resp.tick,
                timeout_s=timeout_s,
            )
        elif spec is not None:
            final_data = coerce_action_response(spec, resp.data)

        if action == "set_agent_thought":
            await self._emit(
                "agent_thought",
                {"thought": str(lua_params.get("thought", ""))},
                tick=final_tick,
                agent_id=agent_id,
            )
        else:
            await self._emit(
                "agent_action",
                {"action": action, "params": lua_params, "data": final_data},
                tick=final_tick,
                agent_id=agent_id,
            )
            await self._emit_comms_event_if_applicable(
                agent_id,
                action,
                lua_params,
                final_data,
                tick=final_tick,
            )

        return {
            "req_id": resp.req_id,
            "tick": final_tick,
            "ok": True,
            "data": final_data,
            "error": None,
            "pending_directives": [
                d.model_dump() for d in self._pending_directives_for(agent_id)
            ],
        }

    async def execute_batch(self, request: BatchRequest) -> BatchResponse:
        """Validate every op against ACTION_REGISTRY and execute unpaused ops in 1 Lua tick."""
        validated_ops: list[tuple[int, str, str, Any, dict[str, Any]]] = []
        for idx, op in enumerate(request.ops):
            if op.action == "batch":
                err = ErrorDetail(
                    code="INVALID_PARAMS",
                    message="Recursive 'batch' inside 'batch' is not allowed",
                    details={"index": idx, "action": op.action},
                    hint="Flatten operations into a single batch request (max 16 ops).",
                )
                await self._emit("error", err.model_dump(), agent_id=op.agent_id)
                raise BrokerError(422, err)
            spec = ACTION_REGISTRY.get(op.action)
            if spec is None:
                err = ErrorDetail(
                    code="UNKNOWN_ACTION",
                    message=f"Unknown agent action in batch op {idx}: {op.action!r}",
                    details={
                        "index": idx,
                        "action": op.action,
                        "supported_actions": sorted(ACTION_REGISTRY.keys()),
                    },
                    hint="Choose a valid action from ACTION_REGISTRY.",
                )
                await self._emit("error", err.model_dump(), agent_id=op.agent_id)
                raise BrokerError(400, err)
            try:
                _, validated = validate_action_params(op.action, op.params)
            except ValidationError as exc:
                err = format_validation_error(op.action, exc)
                err.details["index"] = idx
                await self._emit("error", err.model_dump(), agent_id=op.agent_id)
                raise BrokerError(422, err) from exc

            if isinstance(validated, AsyncActionParams):
                lua_params = validated.model_dump(
                    exclude={"thought", "await_completion", "timeout_s"},
                    exclude_none=True,
                )
            else:
                lua_params = validated.model_dump(exclude={"thought"}, exclude_none=True)
            validated_ops.append((idx, op.agent_id, op.action, spec, lua_params))

        results_by_index: dict[int, BatchOpResult] = {}
        lua_dispatch: list[tuple[int, str, str, Any, dict[str, Any]]] = []
        for entry in validated_ops:
            idx, agent_id, action, spec, lua_params = entry
            agent = self._agents.get(agent_id)
            if agent is not None and agent.paused and not spec.allow_when_paused:
                err = ErrorDetail(
                    code="AGENT_PAUSED",
                    message=f"Agent {agent_id!r} is currently paused",
                    details={"agent_id": agent_id, "action": action, "index": idx},
                    hint="Resume the agent via POST /api/agents/{id}/resume before dispatching actions.",
                )
                results_by_index[idx] = BatchOpResult(
                    index=idx,
                    agent_id=agent_id,
                    action=action,
                    ok=False,
                    error=err,
                )
                await self._emit("error", err.model_dump(), agent_id=agent_id)
            else:
                lua_dispatch.append(entry)

        batch_tick = self._last_tick
        if lua_dispatch:
            lua_ops_payload = [
                {"agent_id": agent_id, "action": action, "params": lua_params}
                for _, agent_id, action, _, lua_params in lua_dispatch
            ]
            resp = await self._rpc_or_raise(
                "batch",
                params={"ops": lua_ops_payload},
                priority=PRIORITY_ACTION,
            )
            batch_tick = resp.tick
            raw_data = resp.data if isinstance(resp.data, dict) else {}
            raw_results = raw_data.get("results", [])
            if raw_results == {}:
                raw_results = []

            for pos, (orig_idx, agent_id, action, spec, lua_params) in enumerate(lua_dispatch):
                raw_item = raw_results[pos] if pos < len(raw_results) and isinstance(raw_results[pos], dict) else {}
                ok = bool(raw_item.get("ok"))
                if ok:
                    coerced = coerce_action_response(spec, raw_item.get("data"))
                    results_by_index[orig_idx] = BatchOpResult(
                        index=orig_idx,
                        agent_id=agent_id,
                        action=action,
                        ok=True,
                        data=coerced,
                    )
                    await self._emit(
                        "agent_action",
                        {"action": action, "params": lua_params, "data": coerced, "batch": True},
                        tick=batch_tick,
                        agent_id=agent_id,
                    )
                    await self._emit_comms_event_if_applicable(
                        agent_id,
                        action,
                        lua_params,
                        coerced,
                        tick=batch_tick,
                    )
                else:
                    raw_err = raw_item.get("error")
                    if isinstance(raw_err, dict) and raw_err.get("code"):
                        err_detail = ErrorDetail.model_validate(raw_err)
                    else:
                        err_detail = ErrorDetail(
                            code="LUA_RPC_ERROR",
                            message=f"Batch op {orig_idx} ({action}) failed",
                            details={"index": orig_idx, "action": action},
                        )
                    results_by_index[orig_idx] = BatchOpResult(
                        index=orig_idx,
                        agent_id=agent_id,
                        action=action,
                        ok=False,
                        error=err_detail,
                    )
                    await self._emit(
                        "error",
                        {"action": action, "batch": True, **err_detail.model_dump()},
                        tick=batch_tick,
                        agent_id=agent_id,
                    )

        ordered = [results_by_index[i] for i in range(len(request.ops))]
        return BatchResponse(tick=batch_tick, results=ordered)

    async def reset(self) -> dict[str, Any]:
        """Clear in-memory directives/reservations/state, rotate RunLogger atomically, and reconcile Lua."""
        self._directives.clear()
        self._pause_events.clear()
        self._seen_landmarks.clear()
        self._swarm_commands.clear()
        self._llm_calls.clear()
        self._llm_total_calls = 0
        self._llm_error_calls = 0
        self._llm_rate_limited_calls = 0
        self._llm_input_tokens = 0
        self._llm_output_tokens = 0
        self._llm_cached_tokens = 0
        self._llm_cost_usd = 0.0
        self._llm_latency_sum_ms = 0.0
        self._llm_by_agent.clear()
        self._llm_by_model.clear()
        self.reservations.clear()
        self.alert_coalescer.clear()
        self._last_world_event_id = 0
        self._last_telemetry = None
        self._dag_snapshot = None
        self._last_poll_tick = None
        self._last_poll_mono = None
        self._missed_polls = 0

        new_run_id = await self.run_logger.rotate()

        reconciled = False
        try:
            if not self.rcon.is_connected or not self._rcon_ok:
                await self.ensure_connected()
            else:
                await self.reconcile_from_lua()
            reconciled = True
        except (BrokerError, RconError):
            self._agents.clear()

        await self._emit(
            "control",
            {"action": "reset", "run_id": new_run_id, "reconciled": reconciled},
        )
        return {
            "ok": True,
            "run_id": new_run_id,
            "reconciled": reconciled,
            "agents": sorted(self._agents.keys()),
        }
