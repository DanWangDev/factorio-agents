"""Single-writer Factorio broker, JSONL RunLogger, and bounded WebSocket fan-out."""

from __future__ import annotations

import asyncio
import collections
import contextlib
import json
import logging
import os
import pathlib
import re
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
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
    MacroStatus,
    MacroStepStatus,
    Position,
    ReservationRecord,
    ReservationRequest,
    ReservationResponse,
    ResetAndRunMacroRequest,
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
    SwarmLaunchRequest,
    SwarmRunnerStateKind,
    SwarmRunnerStatus,
    SwarmStopRequest,
    TelemetrySnapshot,
    WorldEventRecord,
    WorldResetRequest,
    WorldResetResponse,
)
from factorio_bridge.rcon_client import (
    PRIORITY_ACTION,
    PRIORITY_CONTROL,
    PRIORITY_TELEMETRY,
    PriorityRconClient,
    RconError,
    parse_env_file,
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
SWARM_DEFAULT_AGENT_IDS = frozenset(
    {"coord-1", "iron-1", "copper-1", "scout-1", "power-1", "builder-1", "science-1"}
)

_GOOGLE_KEY_RE = re.compile(r"AIza[0-9A-Za-z_-]{20,}")
_KV_SECRET_RE = re.compile(
    r"(?i)\b(GEMINI_API_KEY|RCON_PASSWORD|API_KEY)\s*([:=])\s*['\"]?[^\s'\",;]+['\"]?"
)
_BEARER_SECRET_RE = re.compile(r"(?i)\b(Bearer\s+)[A-Za-z0-9._-]{8,}")

logger = logging.getLogger(__name__)


def _read_windows_registry_env(var_name: str) -> str | None:
    if sys.platform != "win32":
        return None
    try:
        import winreg
    except ImportError:
        return None
    locations = (
        (winreg.HKEY_CURRENT_USER, r"Environment"),
        (
            winreg.HKEY_LOCAL_MACHINE,
            r"SYSTEM\CurrentControlSet\Control\Session Manager\Environment",
        ),
    )
    for root, subkey in locations:
        try:
            with winreg.OpenKey(root, subkey) as key:
                val, _ = winreg.QueryValueEx(key, var_name)
                if isinstance(val, str) and val.strip():
                    return val.strip()
        except OSError:
            continue
    return None


def resolve_gemini_api_key(env_path: pathlib.Path | None = None) -> str | None:
    """Resolve GEMINI_API_KEY from os.environ -> .env -> Windows HKCU/HKLM registry."""
    from_env = os.environ.get("GEMINI_API_KEY", "").strip()
    if from_env:
        return from_env
    if env_path is not None:
        from_file = parse_env_file(env_path).get("GEMINI_API_KEY", "").strip()
        if from_file:
            return from_file
    return _read_windows_registry_env("GEMINI_API_KEY")


def redact_secrets(text: str, extra_secrets: Sequence[str] = ()) -> str:
    """Redact API keys, passwords, and bearer tokens before logging or returning to callers."""
    out = str(text)
    for secret in extra_secrets:
        if secret and len(secret) >= 4:
            out = out.replace(secret, "[REDACTED]")
    out = _GOOGLE_KEY_RE.sub("[REDACTED]", out)
    out = _KV_SECRET_RE.sub(r"\1\2[REDACTED]", out)
    out = _BEARER_SECRET_RE.sub(r"\1[REDACTED]", out)
    return out


def build_world_wipe_compose_args(
    *,
    seed: int | None = None,
    peaceful_mode: bool | None = None,
) -> list[str]:
    """Build fixed-argv docker compose args to wipe saves and set optional runtime map-gen overrides."""
    override: dict[str, Any] = {}
    if seed is not None:
        override["seed"] = int(seed)
    if peaceful_mode is not None:
        override["peaceful_mode"] = bool(peaceful_mode)
    if override:
        encoded = json.dumps(override, separators=(",", ":"))
        return [
            "run",
            "--rm",
            "-e",
            f"MAP_GEN_OVERRIDE_JSON={encoded}",
            "--entrypoint",
            "sh",
            "factorio",
            "-c",
            "rm -f /factorio/saves/*.zip && mkdir -p /factorio/config && printf '%s\\n' \"$MAP_GEN_OVERRIDE_JSON\" > /factorio/config/map-gen-override.json",
        ]
    return [
        "run",
        "--rm",
        "--entrypoint",
        "sh",
        "factorio",
        "-c",
        "rm -f /factorio/saves/*.zip && rm -f /factorio/config/map-gen-override.json",
    ]


ComposeRunnerFn = Callable[[Sequence[str], pathlib.Path], Awaitable[tuple[int, str, str]]]
SwarmSpawnerFn = Callable[[Sequence[str], dict[str, str], pathlib.Path], Awaitable[Any]]


DEFAULT_COMPOSE_TIMEOUT_S = 120.0


async def _default_compose_runner(
    args: Sequence[str],
    cwd: pathlib.Path,
    *,
    timeout_s: float = DEFAULT_COMPOSE_TIMEOUT_S,
) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        "docker",
        "compose",
        *args,
        cwd=str(cwd),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError, OSError):
            proc.kill()
        with contextlib.suppress(TimeoutError, Exception):
            await asyncio.wait_for(proc.communicate(), timeout=5.0)
        return (124, "", f"docker compose timed out after {timeout_s:.1f}s")
    return (
        int(proc.returncode or 0),
        out_b.decode("utf-8", errors="replace"),
        err_b.decode("utf-8", errors="replace"),
    )


async def _default_swarm_spawner(
    argv: Sequence[str],
    env: dict[str, str],
    cwd: pathlib.Path,
) -> Any:
    kwargs: dict[str, Any] = {
        "cwd": str(cwd),
        "env": env,
        "stdout": asyncio.subprocess.PIPE,
        "stderr": asyncio.subprocess.STDOUT,
    }
    if sys.platform == "win32":
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    return await asyncio.create_subprocess_exec(*argv, **kwargs)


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
        repo_root: pathlib.Path | None = None,
        env_path: pathlib.Path | None = None,
        broker_url: str | None = None,
        compose_runner: ComposeRunnerFn | None = None,
        swarm_spawner: SwarmSpawnerFn | None = None,
        gemini_key_resolver: Callable[[], str | None] | None = None,
        reconnect_retry_interval_s: float = 0.5,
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
        self._repo_root = (
            repo_root if repo_root is not None else pathlib.Path(__file__).resolve().parents[3]
        )
        self._env_path = env_path if env_path is not None else (self._repo_root / ".env")
        env_values = parse_env_file(self._env_path)
        default_port = os.environ.get("BRIDGE_PORT") or env_values.get("BRIDGE_PORT") or "8000"
        self._broker_url = (broker_url or f"http://127.0.0.1:{default_port}").rstrip("/")
        self._compose_runner: ComposeRunnerFn = compose_runner or _default_compose_runner
        self._swarm_spawner: SwarmSpawnerFn = swarm_spawner or _default_swarm_spawner
        self._gemini_key_resolver = gemini_key_resolver
        self._reconnect_retry_interval_s = max(0.01, float(reconnect_retry_interval_s))

        self._agents: dict[str, AgentSummary] = {}
        self._directives: dict[str, list[DirectiveRecord]] = {}
        self._pause_events: dict[str, asyncio.Event] = {}
        self._overlay_enabled: bool = True
        self._last_tick: int = 0
        self._map_seed: int | None = None
        self._last_poll_tick: int | None = None
        self._last_poll_mono: float | None = None
        self._last_ups: float = 60.0
        self._last_telemetry: TelemetrySnapshot | None = None
        self._dag_snapshot: dict[str, Any] | None = None
        self._swarm_control: SwarmControlState = SwarmControlState(
            runner_state="idle",
            updated_ts_ms=now_ms(),
        )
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

        self._maintenance_mode: bool = False
        self._maintenance_reason: str = ""
        self._lifecycle_lock = asyncio.Lock()
        self._lifecycle_busy: bool = False
        self._lifecycle_operation: str = ""

        self._swarm_state: SwarmRunnerStateKind = "idle"
        self._swarm_proc: Any = None
        self._swarm_pid: int | None = None
        self._swarm_started_ts_ms: int | None = None
        self._swarm_ended_ts_ms: int | None = None
        self._swarm_exit_code: int | None = None
        self._swarm_config: dict[str, Any] | None = None
        self._swarm_logs: collections.deque[str] = collections.deque(maxlen=300)
        self._swarm_log_task: asyncio.Task[None] | None = None
        self._swarm_watch_task: asyncio.Task[None] | None = None
        self._active_secrets: list[str] = []

        self._macros: dict[str, MacroStatus] = {}
        self._macro_order: collections.deque[str] = collections.deque()
        self._active_macro_id: str | None = None
        self._macro_task: asyncio.Task[None] | None = None
        self._last_mission_overlay_digest: str | None = None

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
        if self._maintenance_mode:
            raise BrokerError(
                503,
                ErrorDetail(
                    code="WORLD_RESET_IN_PROGRESS",
                    message=f"Factorio server is in maintenance mode ({self._maintenance_reason or 'world_reset'})",
                    details={"reason": self._maintenance_reason or "world_reset"},
                    hint="Wait for the active world reset to finish and retry.",
                ),
            )
        if self.rcon.is_connected and self._rcon_ok:
            return
        async with self._connect_lock:
            if self._maintenance_mode:
                raise BrokerError(
                    503,
                    ErrorDetail(
                        code="WORLD_RESET_IN_PROGRESS",
                        message=f"Factorio server is in maintenance mode ({self._maintenance_reason or 'world_reset'})",
                        details={"reason": self._maintenance_reason or "world_reset"},
                        hint="Wait for the active world reset to finish and retry.",
                    ),
                )
            if self.rcon.is_connected and self._rcon_ok:
                return
            try:
                await self.rcon.connect()
                mods, version, tick = await self.rcon.verify_mod_and_dlc()
                self._active_mods = mods
                self._factorio_version = version
                self._last_tick = tick
                seed_from_ping = getattr(self.rcon, "last_map_seed", None)
                if isinstance(seed_from_ping, int):
                    self._map_seed = seed_from_ping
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
        if self._macro_task is not None and not self._macro_task.done():
            self._macro_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._macro_task
            self._macro_task = None
        if self._is_swarm_running():
            with contextlib.suppress(Exception):
                await self._terminate_swarm_process(timeout_s=3.0)
        for task_attr in ("_swarm_log_task", "_swarm_watch_task"):
            task = getattr(self, task_attr, None)
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            setattr(self, task_attr, None)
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
        if self._maintenance_mode:
            return None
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
            if snap.map_seed is not None:
                self._map_seed = snap.map_seed
            elif self._map_seed is not None:
                snap.map_seed = self._map_seed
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
            rcon_ok=(not self._maintenance_mode) and self._rcon_ok and self.rcon.is_connected,
            rcon_error=self._rcon_error,
            factorio_version=self._factorio_version,
            active_mods=dict(self._active_mods),
            run_id=self.run_logger.run_id,
            tick=self._last_tick,
            map_seed=self._map_seed,
            missed_polls=self._missed_polls,
            overlay_enabled=self._overlay_enabled,
            maintenance_mode=self._maintenance_mode,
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
        if snap.map_seed is not None:
            self._map_seed = snap.map_seed
        elif self._map_seed is not None:
            snap.map_seed = self._map_seed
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
        if payload.get("map_seed") is None and self._map_seed is not None:
            payload["map_seed"] = self._map_seed
        if payload.get("preset") is None and self._swarm_control.preset:
            payload["preset"] = self._swarm_control.preset
        if payload.get("mode") is None and (
            self._swarm_control.effective_policy_mode or self._swarm_control.mode
        ):
            payload["mode"] = self._swarm_control.effective_policy_mode or self._swarm_control.mode
        if payload.get("runner_state") is None:
            payload["runner_state"] = self._swarm_state
        self._dag_snapshot = payload
        tick = validated.tick if validated.tick > 0 else self._last_tick
        await self._emit("dag_update", payload, tick=tick)
        await self._sync_mission_overlay_best_effort()
        return payload

    def get_swarm_control(self) -> SwarmControlState:
        return self._swarm_control.model_copy(
            deep=True,
            update={"runner_state": self._swarm_state},
        )

    async def update_swarm_control(
        self,
        req: SwarmControlUpdateRequest,
    ) -> SwarmControlState:
        updates = req.model_dump(exclude_none=True)
        if "goal" in updates and updates["goal"] != self._swarm_control.goal:
            updates["goal_version"] = self._swarm_control.goal_version + 1
        if "runner_state" in updates:
            if self._swarm_proc is None or self._swarm_proc.returncode is not None:
                self._swarm_state = updates["runner_state"]
            else:
                updates["runner_state"] = self._swarm_state
        else:
            updates["runner_state"] = self._swarm_state
        updates["updated_ts_ms"] = now_ms()
        self._swarm_control = self._swarm_control.model_copy(update=updates)
        await self._emit(
            "control",
            {
                "action": "swarm_control_updated",
                "control": self._swarm_control.model_dump(),
            },
        )
        await self._sync_mission_overlay_best_effort()
        return self.get_swarm_control()

    async def update_goal(self, req: GoalUpdateRequest) -> dict[str, Any]:
        updates: dict[str, Any] = {
            "goal": req.goal,
            "goal_version": self._swarm_control.goal_version + 1,
            "runner_state": self._swarm_state,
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
        await self._sync_mission_overlay_best_effort()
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
        self._last_mission_overlay_digest = None

        new_run_id = await self.run_logger.rotate()

        reconciled = False
        try:
            if not self.rcon.is_connected or not self._rcon_ok:
                await self.ensure_connected()
            else:
                await self.reconcile_from_lua()
            reconciled = True
            await self._sync_mission_overlay_best_effort(force_clear=True)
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

    # --- PR-11: Mission HUD sync, RCON maintenance mode, world reset, swarm runner & macros ---

    def _resolve_gemini_key(self) -> str | None:
        if self._gemini_key_resolver is not None:
            key = self._gemini_key_resolver()
            return key.strip() if isinstance(key, str) and key.strip() else None
        return resolve_gemini_api_key(self._env_path)

    def _all_secrets_for_redaction(self) -> list[str]:
        secrets = list(self._active_secrets)
        rcon_cfg = getattr(self.rcon, "config", None)
        if rcon_cfg is not None and getattr(rcon_cfg, "password", ""):
            secrets.append(str(rcon_cfg.password))
        return secrets

    def _redact(self, text: str) -> str:
        return redact_secrets(text, self._all_secrets_for_redaction())

    def _build_mission_overlay_payload(self, *, force_clear: bool = False) -> dict[str, Any]:
        if force_clear:
            return {"clear": True}
        dag = self._dag_snapshot
        ctrl = self._swarm_control
        if dag is None and not ctrl.goal and self._swarm_state == "idle":
            return {"clear": True}

        nodes_out: list[dict[str, Any]] = []
        done_count = 0
        total_count = 0
        degraded_count = 0
        blocked_count = 0
        active_blocker = ""

        if isinstance(dag, dict):
            raw_nodes = dag.get("nodes") or []
            if isinstance(raw_nodes, list):
                total_count = len(raw_nodes)
                for n in raw_nodes:
                    if not isinstance(n, dict):
                        continue
                    status = str(n.get("status") or "PENDING").upper()
                    if status == "DONE":
                        done_count += 1
                    elif status == "DEGRADED":
                        degraded_count += 1
                    elif status == "BLOCKED":
                        blocked_count += 1

                    blocker = n.get("blocker") if isinstance(n.get("blocker"), dict) else None
                    reason = ""
                    if blocker and blocker.get("message"):
                        reason = str(blocker.get("message"))
                    elif n.get("degraded_reason"):
                        reason = str(n.get("degraded_reason"))
                    elif status == "BLOCKED" and n.get("blocked_by"):
                        reason = "Blocked by " + ", ".join(str(x) for x in n.get("blocked_by", []))

                    if not active_blocker and status in ("BLOCKED", "DEGRADED"):
                        nid = str(n.get("id") or "")
                        active_blocker = f"{nid}: {reason}" if reason else f"{nid} {status}"

                    nodes_out.append(
                        {
                            "id": str(n.get("id") or "")[:32],
                            "title": str(n.get("title") or n.get("id") or "")[:48],
                            "status": status[:16],
                            "agent_id": n.get("assigned_agent_id"),
                            "reason": reason[:96] if reason else None,
                        }
                    )

        goal = (
            str(dag.get("goal") or "") if isinstance(dag, dict) and dag.get("goal") else ctrl.goal
        )
        preset = (
            str(dag.get("preset") or "")
            if isinstance(dag, dict) and dag.get("preset")
            else ctrl.preset
        )
        mode = (
            str(dag.get("mode") or "")
            if isinstance(dag, dict) and dag.get("mode")
            else (ctrl.effective_policy_mode or ctrl.mode or ctrl.policy_mode)
        )
        dag_version = int(dag.get("dag_version", 0)) if isinstance(dag, dict) else 0

        return {
            "goal": goal[:160],
            "preset": preset[:32],
            "mode": mode[:24],
            "llm_frozen": bool(ctrl.llm_frozen),
            "runner_state": self._swarm_state,
            "dag_version": dag_version,
            "done_count": done_count,
            "total_count": total_count,
            "degraded_count": degraded_count,
            "blocked_count": blocked_count,
            "active_blocker": self._redact(active_blocker)[:160],
            "nodes": nodes_out[:12],
        }

    async def _sync_mission_overlay_best_effort(self, *, force_clear: bool = False) -> None:
        if self._maintenance_mode or not (self.rcon.is_connected and self._rcon_ok):
            return
        payload = self._build_mission_overlay_payload(force_clear=force_clear)
        digest = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        if not force_clear and digest == self._last_mission_overlay_digest:
            return
        with contextlib.suppress(RconError, TimeoutError, BrokerError):
            await self.rcon.send_rpc(
                "sync_mission_overlay",
                params=payload,
                priority=PRIORITY_CONTROL,
            )
            self._last_mission_overlay_digest = digest

    async def enter_maintenance(self, reason: str = "world_reset") -> None:
        """Close RCON and pause telemetry polling without incrementing missed_polls."""
        self._maintenance_mode = True
        self._maintenance_reason = reason
        if reason == "world_reset":
            self._map_seed = None
        self._rcon_ok = False
        self._rcon_error = ErrorDetail(
            code="WORLD_RESET_IN_PROGRESS",
            message=f"Factorio world reset / maintenance in progress ({reason})",
            details={"reason": reason},
            hint="Wait for the maintenance operation to finish and reconnect automatically.",
        )
        await self.rcon.close()
        await self._emit(
            "control",
            {"action": "maintenance_entered", "reason": reason},
        )

    async def exit_maintenance_and_reconnect(self, timeout_s: float = 90.0) -> dict[str, Any]:
        """Reconnect through the single PriorityRconClient and always clear maintenance mode."""
        deadline = time.monotonic() + float(timeout_s)
        last_exc: Exception | None = None
        try:
            while True:
                try:
                    await self.rcon.connect()
                    mods, version, tick = await self.rcon.verify_mod_and_dlc()
                    self._active_mods = mods
                    self._factorio_version = version
                    self._last_tick = tick
                    seed_from_ping = getattr(self.rcon, "last_map_seed", None)
                    if isinstance(seed_from_ping, int):
                        self._map_seed = seed_from_ping
                    self._rcon_ok = True
                    self._rcon_error = None
                    await self.reconcile_from_lua()
                    return {
                        "connected": True,
                        "tick": tick,
                        "factorio_version": version,
                        "active_mods": dict(mods),
                        "map_seed": self._map_seed,
                    }
                except (RconError, TimeoutError, OSError) as exc:
                    last_exc = exc
                    with contextlib.suppress(Exception):
                        await self.rcon.close()
                    if time.monotonic() >= deadline:
                        break
                    await asyncio.sleep(self._reconnect_retry_interval_s)

            err = (
                _rcon_error_detail(last_exc)
                if isinstance(last_exc, (RconError, TimeoutError))
                else ErrorDetail(
                    code="RCON_UNREACHABLE",
                    message=f"Timed out waiting {timeout_s:.1f}s for Factorio RCON after reset: {last_exc}",
                    hint="Inspect `docker compose logs factorio` for startup errors.",
                )
            )
            self._rcon_ok = False
            self._rcon_error = err
            raise BrokerError(503, err)
        finally:
            self._maintenance_mode = False
            self._maintenance_reason = ""

    @contextlib.asynccontextmanager
    async def _acquire_lifecycle(self, operation: str) -> Any:
        if self._lifecycle_busy or self._lifecycle_lock.locked():
            raise BrokerError(
                409,
                ErrorDetail(
                    code="OPERATION_IN_PROGRESS",
                    message=f"Lifecycle operation {self._lifecycle_operation or 'busy'!r} is already in progress",
                    details={"active_operation": self._lifecycle_operation or "busy"},
                    hint="Wait for the current lifecycle operation or macro to finish before retrying.",
                ),
            )
        self._lifecycle_busy = True
        self._lifecycle_operation = operation
        try:
            async with self._lifecycle_lock:
                yield
        finally:
            self._lifecycle_busy = False
            self._lifecycle_operation = ""

    async def _run_compose_checked(self, args: Sequence[str]) -> str:
        rc, out, err = await self._compose_runner(list(args), self._repo_root)
        if rc != 0:
            msg = self._redact((err or out or f"exit code {rc}").strip())[:400]
            raise BrokerError(
                500,
                ErrorDetail(
                    code="WORLD_RESET_FAILED",
                    message=f"docker compose {' '.join(args[:2])} failed (rc={rc}): {msg}",
                    details={"returncode": rc, "args": list(args[:3])},
                    hint="Verify Docker Desktop is running and `docker compose ps` succeeds.",
                ),
            )
        return out

    async def _world_reset_container_unlocked(
        self,
        *,
        seed: int | None,
        peaceful_mode: bool | None,
        timeout_s: float,
    ) -> dict[str, Any]:
        await self.enter_maintenance("world_reset")
        try:
            await self._run_compose_checked(["stop", "factorio"])
            wipe_args = build_world_wipe_compose_args(seed=seed, peaceful_mode=peaceful_mode)
            await self._run_compose_checked(wipe_args)
            await self._run_compose_checked(["up", "-d", "factorio"])
        except BaseException as exc:
            self._maintenance_mode = False
            self._maintenance_reason = ""
            if isinstance(exc, BrokerError):
                self._rcon_error = exc.error
            else:
                self._rcon_error = ErrorDetail(
                    code="WORLD_RESET_FAILED",
                    message=self._redact(f"World reset aborted: {exc}")[:400],
                    details={"reason": "world_reset"},
                    hint="Verify Docker Desktop is running and retry world reset.",
                )
            raise
        reconnect = await self.exit_maintenance_and_reconnect(timeout_s=timeout_s)
        if self._map_seed is None and seed is not None:
            self._map_seed = seed
        reconnect["map_seed"] = self._map_seed
        return reconnect

    async def reset_factorio_world(self, req: WorldResetRequest) -> WorldResetResponse:
        """Stop optional swarm, wipe saves with optional seed/peaceful override, reconnect, and reset broker."""
        async with self._acquire_lifecycle("world_reset"):
            swarm_stopped = False
            if req.stop_swarm and self._is_swarm_running():
                await self._stop_swarm_unlocked(SwarmStopRequest(timeout_s=10.0, cleanup_agents=False))
                swarm_stopped = True
            reconnect = await self._world_reset_container_unlocked(
                seed=req.seed,
                peaceful_mode=req.peaceful_mode,
                timeout_s=req.timeout_s,
            )
            reset_info = await self.reset()
            if self._map_seed is None and req.seed is not None:
                self._map_seed = req.seed
            await self._emit(
                "control",
                {
                    "action": "world_reset_complete",
                    "run_id": reset_info["run_id"],
                    "tick": self._last_tick,
                    "map_seed": self._map_seed,
                    "peaceful_mode": req.peaceful_mode,
                    "swarm_stopped": swarm_stopped,
                },
                tick=self._last_tick,
            )
            return WorldResetResponse(
                ok=True,
                run_id=str(reset_info["run_id"]),
                tick=self._last_tick,
                map_seed=self._map_seed,
                peaceful_mode=req.peaceful_mode,
                active_mods=dict(reconnect.get("active_mods") or self._active_mods),
                swarm_stopped=swarm_stopped,
            )

    def _is_swarm_running(self) -> bool:
        proc = self._swarm_proc
        return (
            proc is not None
            and getattr(proc, "returncode", None) is None
            and self._swarm_state in ("starting", "running", "stopping")
        )

    def _append_swarm_log(self, line: str) -> None:
        cleaned = self._redact(line.rstrip("\r\n"))
        if cleaned:
            self._swarm_logs.append(cleaned[:500])

    async def _drain_swarm_logs(self, proc: Any) -> None:
        stream = getattr(proc, "stdout", None)
        if stream is None:
            return
        try:
            while True:
                raw = await stream.readline()
                if not raw:
                    break
                text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
                self._append_swarm_log(text)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    async def _watch_swarm_process(self, proc: Any) -> None:
        try:
            rc = await proc.wait()
            if self._swarm_log_task is not None and not self._swarm_log_task.done():
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.wait_for(self._swarm_log_task, timeout=2.0)
            if self._swarm_proc is proc:
                self._swarm_exit_code = int(rc)
                self._swarm_ended_ts_ms = now_ms()
                was_stopping = self._swarm_state == "stopping"
                self._swarm_state = "completed" if (rc == 0 or was_stopping) else "failed"
                self._swarm_control = self._swarm_control.model_copy(
                    update={"runner_state": self._swarm_state, "updated_ts_ms": now_ms()}
                )
                await self._emit(
                    "control",
                    {
                        "action": "swarm_exited",
                        "pid": self._swarm_pid,
                        "exit_code": self._swarm_exit_code,
                        "state": self._swarm_state,
                    },
                )
                await self._sync_mission_overlay_best_effort()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Error watching swarm runner process")

    async def _launch_swarm_unlocked(self, req: SwarmLaunchRequest) -> SwarmRunnerStatus:
        if self._is_swarm_running():
            raise BrokerError(
                409,
                ErrorDetail(
                    code="SWARM_ALREADY_RUNNING",
                    message=f"Swarm runner is already active (pid={self._swarm_pid}, state={self._swarm_state})",
                    details={"pid": self._swarm_pid, "state": self._swarm_state},
                    hint="Stop the active swarm via POST /api/swarm/stop before launching a new one.",
                ),
            )

        gemini_key = self._resolve_gemini_key()
        if gemini_key and gemini_key not in self._active_secrets:
            self._active_secrets.append(gemini_key)

        effective_mode = (
            "heuristic"
            if req.mode == "heuristic"
            else ("gemini" if (req.mode == "gemini" or gemini_key) else "heuristic")
        )
        policy_mode: Any = "gemini" if effective_mode == "gemini" else "heuristic"

        ctrl_updates: dict[str, Any] = {
            "preset": req.preset,
            "mode": req.mode,
            "policy_mode": policy_mode,
            "effective_policy_mode": effective_mode,
            "runner_state": "starting",
            "updated_ts_ms": now_ms(),
        }
        if req.goal is not None:
            if req.goal != self._swarm_control.goal:
                ctrl_updates["goal_version"] = self._swarm_control.goal_version + 1
            ctrl_updates["goal"] = req.goal
        if req.budget_cap_usd is not None:
            ctrl_updates["budget_cap_usd"] = req.budget_cap_usd
        if req.max_rpm is not None:
            ctrl_updates["max_rpm"] = req.max_rpm
        self._swarm_control = self._swarm_control.model_copy(update=ctrl_updates)

        target_broker_url = (req.broker_url or self._broker_url).rstrip("/")
        script_path = self._repo_root / "examples" / "gemini_swarm.py"
        argv: list[str] = [
            sys.executable,
            str(script_path),
            "--broker-url",
            target_broker_url,
            "--mode",
            req.mode,
            "--preset",
            req.preset,
            f"--model={req.model}",
            f"--coordinator-model={req.coordinator_model}",
            "--duration",
            str(req.duration_s),
        ]
        if req.goal:
            argv.append(f"--goal={req.goal}")
        if req.inject_fault:
            argv.append("--inject-fault")
        if req.skip_cleanup:
            argv.append("--skip-cleanup")

        child_env = dict(os.environ)
        child_env["PYTHONUNBUFFERED"] = "1"
        if gemini_key:
            child_env["GEMINI_API_KEY"] = gemini_key

        safe_config = {
            "mode": req.mode,
            "effective_mode": effective_mode,
            "preset": req.preset,
            "goal": req.goal,
            "model": req.model,
            "coordinator_model": req.coordinator_model,
            "duration_s": req.duration_s,
            "inject_fault": req.inject_fault,
            "skip_cleanup": req.skip_cleanup,
            "budget_cap_usd": req.budget_cap_usd,
            "max_rpm": req.max_rpm,
            "broker_url": target_broker_url,
        }

        self._swarm_logs.clear()
        self._swarm_state = "starting"
        self._swarm_config = safe_config
        self._swarm_started_ts_ms = now_ms()
        self._swarm_ended_ts_ms = None
        self._swarm_exit_code = None

        try:
            proc = await self._swarm_spawner(argv, child_env, self._repo_root)
        except Exception as exc:
            self._swarm_state = "failed"
            self._swarm_ended_ts_ms = now_ms()
            self._swarm_control = self._swarm_control.model_copy(
                update={"runner_state": "failed", "updated_ts_ms": now_ms()}
            )
            raise BrokerError(
                500,
                ErrorDetail(
                    code="SWARM_LAUNCH_FAILED",
                    message=self._redact(f"Failed to launch swarm runner: {exc}"),
                    hint="Verify Python environment and examples/gemini_swarm.py.",
                ),
            ) from exc

        self._swarm_proc = proc
        self._swarm_pid = int(getattr(proc, "pid", 0) or 0) or None
        self._swarm_state = "running"
        self._swarm_control = self._swarm_control.model_copy(
            update={"runner_state": "running", "updated_ts_ms": now_ms()}
        )
        self._swarm_log_task = asyncio.create_task(self._drain_swarm_logs(proc))
        self._swarm_watch_task = asyncio.create_task(self._watch_swarm_process(proc))

        await self._emit(
            "control",
            {
                "action": "swarm_launched",
                "pid": self._swarm_pid,
                "config": safe_config,
                "gemini_key_available": bool(gemini_key),
            },
        )
        await self._sync_mission_overlay_best_effort()
        return self.get_swarm_runner()

    async def launch_swarm(self, req: SwarmLaunchRequest) -> SwarmRunnerStatus:
        if self._is_swarm_running():
            raise BrokerError(
                409,
                ErrorDetail(
                    code="SWARM_ALREADY_RUNNING",
                    message=f"Swarm runner is already active (pid={self._swarm_pid}, state={self._swarm_state})",
                    details={"pid": self._swarm_pid, "state": self._swarm_state},
                    hint="Stop the active swarm via POST /api/swarm/stop before launching a new one.",
                ),
            )
        async with self._acquire_lifecycle("swarm_launch"):
            return await self._launch_swarm_unlocked(req)

    async def _terminate_swarm_process(self, *, timeout_s: float, command_grace_s: float = 0.0) -> None:
        proc = self._swarm_proc
        if proc is None or getattr(proc, "returncode", None) is not None:
            return
        self._swarm_state = "stopping"
        self._swarm_control = self._swarm_control.model_copy(
            update={"runner_state": "stopping", "updated_ts_ms": now_ms()}
        )

        # Allow the swarm runner a brief window to poll and honor `stop_swarm` cleanly before signaling.
        remaining_timeout = float(timeout_s)
        if command_grace_s > 0.0:
            grace = min(float(command_grace_s), remaining_timeout)
            try:
                await asyncio.wait_for(proc.wait(), timeout=grace)
                if self._swarm_watch_task is not None and not self._swarm_watch_task.done():
                    with contextlib.suppress(TimeoutError, asyncio.CancelledError, Exception):
                        await asyncio.wait_for(self._swarm_watch_task, timeout=2.0)
                return
            except TimeoutError:
                remaining_timeout = max(0.25, remaining_timeout - grace)

        # Graceful signal next
        if sys.platform == "win32" and hasattr(signal, "CTRL_BREAK_EVENT"):
            try:
                proc.send_signal(signal.CTRL_BREAK_EVENT)
            except Exception:
                with contextlib.suppress(Exception):
                    proc.terminate()
        else:
            with contextlib.suppress(Exception):
                proc.terminate()

        try:
            await asyncio.wait_for(proc.wait(), timeout=remaining_timeout)
        except TimeoutError:
            pid = getattr(proc, "pid", None)
            if sys.platform == "win32" and pid:
                try:
                    killer = await asyncio.create_subprocess_exec(
                        "taskkill",
                        "/T",
                        "/F",
                        "/PID",
                        str(int(pid)),
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.DEVNULL,
                    )
                    await asyncio.wait_for(killer.wait(), timeout=5.0)
                except Exception:
                    with contextlib.suppress(Exception):
                        proc.kill()
            else:
                with contextlib.suppress(Exception):
                    proc.kill()
            with contextlib.suppress(TimeoutError, Exception):
                await asyncio.wait_for(proc.wait(), timeout=5.0)

        if self._swarm_watch_task is not None and not self._swarm_watch_task.done():
            with contextlib.suppress(TimeoutError, asyncio.CancelledError, Exception):
                await asyncio.wait_for(self._swarm_watch_task, timeout=2.0)

    async def _cleanup_swarm_agents_best_effort(self) -> list[str]:
        if self._maintenance_mode or not (self.rcon.is_connected and self._rcon_ok):
            return []
        cleaned: list[str] = []
        with contextlib.suppress(Exception):
            agents = await self.reconcile_from_lua()
            targets = [
                a.id
                for a in agents
                if a.id in SWARM_DEFAULT_AGENT_IDS or a.parent_agent_id == "coord-1"
            ]
            for aid in targets:
                with contextlib.suppress(BrokerError, RconError, TimeoutError):
                    await self.despawn_agent(aid)
                    cleaned.append(aid)
            for res in list(self.reservations.list_reservations()):
                if res.agent_id in SWARM_DEFAULT_AGENT_IDS or res.agent_id in cleaned:
                    with contextlib.suppress(BrokerError):
                        await self.release_reservation(res.reservation_id)
        return cleaned

    async def _stop_swarm_unlocked(self, req: SwarmStopRequest) -> SwarmRunnerStatus:
        was_running = self._is_swarm_running()
        if was_running:
            await self.enqueue_swarm_command(
                SwarmCommandRequest(command="stop_swarm", note="Operator requested swarm stop")
            )
            command_grace_s = min(2.5, max(0.05, req.timeout_s * 0.4))
            await self._terminate_swarm_process(
                timeout_s=req.timeout_s,
                command_grace_s=command_grace_s,
            )
            if self._swarm_proc is not None:
                rc = getattr(self._swarm_proc, "returncode", None)
                if rc is not None:
                    self._swarm_exit_code = int(rc)
            self._swarm_ended_ts_ms = self._swarm_ended_ts_ms or now_ms()
            self._swarm_state = "completed"
            self._swarm_control = self._swarm_control.model_copy(
                update={"runner_state": self._swarm_state, "updated_ts_ms": now_ms()}
            )

        cleaned_agents: list[str] = []
        if req.cleanup_agents:
            cleaned_agents = await self._cleanup_swarm_agents_best_effort()

        await self._emit(
            "control",
            {
                "action": "swarm_stopped",
                "was_running": was_running,
                "exit_code": self._swarm_exit_code,
                "cleaned_agents": cleaned_agents,
            },
        )
        await self._sync_mission_overlay_best_effort()
        return self.get_swarm_runner()

    async def stop_swarm(self, req: SwarmStopRequest) -> SwarmRunnerStatus:
        async with self._acquire_lifecycle("swarm_stop"):
            return await self._stop_swarm_unlocked(req)

    def get_macro_status(self, macro_id: str) -> MacroStatus:
        macro = self._macros.get(macro_id)
        if macro is None:
            raise BrokerError(
                404,
                ErrorDetail(
                    code="MACRO_NOT_FOUND",
                    message=f"Macro {macro_id!r} not found",
                    details={"macro_id": macro_id},
                    hint="Inspect GET /api/swarm/runner for the active_macro id.",
                ),
            )
        return macro.model_copy(deep=True)

    def get_swarm_runner(self) -> SwarmRunnerStatus:
        active_macro = (
            self._macros[self._active_macro_id].model_copy(deep=True)
            if self._active_macro_id and self._active_macro_id in self._macros
            else None
        )
        return SwarmRunnerStatus(
            state=self._swarm_state,
            pid=self._swarm_pid,
            started_ts_ms=self._swarm_started_ts_ms,
            ended_ts_ms=self._swarm_ended_ts_ms,
            exit_code=self._swarm_exit_code,
            config=dict(self._swarm_config) if self._swarm_config is not None else None,
            gemini_key_available=bool(self._resolve_gemini_key()),
            active_macro=active_macro,
            recent_logs=list(self._swarm_logs),
        )

    async def _emit_macro_progress(
        self,
        macro: MacroStatus,
        *,
        step: str | None = None,
        step_status: str | None = None,
    ) -> None:
        await self._emit(
            "control",
            {
                "action": "macro_progress",
                "macro_id": macro.macro_id,
                "status": macro.status,
                "step": step,
                "step_status": step_status,
                "current_step": macro.current_step,
                "macro": macro.model_dump(),
            },
        )

    async def _execute_reset_and_run_macro(
        self,
        macro_id: str,
        req: ResetAndRunMacroRequest,
    ) -> None:
        macro = self._macros[macro_id]
        step_map = {s.step: s for s in macro.steps}

        async def _run_step(step_name: str, coro_fn: Callable[[], Awaitable[str]]) -> str:
            st = step_map[step_name]
            st.status = "running"
            st.started_ts_ms = now_ms()
            macro.current_step = step_name
            await self._emit_macro_progress(macro, step=step_name, step_status="running")
            try:
                detail = await coro_fn()
                st.status = "completed"
                st.ended_ts_ms = now_ms()
                st.detail = self._redact(detail)
                await self._emit_macro_progress(macro, step=step_name, step_status="completed")
                return detail
            except Exception as exc:
                st.status = "failed"
                st.ended_ts_ms = now_ms()
                err_msg = self._redact(exc.error.message if isinstance(exc, BrokerError) else str(exc))
                st.error = err_msg
                macro.status = "failed"
                macro.ended_ts_ms = now_ms()
                macro.error = (
                    exc.error.model_copy(update={"message": err_msg})
                    if isinstance(exc, BrokerError)
                    else ErrorDetail(code="MACRO_STEP_FAILED", message=err_msg, details={"step": step_name})
                )
                await self._emit_macro_progress(macro, step=step_name, step_status="failed")
                raise

        try:
            async with self._lifecycle_lock:
                try:
                    await _run_step(
                        "stop_swarm",
                        lambda: self._macro_step_stop_swarm(),
                    )
                    reconnect_holder: dict[str, Any] = {}

                    async def _do_world_reset() -> str:
                        rec = await self._world_reset_container_unlocked(
                            seed=req.seed,
                            peaceful_mode=req.peaceful_mode,
                            timeout_s=req.reset_timeout_s,
                        )
                        reconnect_holder.update(rec)
                        return f"Factorio restarted (tick={rec.get('tick')}, seed={rec.get('map_seed')})"

                    await _run_step("world_reset", _do_world_reset)

                    reset_holder: dict[str, Any] = {}

                    async def _do_broker_reset() -> str:
                        info = await self.reset()
                        reset_holder.update(info)
                        if self._map_seed is None and req.seed is not None:
                            self._map_seed = req.seed
                        await self._emit(
                            "control",
                            {
                                "action": "world_reset_complete",
                                "run_id": info["run_id"],
                                "tick": self._last_tick,
                                "map_seed": self._map_seed,
                                "peaceful_mode": req.peaceful_mode,
                            },
                            tick=self._last_tick,
                        )
                        return f"Run rotated to {info['run_id']}"

                    await _run_step("broker_reset", _do_broker_reset)

                    async def _do_apply_control() -> str:
                        ctrl_req = SwarmControlUpdateRequest(
                            preset=req.preset,
                            mode=req.mode,
                            llm_frozen=req.llm_frozen,
                            auto_expand_phases=req.auto_expand_phases,
                            budget_cap_usd=req.budget_cap_usd,
                            max_rpm=req.max_rpm,
                        )
                        await self.update_swarm_control(ctrl_req)
                        if req.goal:
                            await self.update_goal(
                                GoalUpdateRequest(goal=req.goal, preset=req.preset, strategy="replan_tail")
                            )
                        return f"Applied preset={req.preset}, mode={req.mode}"

                    await _run_step("apply_goal_and_control", _do_apply_control)

                    runner_holder: dict[str, Any] = {}

                    async def _do_launch_swarm() -> str:
                        status = await self._launch_swarm_unlocked(
                            SwarmLaunchRequest(
                                mode=req.mode,
                                preset=req.preset,
                                goal=req.goal,
                                model=req.model,
                                coordinator_model=req.coordinator_model,
                                duration_s=req.duration_s,
                                inject_fault=req.inject_fault,
                                skip_cleanup=req.skip_cleanup,
                                budget_cap_usd=req.budget_cap_usd,
                                max_rpm=req.max_rpm,
                                broker_url=req.broker_url,
                            )
                        )
                        runner_holder.update(status.model_dump())
                        return f"Swarm launched (pid={status.pid}, state={status.state})"

                    await _run_step("launch_swarm", _do_launch_swarm)

                    macro.status = "completed"
                    macro.current_step = None
                    macro.ended_ts_ms = now_ms()
                    macro.result = {
                        "run_id": reset_holder.get("run_id"),
                        "map_seed": self._map_seed,
                        "tick": self._last_tick,
                        "pid": runner_holder.get("pid"),
                        "runner_state": self._swarm_state,
                    }
                    await self._emit_macro_progress(macro, step=None, step_status="completed")
                except Exception:
                    # Failure state & macro_progress already emitted in _run_step
                    pass
        finally:
            self._lifecycle_busy = False
            self._lifecycle_operation = ""

    async def _macro_step_stop_swarm(self) -> str:
        if self._is_swarm_running():
            await self._stop_swarm_unlocked(SwarmStopRequest(timeout_s=10.0, cleanup_agents=False))
            return "Stopped active swarm runner"
        return "No active swarm runner to stop"

    async def start_reset_and_run_macro(self, req: ResetAndRunMacroRequest) -> MacroStatus:
        """Start the 5-step background Reset & Start Swarm macro (HTTP 202)."""
        if self._lifecycle_busy or self._lifecycle_lock.locked():
            raise BrokerError(
                409,
                ErrorDetail(
                    code="OPERATION_IN_PROGRESS",
                    message=f"Lifecycle operation {self._lifecycle_operation or 'busy'!r} is already in progress",
                    details={"active_operation": self._lifecycle_operation or "busy"},
                    hint="Wait for the active reset or macro to finish before starting another.",
                ),
            )
        self._lifecycle_busy = True
        self._lifecycle_operation = "reset_and_run"

        macro_id = f"macro-{uuid.uuid4().hex[:8]}"
        macro = MacroStatus(
            macro_id=macro_id,
            kind="reset_and_run",
            status="running",
            current_step="stop_swarm",
            started_ts_ms=now_ms(),
            steps=[
                MacroStepStatus(step="stop_swarm"),
                MacroStepStatus(step="world_reset"),
                MacroStepStatus(step="broker_reset"),
                MacroStepStatus(step="apply_goal_and_control"),
                MacroStepStatus(step="launch_swarm"),
            ],
        )
        self._macros[macro_id] = macro
        self._macro_order.append(macro_id)
        while len(self._macros) > 50 and self._macro_order:
            oldest = self._macro_order.popleft()
            if oldest != self._active_macro_id:
                self._macros.pop(oldest, None)
        self._active_macro_id = macro_id
        self._macro_task = asyncio.create_task(self._execute_reset_and_run_macro(macro_id, req))
        return macro.model_copy(deep=True)
