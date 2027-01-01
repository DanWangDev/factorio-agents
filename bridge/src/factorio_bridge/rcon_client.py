"""Production stdlib asyncio RCON client with priority scheduling and strict framing."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import heapq
import json
import os
import pathlib
import struct
import uuid
from collections.abc import AsyncIterator
from typing import Any

from factorio_bridge.models import ErrorDetail, RpcResponse

SERVERDATA_AUTH = 3
SERVERDATA_AUTH_RESPONSE = 2
SERVERDATA_EXECCOMMAND = 2
SERVERDATA_RESPONSE_VALUE = 0

MIN_PACKET_SIZE = 10
MAX_PACKET_SIZE = 4_194_304
MAX_REQ_ID = 2_147_483_647
MAX_AUTH_FRAMES = 8

PRIORITY_CONTROL = 0
PRIORITY_ACTION = 1
PRIORITY_TELEMETRY = 2

DLC_MODS = frozenset({"space-age", "quality", "elevated-rails"})
ACTIVE_MODS_LUA = "rcon.print(helpers.table_to_json(script.active_mods))"


class RconError(Exception):
    """Base structured error for Factorio RCON operations."""

    code: str = "RCON_ERROR"
    default_hint: str = "Check Factorio server logs and RCON connectivity."

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        details: dict[str, Any] | None = None,
        hint: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code or self.code
        self.message = message
        self.details = details or {}
        self.hint = hint if hint is not None else self.default_hint

    def to_error_detail(self) -> ErrorDetail:
        return ErrorDetail(
            code=self.code,
            message=self.message,
            details=self.details,
            hint=self.hint,
        )


class RconUnreachableError(RconError):
    code = "RCON_UNREACHABLE"
    default_hint = "Start the Factorio server via `python scripts/dev.py up` and verify RCON_HOST/RCON_PORT."


class RconDisconnectedError(RconError):
    code = "RCON_DISCONNECTED"
    default_hint = "RCON connection dropped; wait for broker reconnect or inspect `docker compose logs factorio`."


class RconAuthError(RconError):
    code = "RCON_AUTH_FAILED"
    default_hint = "Verify RCON_PASSWORD in .env matches /factorio/config/rconpw and restart the container."


class ModNotLoadedError(RconError):
    code = "MOD_NOT_LOADED"
    default_hint = "Ensure `agent_bridge` is enabled in server/mods/mod-list.json and run `python scripts/dev.py reload-mod`."


class DlcActiveError(RconError):
    code = "DLC_ACTIVE"
    default_hint = "Set DLC_SPACE_AGE=false in docker-compose.yml and run `python scripts/reset_world.py`."


class RconProtocolError(RconError):
    code = "RCON_PROTOCOL_ERROR"
    default_hint = "Unexpected RCON wire frame or payload; socket has been closed to prevent stream poisoning."


@dataclasses.dataclass(frozen=True)
class RconConfig:
    host: str = "127.0.0.1"
    port: int = 27025
    password: str = ""
    timeout_s: float = 5.0


@dataclasses.dataclass(frozen=True)
class RconPacket:
    req_id: int
    packet_type: int
    body: str


def pack_packet(req_id: int, packet_type: int, body: str) -> bytes:
    """Encode a single Factorio RCON frame without any trailing Valve sentinel."""
    body_bytes = body.encode("utf-8")
    size = MIN_PACKET_SIZE + len(body_bytes)
    if size > MAX_PACKET_SIZE:
        raise RconProtocolError(f"RCON packet exceeds maximum size ({size} > {MAX_PACKET_SIZE})")
    return struct.pack("<iii", size, req_id, packet_type) + body_bytes + b"\x00\x00"


def is_achievement_warning(response: str) -> bool:
    """Detect Factorio's one-time /sc achievement warning."""
    lower = response.lower()
    return (
        "executing lua commands will disable achievements" in lower
        or "run the command again" in lower
    )


def parse_env_file(path: pathlib.Path) -> dict[str, str]:
    """Parse a dotenv file, stripping CR/LF and optional surrounding quotes."""
    if not path.is_file():
        return {}
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, raw_value = line.split("=", 1)
        key = key.strip()
        if key.startswith("export "):
            key = key[len("export ") :].strip()
        if not key:
            continue
        value = raw_value.strip().strip("\r\n")
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        values[key] = value
    return values


def load_rcon_config(
    env_path: pathlib.Path | None = None,
    *,
    host: str | None = None,
    port: int | None = None,
    password: str | None = None,
    timeout_s: float = 5.0,
) -> RconConfig:
    """Resolve RCON config from args > environment > .env > defaults."""
    resolved_env = env_path if env_path is not None else pathlib.Path.cwd() / ".env"
    file_values = parse_env_file(resolved_env)
    resolved_host = host or os.environ.get("RCON_HOST") or file_values.get("RCON_HOST") or "127.0.0.1"
    raw_port = (
        str(port)
        if port is not None
        else (os.environ.get("RCON_PORT") or file_values.get("RCON_PORT") or "27025")
    )
    resolved_password = (
        password
        if password is not None
        else (os.environ.get("RCON_PASSWORD") or file_values.get("RCON_PASSWORD") or "")
    )
    try:
        resolved_port = int(raw_port)
    except ValueError as exc:
        raise ValueError(f"Invalid RCON_PORT value: {raw_port!r}") from exc
    return RconConfig(
        host=resolved_host,
        port=resolved_port,
        password=resolved_password,
        timeout_s=timeout_s,
    )


class _PriorityGate:
    """Async mutex granting ownership in strict (priority, fifo_seq) order."""

    def __init__(self) -> None:
        self._locked = False
        self._seq = 0
        self._waiters: list[tuple[int, int, asyncio.Future[None]]] = []

    @contextlib.asynccontextmanager
    async def acquire(self, priority: int) -> AsyncIterator[None]:
        if not self._locked:
            self._locked = True
        else:
            loop = asyncio.get_running_loop()
            fut: asyncio.Future[None] = loop.create_future()
            self._seq += 1
            heapq.heappush(self._waiters, (priority, self._seq, fut))
            try:
                await fut
            except BaseException:
                if fut.done() and not fut.cancelled():
                    self._release()
                raise

        try:
            yield
        finally:
            self._release()

    def _release(self) -> None:
        while self._waiters:
            _, _, fut = heapq.heappop(self._waiters)
            if not fut.cancelled():
                fut.set_result(None)
                return
        self._locked = False


class PriorityRconClient:
    """Single-socket serialized Factorio RCON client with priority scheduling."""

    def __init__(self, config: RconConfig) -> None:
        self._config = config
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._req_id = 0
        self._gate = _PriorityGate()
        self.last_map_seed: int | None = None

    @property
    def config(self) -> RconConfig:
        return self._config

    @property
    def is_connected(self) -> bool:
        return self._writer is not None and not self._writer.is_closing()

    def _next_req_id(self) -> int:
        self._req_id = 1 if self._req_id >= MAX_REQ_ID else self._req_id + 1
        return self._req_id

    async def _force_close(self) -> None:
        writer = self._writer
        self._reader = None
        self._writer = None
        if writer is None:
            return
        with contextlib.suppress(OSError):
            writer.close()
        with contextlib.suppress(OSError, TimeoutError, asyncio.CancelledError):
            await asyncio.wait_for(writer.wait_closed(), timeout=1.0)

    async def _write_packet(self, req_id: int, packet_type: int, body: str) -> None:
        writer = self._writer
        if writer is None:
            raise RconDisconnectedError("RCON client is not connected")
        frame = pack_packet(req_id, packet_type, body)
        writer.write(frame)
        await asyncio.wait_for(writer.drain(), timeout=self._config.timeout_s)

    async def _read_packet(self) -> RconPacket:
        reader = self._reader
        if reader is None:
            raise RconDisconnectedError("RCON client is not connected")
        try:
            raw_size = await asyncio.wait_for(reader.readexactly(4), timeout=self._config.timeout_s)
            (size,) = struct.unpack("<i", raw_size)
            if size < MIN_PACKET_SIZE or size > MAX_PACKET_SIZE:
                raise RconProtocolError(f"Invalid RCON packet size: {size}")
            payload = await asyncio.wait_for(reader.readexactly(size), timeout=self._config.timeout_s)
        except asyncio.IncompleteReadError as exc:
            raise RconProtocolError("Unexpected EOF while reading RCON packet") from exc

        if payload[-2:] != b"\x00\x00":
            raise RconProtocolError("Missing RCON null trailer bytes")
        pkt_id, pkt_type = struct.unpack("<ii", payload[:8])
        body = payload[8:-2].decode("utf-8", errors="replace")
        return RconPacket(req_id=pkt_id, packet_type=pkt_type, body=body)

    async def connect(self) -> None:
        async with self._gate.acquire(PRIORITY_CONTROL):
            await self._force_close()
            try:
                try:
                    self._reader, self._writer = await asyncio.wait_for(
                        asyncio.open_connection(self._config.host, self._config.port),
                        timeout=self._config.timeout_s,
                    )
                except (OSError, TimeoutError) as exc:
                    raise RconUnreachableError(
                        f"Cannot reach Factorio RCON at {self._config.host}:{self._config.port}: {exc}",
                        details={"host": self._config.host, "port": self._config.port},
                    ) from exc

                req_id = self._next_req_id()
                try:
                    await self._write_packet(req_id, SERVERDATA_AUTH, self._config.password)

                    for _ in range(MAX_AUTH_FRAMES):
                        packet = await self._read_packet()
                        if packet.packet_type == SERVERDATA_RESPONSE_VALUE:
                            continue
                        if packet.packet_type != SERVERDATA_AUTH_RESPONSE:
                            raise RconProtocolError(
                                f"Unexpected packet type during RCON auth: {packet.packet_type}"
                            )
                        if packet.req_id == -1:
                            raise RconAuthError("Factorio rejected RCON authentication (id -1)")
                        if packet.req_id != req_id:
                            raise RconProtocolError(
                                f"RCON auth req_id mismatch: expected {req_id}, got {packet.req_id}"
                            )
                        return
                except TimeoutError as exc:
                    suffix = f": {exc}" if str(exc) else ""
                    raise RconUnreachableError(
                        f"Timed out during Factorio RCON auth at {self._config.host}:{self._config.port}{suffix}",
                        details={"host": self._config.host, "port": self._config.port},
                    ) from exc
                except OSError as exc:
                    raise RconDisconnectedError(
                        f"RCON socket I/O error during auth: {exc}",
                        details={"host": self._config.host, "port": self._config.port},
                    ) from exc
                raise RconProtocolError("Exceeded maximum frames waiting for RCON auth response")
            except BaseException:
                await self._force_close()
                raise

    async def close(self) -> None:
        async with self._gate.acquire(PRIORITY_CONTROL):
            await self._force_close()

    async def __aenter__(self) -> PriorityRconClient:
        await self.connect()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.close()

    async def command(self, cmd: str, *, priority: int = PRIORITY_ACTION) -> str:
        async with self._gate.acquire(priority):
            if not self.is_connected:
                raise RconDisconnectedError("RCON client is not connected")
            req_id = self._next_req_id()
            try:
                await self._write_packet(req_id, SERVERDATA_EXECCOMMAND, cmd)
                packet = await self._read_packet()
                if packet.req_id != req_id:
                    raise RconProtocolError(
                        f"RCON response req_id mismatch: expected {req_id}, got {packet.req_id}"
                    )
                return packet.body
            except (TimeoutError, asyncio.CancelledError, OSError, RconProtocolError) as exc:
                await self._force_close()
                if isinstance(exc, OSError) and not isinstance(exc, TimeoutError):
                    raise RconDisconnectedError(f"RCON socket I/O error: {exc}") from exc
                raise

    async def execute_sc(self, lua_body: str, *, priority: int = PRIORITY_CONTROL) -> str:
        cmd = lua_body if lua_body.startswith(("/sc ", "/c ")) else f"/sc {lua_body}"
        reply = await self.command(cmd, priority=priority)
        if is_achievement_warning(reply):
            reply = await self.command(cmd, priority=priority)
        return reply

    async def send_rpc(
        self,
        action: str,
        *,
        agent_id: str | None = None,
        params: dict[str, Any] | None = None,
        priority: int = PRIORITY_ACTION,
        req_id: str | None = None,
    ) -> RpcResponse:
        resolved_req_id = req_id or uuid.uuid4().hex[:12]
        payload = {
            "req_id": resolved_req_id,
            "agent_id": agent_id,
            "action": action,
            "params": params or {},
        }
        encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=True)
        raw = await self.command(f"/agent_rpc {encoded}", priority=priority)
        stripped = raw.strip()
        if not stripped:
            raise RconProtocolError(
                f"Empty response from /agent_rpc for action {action!r}",
                details={"action": action},
            )
        if "unknown command" in stripped.lower():
            raise ModNotLoadedError(
                "Factorio does not recognize /agent_rpc; mod 'agent_bridge' is not loaded.",
                details={"raw_response": stripped},
            )
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise RconProtocolError(
                f"Non-JSON response from /agent_rpc: {stripped[:200]!r}",
                details={"action": action},
            ) from exc
        return RpcResponse.model_validate(parsed)

    async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str | None, int]:
        """Verify `agent_bridge` is active and zero Space Age DLC mods are loaded."""
        active_mods: dict[str, str]
        tick = 0
        try:
            ping = await self.send_rpc("ping", priority=PRIORITY_CONTROL)
            if not ping.ok or not isinstance(ping.data, dict):
                raise ModNotLoadedError("agent_bridge ping failed")
            raw_mods = ping.data.get("active_mods", {})
            active_mods = {str(k): str(v) for k, v in raw_mods.items()} if isinstance(raw_mods, dict) else {}
            tick = int(ping.tick)
            raw_seed = ping.data.get("map_seed")
            self.last_map_seed = int(raw_seed) if isinstance(raw_seed, (int, float)) and not isinstance(raw_seed, bool) else None
        except ModNotLoadedError:
            raw = await self.execute_sc(ACTIVE_MODS_LUA, priority=PRIORITY_CONTROL)
            try:
                parsed = json.loads(raw.strip())
                active_mods = {str(k): str(v) for k, v in parsed.items()} if isinstance(parsed, dict) else {}
            except json.JSONDecodeError:
                active_mods = {}
            found_dlc = sorted(DLC_MODS.intersection(active_mods))
            if found_dlc:
                raise DlcActiveError(
                    f"Disallowed Space Age DLC mods are active: {', '.join(found_dlc)}",
                    details={"active_mods": active_mods, "dlc_mods": found_dlc},
                )
            raise ModNotLoadedError(
                "Required mod 'agent_bridge' is not loaded in script.active_mods.",
                details={"active_mods": active_mods},
            )

        found_dlc = sorted(DLC_MODS.intersection(active_mods))
        if found_dlc:
            raise DlcActiveError(
                f"Disallowed Space Age DLC mods are active: {', '.join(found_dlc)}",
                details={"active_mods": active_mods, "dlc_mods": found_dlc},
            )
        if "agent_bridge" not in active_mods:
            raise ModNotLoadedError(
                "Required mod 'agent_bridge' is missing from script.active_mods.",
                details={"active_mods": active_mods},
            )
        factorio_version = active_mods.get("base")
        return active_mods, factorio_version, tick
