"""Stdlib asyncio Factorio RCON client and PR-1 server readiness/latency probe."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import json
import math
import os
import pathlib
import statistics
import struct
import sys
import time
from collections.abc import Sequence

SERVERDATA_AUTH = 3
SERVERDATA_AUTH_RESPONSE = 2
SERVERDATA_EXECCOMMAND = 2
SERVERDATA_RESPONSE_VALUE = 0

MIN_PACKET_SIZE = 10
MAX_PACKET_SIZE = 4_194_304
MAX_REQ_ID = 2_147_483_647
MAX_AUTH_FRAMES = 8

DLC_MODS = frozenset({"space-age", "quality", "elevated-rails"})
ACTIVE_MODS_LUA = "rcon.print(helpers.table_to_json(script.active_mods))"
TICK_LUA = "rcon.print(game.tick)"
REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


class RconError(Exception):
    """Base error for Factorio RCON operations."""


class RconAuthError(RconError):
    """Raised when Factorio rejects the RCON password."""


class RconProtocolError(RconError):
    """Raised when an RCON frame violates the wire protocol."""


@dataclasses.dataclass(frozen=True)
class RconConfig:
    host: str
    port: int
    password: str
    timeout_s: float = 5.0


@dataclasses.dataclass(frozen=True)
class RconPacket:
    req_id: int
    packet_type: int
    body: str


@dataclasses.dataclass(frozen=True)
class ProbeResult:
    active_mods: dict[str, str]
    tick_start: int
    tick_end: int
    tick_delta: int
    tick_interval_s: float
    latencies_ms: tuple[float, ...]
    median_ms: float
    p95_ms: float
    achievement_warning_retried: bool


def pack_packet(req_id: int, packet_type: int, body: str) -> bytes:
    """Encode one RCON wire frame without sending any trailing sentinel."""
    body_bytes = body.encode("utf-8")
    size = MIN_PACKET_SIZE + len(body_bytes)
    if size > MAX_PACKET_SIZE:
        raise RconProtocolError(f"RCON packet exceeds maximum size: {size}")
    return struct.pack("<iii", size, req_id, packet_type) + body_bytes + b"\x00\x00"


def is_achievement_warning(response: str) -> bool:
    """Detect Factorio's one-time /sc achievement warning response."""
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
    """Resolve RCON config with precedence: CLI args > process env > .env > defaults."""
    file_values = parse_env_file(env_path if env_path is not None else REPO_ROOT / ".env")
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
    if not resolved_password:
        raise ValueError("RCON_PASSWORD is empty; set it in .env, the environment, or --password")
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


def check_active_mods(active_mods: dict[str, str]) -> list[str]:
    """Validate base-game-only mod invariants."""
    errors: list[str] = []
    if "base" not in active_mods:
        errors.append("Required mod 'base' is missing from active_mods")
    found_dlc = sorted(DLC_MODS.intersection(active_mods))
    if found_dlc:
        errors.append(f"Disallowed Space Age DLC mods active: {', '.join(found_dlc)}")
    return errors


def percentile(values: Sequence[float], pct: float) -> float:
    """Compute nearest-rank percentile over a non-empty sequence."""
    if not values:
        raise ValueError("Cannot compute percentile of an empty sequence")
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return float(ordered[index])


class AsyncRconClient:
    """Serialized stdlib asyncio TCP client for Factorio's RCON wire protocol."""

    def __init__(self, config: RconConfig) -> None:
        self._config = config
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._req_id = 0
        self._lock = asyncio.Lock()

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
            raise RconError("RCON client is not connected")
        frame = pack_packet(req_id, packet_type, body)
        writer.write(frame)
        await asyncio.wait_for(writer.drain(), timeout=self._config.timeout_s)

    async def _read_packet(self) -> RconPacket:
        reader = self._reader
        if reader is None:
            raise RconError("RCON client is not connected")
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
        async with self._lock:
            await self._force_close()
            try:
                self._reader, self._writer = await asyncio.wait_for(
                    asyncio.open_connection(self._config.host, self._config.port),
                    timeout=self._config.timeout_s,
                )
                req_id = self._next_req_id()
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
                        raise RconAuthError("RCON authentication failed (server returned id -1)")
                    if packet.req_id != req_id:
                        raise RconProtocolError(
                            f"RCON auth req_id mismatch: expected {req_id}, got {packet.req_id}"
                        )
                    return
                raise RconProtocolError("Exceeded maximum frames waiting for RCON auth response")
            except BaseException:
                await self._force_close()
                raise

    async def close(self) -> None:
        async with self._lock:
            await self._force_close()

    async def __aenter__(self) -> AsyncRconClient:
        await self.connect()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.close()

    async def command(self, cmd: str) -> str:
        async with self._lock:
            if not self.is_connected:
                raise RconError("RCON client is not connected")
            req_id = self._next_req_id()
            try:
                await self._write_packet(req_id, SERVERDATA_EXECCOMMAND, cmd)
                packet = await self._read_packet()
                if packet.req_id != req_id:
                    raise RconProtocolError(
                        f"RCON response req_id mismatch: expected {req_id}, got {packet.req_id}"
                    )
                return packet.body
            except (TimeoutError, OSError, RconProtocolError, asyncio.CancelledError):
                await self._force_close()
                raise

    async def execute_sc(self, lua_body: str) -> tuple[str, bool]:
        """Run a /sc Lua command and automatically retry once on Factorio's achievement warning."""
        cmd = lua_body if lua_body.startswith(("/sc ", "/c ")) else f"/sc {lua_body}"
        response = await self.command(cmd)
        if is_achievement_warning(response):
            second_response = await self.command(cmd)
            return second_response, True
        return response, False


async def query_active_mods(client: AsyncRconClient) -> tuple[dict[str, str], bool]:
    raw, retried = await client.execute_sc(ACTIVE_MODS_LUA)
    try:
        parsed = json.loads(raw.strip())
    except json.JSONDecodeError as exc:
        raise RconProtocolError(f"Expected JSON from active_mods query, got: {raw!r}") from exc
    if not isinstance(parsed, dict):
        raise RconProtocolError(f"Expected JSON object from active_mods query, got: {type(parsed).__name__}")
    return {str(k): str(v) for k, v in parsed.items()}, retried


async def query_tick(client: AsyncRconClient) -> tuple[int, bool]:
    raw, retried = await client.execute_sc(TICK_LUA)
    try:
        return int(raw.strip()), retried
    except ValueError as exc:
        raise RconProtocolError(f"Expected integer game.tick response, got: {raw!r}") from exc


async def check_rcon_ready(config: RconConfig) -> tuple[dict[str, str], int]:
    """Connect, authenticate, validate base-game mods, and read current game.tick."""
    async with AsyncRconClient(config) as client:
        mods, _ = await query_active_mods(client)
        mod_errors = check_active_mods(mods)
        if mod_errors:
            raise RconError("; ".join(mod_errors))
        tick, _ = await query_tick(client)
        return mods, tick


async def wait_for_rcon_ready(
    config: RconConfig,
    *,
    timeout_s: float = 60.0,
    poll_interval_s: float = 1.0,
) -> tuple[dict[str, str], int]:
    """Poll until Factorio RCON responds with valid base-game mods and a tick count."""
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return await check_rcon_ready(config)
        except RconAuthError:
            raise
        except (OSError, TimeoutError, RconError) as exc:
            last_error = exc
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(poll_interval_s, remaining))
    raise TimeoutError(
        f"Factorio RCON at {config.host}:{config.port} did not become ready within {timeout_s:.1f}s"
        + (f" (last error: {last_error})" if last_error else "")
    )


async def run_probe(
    config: RconConfig,
    *,
    tick_wait_s: float = 1.0,
    ping_count: int = 20,
) -> ProbeResult:
    """Run the full PR-1 live + performance probe over one RCON session."""
    async with AsyncRconClient(config) as client:
        active_mods, retried_mods = await query_active_mods(client)
        tick_start, retried_t1 = await query_tick(client)
        t_sleep_start = time.perf_counter()
        await asyncio.sleep(tick_wait_s)
        tick_interval_s = time.perf_counter() - t_sleep_start
        tick_end, retried_t2 = await query_tick(client)

        latencies: list[float] = []
        for _ in range(ping_count):
            t0 = time.perf_counter()
            raw = await client.command(f"/sc {TICK_LUA}")
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            try:
                int(raw.strip())
            except ValueError as exc:
                raise RconProtocolError(f"Invalid ping tick response: {raw!r}") from exc
            latencies.append(elapsed_ms)

        return ProbeResult(
            active_mods=active_mods,
            tick_start=tick_start,
            tick_end=tick_end,
            tick_delta=tick_end - tick_start,
            tick_interval_s=tick_interval_s,
            latencies_ms=tuple(latencies),
            median_ms=float(statistics.median(latencies)),
            p95_ms=percentile(latencies, 95.0),
            achievement_warning_retried=retried_mods or retried_t1 or retried_t2,
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Probe Factorio 2.x RCON readiness, active mods, tick advancement, and latency."
    )
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--password", default=None)
    parser.add_argument("--timeout", type=float, default=5.0)
    parser.add_argument("--tick-wait", type=float, default=1.0)
    parser.add_argument("--min-tick-delta", type=int, default=30)
    parser.add_argument("--pings", type=int, default=20)
    parser.add_argument("--max-p95-ms", type=float, default=100.0)
    parser.add_argument("--allow-slow", action="store_true")
    parser.add_argument("--check-ready", action="store_true")
    parser.add_argument("--json", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = load_rcon_config(
            args.env_file,
            host=args.host,
            port=args.port,
            password=args.password,
            timeout_s=args.timeout,
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.check_ready:
        try:
            mods, tick = asyncio.run(check_rcon_ready(config))
        except Exception as exc:
            print(f"error: RCON readiness check failed: {exc}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps({"ready": True, "active_mods": mods, "tick": tick}))
        else:
            print(f"RCON ready at {config.host}:{config.port} | tick={tick} | mods={mods}")
        return 0

    try:
        result = asyncio.run(
            run_probe(config, tick_wait_s=args.tick_wait, ping_count=args.pings)
        )
    except Exception as exc:
        print(f"error: RCON probe failed: {exc}", file=sys.stderr)
        return 1

    failures = check_active_mods(result.active_mods)
    if result.tick_delta < args.min_tick_delta:
        failures.append(
            f"Tick advancement too low: {result.tick_delta} ticks in {result.tick_interval_s:.2f}s "
            f"(minimum {args.min_tick_delta}; check auto_pause=false)"
        )
    if not args.allow_slow and result.p95_ms > args.max_p95_ms:
        failures.append(
            f"RCON p95 latency {result.p95_ms:.2f} ms exceeds threshold {args.max_p95_ms:.2f} ms"
        )

    if args.json:
        payload = {
            "ok": not failures,
            "failures": failures,
            "active_mods": result.active_mods,
            "tick_start": result.tick_start,
            "tick_end": result.tick_end,
            "tick_delta": result.tick_delta,
            "tick_interval_s": round(result.tick_interval_s, 4),
            "median_ms": round(result.median_ms, 3),
            "p95_ms": round(result.p95_ms, 3),
            "ping_count": len(result.latencies_ms),
            "achievement_warning_retried": result.achievement_warning_retried,
        }
        print(json.dumps(payload, indent=2))
    else:
        print(f"RCON target:   {config.host}:{config.port}")
        print(f"Active mods:   {json.dumps(result.active_mods, sort_keys=True)}")
        print(
            f"Tick progress: {result.tick_start} -> {result.tick_end} "
            f"(+{result.tick_delta} ticks in {result.tick_interval_s:.2f}s)"
        )
        print(
            f"RCON latency:  median={result.median_ms:.2f} ms, "
            f"p95={result.p95_ms:.2f} ms ({len(result.latencies_ms)} pings)"
        )
        if result.achievement_warning_retried:
            print("First-/sc warning detected and retried automatically.")
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)

    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
