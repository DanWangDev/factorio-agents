"""Deterministically wipe the Factorio world save and restart the server."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import pathlib
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Sequence
from typing import Any

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import probe_rcon  # noqa: E402

MAX_UINT32 = 4_294_967_295


def validate_seed(seed: int | None) -> int | None:
    if seed is None:
        return None
    if isinstance(seed, bool) or not isinstance(seed, int) or seed < 0 or seed > MAX_UINT32:
        raise ValueError(f"seed must be an unsigned 32-bit integer (0..{MAX_UINT32}), got {seed!r}")
    return seed


def parse_bool_flag(raw: str) -> bool:
    lowered = raw.strip().lower()
    if lowered in ("true", "1", "yes"):
        return True
    if lowered in ("false", "0", "no"):
        return False
    raise argparse.ArgumentTypeError(f"Expected 'true' or 'false', got {raw!r}")


def _run_compose(args: Sequence[str]) -> None:
    cmd = ["docker", "compose", *args]
    print(f"+ {' '.join(cmd)}")
    completed = subprocess.run(cmd, cwd=REPO_ROOT, check=False)
    if completed.returncode != 0:
        raise RuntimeError(f"Command failed with exit code {completed.returncode}: {' '.join(cmd)}")


def _resolve_bridge_port(env_path: pathlib.Path) -> int:
    env_values = probe_rcon.parse_env_file(env_path)
    raw_port = os.environ.get("BRIDGE_PORT") or env_values.get("BRIDGE_PORT") or "8000"
    try:
        return int(raw_port)
    except ValueError as exc:
        raise ValueError(f"Invalid BRIDGE_PORT value: {raw_port!r}") from exc


def _broker_is_reachable(bridge_port: int, timeout_s: float = 2.0) -> bool:
    url = f"http://127.0.0.1:{bridge_port}/api/health"
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


def reset_world_via_broker(
    bridge_port: int,
    *,
    seed: int | None = None,
    peaceful_mode: bool | None = None,
    timeout_s: float = 90.0,
) -> dict[str, Any]:
    """Delegate clean world reset to the running FastAPI broker (single-writer RCON)."""
    validate_seed(seed)
    url = f"http://127.0.0.1:{bridge_port}/api/world/reset"
    payload: dict[str, Any] = {"timeout_s": float(timeout_s), "stop_swarm": True}
    if seed is not None:
        payload["seed"] = seed
    if peaceful_mode is not None:
        payload["peaceful_mode"] = peaceful_mode
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=max(30.0, float(timeout_s) + 30.0)) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Broker POST /api/world/reset failed (HTTP {exc.code}): {body}") from exc


def notify_bridge_reset(bridge_port: int, timeout_s: float = 3.0) -> bool:
    """Best-effort POST /api/reset if the bridge broker is currently running."""
    url = f"http://127.0.0.1:{bridge_port}/api/reset"
    req = urllib.request.Request(url, data=b"", method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


def build_wipe_compose_args(
    *,
    seed: int | None = None,
    peaceful_mode: bool | None = None,
) -> list[str]:
    """Build fixed-argv docker compose args to wipe saves and apply optional runtime overrides."""
    validate_seed(seed)
    override: dict[str, Any] = {}
    if seed is not None:
        override["seed"] = seed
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


def reset_world(
    *,
    env_path: pathlib.Path | None = None,
    timeout_s: float = 90.0,
    seed: int | None = None,
    peaceful_mode: bool | None = None,
    via_broker: bool | None = None,
) -> tuple[dict[str, str], int, bool]:
    """Stop factorio, wipe /factorio/saves/*.zip, restart, wait for RCON, and notify bridge."""
    validate_seed(seed)
    resolved_env = env_path if env_path is not None else REPO_ROOT / ".env"
    bridge_port = _resolve_bridge_port(resolved_env)

    use_broker = False
    if via_broker is True:
        use_broker = True
    elif via_broker is None:
        use_broker = _broker_is_reachable(bridge_port)

    if use_broker:
        print(f"Delegating clean world reset to bridge broker at http://127.0.0.1:{bridge_port}/api/world/reset ...")
        result = reset_world_via_broker(
            bridge_port,
            seed=seed,
            peaceful_mode=peaceful_mode,
            timeout_s=timeout_s,
        )
        mods = dict(result.get("active_mods") or {})
        tick = int(result.get("tick") or 0)
        print(
            f"Factorio world reset complete (via broker) | tick={tick} | "
            f"map_seed={result.get('map_seed')} | run_id={result.get('run_id')}"
        )
        return mods, tick, True

    config = probe_rcon.load_rcon_config(resolved_env)

    _run_compose(["stop", "factorio"])
    _run_compose(build_wipe_compose_args(seed=seed, peaceful_mode=peaceful_mode))
    _run_compose(["up", "-d", "factorio"])

    print(f"Waiting up to {timeout_s:.0f}s for Factorio RCON readiness...")
    mods, tick = asyncio.run(probe_rcon.wait_for_rcon_ready(config, timeout_s=timeout_s))
    print(f"Factorio world reset complete | tick={tick} | mods={mods}")

    bridge_notified = notify_bridge_reset(bridge_port)
    if bridge_notified:
        print(f"Notified bridge broker at http://127.0.0.1:{bridge_port}/api/reset")
    else:
        print(f"Bridge broker not reachable on port {bridge_port}; skipped POST /api/reset")

    return mods, tick, bridge_notified


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Stop Factorio, delete saves inside the Docker volume, restart, and verify RCON."
    )
    parser.add_argument("--env-file", type=pathlib.Path, default=REPO_ROOT / ".env")
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional unsigned 32-bit map generation seed (0..4294967295).",
    )
    parser.add_argument(
        "--peaceful-mode",
        type=parse_bool_flag,
        default=None,
        help="Optional peaceful_mode override ('true' or 'false').",
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--via-broker",
        action="store_true",
        help="Require delegating to the running broker POST /api/world/reset.",
    )
    mode_group.add_argument(
        "--direct",
        action="store_true",
        help="Force direct docker compose reset without delegating to the broker.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    via_broker: bool | None = None
    if args.via_broker:
        via_broker = True
    elif args.direct:
        via_broker = False
    try:
        reset_world(
            env_path=args.env_file,
            timeout_s=args.timeout,
            seed=args.seed,
            peaceful_mode=args.peaceful_mode,
            via_broker=via_broker,
        )
    except Exception as exc:
        print(f"error: world reset failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
