"""Deterministically wipe the Factorio world save and restart the server."""

from __future__ import annotations

import argparse
import asyncio
import os
import pathlib
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Sequence

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import probe_rcon  # noqa: E402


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


def notify_bridge_reset(bridge_port: int, timeout_s: float = 3.0) -> bool:
    """Best-effort POST /api/reset if the bridge broker is currently running."""
    url = f"http://127.0.0.1:{bridge_port}/api/reset"
    req = urllib.request.Request(url, data=b"", method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


def reset_world(
    *,
    env_path: pathlib.Path | None = None,
    timeout_s: float = 60.0,
) -> tuple[dict[str, str], int, bool]:
    """Stop factorio, wipe /factorio/saves/*.zip, restart, wait for RCON, and notify bridge."""
    resolved_env = env_path if env_path is not None else REPO_ROOT / ".env"
    config = probe_rcon.load_rcon_config(resolved_env)
    bridge_port = _resolve_bridge_port(resolved_env)

    _run_compose(["stop", "factorio"])
    _run_compose(
        [
            "run",
            "--rm",
            "--entrypoint",
            "sh",
            "factorio",
            "-c",
            "rm -f /factorio/saves/*.zip",
        ]
    )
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
    parser.add_argument("--timeout", type=float, default=60.0)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        reset_world(env_path=args.env_file, timeout_s=args.timeout)
    except Exception as exc:
        print(f"error: world reset failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
