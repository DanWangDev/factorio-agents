"""Developer CLI for managing the local Factorio 2.x base-game server."""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import pathlib
import subprocess
import sys
from collections.abc import Sequence

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import probe_rcon  # noqa: E402
import reset_world  # noqa: E402


@dataclasses.dataclass(frozen=True)
class DiagnosticCheck:
    name: str
    ok: bool
    detail: str
    problem: str = ""
    cause: str = ""
    fix: str = ""


def ensure_env_file(env_path: pathlib.Path, example_path: pathlib.Path) -> bool:
    """Create .env from .env.example with LF endings if .env does not exist."""
    if env_path.exists():
        return False
    if not example_path.is_file():
        raise FileNotFoundError(f"Missing template file: {example_path}")
    text = example_path.read_text(encoding="utf-8").replace("\r\n", "\n")
    with env_path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(text)
    return True


def _run_subprocess(cmd: Sequence[str], *, capture: bool = False) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(cmd),
        cwd=REPO_ROOT,
        text=True,
        capture_output=capture,
        check=False,
    )


def _parse_compose_ps_json(stdout: str) -> list[dict[str, object]]:
    text = stdout.strip()
    if not text:
        return []
    if text.startswith("["):
        data = json.loads(text)
        return [item for item in data if isinstance(item, dict)]
    records: list[dict[str, object]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        item = json.loads(line)
        if isinstance(item, dict):
            records.append(item)
    return records


def cmd_up(args: argparse.Namespace) -> int:
    env_path = REPO_ROOT / ".env"
    example_path = REPO_ROOT / ".env.example"
    if ensure_env_file(env_path, example_path):
        print("Created .env from .env.example")

    res = _run_subprocess(["docker", "compose", "up", "-d"])
    if res.returncode != 0:
        print("error: docker compose up -d failed", file=sys.stderr)
        return res.returncode

    config = probe_rcon.load_rcon_config(env_path)
    print(f"Waiting up to {args.timeout:.0f}s for Factorio RCON at {config.host}:{config.port}...")
    try:
        mods, tick = asyncio.run(probe_rcon.wait_for_rcon_ready(config, timeout_s=args.timeout))
    except Exception as exc:
        print(f"error: server did not pass RCON readiness: {exc}", file=sys.stderr)
        return 1

    print(f"Server is ready | tick={tick} | active_mods={json.dumps(mods, sort_keys=True)}")
    return 0


def cmd_down(_args: argparse.Namespace) -> int:
    res = _run_subprocess(["docker", "compose", "down"])
    return res.returncode


def cmd_reset(args: argparse.Namespace) -> int:
    try:
        reset_world.reset_world(timeout_s=args.timeout)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


def _run_doctor_checks() -> list[DiagnosticCheck]:
    checks: list[DiagnosticCheck] = []
    env_path = REPO_ROOT / ".env"

    try:
        config = probe_rcon.load_rcon_config(env_path)
        checks.append(
            DiagnosticCheck(
                name="env",
                ok=True,
                detail=f"RCON target {config.host}:{config.port} configured",
            )
        )
    except ValueError as exc:
        checks.append(
            DiagnosticCheck(
                name="env",
                ok=False,
                detail="",
                problem=str(exc),
                cause="No .env file exists or RCON_PASSWORD is blank.",
                fix="Run `python scripts/dev.py up` or copy .env.example to .env and set RCON_PASSWORD.",
            )
        )
        config = None

    docker_res = _run_subprocess(["docker", "info", "--format", "{{.ServerVersion}}"], capture=True)
    if docker_res.returncode == 0:
        version = docker_res.stdout.strip() or "available"
        checks.append(DiagnosticCheck(name="docker", ok=True, detail=f"Docker Engine {version}"))
    else:
        checks.append(
            DiagnosticCheck(
                name="docker",
                ok=False,
                detail="",
                problem="Docker daemon is unreachable.",
                cause=(docker_res.stderr.strip() or "docker info exited non-zero"),
                fix="Start Docker Desktop (or the Docker service) and re-run `python scripts/dev.py doctor`.",
            )
        )
        return checks

    ps_res = _run_subprocess(["docker", "compose", "ps", "--format", "json", "factorio"], capture=True)
    containers: list[dict[str, object]] = []
    if ps_res.returncode == 0:
        try:
            containers = _parse_compose_ps_json(ps_res.stdout)
        except json.JSONDecodeError:
            containers = []
    running = any(str(c.get("State", "")).lower() == "running" for c in containers)
    if running:
        checks.append(DiagnosticCheck(name="container", ok=True, detail="factorio container is running"))
    else:
        checks.append(
            DiagnosticCheck(
                name="container",
                ok=False,
                detail="",
                problem="The factorio service container is not running.",
                cause="The container has not been started or exited during boot.",
                fix="Run `python scripts/dev.py up` and inspect `docker compose logs factorio` if it exits.",
            )
        )
        return checks

    if config is None:
        return checks

    async def _probe_rcon_checks() -> list[DiagnosticCheck]:
        rcon_checks: list[DiagnosticCheck] = []
        client = probe_rcon.AsyncRconClient(config)
        try:
            await client.connect()
            rcon_checks.append(
                DiagnosticCheck(
                    name="rcon_auth",
                    ok=True,
                    detail=f"Authenticated at {config.host}:{config.port}",
                )
            )
        except probe_rcon.RconAuthError as exc:
            rcon_checks.append(
                DiagnosticCheck(
                    name="rcon_auth",
                    ok=False,
                    detail="",
                    problem=str(exc),
                    cause="RCON_PASSWORD in .env does not match /factorio/config/rconpw inside the container.",
                    fix="Run `docker compose up -d --force-recreate factorio` to rewrite /factorio/config/rconpw.",
                )
            )
            return rcon_checks
        except (OSError, TimeoutError, probe_rcon.RconError) as exc:
            rcon_checks.append(
                DiagnosticCheck(
                    name="rcon_auth",
                    ok=False,
                    detail="",
                    problem=f"Cannot reach Factorio RCON at {config.host}:{config.port}.",
                    cause=str(exc),
                    fix="Wait for save generation to finish or check `docker compose logs factorio`.",
                )
            )
            return rcon_checks

        try:
            mods, _ = await probe_rcon.query_active_mods(client)
            mod_errors = probe_rcon.check_active_mods(mods)
            if not mod_errors:
                rcon_checks.append(
                    DiagnosticCheck(
                        name="active_mods",
                        ok=True,
                        detail=json.dumps(mods, sort_keys=True),
                    )
                )
            else:
                rcon_checks.append(
                    DiagnosticCheck(
                        name="active_mods",
                        ok=False,
                        detail="",
                        problem="; ".join(mod_errors),
                        cause="Space Age DLC mods were loaded from an existing save or DLC_SPACE_AGE was not false.",
                        fix="Verify DLC_SPACE_AGE=false in docker-compose.yml and run `python scripts/reset_world.py`.",
                    )
                )

            tick1, _ = await probe_rcon.query_tick(client)
            await asyncio.sleep(1.0)
            tick2, _ = await probe_rcon.query_tick(client)
            delta = tick2 - tick1
            if delta >= 30:
                rcon_checks.append(
                    DiagnosticCheck(
                        name="tick_advancement",
                        ok=True,
                        detail=f"{tick1} -> {tick2} (+{delta} ticks/s)",
                    )
                )
            else:
                rcon_checks.append(
                    DiagnosticCheck(
                        name="tick_advancement",
                        ok=False,
                        detail="",
                        problem=f"Simulation advanced only {delta} ticks in 1.0s (minimum 30).",
                        cause="auto_pause is enabled in server-settings.json or the server is paused.",
                        fix="Confirm `\"auto_pause\": false` in server/config/server-settings.json and restart the container.",
                    )
                )
        finally:
            await client.close()

        return rcon_checks

    checks.extend(asyncio.run(_probe_rcon_checks()))
    return checks


def cmd_doctor(_args: argparse.Namespace) -> int:
    checks = _run_doctor_checks()
    all_ok = True
    for check in checks:
        if check.ok:
            print(f"[PASS] {check.name}: {check.detail}")
        else:
            all_ok = False
            print(f"[FAIL] {check.name}")
            print(f"  Problem: {check.problem}")
            print(f"  Cause:   {check.cause}")
            print(f"  Fix:     {check.fix}")
    return 0 if all_ok else 1


def cmd_test(args: argparse.Namespace) -> int:
    cmd = [sys.executable, "-m", "pytest", "-m", "unit", *args.pytest_args]
    res = _run_subprocess(cmd)
    return res.returncode


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Factorio multi-agent developer CLI.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    up_parser = subparsers.add_parser("up", help="Ensure .env exists, start Factorio, and wait for RCON.")
    up_parser.add_argument("--timeout", type=float, default=60.0)
    up_parser.set_defaults(func=cmd_up)

    down_parser = subparsers.add_parser("down", help="Stop and remove the Factorio container.")
    down_parser.set_defaults(func=cmd_down)

    reset_parser = subparsers.add_parser("reset", help="Wipe saves, restart Factorio, and verify RCON.")
    reset_parser.add_argument("--timeout", type=float, default=60.0)
    reset_parser.set_defaults(func=cmd_reset)

    doctor_parser = subparsers.add_parser("doctor", help="Check Docker, container, RCON, mods, and tick rate.")
    doctor_parser.set_defaults(func=cmd_doctor)

    test_parser = subparsers.add_parser("test", help="Run pytest unit tests.")
    test_parser.set_defaults(func=cmd_test)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args, extra = parser.parse_known_args(argv)
    if args.command == "test":
        args.pytest_args = extra
    elif extra:
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
