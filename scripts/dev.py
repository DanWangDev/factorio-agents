"""Developer CLI for managing the local Factorio 2.x base-game server."""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import os
import pathlib
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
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


def _resolve_bridge_port(env_path: pathlib.Path) -> int:
    env_values = probe_rcon.parse_env_file(env_path)
    raw_port = os.environ.get("BRIDGE_PORT") or env_values.get("BRIDGE_PORT") or "8000"
    try:
        return int(raw_port)
    except ValueError as exc:
        raise ValueError(f"Invalid BRIDGE_PORT value: {raw_port!r}") from exc


async def _wait_for_agent_rpc_ping(
    config: probe_rcon.RconConfig,
    *,
    timeout_s: float = 60.0,
    poll_interval_s: float = 1.0,
) -> dict[str, object]:
    """Wait until Factorio RCON accepts `/agent_rpc` ping and returns ok=true."""
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    ping_cmd = '/agent_rpc {"req_id":"reload-ping","action":"ping","params":{}}'

    while time.monotonic() < deadline:
        try:
            async with probe_rcon.AsyncRconClient(config) as client:
                raw = await client.command(ping_cmd)
                parsed = json.loads(raw.strip())
                if isinstance(parsed, dict) and parsed.get("ok") is True:
                    return parsed
                last_error = RuntimeError(f"Unexpected /agent_rpc ping response: {raw!r}")
        except probe_rcon.RconAuthError:
            raise
        except Exception as exc:
            last_error = exc
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        await asyncio.sleep(min(poll_interval_s, remaining))

    raise TimeoutError(
        f"/agent_rpc ping did not succeed at {config.host}:{config.port} within {timeout_s:.1f}s"
        + (f" (last error: {last_error})" if last_error else "")
    )


def cmd_reset(args: argparse.Namespace) -> int:
    try:
        reset_world.reset_world(timeout_s=args.timeout)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


def cmd_reload_mod(args: argparse.Namespace) -> int:
    env_path = REPO_ROOT / ".env"
    res = _run_subprocess(["docker", "compose", "restart", "factorio"])
    if res.returncode != 0:
        print("error: docker compose restart factorio failed", file=sys.stderr)
        return res.returncode

    config = probe_rcon.load_rcon_config(env_path)
    print(f"Waiting up to {args.timeout:.0f}s for /agent_rpc ping after mod reload...")
    try:
        resp = asyncio.run(_wait_for_agent_rpc_ping(config, timeout_s=args.timeout))
    except Exception as exc:
        print(f"error: mod reload verification failed: {exc}", file=sys.stderr)
        return 1

    data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
    print(
        f"Mod reloaded | tick={resp.get('tick')} | "
        f"active_mods={json.dumps(data.get('active_mods', {}), sort_keys=True)}"
    )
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
            if "agent_bridge" not in mods:
                mod_errors.append("Required companion mod 'agent_bridge' is not loaded")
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
                        cause="Either Space Age DLC mods are active or agent_bridge was not enabled/copied into /factorio/mods.",
                        fix="Verify server/mods/mod-list.json and DLC_SPACE_AGE=false, then run `python scripts/dev.py reload-mod` or `python scripts/reset_world.py`.",
                    )
                )

            ping_raw = await client.command('/agent_rpc {"req_id":"doctor","action":"ping","params":{}}')
            try:
                ping_data = json.loads(ping_raw.strip())
                ping_ok = isinstance(ping_data, dict) and ping_data.get("ok") is True
            except json.JSONDecodeError:
                ping_ok = False
            if ping_ok:
                rcon_checks.append(
                    DiagnosticCheck(
                        name="agent_rpc",
                        ok=True,
                        detail=f"agent_bridge RPC responding at tick={ping_data.get('tick')}",
                    )
                )
            else:
                rcon_checks.append(
                    DiagnosticCheck(
                        name="agent_rpc",
                        ok=False,
                        detail="",
                        problem=f"/agent_rpc ping failed: {ping_raw.strip()[:120]!r}",
                        cause="The agent_bridge mod is not loaded or failed to register /agent_rpc.",
                        fix="Run `python scripts/dev.py reload-mod` and inspect `docker compose logs factorio`.",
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

    try:
        bridge_port = _resolve_bridge_port(env_path)
        url = f"http://127.0.0.1:{bridge_port}/api/health"
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            if body.get("bridge_ok") and body.get("rcon_ok"):
                checks.append(
                    DiagnosticCheck(
                        name="bridge_api",
                        ok=True,
                        detail=f"FastAPI bridge healthy on 127.0.0.1:{bridge_port} (run_id={body.get('run_id')})",
                    )
                )
            else:
                err_info = body.get("rcon_error") or {}
                checks.append(
                    DiagnosticCheck(
                        name="bridge_api",
                        ok=False,
                        detail="",
                        problem=f"Bridge reachable on 127.0.0.1:{bridge_port} but rcon_ok={body.get('rcon_ok')}",
                        cause=str(err_info.get("message") or "Bridge RCON session is unhealthy."),
                        fix=str(err_info.get("hint") or "Inspect bridge logs and restart factorio-bridge."),
                    )
                )
        except (urllib.error.URLError, TimeoutError, OSError):
            checks.append(
                DiagnosticCheck(
                    name="bridge_api",
                    ok=True,
                    detail=f"Not running on 127.0.0.1:{bridge_port} (optional; start with `factorio-bridge`)",
                )
            )
    except ValueError as exc:
        checks.append(
            DiagnosticCheck(
                name="bridge_api",
                ok=False,
                detail="",
                problem=str(exc),
                cause="BRIDGE_PORT in .env is not a valid integer.",
                fix="Set BRIDGE_PORT=8000 in .env.",
            )
        )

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


def detect_client_mods_dir() -> pathlib.Path:
    """Detect the local desktop Factorio mods/ directory for Windows, macOS, or Linux."""
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return pathlib.Path(appdata) / "Factorio" / "mods"
        return pathlib.Path.home() / "AppData" / "Roaming" / "Factorio" / "mods"
    if sys.platform == "darwin":
        return pathlib.Path.home() / "Library" / "Application Support" / "factorio" / "mods"
    return pathlib.Path.home() / ".factorio" / "mods"


def sync_client_mod(
    mods_dir: pathlib.Path,
    *,
    source_mod_dir: pathlib.Path | None = None,
) -> dict[str, object]:
    """Copy mod/agent_bridge into a local Factorio mods/ directory and enable it in mod-list.json."""
    source = source_mod_dir if source_mod_dir is not None else (REPO_ROOT / "mod" / "agent_bridge")
    if not (source / "info.json").is_file():
        raise FileNotFoundError(f"Missing companion mod at {source} (expected info.json)")

    mods_dir.mkdir(parents=True, exist_ok=True)
    dest = mods_dir / "agent_bridge"
    if dest.exists():
        shutil.rmtree(dest)
    shutil.copytree(source, dest)

    mod_list_path = mods_dir / "mod-list.json"
    mods_entries: list[dict[str, object]] = []
    if mod_list_path.is_file():
        try:
            raw = json.loads(mod_list_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict) and isinstance(raw.get("mods"), list):
                mods_entries = [m for m in raw["mods"] if isinstance(m, dict)]
        except json.JSONDecodeError:
            mods_entries = []

    if not mods_entries:
        mods_entries = [{"name": "base", "enabled": True}]

    found = False
    for entry in mods_entries:
        if entry.get("name") == "agent_bridge":
            entry["enabled"] = True
            found = True
            break
    if not found:
        mods_entries.append({"name": "agent_bridge", "enabled": True})

    serialized = json.dumps({"mods": mods_entries}, indent=2) + "\n"
    with mod_list_path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(serialized)

    return {
        "source": str(source),
        "destination": str(dest),
        "mod_list": str(mod_list_path),
        "enabled": True,
    }


def cmd_sync_client_mod(args: argparse.Namespace) -> int:
    target_dir = pathlib.Path(args.mods_dir).expanduser() if args.mods_dir else detect_client_mods_dir()
    try:
        result = sync_client_mod(target_dir)
    except Exception as exc:
        print(f"error: failed to sync client mod: {exc}", file=sys.stderr)
        return 1
    print(
        f"Synced agent_bridge -> {result['destination']} "
        f"(enabled in {result['mod_list']})"
    )
    return 0


def cmd_test(args: argparse.Namespace) -> int:
    cmd = [sys.executable, "-m", "pytest", "-m", "unit", *args.pytest_args]
    res = _run_subprocess(cmd)
    return res.returncode


def _wait_for_http_ok(url: str, *, timeout_s: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.5) as resp:
                if 200 <= resp.status < 400:
                    return True
        except (urllib.error.URLError, TimeoutError, OSError):
            pass
        time.sleep(0.25)
    return False


def _terminate_process_tree(proc: subprocess.Popen[bytes] | subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
        return
    proc.terminate()
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=3.0)


def _merge_dashboard_origins(existing: str, dashboard_port: int) -> str:
    """Merge configured CORS origins with localhost and 127.0.0.1 for dashboard_port."""
    origins: list[str] = []
    for item in existing.split(","):
        cleaned = item.strip()
        if cleaned and cleaned not in origins:
            origins.append(cleaned)
    for host in ("127.0.0.1", "localhost"):
        origin = f"http://{host}:{dashboard_port}"
        if origin not in origins:
            origins.append(origin)
    return ",".join(origins)


def cmd_stack(args: argparse.Namespace) -> int:
    """Start Docker Factorio server, FastAPI bridge, and Vite dashboard in one command."""
    up_rc = cmd_up(args)
    if up_rc != 0:
        return up_rc

    env_path = REPO_ROOT / ".env"
    env_values = probe_rcon.parse_env_file(env_path)
    rcon_config = probe_rcon.load_rcon_config(env_path)
    bridge_port = args.bridge_port if args.bridge_port is not None else _resolve_bridge_port(env_path)
    dashboard_port = int(args.dashboard_port)

    bridge_env = os.environ.copy()
    bridge_src = str(REPO_ROOT / "bridge" / "src")
    existing_pp = bridge_env.get("PYTHONPATH", "")
    bridge_env["PYTHONPATH"] = f"{bridge_src}{os.pathsep}{existing_pp}" if existing_pp else bridge_src
    bridge_env["BRIDGE_PORT"] = str(bridge_port)
    if not args.no_dashboard:
        existing_origins = bridge_env.get("DASHBOARD_ORIGIN") or env_values.get("DASHBOARD_ORIGIN") or ""
        bridge_env["DASHBOARD_ORIGIN"] = _merge_dashboard_origins(existing_origins, dashboard_port)

    processes: list[tuple[str, subprocess.Popen[str]]] = []
    try:
        print(f"Starting FastAPI bridge on http://127.0.0.1:{bridge_port} ...")
        bridge_proc = subprocess.Popen(
            [sys.executable, "-m", "factorio_bridge.app"],
            cwd=REPO_ROOT,
            env=bridge_env,
            text=True,
        )
        processes.append(("bridge", bridge_proc))

        health_url = f"http://127.0.0.1:{bridge_port}/api/health"
        if not _wait_for_http_ok(health_url, timeout_s=20.0):
            print(f"error: FastAPI bridge did not become ready at {health_url}", file=sys.stderr)
            return 1

        if not args.no_dashboard:
            npm_bin = shutil.which("npm.cmd") if os.name == "nt" else shutil.which("npm")
            if npm_bin is None:
                npm_bin = shutil.which("npm")
            if npm_bin is None:
                print(
                    "error: npm not found on PATH; install Node.js or run with --no-dashboard",
                    file=sys.stderr,
                )
                return 1
            if not (REPO_ROOT / "dashboard" / "node_modules").is_dir():
                print(
                    "error: dashboard/node_modules missing; run `npm --prefix dashboard install` first",
                    file=sys.stderr,
                )
                return 1

            dash_env = {**os.environ, "VITE_BRIDGE_URL": f"http://127.0.0.1:{bridge_port}"}
            print(f"Starting Vite dashboard on http://127.0.0.1:{dashboard_port} ...")
            dash_proc = subprocess.Popen(
                [
                    npm_bin,
                    "--prefix",
                    str(REPO_ROOT / "dashboard"),
                    "run",
                    "dev",
                    "--",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(dashboard_port),
                ],
                cwd=REPO_ROOT,
                env=dash_env,
                text=True,
            )
            processes.append(("dashboard", dash_proc))
            dashboard_url = f"http://127.0.0.1:{dashboard_port}"
            if not _wait_for_http_ok(dashboard_url, timeout_s=20.0):
                print(
                    f"error: Vite dashboard did not become ready at {dashboard_url}",
                    file=sys.stderr,
                )
                return 1

        print("")
        print("=== Factorio Multi-Agent Stack Ready ===")
        print("  Factorio LAN Spectator : 127.0.0.1:34197 (UDP)")
        print(f"  Factorio RCON          : {rcon_config.host}:{rcon_config.port}")
        print(f"  FastAPI Bridge Docs    : http://127.0.0.1:{bridge_port}/docs")
        if not args.no_dashboard:
            print(f"  Observability Dashboard: http://127.0.0.1:{dashboard_port}")
        print("Press Ctrl+C to stop the bridge and dashboard (Docker Factorio keeps running until `python scripts/dev.py down`).")
        print("")

        while True:
            for name, proc in processes:
                rc = proc.poll()
                if rc is not None:
                    print(f"error: {name} exited unexpectedly with code {rc}", file=sys.stderr)
                    return rc if rc != 0 else 1
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nShutting down bridge and dashboard...")
        return 0
    finally:
        for _name, proc in reversed(processes):
            _terminate_process_tree(proc)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Factorio multi-agent developer CLI.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    up_parser = subparsers.add_parser("up", help="Ensure .env exists, start Factorio, and wait for RCON.")
    up_parser.add_argument("--timeout", type=float, default=60.0)
    up_parser.set_defaults(func=cmd_up)

    stack_parser = subparsers.add_parser(
        "stack",
        help="Start Factorio server, FastAPI bridge (:8000), and Vite dashboard (:5173) together.",
    )
    stack_parser.add_argument("--timeout", type=float, default=60.0)
    stack_parser.add_argument("--bridge-port", type=int, default=None)
    stack_parser.add_argument("--dashboard-port", type=int, default=5173)
    stack_parser.add_argument("--no-dashboard", action="store_true", help="Skip launching Vite dashboard.")
    stack_parser.set_defaults(func=cmd_stack)

    down_parser = subparsers.add_parser("down", help="Stop and remove the Factorio container.")
    down_parser.set_defaults(func=cmd_down)

    reset_parser = subparsers.add_parser("reset", help="Wipe saves, restart Factorio, and verify RCON.")
    reset_parser.add_argument("--timeout", type=float, default=60.0)
    reset_parser.set_defaults(func=cmd_reset)

    reload_parser = subparsers.add_parser(
        "reload-mod",
        help="Restart Factorio to recopy mod/agent_bridge and wait for /agent_rpc ping.",
    )
    reload_parser.add_argument("--timeout", type=float, default=60.0)
    reload_parser.set_defaults(func=cmd_reload_mod)

    sync_mod_parser = subparsers.add_parser(
        "sync-client-mod",
        help="Copy mod/agent_bridge into the local desktop Factorio mods/ directory and enable it.",
    )
    sync_mod_parser.add_argument(
        "--mods-dir",
        type=str,
        default=None,
        help="Override local Factorio mods/ directory (auto-detected per OS when omitted).",
    )
    sync_mod_parser.set_defaults(func=cmd_sync_client_mod)

    doctor_parser = subparsers.add_parser(
        "doctor",
        help="Check Docker, container, RCON, mods, agent_bridge RPC, tick rate, and optional FastAPI bridge.",
    )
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
