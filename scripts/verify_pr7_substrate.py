"""PR-7 live Factorio 2.1.28 verifier: world events, AlertCoalescer, SqliteEventStore, repair_entity, electric_network_id, and 1-RTT batch RPC."""

from __future__ import annotations

import argparse
import asyncio
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections.abc import Sequence
from typing import Any

import httpx
import uvicorn
import websockets

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
SCRIPTS_DIR = REPO_ROOT / "scripts"
for _p in (BRIDGE_SRC, SCRIPTS_DIR):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import probe_rcon  # noqa: E402
from factorio_bridge import FactorioAgentClient, SqliteEventStore  # noqa: E402
from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.rcon_client import PriorityRconClient, load_rcon_config  # noqa: E402


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


async def _run_rcon_sc(env_path: pathlib.Path, lua_code: str) -> str:
    cfg = probe_rcon.load_rcon_config(env_path)
    async with probe_rcon.AsyncRconClient(cfg) as client:
        return (await client.command(f"/sc {lua_code}")).strip()


class _EmbeddedBridgeWithSqlite:
    """Runs the real FastAPI broker + SqliteEventStore sink on a background thread."""

    def __init__(
        self,
        rcon_env_path: pathlib.Path,
        runs_dir: pathlib.Path,
        sqlite_path: pathlib.Path,
    ) -> None:
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.ws_url = f"ws://127.0.0.1:{self.port}/ws/events"
        rcon = PriorityRconClient(load_rcon_config(rcon_env_path))
        self.run_logger = RunLogger(runs_dir)
        self.store = SqliteEventStore(
            sqlite_path,
            run_id_provider=lambda: self.run_logger.run_id,
        )
        self.broker = FactorioBroker(rcon, self.run_logger, poll_interval_s=0.35)
        self.broker.add_event_sink(self.store)
        self.app = create_app(self.broker, start_poller=True)
        config = uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def __enter__(self) -> _EmbeddedBridgeWithSqlite:
        self._thread.start()
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(f"{self.base_url}/api/health", timeout=1.0)
                if resp.status_code == 200 and resp.json().get("rcon_ok"):
                    return self
            except httpx.HTTPError:
                pass
            time.sleep(0.2)
        raise RuntimeError(f"Embedded FastAPI bridge failed to connect on {self.base_url}")

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10.0)
        self.store.close()


async def _find_clear_tile(
    client: FactorioAgentClient,
    agent_id: str,
    entity_name: str,
    origin_x: float,
    origin_y: float,
) -> tuple[float, float]:
    for r in range(2, 9):
        for dx in range(-r, r + 1):
            for dy in range(-r, r + 1):
                if abs(dx) < 2 and abs(dy) < 2:
                    continue
                x, y = float(int(round(origin_x)) + dx), float(int(round(origin_y)) + dy)
                chk = (await client.check_placement(agent_id, entity_name, x, y, direction="north"))["data"]
                if chk.get("can_place") and chk.get("in_reach"):
                    return x, y
    raise RuntimeError(f"No clear reachable placement found for {entity_name} near ({origin_x}, {origin_y})")


async def _verify_live(env_path: pathlib.Path, *, skip_reset: bool) -> dict[str, Any]:
    report: dict[str, Any] = {"ok": False, "checks": {}}

    if not skip_reset:
        reset_res = subprocess.run(
            [sys.executable, str(REPO_ROOT / "scripts" / "reset_world.py")],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if reset_res.returncode != 0:
            raise RuntimeError(f"reset_world.py failed: {reset_res.stdout}\n{reset_res.stderr}")
        report["checks"]["reset_world"] = {"ok": True}

    with tempfile.TemporaryDirectory(prefix="pr7-sqlite-") as tmpdir:
        tmp_path = pathlib.Path(tmpdir)
        runs_dir = REPO_ROOT / "runs"
        sqlite_path = tmp_path / "pr7_events.sqlite3"

        with _EmbeddedBridgeWithSqlite(env_path, runs_dir, sqlite_path) as server:
            run_id = server.run_logger.run_id
            assert server.store.journal_mode() == "wal"

            ws_events: list[dict[str, Any]] = []
            ws_stop = asyncio.Event()

            async def _ws_collector() -> None:
                async with websockets.connect(server.ws_url) as ws:
                    while not ws_stop.is_set():
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=0.3)
                            parsed = json.loads(raw)
                            if isinstance(parsed, dict):
                                ws_events.append(parsed)
                        except TimeoutError:
                            continue

            collector_task = asyncio.create_task(_ws_collector())
            await asyncio.sleep(0.25)

            try:
                async with FactorioAgentClient(server.base_url, timeout_s=30.0) as client:
                    # 1. Spawn eng-1 and eng-2
                    e1 = await client.spawn_agent("eng-1", starter_kit="freeplay")
                    await client.spawn_agent("eng-2", starter_kit="freeplay")
                    e1_state = await e1.get_state()
                    e1_pos = e1_state["position"]

                    # 2. Single-tick 1-RTT POST /api/batch for both agents
                    t0 = time.perf_counter()
                    batch_res = await client.execute_batch(
                        [
                            {"agent_id": "eng-1", "action": "scan_hostiles", "params": {"radius": 48}},
                            {"agent_id": "eng-2", "action": "scan_entities", "params": {"radius": 16}},
                        ]
                    )
                    batch_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                    assert len(batch_res["results"]) == 2
                    assert all(r["ok"] is True for r in batch_res["results"]), f"Batch failed: {batch_res}"
                    report["checks"]["batch_rpc"] = {
                        "ok": True,
                        "tick": batch_res["tick"],
                        "rtt_ms": batch_ms,
                        "op_count": len(batch_res["results"]),
                    }

                    # 3. Place stone-furnace + small-electric-pole and inspect electric_network_id
                    fx, fy = await _find_clear_tile(client, "eng-1", "stone-furnace", e1_pos["x"], e1_pos["y"])
                    furnace = (await e1.place_entity("stone-furnace", fx, fy, direction="north"))["data"]
                    furnace_unit = int(furnace["unit_number"])

                    insp_furnace = (await e1.inspect_entity(unit_number=furnace_unit))["data"]
                    assert insp_furnace.get("electric_network_id") is None

                    # Craft small-electric-pole fair-play? Freeplay starts with 1 wood (2 copper-cable + 1 wood needed).
                    # Place a small-electric-pole via server fixture near eng-1 to verify real electric_network_id.
                    px, py = await _find_clear_tile(client, "eng-1", "small-electric-pole", e1_pos["x"], e1_pos["y"])
                    pole_out = await _run_rcon_sc(
                        env_path,
                        f"local s = game.surfaces['nauvis']; "
                        f"local p = s.create_entity{{name='small-electric-pole', position={{x={px}, y={py}}}, force='player', raise_built=true}}; "
                        f"rcon.print(tostring(p and p.unit_number or 0))",
                    )
                    pole_unit = int(pole_out)
                    assert pole_unit > 0
                    insp_pole = (await e1.inspect_entity(unit_number=pole_unit))["data"]
                    assert isinstance(insp_pole.get("electric_network_id"), int), f"Missing electric_network_id: {insp_pole}"
                    report["checks"]["electric_network_id"] = {
                        "ok": True,
                        "furnace_electric_network_id": insp_furnace.get("electric_network_id"),
                        "pole_unit_number": pole_unit,
                        "pole_electric_network_id": insp_pole["electric_network_id"],
                    }

                    # 4. Damage the placed furnace -> verify entity_damaged world_event + coalesced alert over WS
                    dmg_out = await _run_rcon_sc(
                        env_path,
                        f"local s = game.surfaces['nauvis']; "
                        f"for _, e in pairs(s.find_entities_filtered{{name='stone-furnace'}}) do "
                        f"  if e.valid and e.unit_number == {furnace_unit} then "
                        f"    e.damage(60, 'enemy'); rcon.print(tostring(e.health)) "
                        f"  end "
                        f"end",
                    )
                    assert dmg_out, "Failed to damage stone-furnace"

                    deadline = time.monotonic() + 5.0
                    dmg_we = None
                    dmg_alert = None
                    while time.monotonic() < deadline:
                        for ev in ws_events:
                            if ev.get("kind") == "world_event" and ev.get("payload", {}).get("subtype") == "entity_damaged":
                                if ev["payload"].get("unit_number") == furnace_unit:
                                    dmg_we = ev
                            if ev.get("kind") == "alert" and ev.get("payload", {}).get("incident_type") == "SECTOR_ATTACKED":
                                dmg_alert = ev
                        if dmg_we is not None and dmg_alert is not None:
                            break
                        await asyncio.sleep(0.2)

                    assert dmg_we is not None, "Did not receive entity_damaged world_event over WS"
                    assert dmg_alert is not None, "Did not receive SECTOR_ATTACKED coalesced alert over WS"
                    report["checks"]["damage_world_event_and_alert"] = {
                        "ok": True,
                        "world_event_seq": dmg_we["seq"],
                        "alert_seq": dmg_alert["seq"],
                        "owner_agent_id": dmg_we["payload"].get("owner_agent_id"),
                        "incident_type": dmg_alert["payload"].get("incident_type"),
                    }

                    # 5. Give eng-1 a repair-pack and verify repair_entity heals furnace back to full HP on Factorio 2.1.28
                    give_out = await _run_rcon_sc(
                        env_path,
                        "local s = game.surfaces['nauvis']; "
                        "for _, c in pairs(s.find_entities_filtered{name='character'}) do "
                        "  if c.valid then c.insert{name='repair-pack', count=1} end "
                        "end; rcon.print('pack_ok')",
                    )
                    assert "pack_ok" in give_out

                    repaired = (await e1.repair_entity(unit_number=furnace_unit))["data"]
                    assert repaired["repaired"] is True
                    assert repaired["health_before"] < repaired["max_health"]
                    assert repaired["health_after"] == repaired["max_health"]
                    e1_after_repair = await e1.get_state()
                    remaining_packs = int(e1_after_repair.get("inventory", {}).get("repair-pack", 0))
                    assert remaining_packs == 1, (
                        f"Expected 1 repair-pack remaining after partial (<300 HP) repair, got {remaining_packs}"
                    )
                    report["checks"]["repair_entity"] = {
                        "ok": True,
                        "unit_number": furnace_unit,
                        "health_before": repaired["health_before"],
                        "health_after": repaired["health_after"],
                        "max_health": repaired["max_health"],
                        "remaining_repair_packs": remaining_packs,
                    }

                    # 6. Destroy the furnace -> verify entity_died world_event + ENTITY_LOST alert + SQLite WAL persistence
                    die_out = await _run_rcon_sc(
                        env_path,
                        f"local s = game.surfaces['nauvis']; "
                        f"for _, e in pairs(s.find_entities_filtered{{name='stone-furnace'}}) do "
                        f"  if e.valid and e.unit_number == {furnace_unit} then "
                        f"    e.die('enemy'); rcon.print('died_ok') "
                        f"  end "
                        f"end",
                    )
                    assert "died_ok" in die_out

                    deadline = time.monotonic() + 5.0
                    died_we = None
                    died_alert = None
                    while time.monotonic() < deadline:
                        for ev in ws_events:
                            if ev.get("kind") == "world_event" and ev.get("payload", {}).get("subtype") == "entity_died":
                                if ev["payload"].get("unit_number") == furnace_unit:
                                    died_we = ev
                            if ev.get("kind") == "alert" and ev.get("payload", {}).get("incident_type") == "ENTITY_LOST":
                                died_alert = ev
                        if died_we is not None and died_alert is not None:
                            break
                        await asyncio.sleep(0.2)

                    assert died_we is not None, "Did not receive entity_died world_event over WS"
                    assert died_we["payload"].get("owner_agent_id") == "eng-1"
                    assert died_alert is not None, "Did not receive ENTITY_LOST alert over WS"
                    report["checks"]["entity_died_world_event"] = {
                        "ok": True,
                        "world_event_seq": died_we["seq"],
                        "alert_seq": died_alert["seq"],
                        "owner_agent_id": died_we["payload"].get("owner_agent_id"),
                    }

                    # 7. Verify SqliteEventStore captured world_events and alerts in WAL mode
                    summary = server.store.summarize_run(run_id)
                    we_rows = server.store.query_events(run_id, kind="world_event")
                    alert_rows = server.store.query_events(run_id, kind="alert")
                    assert summary["world_event_count"] >= 2
                    assert summary["alert_count"] >= 2
                    assert any(r["payload"].get("subtype") == "entity_damaged" for r in we_rows)
                    assert any(r["payload"].get("subtype") == "entity_died" for r in we_rows)
                    report["checks"]["sqlite_event_store"] = {
                        "ok": True,
                        "journal_mode": server.store.journal_mode(),
                        "run_id": run_id,
                        "total_events": summary["event_count"],
                        "world_event_count": summary["world_event_count"],
                        "alert_count": summary["alert_count"],
                        "alert_types": sorted({r["payload"].get("incident_type", "") for r in alert_rows}),
                    }
            finally:
                ws_stop.set()
                collector_task.cancel()
                try:
                    await collector_task
                except asyncio.CancelledError:
                    pass

    report["ok"] = True
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Live PR-7 Phase 2 substrate verifier on Factorio 2.1.28.")
    parser.add_argument("--json", action="store_true", dest="json_output", help="Print structured JSON summary.")
    parser.add_argument("--skip-reset", action="store_true", help="Skip reset_world.py before running checks.")
    args = parser.parse_args(argv)

    env_path = REPO_ROOT / ".env"
    try:
        report = asyncio.run(_verify_live(env_path, skip_reset=args.skip_reset))
    except Exception as exc:
        err_report = {"ok": False, "error": str(exc), "traceback": traceback.format_exc()}
        if args.json_output:
            print(json.dumps(err_report, indent=2))
        else:
            print(f"[FAIL] {exc}", file=sys.stderr)
            traceback.print_exc()
        return 1

    if args.json_output:
        print(json.dumps(report, indent=2))
    else:
        for name, info in report["checks"].items():
            print(f"[PASS] {name}: {json.dumps(info, sort_keys=True)}")
        print("PR-7 live verification PASSED.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
