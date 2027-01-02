"""Unit tests for the Milestone DAG Reconciler, REST/SDK DAG endpoints, and Gemini Swarm."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import pathlib
import sys
import time
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from factorio_bridge import (
    DagPatch,
    DagPatchError,
    DagPatchOp,
    DagSnapshot,
    DoneRule,
    FactorioAgentClient,
    FactorioApiError,
    InvariantRule,
    MilestoneDagReconciler,
    MilestoneNode,
    SyncFactorioAgentClient,
)
from factorio_bridge.app import create_app
from factorio_bridge.broker import FactorioBroker, RunLogger
from factorio_bridge.models import (
    AgentSummary,
    ElectricNetworkSummary,
    EventEnvelope,
    Position,
    PowerStats,
    ProductionStats,
    ResearchStats,
    TelemetrySnapshot,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load_gemini_swarm_module() -> Any:
    path = REPO_ROOT / "examples" / "gemini_swarm.py"
    spec = importlib.util.spec_from_file_location("gemini_swarm", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class _ManualClock:
    def __init__(self, start: float = 100.0) -> None:
        self.t = float(start)

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += float(seconds)


class _DummyRcon:
    def __init__(self) -> None:
        self.is_connected = True

    async def connect(self) -> None:
        self.is_connected = True

    async def close(self) -> None:
        self.is_connected = False

    async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str, int]:
        return {"base": "2.1.28", "agent_bridge": "0.1.0"}, "2.1.28", 100

    async def send_rpc(self, action: str, **_kwargs: Any) -> Any:
        from factorio_bridge.models import RpcResponse

        if action == "list_agents":
            return RpcResponse(ok=True, tick=100, data={"agents": []})
        return RpcResponse(ok=True, tick=100, data={})


class _RecordingSink:
    def __init__(self) -> None:
        self.events: list[EventEnvelope] = []

    async def on_event(self, envelope: EventEnvelope) -> None:
        self.events.append(envelope)


def _make_telemetry(
    *,
    tick: int = 1000,
    produced_total: dict[str, int] | None = None,
    produced_per_min: dict[str, float] | None = None,
    prod_watts: float = 900_000.0,
    cons_watts: float = 600_000.0,
    network_count: int = 1,
    agents: list[AgentSummary] | None = None,
    current_research: str | None = None,
    research_progress: float = 0.0,
) -> TelemetrySnapshot:
    networks = (
        [
            ElectricNetworkSummary(
                network_id=1,
                production_watts=prod_watts,
                consumption_watts=cons_watts,
            )
        ]
        if network_count > 0
        else []
    )
    return TelemetrySnapshot(
        tick=tick,
        ups=60.0,
        agents=agents or [],
        production=ProductionStats(
            items_produced_total=produced_total or {},
            items_produced_per_min=produced_per_min or {},
        ),
        power=PowerStats(
            network_count=network_count,
            production_watts=prod_watts,
            consumption_watts=cons_watts,
            networks=networks,
        ),
        research=ResearchStats(
            current_research=current_research,
            research_progress=research_progress,
        ),
    )


@pytest.mark.unit
def test_red_science_power_plant_biter_crisis_dry_run() -> None:
    """Full Red-Science Power-Plant Biter Crisis Dry Run (v3 -> v4 -> recovery)."""
    clock = _ManualClock(1000.0)
    nodes = [
        MilestoneNode(
            id="M0_bootstrap",
            title="Bootstrap Coal & Stone",
            role="engineer",
            zone="origin",
            status="DONE",
            done_rule=DoneRule(kind="item_produced_total", item="coal", min_value=20),
        ),
        MilestoneNode(
            id="M1_steam_power",
            title="Steam Power Online",
            role="power",
            zone="power-north",
            zone_center=Position(x=40.0, y=-30.0),
            priority=90,
            depends_on=["M0_bootstrap"],
            status="DONE",
            done_rule=DoneRule(
                kind="power_satisfaction",
                min_value=0.95,
                min_production_watts=500_000.0,
                anchor_key="lab_anchor",
                source_key="steam_engine",
            ),
            invariant_rule=InvariantRule(
                kind="power_satisfaction",
                zone="power-north",
                min_value=0.9,
                min_production_watts=500_000.0,
                anchor_key="lab_anchor",
                source_key="steam_engine",
                alert_types=["SECTOR_ATTACKED", "ENTITY_LOST"],
                degrade_after_s=15.0,
                fast_trigger_on_alert=True,
                fast_degrade_after_s=0.0,
            ),
        ),
        MilestoneNode(
            id="M2_iron_smelt",
            title="Iron Plates",
            role="smelter",
            zone="iron-west",
            depends_on=["M0_bootstrap"],
            status="DONE",
            done_rule=DoneRule(kind="item_produced_total", item="iron-plate", min_value=50),
            invariant_rule=InvariantRule(
                kind="item_produced_per_min",
                item="iron-plate",
                zone="iron-west",
                min_value=20.0,
                degrade_after_s=15.0,
            ),
        ),
        MilestoneNode(
            id="M3_copper_smelt",
            title="Copper Plates",
            role="smelter",
            zone="copper-east",
            depends_on=["M0_bootstrap"],
            status="DONE",
            done_rule=DoneRule(kind="item_produced_total", item="copper-plate", min_value=50),
            invariant_rule=InvariantRule(
                kind="item_produced_per_min",
                item="copper-plate",
                zone="copper-east",
                min_value=20.0,
                degrade_after_s=15.0,
            ),
        ),
        MilestoneNode(
            id="M4_red_science",
            title="Automate Red Science",
            role="science",
            zone="lab-core",
            zone_center=Position(x=5.0, y=5.0),
            priority=75,
            depends_on=["M1_steam_power", "M2_iron_smelt", "M3_copper_smelt"],
            status="RUNNING",
            assigned_agent_id="sci-1",
            done_rule=DoneRule(
                kind="item_produced_total",
                item="automation-science-pack",
                min_value=20,
            ),
        ),
    ]
    reconciler = MilestoneDagReconciler(nodes, goal="Automate Red Science", dag_version=3, clock=clock)

    agents = [
        AgentSummary(
            id="power-1",
            role="power",
            position=Position(x=35.0, y=-25.0),
            inventory={"boiler": 1, "steam-engine": 1, "small-electric-pole": 5},
        ),
        AgentSummary(
            id="sci-1",
            role="science",
            position=Position(x=8.0, y=4.0),
            inventory={"gun-turret": 2, "firearm-magazine": 20},
        ),
    ]

    # 1. Steady-state healthy tick: zero escalation!
    healthy_tel = _make_telemetry(
        tick=3000,
        produced_total={"coal": 50, "iron-plate": 80, "copper-plate": 70, "automation-science-pack": 5},
        produced_per_min={"iron-plate": 35.0, "copper-plate": 30.0},
        prod_watts=900_000.0,
        cons_watts=500_000.0,
        agents=agents,
    )
    snap_ok = reconciler.reconcile(
        healthy_tel,
        electric_network_connectivity={"lab_anchor": 1, "steam_engine": 1},
    )
    assert snap_ok.status_counts["DONE"] == 4
    assert reconciler.get_node("M4_red_science").status == "RUNNING"
    assert reconciler.build_escalation_if_needed(healthy_tel) is None

    # 2. Biter attack hits power-north -> M1_steam_power DONE -> DEGRADED, M4 -> BLOCKED, M0/M2/M3 stay DONE!
    crisis_alerts = [
        {
            "incident_type": "SECTOR_ATTACKED",
            "zone": "power-north",
            "entity_name": "boiler",
            "position": {"x": 40.0, "y": -30.0},
        }
    ]
    crisis_tel = _make_telemetry(
        tick=3060,
        produced_total={"coal": 50, "iron-plate": 80, "copper-plate": 70, "automation-science-pack": 5},
        produced_per_min={"iron-plate": 35.0, "copper-plate": 30.0},
        prod_watts=0.0,
        cons_watts=500_000.0,
        network_count=1,
        agents=agents,
    )
    reconciler.reconcile(
        crisis_tel,
        active_alerts=crisis_alerts,
        electric_network_connectivity={"lab_anchor": 1, "steam_engine": None},
        zone_hostiles={"power-north": 4},
    )
    assert reconciler.get_node("M1_steam_power").status == "DEGRADED"
    assert reconciler.get_node("M4_red_science").status == "BLOCKED"
    assert reconciler.get_node("M4_red_science").blocked_by == ["M1_steam_power"]
    assert reconciler.get_node("M0_bootstrap").status == "DONE"
    assert reconciler.get_node("M2_iron_smelt").status == "DONE"
    assert reconciler.get_node("M3_copper_smelt").status == "DONE"

    # 3. Event-driven escalation fires with compact < 1.5 KB World Digest
    escalation = reconciler.build_escalation_if_needed(crisis_tel, active_alerts=crisis_alerts)
    assert escalation is not None
    assert escalation.trigger == "hostile_alert"
    assert escalation.dag_version == 3
    assert escalation.digest_bytes < 1536

    # 4. Coordinator applies patch (dag_version 3 -> 4) adding M1a_secure_power -> M1b_rebuild_power
    patch = DagPatch(
        base_dag_version=3,
        scope="power-north",
        reason="Secure power plant and rebuild connected steam grid",
        author="coord-1",
        critical_override=True,
        ops=[
            DagPatchOp(
                op="add_node",
                node=MilestoneNode(
                    id="M1a_secure_power",
                    title="Clear Power Biters",
                    role="science",
                    zone="power-north",
                    zone_center=Position(x=40.0, y=-30.0),
                    priority=100,
                    required_items=["gun-turret", "firearm-magazine"],
                    done_rule=DoneRule(kind="zone_clear_hostiles", zone="power-north"),
                ),
            ),
            DagPatchOp(
                op="add_node",
                node=MilestoneNode(
                    id="M1b_rebuild_power",
                    title="Rebuild & Connect Steam Power",
                    role="power",
                    zone="power-north",
                    zone_center=Position(x=40.0, y=-30.0),
                    priority=95,
                    depends_on=["M1a_secure_power"],
                    required_items=["boiler", "steam-engine", "small-electric-pole"],
                    done_rule=DoneRule(
                        kind="electric_connectivity",
                        anchor_key="lab_anchor",
                        source_key="steam_engine",
                        min_production_watts=500_000.0,
                    ),
                ),
            ),
            DagPatchOp(
                op="add_dependency",
                node_id="M1_steam_power",
                depends_on_id="M1b_rebuild_power",
            ),
        ],
    )
    record = reconciler.apply_patch(patch)
    assert reconciler.dag_version == 4
    assert record.dag_version == 4

    # 5. Cost-bid assigns worker deterministically in < 1 ms
    reconciler.reconcile(
        crisis_tel,
        active_alerts=crisis_alerts,
        electric_network_connectivity={"lab_anchor": 1, "steam_engine": None},
        zone_hostiles={"power-north": 4},
    )
    t0 = time.perf_counter()
    bids_step1 = reconciler.assign_workers(agents)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert elapsed_ms < 5.0
    assert len(bids_step1) == 1
    assert bids_step1[0].node_id == "M1a_secure_power"
    assert bids_step1[0].agent_id in ("sci-1", "power-1")
    assert reconciler.get_node("M1a_secure_power").status == "RUNNING"

    # 6. Hostiles cleared -> M1a DONE -> M1b READY -> power-1 assigned
    reconciler.reconcile(
        crisis_tel,
        active_alerts=[],
        electric_network_connectivity={"lab_anchor": 1, "steam_engine": None},
        zone_hostiles={"power-north": 0},
    )
    assert reconciler.get_node("M1a_secure_power").status == "DONE"
    assert reconciler.get_node("M1b_rebuild_power").status == "READY"
    bids_step2 = reconciler.assign_workers(agents)
    assert bids_step2[0].node_id == "M1b_rebuild_power"
    assert bids_step2[0].agent_id == "power-1"

    # 7. Isolated power island (network 2 != lab network 1) MUST NOT false-green!
    island_tel = _make_telemetry(
        tick=3300,
        produced_total={"coal": 50, "iron-plate": 80, "copper-plate": 70, "automation-science-pack": 5},
        produced_per_min={"iron-plate": 35.0, "copper-plate": 30.0},
        prod_watts=900_000.0,
        cons_watts=500_000.0,
        network_count=2,
        agents=agents,
    )
    reconciler.reconcile(
        island_tel,
        electric_network_connectivity={"lab_anchor": 1, "steam_engine": 2},
        zone_hostiles={"power-north": 0},
    )
    assert reconciler.get_node("M1b_rebuild_power").status == "RUNNING"
    assert reconciler.get_node("M1_steam_power").status == "DEGRADED"
    assert reconciler.get_node("M4_red_science").status == "BLOCKED"

    # 8. Poles linked (network 1 == network 1) -> M1b DONE -> M1 DONE -> M4 unblocks!
    restored_tel = _make_telemetry(
        tick=3420,
        produced_total={"coal": 50, "iron-plate": 80, "copper-plate": 70, "automation-science-pack": 5},
        produced_per_min={"iron-plate": 35.0, "copper-plate": 30.0},
        prod_watts=900_000.0,
        cons_watts=500_000.0,
        network_count=1,
        agents=agents,
    )
    reconciler.reconcile(
        restored_tel,
        electric_network_connectivity={"lab_anchor": 1, "steam_engine": 1},
        zone_hostiles={"power-north": 0},
    )
    assert reconciler.get_node("M1b_rebuild_power").status == "DONE"
    assert reconciler.get_node("M1_steam_power").status == "DONE"
    assert reconciler.get_node("M4_red_science").status == "READY"
    bids_step3 = reconciler.assign_workers(agents)
    assert bids_step3[0].node_id == "M4_red_science"
    assert bids_step3[0].agent_id == "sci-1"
    assert reconciler.get_node("M4_red_science").status == "RUNNING"


@pytest.mark.unit
def test_isolated_power_island_prevents_false_green() -> None:
    """Explicit isolated power-island guard: anchor_network_id != source_network_id keeps node DEGRADED."""
    clock = _ManualClock(50.0)
    node = MilestoneNode(
        id="M1_grid",
        status="DONE",
        done_rule=DoneRule(
            kind="electric_connectivity",
            anchor_key="main_bus_pole",
            source_key="steam_engine",
            min_production_watts=500_000.0,
        ),
        invariant_rule=InvariantRule(
            kind="electric_connectivity",
            anchor_key="main_bus_pole",
            source_key="steam_engine",
            min_production_watts=500_000.0,
            degrade_after_s=0.0,
        ),
    )
    reconciler = MilestoneDagReconciler([node], clock=clock)
    tel = _make_telemetry(prod_watts=900_000.0, cons_watts=200_000.0, network_count=2)

    reconciler.reconcile(tel, electric_network_connectivity={"main_bus_pole": 1, "steam_engine": 2})
    assert reconciler.get_node("M1_grid").status == "DEGRADED"
    assert "isolated power island" in (reconciler.get_node("M1_grid").degraded_reason or "")

    # Linking grids restores DONE
    reconciler.reconcile(tel, electric_network_connectivity={"main_bus_pole": 1, "steam_engine": 1})
    assert reconciler.get_node("M1_grid").status == "DONE"


@pytest.mark.unit
def test_hysteresis_ignores_transient_dip_and_triggers_on_sustained_breach() -> None:
    """5s transient production dip stays DONE; 15s sustained dip transitions DONE -> DEGRADED."""
    clock = _ManualClock(200.0)
    node = MilestoneNode(
        id="M2_iron",
        status="DONE",
        done_rule=DoneRule(kind="item_produced_total", item="iron-plate", min_value=10),
        invariant_rule=InvariantRule(
            kind="item_produced_per_min",
            item="iron-plate",
            min_value=20.0,
            degrade_after_s=15.0,
        ),
    )
    reconciler = MilestoneDagReconciler([node], clock=clock)
    low_tel = _make_telemetry(produced_total={"iron-plate": 25}, produced_per_min={"iron-plate": 5.0})
    good_tel = _make_telemetry(produced_total={"iron-plate": 30}, produced_per_min={"iron-plate": 30.0})

    # Dip starts at t=200, persists for 5s -> still DONE (transient ignored)
    reconciler.reconcile(low_tel)
    clock.advance(5.0)
    reconciler.reconcile(low_tel)
    assert reconciler.get_node("M2_iron").status == "DONE"

    # Recovers at t=206 -> hysteresis timer resets
    clock.advance(1.0)
    reconciler.reconcile(good_tel)
    assert reconciler.get_node("M2_iron").status == "DONE"

    # New sustained dip starts at t=210 -> still DONE at +14s, DEGRADED at +15s
    clock.advance(4.0)
    reconciler.reconcile(low_tel)
    clock.advance(14.0)
    reconciler.reconcile(low_tel)
    assert reconciler.get_node("M2_iron").status == "DONE"

    clock.advance(1.5)
    reconciler.reconcile(low_tel)
    assert reconciler.get_node("M2_iron").status == "DEGRADED"


@pytest.mark.unit
def test_patch_locks_version_cycle_protected_state_and_cooldown() -> None:
    """Enforce STALE_DAG_VERSION, PROTECTED_NODE_STATE, DAG_CYCLE_DETECTED, COOLDOWN_ACTIVE & override."""
    clock = _ManualClock(500.0)
    reconciler = MilestoneDagReconciler(
        [
            MilestoneNode(id="A", status="DONE"),
            MilestoneNode(id="B", status="RUNNING", depends_on=["A"]),
            MilestoneNode(id="C", status="BLOCKED", depends_on=["B"]),
            MilestoneNode(id="D", status="PENDING", depends_on=["C"]),
        ],
        dag_version=1,
        cooldown_s=30.0,
        clock=clock,
    )

    # 1. Stale version lock
    with pytest.raises(DagPatchError) as exc_stale:
        reconciler.apply_patch(
            DagPatch(
                base_dag_version=0,
                scope="s1",
                ops=[DagPatchOp(op="reprioritize", node_id="C", priority=99)],
            )
        )
    assert exc_stale.value.code == "STALE_DAG_VERSION"

    # 2. Protected RUNNING and DONE node mutation rejected
    for protected_id in ("A", "B"):
        with pytest.raises(DagPatchError) as exc_prot:
            reconciler.apply_patch(
                DagPatch(
                    base_dag_version=1,
                    scope="s1",
                    ops=[DagPatchOp(op="reprioritize", node_id=protected_id, priority=10)],
                )
            )
        assert exc_prot.value.code == "PROTECTED_NODE_STATE"

    # 3. Cycle rejection (C -> D -> C)
    with pytest.raises(DagPatchError) as exc_cycle:
        reconciler.apply_patch(
            DagPatch(
                base_dag_version=1,
                scope="s1",
                ops=[DagPatchOp(op="add_dependency", node_id="C", depends_on_id="D")],
            )
        )
    assert exc_cycle.value.code == "DAG_CYCLE_DETECTED"
    assert reconciler.dag_version == 1

    # 4. Valid patch succeeds and starts per-scope cooldown
    rec = reconciler.apply_patch(
        DagPatch(
            base_dag_version=1,
            scope="west-sector",
            reason="Reprioritize C",
            ops=[DagPatchOp(op="reprioritize", node_id="C", priority=95)],
        )
    )
    assert rec.dag_version == 2
    assert reconciler.get_node("C").priority == 95

    # 5. Second patch in same scope within 30s blocked by COOLDOWN_ACTIVE
    clock.advance(10.0)
    with pytest.raises(DagPatchError) as exc_cd:
        reconciler.apply_patch(
            DagPatch(
                base_dag_version=2,
                scope="west-sector",
                ops=[DagPatchOp(op="assign_zone", node_id="C", zone="west-2")],
            )
        )
    assert exc_cd.value.code == "COOLDOWN_ACTIVE"

    # 6. critical_override=True bypasses cooldown
    rec_override = reconciler.apply_patch(
        DagPatch(
            base_dag_version=2,
            scope="west-sector",
            critical_override=True,
            ops=[DagPatchOp(op="assign_zone", node_id="C", zone="west-2")],
        )
    )
    assert rec_override.dag_version == 3
    assert reconciler.get_node("C").zone == "west-2"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_rest_and_sdk_dag_roundtrip_emits_dag_update(tmp_path: pathlib.Path) -> None:
    """POST /api/dag & GET /api/dag round-trip via async & sync SDKs emits dag_update to RunLogger + EventSink."""
    run_logger = RunLogger(tmp_path, run_id="dag-test-run")
    sink = _RecordingSink()
    broker = FactorioBroker(_DummyRcon(), run_logger, event_sinks=[sink])  # type: ignore[arg-type]
    app = create_app(broker, start_poller=False)

    reconciler = MilestoneDagReconciler(
        [
            MilestoneNode(id="M0_recon", status="DONE"),
            MilestoneNode(id="M1_iron", depends_on=["M0_recon"], status="RUNNING", assigned_agent_id="iron-1"),
        ],
        goal="Smelt iron",
        dag_version=2,
    )
    snap = reconciler.snapshot(tick=420)

    transport = httpx.ASGITransport(app=app)
    async with FactorioAgentClient("http://testserver", transport=transport) as client:
        assert await client.get_dag_snapshot() is None
        published = await client.publish_dag_snapshot(snap)
        assert published["dag_version"] == 2
        assert published["goal"] == "Smelt iron"
        fetched = await client.get_dag_snapshot()
        assert fetched is not None
        assert fetched["dag_version"] == 2
        assert len(fetched["nodes"]) == 2

    # Sync SDK check against FastAPI TestClient
    from fastapi.testclient import TestClient

    with TestClient(app) as tc:
        sync_client = SyncFactorioAgentClient("http://testserver", client=tc)  # type: ignore[arg-type]
        fetched_sync = sync_client.get_dag_snapshot()
        assert fetched_sync is not None and fetched_sync["dag_version"] == 2
        snap_v3 = DagSnapshot.model_validate({**fetched_sync, "dag_version": 3})
        published_sync = sync_client.publish_dag_snapshot(snap_v3)
        assert published_sync["dag_version"] == 3

    # Verify RunLogger + EventSink received dag_update events
    dag_events = [ev for ev in sink.events if ev.kind == "dag_update"]
    assert len(dag_events) == 2
    assert dag_events[0].payload["dag_version"] == 2
    assert dag_events[1].payload["dag_version"] == 3

    page = run_logger.get_run_events("dag-test-run", after_seq=0, limit=50)
    assert any(ev.kind == "dag_update" and ev.payload["dag_version"] == 3 for ev in page.events)

    # Verify RunLogger.get_run_index summarizes dag_update markers as "DAG v<version>"
    run_index = run_logger.get_run_index("dag-test-run")
    dag_markers = [m for m in run_index.markers if m.kind == "dag_update"]
    assert [m.summary for m in dag_markers] == ["DAG v2", "DAG v3"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_mocked_gemini_coordinator_and_worker_loop() -> None:
    """Zero-network test of GeminiCoordinatorPolicy JSON patch parsing + GeminiWorkerAgent short context & recovery."""
    mod = _load_gemini_swarm_module()
    clock = _ManualClock(100.0)
    reconciler = MilestoneDagReconciler(
        [
            MilestoneNode(
                id="M1_iron_smelt",
                title="Iron Smelting",
                role="smelter",
                zone="iron-patch",
                status="DEGRADED",
                degraded_reason="ENTITY_LOST (stone-furnace)",
            )
        ],
        goal="Smelt iron",
        dag_version=1,
        clock=clock,
    )
    tel = _make_telemetry(tick=500, agents=[AgentSummary(id="iron-1", role="smelter")])
    packet = reconciler.build_escalation_if_needed(
        tel,
        active_alerts=[{"incident_type": "ENTITY_LOST", "zone": "iron-patch", "entity_name": "stone-furnace"}],
    )
    assert packet is not None and packet.digest_bytes < 1536

    # 1. Mocked Coordinator LLM returns fenced JSON DagPatch
    async def _fake_coord_gen(_sys: str, _usr: str) -> str:
        payload = {
            "base_dag_version": 1,
            "scope": "iron-patch",
            "reason": "Rebuild lost furnace",
            "author": "coord-1",
            "critical_override": True,
            "ops": [
                {
                    "op": "add_node",
                    "node": {
                        "id": "M2a_rebuild_iron",
                        "title": "Rebuild Iron Furnace",
                        "role": "smelter",
                        "zone": "iron-patch",
                        "priority": 95,
                        "done_rule": {"kind": "owned_entities", "agent_id": "iron-1", "min_value": 2},
                    },
                },
                {"op": "add_dependency", "node_id": "M1_iron_smelt", "depends_on_id": "M2a_rebuild_iron"},
            ],
        }
        return f"```json\n{json.dumps(payload)}\n```"

    coord = mod.GeminiCoordinatorPolicy(generate_fn=_fake_coord_gen)
    patch = await coord.propose_patch(packet, reconciler)
    assert patch is not None
    rec = reconciler.apply_patch(patch)
    assert rec.dag_version == 2
    assert reconciler.coordinator_llm_calls == 1
    assert reconciler.get_node("M2a_rebuild_iron") is not None

    # 2. Mocked Worker LLM: directive ack, local OUT_OF_REACH recovery (no escalation), <=48 char thought, bounded <=6 history
    class _FakeSdkClient:
        def __init__(self) -> None:
            self.acked: list[str] = []
            self.thoughts: list[str] = []
            self.calls: list[tuple[str, dict[str, Any]]] = []
            self.directives = [{"directive_id": "dir-1", "text": "Prioritize iron furnace"}]

        async def get_state(self, _agent_id: str) -> dict[str, Any]:
            return {
                "position": {"x": 0.0, "y": 0.0},
                "inventory": {"stone-furnace": 1},
                "owned_entities": 1,
                "paused": False,
                "pending_directives": list(self.directives),
            }

        async def acknowledge_directive(
            self, _agent_id: str, directive_id: str, *, status: str = "acknowledged", note: str | None = None
        ) -> dict[str, Any]:
            self.acked.append(directive_id)
            self.directives = [d for d in self.directives if d["directive_id"] != directive_id]
            return {"directive_id": directive_id, "status": status, "note": note}

        async def set_thought(self, _agent_id: str, thought: str) -> dict[str, Any]:
            self.thoughts.append(thought)
            return {"thought": thought}

        async def call_action(self, _agent_id: str, action: str, params: dict[str, Any]) -> dict[str, Any]:
            self.calls.append((action, params))
            if action == "place_entity" and len(self.calls) == 1:
                raise FactorioApiError(
                    status_code=400,
                    code="OUT_OF_REACH",
                    message="Too far",
                    details={"distance": 15.0, "max_reach": 10.0},
                    hint="Call move_to closer first",
                )
            return {"ok": True, "data": {"status": "completed"}}

    fake_client = _FakeSdkClient()
    turn_counter = {"n": 0}
    observed_windows: list[int] = []

    async def _fake_worker_step(_sys: str, window: list[dict[str, Any]]) -> dict[str, Any]:
        observed_windows.append(len(window))
        turn_counter["n"] += 1
        if turn_counter["n"] == 1:
            return {
                "tool": "place_entity",
                "args": {
                    "name": "stone-furnace",
                    "x": 12.0,
                    "y": 0.0,
                    "thought": "This is a deliberately very long thought string that must be clipped to forty-eight chars",
                },
            }
        return {"tool": "move_to", "args": {"x": 10.0, "y": 0.0, "thought": "Moving closer"}}

    worker = mod.GeminiWorkerAgent(
        "iron-1",
        "smelter",
        fake_client,
        max_history_turns=6,
        step_fn=_fake_worker_step,
    )
    milestone = reconciler.get_node("M2a_rebuild_iron")
    assert milestone is not None

    # Turn 1: acknowledges directive, hits OUT_OF_REACH -> local recovery, zero coordinator escalations!
    res1 = await worker.execute_turn(milestone)
    assert res1["local_recovery"] is True
    assert fake_client.acked == ["dir-1"]
    assert worker.escalations == []
    assert len(fake_client.calls[0][1]["thought"]) <= 48

    # Run 8 more turns to verify short context window stays strictly bounded (<= 6 history + 1 state = 7)
    for _ in range(8):
        res = await worker.execute_turn(milestone)
        assert res["ok"] is True
    assert len(worker.history) <= 6
    assert max(observed_windows) <= 7
    assert worker.escalations == []


@pytest.mark.unit
def test_patch_sanitizes_forged_done_and_running_states() -> None:
    """Coordinator patches cannot forge DONE/RUNNING status or bypass done_rule / PROTECTED_STATES."""
    clock = _ManualClock(300.0)
    reconciler = MilestoneDagReconciler(
        [
            MilestoneNode(
                id="M0_dep",
                status="DEGRADED",
                done_rule=DoneRule(kind="item_produced_total", item="coal", min_value=500),
            ),
            MilestoneNode(
                id="M1_blocked",
                status="BLOCKED",
                depends_on=["M0_dep"],
                blocked_by=["M0_dep"],
                degraded_reason="old reason",
                assigned_agent_id="worker-1",
                done_rule=DoneRule(kind="item_produced_total", item="iron-plate", min_value=500),
            ),
        ],
        dag_version=1,
        clock=clock,
    )

    # 1. add_node proposing status="DONE" with forged metadata is sanitized to PENDING
    reconciler.apply_patch(
        DagPatch(
            base_dag_version=1,
            scope="forge-test",
            critical_override=True,
            ops=[
                DagPatchOp(
                    op="add_node",
                    node=MilestoneNode(
                        id="M_forged_done",
                        status="DONE",
                        assigned_agent_id="iron-1",
                        degraded_reason="forged",
                        blocked_by=["M1_blocked"],
                        invariant_summary="forged summary",
                        done_rule=DoneRule(kind="item_produced_total", item="iron-plate", min_value=999),
                    ),
                ),
            ],
        )
    )
    forged_done = reconciler.get_node("M_forged_done")
    assert forged_done is not None
    assert forged_done.status == "PENDING"
    assert forged_done.assigned_agent_id is None
    assert forged_done.degraded_reason is None
    assert forged_done.blocked_by == []
    assert forged_done.invariant_summary == ""

    # Reconciling with 0 iron plates transitions it to READY (never DONE!)
    reconciler.reconcile(_make_telemetry(tick=100, produced_total={"iron-plate": 0}))
    assert reconciler.get_node("M_forged_done").status == "READY"

    # 2. replace_blocked_node proposing status="RUNNING" or "DONE" is also sanitized to PENDING
    reconciler.apply_patch(
        DagPatch(
            base_dag_version=2,
            scope="forge-test",
            critical_override=True,
            ops=[
                DagPatchOp(
                    op="replace_blocked_node",
                    node_id="M1_blocked",
                    node=MilestoneNode(
                        id="M1_replaced",
                        status="RUNNING",
                        assigned_agent_id="iron-1",
                        degraded_reason="still degraded",
                        blocked_by=["M_forged_done"],
                        done_rule=DoneRule(kind="item_produced_total", item="copper-plate", min_value=500),
                    ),
                ),
            ],
        )
    )
    replaced = reconciler.get_node("M1_replaced")
    assert replaced is not None
    assert replaced.status == "PENDING"
    assert replaced.assigned_agent_id is None
    assert replaced.degraded_reason is None
    assert replaced.blocked_by == []

    # Because it was NOT locked into PROTECTED_STATES, another patch can still update it!
    reconciler.apply_patch(
        DagPatch(
            base_dag_version=3,
            scope="forge-test",
            critical_override=True,
            ops=[DagPatchOp(op="reprioritize", node_id="M1_replaced", priority=99)],
        )
    )
    assert reconciler.get_node("M1_replaced").priority == 99


@pytest.mark.unit
def test_degraded_node_releases_pinned_worker_when_recovery_dependency_patched() -> None:
    """Assigning an agent to DEGRADED M1 then patching M1 <- M1a releases the worker for M1a (no deadlock)."""
    clock = _ManualClock(400.0)
    reconciler = MilestoneDagReconciler(
        [
            MilestoneNode(
                id="M1",
                role="smelter",
                zone="iron-patch",
                status="DEGRADED",
                degraded_reason="ENTITY_LOST (stone-furnace)",
                done_rule=DoneRule(kind="owned_entities", agent_id="iron-1", min_value=2),
                invariant_rule=InvariantRule(
                    kind="owned_entities",
                    agent_id="iron-1",
                    min_value=2,
                    degrade_after_s=0.0,
                ),
            )
        ],
        dag_version=1,
        clock=clock,
    )
    agents = [AgentSummary(id="iron-1", role="smelter", owned_entities=1)]
    tel = _make_telemetry(tick=100, agents=agents)

    # 1. Worker gets assigned to DEGRADED M1 before Coordinator patch arrives
    bids_before = reconciler.assign_workers(agents)
    assert len(bids_before) == 1
    assert bids_before[0].node_id == "M1"
    assert reconciler.get_node("M1").assigned_agent_id == "iron-1"

    # 2. Coordinator patches M1a and adds dependency M1 <- M1a
    reconciler.apply_patch(
        DagPatch(
            base_dag_version=1,
            scope="recovery",
            critical_override=True,
            ops=[
                DagPatchOp(
                    op="add_node",
                    node=MilestoneNode(
                        id="M1a",
                        role="smelter",
                        zone="iron-patch",
                        priority=95,
                        done_rule=DoneRule(kind="owned_entities", agent_id="iron-1", min_value=2),
                    ),
                ),
                DagPatchOp(op="add_dependency", node_id="M1", depends_on_id="M1a"),
            ],
        )
    )
    # apply_patch releases pinned worker immediately
    assert reconciler.get_node("M1").assigned_agent_id is None

    # Also verify reconcile() clears pinned worker if somehow still assigned on DEGRADED with incomplete dep
    reconciler.get_node("M1").assigned_agent_id = "iron-1"
    reconciler.reconcile(tel)
    assert reconciler.get_node("M1").status == "DEGRADED"
    assert reconciler.get_node("M1").assigned_agent_id is None
    assert reconciler.get_node("M1a").status == "READY"

    # 3. assign_workers() immediately assigns iron-1 to M1a (zero deadlock!)
    bids_after = reconciler.assign_workers(agents)
    assert len(bids_after) == 1
    assert bids_after[0].node_id == "M1a"
    assert bids_after[0].agent_id == "iron-1"
    assert reconciler.get_node("M1a").status == "RUNNING"


@pytest.mark.unit
def test_worst_case_escalation_digest_strictly_under_1536_bytes_and_snapshot_bounds() -> None:
    """Worst-case 64-char IDs/reasons/alerts stay strictly < 1536 bytes; DagSnapshot enforces Pydantic bounds."""
    clock = _ManualClock(600.0)
    nodes: list[MilestoneNode] = []
    for i in range(12):
        nid = f"M{i:02d}_" + ("x" * 60)  # 64 chars
        nodes.append(
            MilestoneNode(
                id=nid,
                title="T" * 100,
                role="smelter",
                zone="zone_" + ("z" * 59),
                status="DEGRADED" if i < 6 else ("BLOCKED" if i < 9 else "DONE"),
                degraded_reason="R" * 120 if i < 6 else None,
            )
        )
    reconciler = MilestoneDagReconciler(nodes, goal="G" * 200, dag_version=99, clock=clock)
    agents = [
        AgentSummary(id=f"agent_{i}_" + ("a" * 30), role="smelter", owned_entities=i)
        for i in range(8)
    ]
    tel = _make_telemetry(
        tick=999_999,
        produced_total={f"very-long-item-name-{i}": 100000 + i for i in range(10)},
        agents=agents,
    )
    alerts = [
        {
            "incident_type": "SECTOR_ATTACKED",
            "zone": "zone_" + ("q" * 59),
            "entity_name": "stone-furnace-" + ("e" * 50),
        }
        for _ in range(6)
    ]
    packet = reconciler.build_escalation_if_needed(
        tel,
        active_alerts=alerts,
        worker_escalations=["W" * 200, "E" * 200],
    )
    assert packet is not None
    raw_bytes = len(json.dumps(packet.model_dump(), separators=(",", ":")).encode("utf-8"))
    assert packet.digest_bytes == raw_bytes
    assert packet.digest_bytes < 1536

    # DagSnapshot Pydantic bounds checks
    with pytest.raises(ValidationError):
        DagSnapshot(dag_version=-1)
    with pytest.raises(ValidationError):
        DagSnapshot(tick=-5)
    with pytest.raises(ValidationError):
        DagSnapshot(coordinator_llm_calls=-1)
    with pytest.raises(ValidationError):
        DagSnapshot(goal="x" * 501)
    with pytest.raises(ValidationError):
        DagSnapshot(nodes=[MilestoneNode(id=f"N{i}") for i in range(257)])
    with pytest.raises(ValidationError):
        DagSnapshot(
            patch_history=[
                {
                    "dag_version": i + 1,
                    "base_dag_version": i,
                    "scope": "s",
                    "reason": "r",
                    "author": "a",
                    "op_count": 1,
                    "summary": "sum",
                    "applied_ts_ms": 1,
                }
                for i in range(51)
            ]
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_gemini_worker_schema_casing_error_handling_and_advisory_guard() -> None:
    """Verify lowercase JSON Schema 2020-12 types, missing directive_id guard, LLM error backoff, and advisory tool filter."""
    mod = _load_gemini_swarm_module()

    # 1. All WORKER_TOOL_SCHEMAS types are lowercase JSON Schema 2020-12 types
    valid_types = {"object", "number", "string", "integer", "boolean", "array"}

    def _assert_lowercase_types(schema_obj: Any) -> None:
        if isinstance(schema_obj, dict):
            if "type" in schema_obj and not isinstance(schema_obj["type"], dict):
                assert schema_obj["type"] in valid_types, f"Non-lowercase schema type: {schema_obj['type']!r}"
            for v in schema_obj.values():
                _assert_lowercase_types(v)
        elif isinstance(schema_obj, list):
            for item in schema_obj:
                _assert_lowercase_types(item)

    for tool_schema in mod.WORKER_TOOL_SCHEMAS:
        _assert_lowercase_types(tool_schema["parameters"])

    class _MinimalClient:
        def __init__(self) -> None:
            self.actions: list[tuple[str, dict[str, Any]]] = []
            self.thoughts: list[str] = []

        async def get_state(self, _agent_id: str) -> dict[str, Any]:
            return {"position": {"x": 0.0, "y": 0.0}, "inventory": {"stone-furnace": 1}, "paused": False}

        async def set_thought(self, _agent_id: str, thought: str) -> dict[str, Any]:
            self.thoughts.append(thought)
            return {"thought": thought}

        async def call_action(self, _agent_id: str, action: str, params: dict[str, Any]) -> dict[str, Any]:
            self.actions.append((action, params))
            return {"ok": True, "data": {"status": "completed"}}

    client = _MinimalClient()
    milestone = MilestoneNode(id="M1_iron_smelt", title="Iron", role="smelter", zone="iron-patch")

    # 2. Missing directive_id returns structured INVALID_ARGS instead of raising KeyError
    async def _missing_dir_step(_sys: str, _win: list[dict[str, Any]]) -> dict[str, Any]:
        return {"tool": "acknowledge_directive", "args": {"status": "acknowledged"}}

    worker_dir = mod.GeminiWorkerAgent("iron-1", "smelter", client, error_backoff_s=0.0, step_fn=_missing_dir_step)
    res_dir = await worker_dir.execute_turn(milestone)
    assert res_dir["ok"] is False
    assert res_dir["code"] == "INVALID_ARGS"

    # 3. Non-fatal LLM/API exception returns structured LLM_ERROR with backoff instead of crashing
    async def _failing_llm_step(_sys: str, _win: list[dict[str, Any]]) -> dict[str, Any]:
        raise RuntimeError("Transient Gemini 503 error")

    worker_err = mod.GeminiWorkerAgent("iron-1", "smelter", client, error_backoff_s=0.01, step_fn=_failing_llm_step)
    res_err = await worker_err.execute_turn(milestone)
    assert res_err["ok"] is False
    assert res_err["code"] == "LLM_ERROR"
    assert res_err["backoff_s"] >= 0.01

    # 4. Advisory tool filter prevents wasting starter stone-furnace/burner-mining-drill before smelter setup
    async def _place_step(_sys: str, _win: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "tool": "place_entity",
            "args": {"name": "stone-furnace", "x": 1.0, "y": 1.0, "thought": "Placing early"},
        }

    worker_adv = mod.GeminiWorkerAgent("iron-1", "smelter", client, error_backoff_s=0.0, step_fn=_place_step)
    res_adv = await worker_adv.execute_turn(milestone, allowed_tools=mod.ADVISORY_WORKER_TOOLS)
    assert res_adv["ok"] is True
    assert res_adv["blocked_tool"] == "place_entity"
    assert client.actions == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_coordinator_llm_error_backoff_and_rebuild_site_fallback() -> None:
    """Coordinator LLM failures fall back to heuristic or respect >= 5s backoff; _rebuild_iron_furnace uses iron_agent_id."""
    mod = _load_gemini_swarm_module()
    clock = _ManualClock(1000.0)
    runner = mod.GeminiSwarmRunner(mode="heuristic", clock=clock)

    # Force M1_iron_smelt into DEGRADED without heuristic-recoverable nodes by using an escalation on custom node
    calls = {"n": 0}

    class _FailingCoord:
        async def propose_patch(self, _packet: Any, _reconciler: Any) -> Any:
            calls["n"] += 1
            raise RuntimeError("Gemini quota exhausted")

    runner._coord_llm = _FailingCoord()
    runner.reconciler = MilestoneDagReconciler(
        [MilestoneNode(id="M_custom", status="READY")],
        dag_version=1,
        clock=clock,
    )

    class _StubClient:
        def __init__(self) -> None:
            self.published: list[Any] = []
            self.placed: list[tuple[str, float, float]] = []

        async def get_telemetry(self, *, fresh: bool = True) -> dict[str, Any]:
            return _make_telemetry(tick=200, agents=[AgentSummary(id="copper-1", role="smelter")]).model_dump()

        async def publish_dag_snapshot(self, snap: Any) -> dict[str, Any]:
            self.published.append(snap)
            return snap.model_dump()

        async def get_state(self, _agent_id: str) -> dict[str, Any]:
            return {"paused": False, "inventory": {"stone-furnace": 1}, "pending_directives": []}

        def agent(self, agent_id: str) -> Any:
            parent = self

            class _Bot:
                async def move_to(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                    return {"ok": True}

                async def place_entity(self, name: str, x: float, y: float, **_kw: Any) -> dict[str, Any]:
                    parent.placed.append((f"{agent_id}:{name}", x, y))
                    return {"data": {"unit_number": 77}}

                async def insert_items(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                    return {"ok": True}

                async def say(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                    return {"ok": True}

            return _Bot()

    stub = _StubClient()

    # 1. Trigger worker_escalation repeatedly within 5 seconds -> Coordinator LLM called only ONCE!
    runner.state.worker_escalations.append("worker stuck")
    await runner._reconcile_and_escalate(stub, fresh=True)
    assert calls["n"] == 1

    clock.advance(2.0)
    runner.state.worker_escalations.append("worker stuck")
    await runner._reconcile_and_escalate(stub, fresh=True)
    assert calls["n"] == 1  # Throttled!

    clock.advance(3.5)
    runner.state.worker_escalations.append("worker stuck")
    await runner._reconcile_and_escalate(stub, fresh=True)
    assert calls["n"] == 2  # Retried after >= 5.0s backoff!

    # 2. _rebuild_iron_furnace works even when another agent (copper-1) wins the cost-bid
    runner.state.iron_agent_id = "iron-1"
    runner.state.sites["iron-1"] = {"furnace_pos": (12.0, -4.0), "furnace_unit": 10}
    await runner._rebuild_iron_furnace(stub, "copper-1")
    assert stub.placed == [("copper-1:stone-furnace", 12.0, -4.0)]
    assert runner.state.sites["iron-1"]["furnace_unit"] == 77


@pytest.mark.unit
@pytest.mark.asyncio
async def test_swarm_runner_cleans_up_on_cancel_and_surfaces_worker_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    """SwarmRunner.run() cleans up spawned agents/reservations on CancelledError and surfaces worker crashes immediately."""
    mod = _load_gemini_swarm_module()

    class _FakeClient:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            self.spawned: set[str] = set()
            self.reservations: list[dict[str, Any]] = [
                {"reservation_id": "res-1", "agent_id": "iron-1"}
            ]
            self.removed: list[str] = []
            self.released: list[str] = []

        async def __aenter__(self) -> _FakeClient:
            return self

        async def __aexit__(self, *_a: Any) -> None:
            return None

        async def get_health(self) -> dict[str, Any]:
            return {"run_id": "test-run"}

        async def list_reservations(self) -> list[dict[str, Any]]:
            return list(self.reservations)

        async def release_reservation(self, rid: str) -> dict[str, Any]:
            self.released.append(rid)
            self.reservations = [r for r in self.reservations if r["reservation_id"] != rid]
            return {"ok": True}

        async def list_agents(self) -> list[dict[str, Any]]:
            return [{"id": aid} for aid in sorted(self.spawned)]

        async def spawn_agent(self, agent_id: str, **_kw: Any) -> dict[str, Any]:
            self.spawned.add(agent_id)
            return {"id": agent_id}

        async def remove_agent(self, agent_id: str) -> dict[str, Any]:
            self.removed.append(agent_id)
            self.spawned.discard(agent_id)
            return {"ok": True}

        async def say(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def get_telemetry(self, *, fresh: bool = True) -> dict[str, Any]:
            return _make_telemetry(tick=100).model_dump()

        async def publish_dag_snapshot(self, snap: Any) -> dict[str, Any]:
            return snap.model_dump()

        async def stream_events(self) -> Any:
            while True:
                await asyncio.sleep(10.0)
                yield {}

    # Case 1: CancelledError (Ctrl+C) runs _cleanup_swarm and removes all spawned agents & reservations
    client_cancel = _FakeClient()
    monkeypatch.setattr(mod, "FactorioAgentClient", lambda *_a, **_kw: client_cancel)

    runner1 = mod.GeminiSwarmRunner(mode="heuristic", duration=60.0)

    async def _idle_worker(*_a: Any, **_kw: Any) -> None:
        await asyncio.sleep(60.0)

    monkeypatch.setattr(runner1, "_worker_loop", _idle_worker)

    run_task = asyncio.create_task(runner1.run())
    await asyncio.sleep(0.05)
    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run_task

    assert client_cancel.spawned == set()
    assert set(client_cancel.removed) == set(mod.SWARM_AGENT_IDS)
    assert "res-1" in client_cancel.released

    # Case 2: Unexpected worker crash surfaces immediately (does not hang for 60s) and still cleans up
    client_crash = _FakeClient()
    monkeypatch.setattr(mod, "FactorioAgentClient", lambda *_a, **_kw: client_crash)
    runner2 = mod.GeminiSwarmRunner(mode="heuristic", duration=60.0)

    async def _crashing_worker(_client: Any, agent_id: str, *_a: Any) -> None:
        if agent_id == "iron-1":
            raise ValueError("Simulated unexpected worker bug")
        await asyncio.sleep(60.0)

    monkeypatch.setattr(runner2, "_worker_loop", _crashing_worker)

    with pytest.raises(RuntimeError, match="worker-iron-1"):
        await asyncio.wait_for(runner2.run(), timeout=5.0)
    assert client_crash.spawned == set()
    assert set(client_crash.removed) == set(mod.SWARM_AGENT_IDS)
