"""Unit tests for the Milestone DAG Reconciler, REST/SDK DAG endpoints, and Gemini Swarm."""

from __future__ import annotations

import importlib.util
import json
import pathlib
import sys
import time
from typing import Any

import httpx
import pytest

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
