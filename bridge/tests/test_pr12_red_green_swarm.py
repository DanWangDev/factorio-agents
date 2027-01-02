"""PR-12 unit tests: Red+Green Science DAG, craft_tree chunking/timeouts, tool schema parity, watchdog lock, RuntimeBlocker, and SwarmPreset."""

from __future__ import annotations

import asyncio
import importlib.util
import pathlib
import sys
from typing import Any, get_args

import pytest

from factorio_bridge import FactorioApiError, MilestoneDagReconciler
from factorio_bridge.broker import SWARM_DEFAULT_AGENT_IDS, FactorioBroker, RunLogger
from factorio_bridge.models import (
    ResetAndRunMacroRequest,
    SwarmControlUpdateRequest,
    SwarmLaunchRequest,
    SwarmPreset,
)
from factorio_bridge.rcon_client import PriorityRconClient, RconConfig

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load_gemini_swarm_module() -> Any:
    path = REPO_ROOT / "examples" / "gemini_swarm.py"
    spec = importlib.util.spec_from_file_location("gemini_swarm_pr12", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.unit
def test_swarm_preset_includes_green_science_and_control_runner_state() -> None:
    presets = set(get_args(SwarmPreset))
    assert "green_science" in presets
    assert {"smelting", "steam_power", "red_science", "automation", "green_science"} <= presets

    launch_req = SwarmLaunchRequest(preset="green_science", mode="heuristic", duration_s=540.0)
    assert launch_req.preset == "green_science"

    macro_req = ResetAndRunMacroRequest(seed=424242, preset="green_science", mode="heuristic", duration_s=540.0)
    assert macro_req.preset == "green_science"

    ctrl_req = SwarmControlUpdateRequest(
        preset="green_science",
        mode="auto",
        effective_policy_mode="heuristic",
        runner_state="running",
    )
    assert ctrl_req.runner_state == "running"
    assert ctrl_req.effective_policy_mode == "heuristic"


@pytest.mark.unit
def test_worker_tool_schemas_cover_advisory_tools_and_full_parity() -> None:
    mod = _load_gemini_swarm_module()
    schema_names = {s["name"] for s in mod.WORKER_TOOL_SCHEMAS}
    assert mod.ADVISORY_WORKER_TOOLS <= schema_names, (
        f"Missing advisory worker tools from WORKER_TOOL_SCHEMAS: {mod.ADVISORY_WORKER_TOOLS - schema_names}"
    )
    expected_new_tools = {
        "message_agent",
        "craft_item",
        "take_items",
        "set_recipe",
        "set_research",
        "rotate_entity",
        "inspect_entity",
        "scan_entities",
        "get_recipes",
        "get_technologies",
    }
    assert expected_new_tools <= schema_names


@pytest.mark.unit
def test_coord_opening_announcement_never_clips_mid_word() -> None:
    mod = _load_gemini_swarm_module()
    long_goal = (
        "Build planned base with five districts, 1.8 MW steam power strip, four powered labs, "
        "six assembling machines, and continuous Red plus Green Science automation"
    )
    msg = mod._format_coord_opening("heuristic", "green_science", long_goal)
    assert len(msg) <= 115
    assert msg.endswith("...")
    # Word immediately before '...' must be a complete token from long_goal
    body = msg[:-3].split(": ", 1)[1]
    last_word = body.split()[-1]
    assert last_word in {w.strip(".,;:-") for w in long_goal.split()}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_craft_tree_dynamic_chunking_and_timeout_scaling_for_red_and_green_science() -> None:
    mod = _load_gemini_swarm_module()

    class _RecordingCraftHandle:
        def __init__(self, inv: dict[str, int]) -> None:
            self.inv = dict(inv)
            self.calls: list[tuple[str, int, float]] = []

        async def get_state(self) -> dict[str, Any]:
            return {"inventory": dict(self.inv)}

        async def get_recipes(self, **_kw: Any) -> dict[str, Any]:
            return {"data": {"recipes": []}}

        async def craft_item(
            self,
            recipe: str,
            *,
            count: int = 1,
            timeout_s: float = 20.0,
            **_kw: Any,
        ) -> dict[str, Any]:
            out_amt, ings = mod._BUILTIN_RECIPES[recipe]
            for iname, iamt in ings:
                need = iamt * count
                assert self.inv.get(iname, 0) >= need, f"Missing {iname}: {self.inv.get(iname, 0)} < {need}"
                self.inv[iname] -= need
            self.inv[recipe] = self.inv.get(recipe, 0) + (out_amt * count)
            self.calls.append((recipe, count, float(timeout_s)))
            return {"ok": True}

    # 1. 10x automation-science-pack (energy_s = 5.0 -> max chunk = 4 -> chunks 4, 4, 2)
    red_handle = _RecordingCraftHandle({"iron-plate": 20, "copper-plate": 10})
    red_totals = await mod.craft_tree(red_handle, "automation-science-pack", 10, timeout_s=30.0)
    assert red_totals["automation-science-pack"] == 10
    assert red_handle.inv["automation-science-pack"] == 10
    red_calls = [(cnt, t_s) for rec, cnt, t_s in red_handle.calls if rec == "automation-science-pack"]
    assert [cnt for cnt, _ in red_calls] == [4, 4, 2]
    for cnt, t_s in red_calls:
        assert cnt * 5.0 <= 20.0
        assert t_s >= cnt * 5.0 * 1.5 + 25.0

    # 2. 10x logistic-science-pack (energy_s = 6.0 -> max chunk = 3 -> chunks 3, 3, 3, 1)
    # 10 green science = 10 inserter (40 iron, 15 copper) + 10 transport-belt (5 crafts = 15 iron) = 55 iron, 15 copper
    green_handle = _RecordingCraftHandle({"iron-plate": 55, "copper-plate": 15})
    green_totals = await mod.craft_tree(green_handle, "logistic-science-pack", 10, timeout_s=30.0)
    assert green_totals["logistic-science-pack"] == 10
    assert green_handle.inv["logistic-science-pack"] == 10
    green_calls = [(cnt, t_s) for rec, cnt, t_s in green_handle.calls if rec == "logistic-science-pack"]
    assert [cnt for cnt, _ in green_calls] == [3, 3, 3, 1]
    for cnt, t_s in green_calls:
        assert cnt * 6.0 <= 20.0
        assert t_s >= cnt * 6.0 * 1.5 + 25.0


@pytest.mark.unit
def test_green_science_pipelined_7_node_dag_topology_and_entity_rules() -> None:
    mod = _load_gemini_swarm_module()
    nodes = mod.build_initial_swarm_nodes("Red + Green Science", preset="green_science")
    assert len(nodes) == 7

    reconciler = MilestoneDagReconciler(nodes, goal="Red + Green Science")
    snap = reconciler.snapshot(preset="green_science", mode="heuristic", runner_state="running")
    node_ids = [n.id for n in snap.nodes]
    assert node_ids == [
        "M0_recon",
        "M1a_iron_bootstrap",
        "M2a_copper_bootstrap",
        "M3_steam_power_grid",
        "M4_labs_and_automation",
        "M5_automated_red_and_green_unlock",
        "M6_automated_green_science_and_dual_lab",
    ]

    m1a = reconciler.get_node("M1a_iron_bootstrap")
    m2a = reconciler.get_node("M2a_copper_bootstrap")
    m3 = reconciler.get_node("M3_steam_power_grid")
    m4 = reconciler.get_node("M4_labs_and_automation")
    m5 = reconciler.get_node("M5_automated_red_and_green_unlock")
    m6 = reconciler.get_node("M6_automated_green_science_and_dual_lab")
    assert m1a is not None and m1a.done_rule.min_value == 50
    assert m2a is not None and m2a.done_rule.min_value == 20
    assert m3 is not None and set(m3.depends_on) == {"M1a_iron_bootstrap", "M2a_copper_bootstrap"}
    assert m3.invariant_rule is not None and m3.invariant_rule.kind == "electric_connectivity"

    # Verify DoneRule.entity_names rules on M3, M4, M5, M6
    assert m3 is not None and any(
        sr.kind == "owned_entities" and sr.entity_names == ["steam-engine"] and sr.min_value == 2
        for sr in m3.done_rule.sub_rules
    )
    assert m4 is not None and any(
        sr.kind == "owned_entities" and sr.entity_names == ["lab"] and sr.min_value == 4
        for sr in m4.done_rule.sub_rules
    )
    assert m5 is not None and any(
        sr.kind == "owned_entities" and sr.entity_names == ["assembling-machine-1"] and sr.min_value == 2
        for sr in m5.done_rule.sub_rules
    )
    assert m6 is not None and any(
        sr.kind == "owned_entities" and sr.entity_names == ["assembling-machine-1"] and sr.min_value == 6
        for sr in m6.done_rule.sub_rules
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_watchdog_lock_synchronization_path_backoff_and_runtime_blocker() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")

    # 1. Per-agent asyncio.Lock prevents concurrent worker + watchdog overlap
    in_flight = 0
    max_overlap = 0
    events: list[str] = []

    class _SyncClient:
        async def cancel_task(self, _aid: str, **_kw: Any) -> dict[str, Any]:
            nonlocal in_flight, max_overlap
            in_flight += 1
            max_overlap = max(max_overlap, in_flight)
            events.append("watchdog_start")
            await asyncio.sleep(0.03)
            events.append("watchdog_end")
            in_flight -= 1
            return {"ok": True}

        async def get_state(self, _aid: str) -> dict[str, Any]:
            return {"position": {"x": 5.0, "y": 5.0}}

        async def move_to(self, _aid: str, _x: float, _y: float, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def publish_dag_snapshot(self, snap: Any) -> dict[str, Any]:
            return snap.model_dump() if hasattr(snap, "model_dump") else dict(snap)

        async def update_swarm_control(self, **_kw: Any) -> dict[str, Any]:
            return {}

    sync_client = _SyncClient()
    lock = runner._agent_lock("iron-1")

    async def _worker_step() -> None:
        nonlocal in_flight, max_overlap
        async with lock:
            in_flight += 1
            max_overlap = max(max_overlap, in_flight)
            events.append("worker_start")
            await asyncio.sleep(0.03)
            events.append("worker_end")
            in_flight -= 1

    await asyncio.gather(
        _worker_step(),
        runner.watchdog.recover_bot(sync_client, "iron-1", lock=lock),
    )
    assert max_overlap == 1, f"Worker and watchdog overlapped! events={events}"

    # 2. Exponential backoff on repeated PATH_NOT_FOUND: 1.0 -> 2.0 -> 4.0 -> 4.0
    assert runner._next_path_backoff_s("iron-1") == 1.0
    assert runner._next_path_backoff_s("iron-1") == 2.0
    assert runner._next_path_backoff_s("iron-1") == 4.0
    assert runner._next_path_backoff_s("iron-1") == 4.0
    runner._clear_path_backoff("iron-1")
    assert runner._next_path_backoff_s("iron-1") == 1.0

    # 3. RuntimeBlocker attaches, increments retry_count, and clears cleanly
    await runner._set_node_blocker(sync_client, "M1a_iron_bootstrap", "PATH_NOT_FOUND", "Blocked by trees", agent_id="iron-1")
    node = runner.reconciler.get_node("M1a_iron_bootstrap")
    assert node is not None and node.blocker is not None
    assert node.blocker.code == "PATH_NOT_FOUND"
    assert node.blocker.retry_count == 1

    await runner._set_node_blocker(sync_client, "M1a_iron_bootstrap", "PATH_NOT_FOUND", "Still blocked", agent_id="iron-1")
    assert node.blocker is not None and node.blocker.retry_count == 2

    await runner._clear_node_blocker(sync_client, "M1a_iron_bootstrap")
    assert node.blocker is None

    # 4. Gemini ClientError fallback updates effective_policy_mode="heuristic"
    control_updates: list[dict[str, Any]] = []

    class _CtrlClient(_SyncClient):
        async def update_swarm_control(self, **kw: Any) -> dict[str, Any]:
            control_updates.append(kw)
            return kw

    ctrl_client = _CtrlClient()
    await runner._handle_llm_client_failure(
        ctrl_client,
        "iron-1",
        "M1a_iron_bootstrap",
        "ClientError",
        "403 API key invalid",
    )
    assert runner._effective_policy_mode == "heuristic"
    assert control_updates and control_updates[-1]["effective_policy_mode"] == "heuristic"
    assert control_updates[-1]["llm_frozen"] is True
    assert node.blocker is not None and node.blocker.code == "ClientError"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_llm_client_failure_not_unfrozen_by_poll_control_plane_or_ws_listener() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    runner._effective_policy_mode = "gemini"
    runner.state.llm_frozen = False

    control_state: dict[str, Any] = {
        "goal": runner.goal,
        "goal_version": 1,
        "policy_mode": "gemini",
        "effective_policy_mode": "gemini",
        "llm_frozen": False,
    }
    updates: list[dict[str, Any]] = []

    class _ControlPlaneClient:
        async def publish_dag_snapshot(self, snap: Any) -> dict[str, Any]:
            return snap.model_dump() if hasattr(snap, "model_dump") else dict(snap)

        async def update_swarm_control(self, **kw: Any) -> dict[str, Any]:
            updates.append(dict(kw))
            control_state.update(kw)
            return dict(control_state)

        async def get_swarm_control(self) -> dict[str, Any]:
            return dict(control_state)

        async def list_swarm_commands(self, **_kw: Any) -> list[dict[str, Any]]:
            return []

        async def stream_events(self) -> Any:
            # 1. Stale/racing event arriving with policy_mode="gemini", llm_frozen=False
            yield {
                "seq": 1,
                "kind": "control",
                "payload": {
                    "action": "swarm_control_updated",
                    "control": {
                        "policy_mode": "gemini",
                        "effective_policy_mode": "gemini",
                        "llm_frozen": False,
                    },
                },
            }
            # 2. Updated control event reflecting fallback
            yield {
                "seq": 2,
                "kind": "control",
                "payload": {
                    "action": "swarm_control_updated",
                    "control": dict(control_state),
                },
            }

    client = _ControlPlaneClient()
    await runner._handle_llm_client_failure(
        client,
        "iron-1",
        "M1a_iron_bootstrap",
        "ClientError",
        "403 API key invalid",
    )
    assert updates and updates[-1]["effective_policy_mode"] == "heuristic"
    assert updates[-1]["llm_frozen"] is True
    assert runner._is_llm_effectively_frozen() is True

    # Polling control plane (even if a stale response had llm_frozen=False) must NOT unfreeze LLM
    await runner._poll_control_plane(client)
    assert runner.state.llm_frozen is True
    assert runner._is_llm_effectively_frozen() is True

    control_state["llm_frozen"] = False
    control_state["effective_policy_mode"] = "gemini"
    await runner._poll_control_plane(client)
    assert runner.state.llm_frozen is True
    assert runner._is_llm_effectively_frozen() is True

    # WS listener events with policy_mode="gemini" and llm_frozen=False must NOT unfreeze LLM
    await runner._ws_listener(client)
    assert runner.state.llm_frozen is True
    assert runner._is_llm_effectively_frozen() is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_refresh_electric_connectivity_reports_none_for_disconnected_second_steam_engine() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    runner.state.spawned_specialists.add("power-1")
    runner.state.power_site = {
        "steam_engine_units": [101, 102],
        "pole_unit": 201,
        "science_pole_unit": 202,
    }

    net_map: dict[int, int | None] = {101: 7, 102: None, 201: 7, 202: 7}

    class _InspectClient:
        async def inspect_entity(self, _agent_id: str, *, unit_number: int) -> dict[str, Any]:
            return {"data": {"unit_number": unit_number, "electric_network_id": net_map.get(unit_number)}}

    client = _InspectClient()

    # 1 connected + 1 disconnected steam engine MUST report None (not mask with 7)
    await runner._refresh_electric_connectivity(client)
    assert runner.state.electric_connectivity["steam_engine"] is None
    assert runner.state.electric_connectivity["power_pole"] == 7
    assert runner.state.electric_connectivity["science_pole"] == 7

    # 2 steam engines on mismatched networks MUST also report None
    net_map[102] = 8
    await runner._refresh_electric_connectivity(client)
    assert runner.state.electric_connectivity["steam_engine"] is None

    # Both steam engines on the SAME electric network reports that network ID
    net_map[102] = 7
    await runner._refresh_electric_connectivity(client)
    assert runner.state.electric_connectivity["steam_engine"] == 7


@pytest.mark.unit
@pytest.mark.asyncio
async def test_coordinator_llm_fallback_syncs_effective_policy_mode_and_llm_frozen() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    runner.mode = "gemini"
    runner._effective_policy_mode = "gemini"
    runner.state.llm_frozen = False

    async def _failing_generate(_sys: str, _usr: str) -> str:
        raise RuntimeError("403 PERMISSION_DENIED: invalid API key")

    coord = mod.GeminiCoordinatorPolicy(generate_fn=_failing_generate)
    runner._coord_llm = coord

    published: list[Any] = []
    control_updates: list[dict[str, Any]] = []

    class _StubCoordClient:
        async def get_telemetry(self, *, fresh: bool = True) -> dict[str, Any]:
            return {
                "tick": 500,
                "agents": [{"id": "iron-1", "role": "smelter"}],
                "reservations": [],
                "power": {"production_watts": 0.0},
                "production": {"items_produced_total": {}},
            }

        async def publish_dag_snapshot(self, snap: Any) -> dict[str, Any]:
            published.append(snap)
            return snap.model_dump() if hasattr(snap, "model_dump") else dict(snap)

        async def update_swarm_control(self, **kw: Any) -> dict[str, Any]:
            control_updates.append(dict(kw))
            return kw

        async def say(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def message_agent(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

    client = _StubCoordClient()
    runner.state.worker_escalations.append("iron-1/M1a_iron_bootstrap: PATH_BLOCKED")
    await runner._reconcile_and_escalate(client, fresh=True)

    assert coord.last_call_failed is True
    assert coord.last_error_code == "RuntimeError"
    assert coord.last_error_message is not None and "403" in coord.last_error_message
    assert runner._effective_policy_mode == "heuristic"
    assert runner.state.llm_frozen is True
    assert runner._is_llm_effectively_frozen() is True
    assert control_updates and control_updates[-1]["effective_policy_mode"] == "heuristic"
    assert control_updates[-1]["llm_frozen"] is True
    assert published and published[-1].mode == "heuristic"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_broker_update_swarm_control_runner_state_authority(tmp_path: pathlib.Path) -> None:
    rcon = PriorityRconClient(RconConfig("127.0.0.1", 1, "secret", timeout_s=0.5))
    broker = FactorioBroker(rcon, RunLogger(tmp_path / "runs"))

    # 1. No broker-managed subprocess active -> runner_state updates _swarm_state
    ctrl = await broker.update_swarm_control(SwarmControlUpdateRequest(runner_state="running"))
    assert broker._swarm_state == "running"
    assert ctrl.runner_state == "running"
    assert broker.get_swarm_control().runner_state == "running"

    # 2. Exited subprocess (returncode != None) -> runner_state still updates _swarm_state
    class _StubProc:
        def __init__(self, returncode: int | None) -> None:
            self.returncode = returncode

    broker._swarm_proc = _StubProc(returncode=0)  # type: ignore[assignment]
    ctrl = await broker.update_swarm_control(SwarmControlUpdateRequest(runner_state="completed"))
    assert broker._swarm_state == "completed"
    assert ctrl.runner_state == "completed"

    # 3. Active broker-managed subprocess (returncode is None) -> authoritative _swarm_state is preserved
    broker._swarm_state = "running"
    broker._swarm_proc = _StubProc(returncode=None)  # type: ignore[assignment]
    ctrl = await broker.update_swarm_control(
        SwarmControlUpdateRequest(runner_state="idle", effective_policy_mode="heuristic"),
    )
    assert broker._swarm_state == "running"
    assert ctrl.runner_state == "running"
    assert broker.get_swarm_control().runner_state == "running"
    assert ctrl.effective_policy_mode == "heuristic"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_refresh_electric_connectivity_preserves_state_on_agent_paused() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    runner.state.spawned_specialists.add("power-1")
    runner.state.power_site = {
        "steam_engine_units": [101, 102],
        "pole_unit": 201,
        "science_pole_unit": 202,
    }
    runner.state.labs = [{"unit_number": 301, "pos": (4.5, 16.5)}]
    runner.state.assemblers = [{"unit_number": 401, "pos": (4.5, 21.5)}]

    # Seed existing known-good electric connectivity
    runner.state.electric_connectivity = {
        "steam_engine": 7,
        "power_pole": 7,
        "science_pole": 7,
        "lab_anchor": 7,
        "assembler_anchor": 7,
    }

    # 1. All agents paused -> MUST preserve existing electric_connectivity (never clobber with None)
    class _AllPausedInspectClient:
        async def inspect_entity(self, agent_id: str, *, unit_number: int) -> dict[str, Any]:
            raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message=f"{agent_id} is paused (unit {unit_number})")

    await runner._refresh_electric_connectivity(_AllPausedInspectClient())
    assert runner.state.electric_connectivity == {
        "steam_engine": 7,
        "power_pole": 7,
        "science_pole": 7,
        "lab_anchor": 7,
        "assembler_anchor": 7,
    }

    # 2. Primary inspector (power-1) paused, fallback unpaused agent (coord-1) succeeds -> updates cleanly
    seen_agents: list[str] = []

    class _FallbackInspectClient:
        async def inspect_entity(self, agent_id: str, *, unit_number: int) -> dict[str, Any]:
            seen_agents.append(agent_id)
            if agent_id == "power-1":
                raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="power-1 paused")
            return {"data": {"unit_number": unit_number, "electric_network_id": 11}}

    await runner._refresh_electric_connectivity(_FallbackInspectClient())
    assert "power-1" in seen_agents
    assert "coord-1" in seen_agents
    assert runner.state.electric_connectivity == {
        "steam_engine": 11,
        "power_pole": 11,
        "science_pole": 11,
        "lab_anchor": 11,
        "assembler_anchor": 11,
    }


@pytest.mark.unit
@pytest.mark.asyncio
async def test_ensure_assemblers_built_and_run_recon_do_not_swallow_agent_paused() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")

    # 1. _ensure_assemblers_built MUST re-raise AGENT_PAUSED on set_recipe instead of swallowing it
    runner.state.assemblers = [{"unit_number": 501, "pos": (4.5, 21.5), "slot": 0}]

    class _PausedRecipeBot:
        async def get_state(self) -> dict[str, Any]:
            return {"paused": False, "position": {"x": 4.5, "y": 21.5}, "inventory": {}}

        async def move_to(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def set_recipe(self, **_kw: Any) -> dict[str, Any]:
            raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="builder-1 paused")

    class _PausedRecipeClient:
        def __init__(self) -> None:
            self._bot = _PausedRecipeBot()

        def agent(self, _aid: str) -> _PausedRecipeBot:
            return self._bot

        async def get_state(self, _aid: str) -> dict[str, Any]:
            return await self._bot.get_state()

        async def move_to(self, _aid: str, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

    with pytest.raises(FactorioApiError) as exc_info:
        await runner._ensure_assemblers_built(_PausedRecipeClient(), "builder-1", ["copper-cable"])
    assert exc_info.value.code == "AGENT_PAUSED"
    assert runner.state.assemblers[0].get("recipe") is None

    # 2. _run_recon MUST re-raise AGENT_PAUSED during Depot placement instead of marking M0_recon done with depot=None
    runner2 = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")

    class _PausedScoutBot:
        async def say(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def get_state(self) -> dict[str, Any]:
            return {"paused": False, "position": {"x": 0.0, "y": 0.0}, "inventory": {"wood": 10}}

        async def scan_resources(self, *, resource: str | None = None, **_kw: Any) -> dict[str, Any]:
            offsets = {"coal": (10.0, 0.0), "iron-ore": (-10.0, 0.0), "copper-ore": (0.0, 10.0), "stone": (0.0, -10.0)}
            cx, cy = offsets.get(resource or "coal", (10.0, 0.0))
            return {
                "data": {
                    "patches": [
                        {
                            "resource": resource or "coal",
                            "center": {"x": cx, "y": cy},
                            "nearest_tile": {"x": cx, "y": cy},
                            "bounds": {"min_x": cx - 2.0, "max_x": cx + 2.0, "min_y": cy - 2.0, "max_y": cy + 2.0},
                            "tile_count": 25,
                            "distance": 10.0,
                            "total_amount": 50000,
                        }
                    ]
                }
            }

        async def scan_buildable_area(self, **_kw: Any) -> dict[str, Any]:
            return {"data": {"parcels": []}}

        async def add_chart_tag(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def get_recipes(self, **_kw: Any) -> dict[str, Any]:
            return {"data": {"recipes": []}}

        async def craft_item(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="scout-1 paused during depot craft")

    class _PausedScoutClient:
        def __init__(self) -> None:
            self._bot = _PausedScoutBot()

        def agent(self, _aid: str) -> _PausedScoutBot:
            return self._bot

        async def get_state(self, _aid: str) -> dict[str, Any]:
            return await self._bot.get_state()

        async def scan_resources(self, _aid: str, *, resource: str | None = None, **_kw: Any) -> dict[str, Any]:
            return await self._bot.scan_resources(resource=resource, **_kw)

        async def scan_water_edges(self, _aid: str, **_kw: Any) -> dict[str, Any]:
            return {
                "data": {
                    "placements": [
                        {
                            "position": {"x": 0.0, "y": -20.0},
                            "direction": "south",
                            "land_position": {"x": 0.0, "y": -19.0},
                            "output_position": {"x": 0.0, "y": -19.0},
                            "distance": 20.0,
                        }
                    ]
                }
            }

        async def create_reservation(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"reservation": {"reservation_id": "res-1"}}

    with pytest.raises(FactorioApiError) as recon_exc:
        await runner2._run_recon(_PausedScoutClient())
    assert recon_exc.value.code == "AGENT_PAUSED"
    assert runner2.state.depot is None
    m0 = runner2.reconciler.get_node("M0_recon")
    assert m0 is not None and m0.status != "DONE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_llm_error_attributes_lab_reuse_and_broker_agent_id_parity() -> None:
    mod = _load_gemini_swarm_module()

    # 1. SWARM_DEFAULT_AGENT_IDS in broker has full parity with ALL_SWARM_AGENT_IDS (including builder-1)
    assert "builder-1" in SWARM_DEFAULT_AGENT_IDS
    assert SWARM_DEFAULT_AGENT_IDS == frozenset(mod.ALL_SWARM_AGENT_IDS)

    # 2. GeminiWorkerAgent.execute_turn populates last_call_failed, last_error_code, last_error_message
    class _WorkerStubClient:
        async def get_state(self, _aid: str) -> dict[str, Any]:
            return {"position": {"x": 0.0, "y": 0.0}, "inventory": {}, "paused": False}

        async def emit_llm_telemetry(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

    async def _boom(_sys: str, _win: list[dict[str, Any]]) -> dict[str, Any]:
        raise RuntimeError("403 PERMISSION_DENIED: synthetic worker failure")

    worker = mod.GeminiWorkerAgent(
        "iron-1",
        "smelter",
        _WorkerStubClient(),
        error_backoff_s=0.0,
        step_fn=_boom,
    )
    node = mod.build_initial_swarm_nodes("Red + Green Science", preset="green_science")[1]
    res = await worker.execute_turn(node)
    assert res["ok"] is False
    assert worker.last_call_failed is True
    assert worker.last_error_code == "RuntimeError"
    assert worker.last_error_message is not None and "403 PERMISSION_DENIED" in worker.last_error_message

    # 3. _claim_and_place_lab skips withdrawal & crafting when agent already holds a lab
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    withdrew = False
    crafted = False

    async def _fail_withdraw(*_a: Any, **_kw: Any) -> None:
        nonlocal withdrew
        withdrew = True
        raise AssertionError("Should not withdraw plates when lab is already in inventory")

    async def _stub_place(*_a: Any, **_kw: Any) -> dict[str, Any]:
        return {"unit_number": 901, "pos": (4.5, 16.5)}

    async def _noop_async(*_a: Any, **_kw: Any) -> dict[str, Any]:
        return {}

    runner._withdraw_plates_for_specialist = _fail_withdraw  # type: ignore[method-assign]
    runner._place_science_building = _stub_place  # type: ignore[method-assign]
    runner._refresh_electric_connectivity = _noop_async  # type: ignore[method-assign]
    runner._reconcile_and_escalate = _noop_async  # type: ignore[method-assign]

    class _LabHolderBot:
        async def get_state(self) -> dict[str, Any]:
            return {"inventory": {"lab": 1}}

        async def craft_item(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            nonlocal crafted
            crafted = True
            raise AssertionError("Should not craft lab when already in inventory")

    class _LabHolderClient:
        def agent(self, _aid: str) -> _LabHolderBot:
            return _LabHolderBot()

    placed = await runner._claim_and_place_lab(_LabHolderClient(), "science-1")
    assert placed is not None and placed["unit_number"] == 901
    assert withdrew is False
    assert crafted is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_recon_wood_gather_pause_reraises_and_leaves_m0_incomplete() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")

    class _PausedWoodScoutBot:
        async def say(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def get_state(self) -> dict[str, Any]:
            return {"paused": False, "position": {"x": 0.0, "y": 0.0}, "inventory": {"wood": 0}}

        async def scan_resources(self, *, resource: str | None = None, **_kw: Any) -> dict[str, Any]:
            offsets = {"coal": (10.0, 0.0), "iron-ore": (-10.0, 0.0), "copper-ore": (0.0, 10.0), "stone": (0.0, -10.0)}
            cx, cy = offsets.get(resource or "coal", (10.0, 0.0))
            return {
                "data": {
                    "patches": [
                        {
                            "resource": resource or "coal",
                            "center": {"x": cx, "y": cy},
                            "nearest_tile": {"x": cx, "y": cy},
                            "bounds": {"min_x": cx - 2.0, "max_x": cx + 2.0, "min_y": cy - 2.0, "max_y": cy + 2.0},
                            "tile_count": 25,
                            "distance": 10.0,
                            "total_amount": 50000,
                        }
                    ]
                }
            }

        async def scan_buildable_area(self, **_kw: Any) -> dict[str, Any]:
            return {"data": {"parcels": []}}

        async def scan_entities(self, **_kw: Any) -> dict[str, Any]:
            return {"data": {"entities": [{"name": "tree-01", "position": {"x": 3.0, "y": 0.0}}]}}

        async def add_chart_tag(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def move_to(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def mine_nearest(self, **_kw: Any) -> dict[str, Any]:
            raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="scout-1 paused chopping tree")

    class _PausedWoodScoutClient:
        def __init__(self) -> None:
            self._bot = _PausedWoodScoutBot()

        def agent(self, _aid: str) -> _PausedWoodScoutBot:
            return self._bot

        async def get_state(self, _aid: str) -> dict[str, Any]:
            return await self._bot.get_state()

        async def move_to(self, _aid: str, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def scan_resources(self, _aid: str, *, resource: str | None = None, **_kw: Any) -> dict[str, Any]:
            return await self._bot.scan_resources(resource=resource, **_kw)

        async def scan_water_edges(self, _aid: str, **_kw: Any) -> dict[str, Any]:
            return {
                "data": {
                    "placements": [
                        {
                            "position": {"x": 0.0, "y": -20.0},
                            "direction": "south",
                            "land_position": {"x": 0.0, "y": -19.0},
                            "output_position": {"x": 0.0, "y": -19.0},
                            "distance": 20.0,
                        }
                    ]
                }
            }

        async def create_reservation(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"reservation": {"reservation_id": "res-1"}}

    with pytest.raises(FactorioApiError) as exc_info:
        await runner._run_recon(_PausedWoodScoutClient())
    assert exc_info.value.code == "AGENT_PAUSED"
    assert runner.state.depot is None
    m0 = runner.reconciler.get_node("M0_recon")
    assert m0 is not None and m0.status != "DONE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_claim_and_place_assembler_tracks_placement_before_recipe_pause() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    # Pre-seed slot 1 so we also verify slot-sorted insertion for slot 0
    runner.state.assemblers = [{"unit_number": 802, "pos": (8.5, 21.5), "slot": 1, "recipe": "iron-gear-wheel"}]

    async def _stub_place(*_a: Any, **_kw: Any) -> dict[str, Any]:
        return {"unit_number": 801, "pos": (4.5, 21.5)}

    runner._place_science_building = _stub_place  # type: ignore[method-assign]

    class _PausedAfterPlaceBot:
        async def get_state(self) -> dict[str, Any]:
            return {"paused": False, "position": {"x": 4.5, "y": 21.5}, "inventory": {"assembling-machine-1": 1}}

        async def move_to(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def set_recipe(self, **_kw: Any) -> dict[str, Any]:
            raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="builder-1 paused setting recipe")

    class _PausedAfterPlaceClient:
        def __init__(self) -> None:
            self._bot = _PausedAfterPlaceBot()

        def agent(self, _aid: str) -> _PausedAfterPlaceBot:
            return self._bot

        async def get_state(self, _aid: str) -> dict[str, Any]:
            return await self._bot.get_state()

        async def move_to(self, _aid: str, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

    with pytest.raises(FactorioApiError) as exc_info:
        await runner._claim_and_place_assembler(
            _PausedAfterPlaceClient(),
            "builder-1",
            target_count=2,
            recipe_for_slot=lambda slot: "copper-cable" if slot == 0 else "iron-gear-wheel",
        )
    assert exc_info.value.code == "AGENT_PAUSED"
    assert [a["slot"] for a in runner.state.assemblers] == [0, 1]
    assert runner.state.assemblers[0]["unit_number"] == 801
    assert runner.state.assemblers[0].get("recipe") is None
    assert 0 not in getattr(runner, "_pending_asm_slots", set())


@pytest.mark.unit
@pytest.mark.asyncio
async def test_count_furnaces_on_ore_falls_back_when_coord_paused() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    runner.state.sites = {"iron": {"furnace_unit": 701, "furnace_pos": (10.0, 10.0)}}
    seen_agents: list[str] = []

    class _FallbackScanClient:
        async def scan_entities(self, agent_id: str, **_kw: Any) -> dict[str, Any]:
            seen_agents.append(agent_id)
            if agent_id == "coord-1":
                raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="coord-1 paused")
            return {"data": {"entities": [{"name": "iron-ore", "position": {"x": 10.0, "y": 10.0}}]}}

    on_ore = await runner._count_furnaces_on_ore(_FallbackScanClient())
    assert on_ore == 1
    assert "coord-1" in seen_agents
    assert "scout-1" in seen_agents


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_recon_pause_safety_water_buildable_stone_and_chart_tags() -> None:
    mod = _load_gemini_swarm_module()

    def _make_recon_client(
        *,
        fail_stage: str | None = None,
        pause_on_tag_index: int | None = None,
    ) -> tuple[Any, list[str], list[str]]:
        tagged_texts: list[str] = []
        reserved_tasks: list[str] = []
        tag_calls = 0

        class _ReconBot:
            async def say(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                return {"ok": True}

            async def get_state(self) -> dict[str, Any]:
                return {"paused": False, "position": {"x": 0.0, "y": 0.0}, "inventory": {"wood": 10}}

            async def scan_resources(self, *, resource: str | None = None, **_kw: Any) -> dict[str, Any]:
                if fail_stage == "stone" and resource == "stone":
                    raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="scout-1 paused scanning stone")
                offsets = {"coal": (10.0, 0.0), "iron-ore": (-10.0, 0.0), "copper-ore": (0.0, 10.0), "stone": (0.0, -10.0)}
                cx, cy = offsets.get(resource or "coal", (10.0, 0.0))
                return {
                    "data": {
                        "patches": [
                            {
                                "resource": resource or "coal",
                                "center": {"x": cx, "y": cy},
                                "nearest_tile": {"x": cx, "y": cy},
                                "bounds": {"min_x": cx - 2.0, "max_x": cx + 2.0, "min_y": cy - 2.0, "max_y": cy + 2.0},
                                "tile_count": 25,
                                "distance": 10.0,
                                "total_amount": 50000,
                            }
                        ]
                    }
                }

            async def scan_buildable_area(self, **_kw: Any) -> dict[str, Any]:
                if fail_stage == "buildable":
                    raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="scout-1 paused scanning buildable")
                return {"data": {"parcels": []}}

            async def add_chart_tag(self, _x: float, _y: float, *, text: str = "", **_kw: Any) -> dict[str, Any]:
                nonlocal tag_calls
                tag_calls += 1
                if pause_on_tag_index is not None and tag_calls == pause_on_tag_index:
                    raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message=f"scout-1 paused tagging {text}")
                tagged_texts.append(text)
                return {"ok": True}

            async def get_recipes(self, **_kw: Any) -> dict[str, Any]:
                return {"data": {"recipes": []}}

            async def craft_item(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                return {"ok": True}

            async def check_placement(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                return {"data": {"can_place": True}}

            async def move_to(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                return {"ok": True}

            async def place_entity(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                return {"data": {"unit_number": 999}}

            async def insert_items(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                return {"ok": True}

        class _ReconClient:
            def __init__(self) -> None:
                self._bot = _ReconBot()

            def agent(self, _aid: str) -> _ReconBot:
                return self._bot

            async def get_state(self, _aid: str) -> dict[str, Any]:
                return await self._bot.get_state()

            async def scan_resources(self, _aid: str, *, resource: str | None = None, **_kw: Any) -> dict[str, Any]:
                return await self._bot.scan_resources(resource=resource, **_kw)

            async def scan_water_edges(self, _aid: str, **_kw: Any) -> dict[str, Any]:
                if fail_stage == "water":
                    raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="scout-1 paused scanning water")
                return {
                    "data": {
                        "placements": [
                            {
                                "position": {"x": 0.0, "y": -20.0},
                                "direction": "south",
                                "land_position": {"x": 0.0, "y": -19.0},
                                "output_position": {"x": 0.0, "y": -19.0},
                                "distance": 20.0,
                            }
                        ]
                    }
                }

            async def create_reservation(self, _aid: str, *, task_key: str = "", **_kw: Any) -> dict[str, Any]:
                reserved_tasks.append(task_key)
                return {"reservation": {"reservation_id": f"res-{len(reserved_tasks)}"}}

            async def message_agent(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
                return {"ok": True}

            async def get_telemetry(self, **_kw: Any) -> dict[str, Any]:
                return {"tick": 100, "agents": [], "reservations": [], "power": {"production_watts": 0.0}, "production": {"items_produced_total": {}}}

            async def publish_dag_snapshot(self, snap: Any) -> dict[str, Any]:
                return snap.model_dump() if hasattr(snap, "model_dump") else dict(snap)

        return _ReconClient(), tagged_texts, reserved_tasks

    # 1-3. AGENT_PAUSED during stone scan, scan_water_edges, or scan_buildable_area re-raises with ZERO reservations
    for stage in ("stone", "water", "buildable"):
        runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
        client, _tags, reserved = _make_recon_client(fail_stage=stage)
        with pytest.raises(FactorioApiError) as exc_info:
            await runner._run_recon(client)
        assert exc_info.value.code == "AGENT_PAUSED"
        assert runner.state.district_reservations == []
        assert reserved == []
        m0 = runner.reconciler.get_node("M0_recon")
        assert m0 is not None and m0.status != "DONE"

    # 4. AGENT_PAUSED mid-way through add_chart_tag (on 3rd tag): re-raises, commits ZERO reservations,
    #    tracks tagged_districts, and a retry tags ONLY the remaining districts then commits all 5 reservations!
    runner_tag = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    client_tag, tagged_texts, reserved_tasks = _make_recon_client(pause_on_tag_index=3)
    with pytest.raises(FactorioApiError) as tag_exc:
        await runner_tag._run_recon(client_tag)
    assert tag_exc.value.code == "AGENT_PAUSED"
    assert runner_tag.state.tagged_districts == {"depot", "iron"}
    assert len(tagged_texts) == 2
    assert runner_tag.state.district_reservations == []
    assert reserved_tasks == []
    m0_tag = runner_tag.reconciler.get_node("M0_recon")
    assert m0_tag is not None and m0_tag.status != "DONE"

    # Retry after unpause -> skips already-tagged depot/iron, tags copper/power/science, commits 5 reservations, completes M0
    client_retry, retry_tags, retry_reserved = _make_recon_client()
    await runner_tag._run_recon(client_retry)
    assert runner_tag.state.tagged_districts == {"depot", "iron", "copper", "power", "science"}
    assert len(retry_tags) == 3
    assert len(runner_tag.state.district_reservations) == 5
    assert len(retry_reserved) == 5
    m0_done = runner_tag.reconciler.get_node("M0_recon")
    assert m0_done is not None and m0_done.status == "DONE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_claim_and_place_assembler_m6_recipe_guard_and_placement_pause_safety() -> None:
    mod = _load_gemini_swarm_module()

    # 1. Low #2: M5 worker must NOT overwrite an M6-configured assembler when m6_recipes_applied flips True mid-flight
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")
    set_recipe_calls: list[str] = []

    async def _stub_place(*_a: Any, **_kw: Any) -> dict[str, Any]:
        return {"unit_number": 901, "pos": (4.5, 21.5), "name": "assembling-machine-1", "recipe": None}

    async def _noop_async(*_a: Any, **_kw: Any) -> dict[str, Any]:
        return {}

    runner._place_science_building = _stub_place  # type: ignore[method-assign]
    runner._refresh_electric_connectivity = _noop_async  # type: ignore[method-assign]
    runner._reconcile_and_escalate = _noop_async  # type: ignore[method-assign]

    class _RaceBot:
        async def get_state(self) -> dict[str, Any]:
            return {"paused": False, "position": {"x": 4.5, "y": 21.5}, "inventory": {"assembling-machine-1": 1}}

        async def move_to(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            # Simulate builder-1 applying M6 recipes while power-1 is walking to set the M5 recipe!
            runner.state.m6_recipes_applied = True
            runner.state.assemblers[0]["recipe"] = "logistic-science-pack"
            return {"ok": True}

        async def set_recipe(self, *, recipe: str, **_kw: Any) -> dict[str, Any]:
            set_recipe_calls.append(recipe)
            return {"ok": True}

    class _RaceClient:
        def __init__(self) -> None:
            self._bot = _RaceBot()

        def agent(self, _aid: str) -> _RaceBot:
            return self._bot

    placed = await runner._claim_and_place_assembler(
        _RaceClient(),
        "power-1",
        target_count=8,
        recipe_for_slot=lambda _s: "automation-science-pack",
    )
    assert placed is not None
    assert set_recipe_calls == []
    assert runner.state.assemblers[0]["recipe"] == "logistic-science-pack"

    # 2. Low #1: _place_pole_at & _place_science_building re-raise AGENT_PAUSED instead of returning None / RuntimeError
    runner2 = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")

    class _PausedPlaceBot:
        async def get_state(self) -> dict[str, Any]:
            return {"paused": False, "position": {"x": 0.0, "y": 0.0}, "inventory": {"small-electric-pole": 2, "lab": 1}}

        async def check_placement(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"data": {"can_place": True}}

        async def move_to(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            return {"ok": True}

        async def place_entity(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
            raise FactorioApiError(status_code=409, code="AGENT_PAUSED", message="agent paused during place_entity")

    class _PausedPlaceClient:
        def __init__(self) -> None:
            self._bot = _PausedPlaceBot()

        def agent(self, _aid: str) -> _PausedPlaceBot:
            return self._bot

    with pytest.raises(FactorioApiError) as pole_exc:
        await runner2._place_pole_at(_PausedPlaceClient(), "power-1", 5.5, 5.5)
    assert pole_exc.value.code == "AGENT_PAUSED"

    with pytest.raises(FactorioApiError) as sci_exc:
        await runner2._place_science_building(_PausedPlaceClient(), "science-1", "lab", (4.5, 16.5))
    assert sci_exc.value.code == "AGENT_PAUSED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_green_science_m1a_iron_bootstrap_recover_routes_to_rebuild_iron_furnace() -> None:
    mod = _load_gemini_swarm_module()
    runner = mod.GeminiSwarmRunner(preset="green_science", mode="heuristic")

    # Inject a RUNNING M1a_iron_bootstrap_recover_1 node assigned to iron-1
    from factorio_bridge import DoneRule, MilestoneNode

    recover_node = MilestoneNode(
        id="M1a_iron_bootstrap_recover_1",
        title="Recover Iron Furnace",
        status="RUNNING",
        assigned_agent_id="iron-1",
        done_rule=DoneRule(kind="manual", min_value=1.0),
    )
    runner.reconciler.nodes[recover_node.id] = recover_node

    rebuilt_calls: list[str] = []

    async def _stub_rebuild(_client: Any, agent_id: str) -> None:
        rebuilt_calls.append(agent_id)
        runner._stop_event.set()

    runner._rebuild_iron_furnace = _stub_rebuild  # type: ignore[method-assign]

    class _StubLoopClient:
        async def get_state(self, _aid: str) -> dict[str, Any]:
            return {"paused": False, "pending_directives": [], "position": {"x": 0.0, "y": 0.0}, "inventory": {}}

    await runner._worker_loop(_StubLoopClient(), "iron-1", "smelter", deadline=None)
    assert rebuilt_calls == ["iron-1"]
