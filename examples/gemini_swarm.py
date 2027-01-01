"""Live Multi-Agent Factorio Milestone DAG + Gemini Swarm Runner (PR-8 & PR-9).

Drives a concurrent multi-bot swarm (`coord-1` coordinator + `iron-1`, `copper-1`,
`scout-1`, plus dynamically scaled `power-1` and `science-1` specialists mounted
under `parent_agent_id="coord-1"`) over the single-writer FastAPI broker
(`FactorioAgentClient` + `WS /ws/events` + `POST /api/dag` + PR-9 control plane).

Supports presets (`--preset smelting|steam_power|red_science|automation`) and
modes (`--mode auto|gemini|heuristic`):
- `smelting`: fast 90s concurrent iron + copper smelting smoke preset.
- `steam_power`: recon (with water edges) -> iron & copper + shared Depot -> steam power
  (`offshore-pump` + `boiler` + `steam-engine` + `small-electric-pole` grid connectivity).
- `red_science`: adds `lab` + `automation-science-pack` >= 10.
- `automation`: full 6-phase ladder through `M5_research_automation` (`completed_technologies`).
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import contextlib
import json
import logging
import math
import os
import pathlib
import re
import sys
import time
import traceback
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
if str(BRIDGE_SRC) not in sys.path:
    sys.path.insert(0, str(BRIDGE_SRC))

from factorio_bridge import (  # noqa: E402
    DagPatch,
    DagPatchError,
    DagPatchOp,
    DoneRule,
    EscalationPacket,
    FactorioAgentClient,
    FactorioApiError,
    InvariantRule,
    MilestoneDagReconciler,
    MilestoneNode,
)
from factorio_bridge.models import Position  # noqa: E402

SWARM_AGENT_IDS = ("coord-1", "iron-1", "copper-1", "scout-1")
ALL_SWARM_AGENT_IDS = ("coord-1", "iron-1", "copper-1", "scout-1", "power-1", "science-1")
MAX_THOUGHT_LEN = 48
WORKER_CONTEXT_TURNS = 6
MIN_ESCALATION_BACKOFF_S = 5.0
ALERT_TTL_S = 15.0
RATE_LIMIT_BREAKER_THRESHOLD = 3
DEFAULT_PRESET_GOALS: dict[str, str] = {
    "smelting": "Smelt 10 iron-plate and 10 copper-plate concurrently",
    "steam_power": "Bootstrap iron/copper smelting, shared depot, and connected steam power",
    "red_science": "Build steam power, lab, and produce 10 automation-science-pack",
    "automation": "Reach Automation technology from fresh spawn via multi-agent swarm",
}

ADVISORY_WORKER_TOOLS: frozenset[str] = frozenset(
    {
        "scan_resources",
        "scan_water_edges",
        "check_placement",
        "move_to",
        "mine_nearest",
        "wait_ticks",
        "acknowledge_directive",
        "say",
        "message_agent",
    }
)

# Built-in base-game recipe fallback table for craft_tree when get_recipes is paginated/mocked.
_BUILTIN_RECIPES: dict[str, tuple[int, tuple[tuple[str, int], ...]]] = {
    "wooden-chest": (1, (("wood", 2),)),
    "iron-gear-wheel": (1, (("iron-plate", 2),)),
    "pipe": (1, (("iron-plate", 1),)),
    "copper-cable": (2, (("copper-plate", 1),)),
    "electronic-circuit": (1, (("iron-plate", 1), ("copper-cable", 3))),
    "transport-belt": (2, (("iron-plate", 1), ("iron-gear-wheel", 1))),
    "stone-furnace": (1, (("stone", 5),)),
    "offshore-pump": (1, (("iron-gear-wheel", 2), ("pipe", 3))),
    "boiler": (1, (("stone-furnace", 1), ("pipe", 4))),
    "steam-engine": (1, (("iron-gear-wheel", 8), ("pipe", 5), ("iron-plate", 10))),
    "small-electric-pole": (2, (("wood", 1), ("copper-cable", 2))),
    "lab": (1, (("electronic-circuit", 10), ("iron-gear-wheel", 10), ("transport-belt", 4))),
    "automation-science-pack": (1, (("copper-plate", 1), ("iron-gear-wheel", 1))),
    "burner-mining-drill": (1, (("iron-gear-wheel", 3), ("stone-furnace", 1), ("iron-plate", 3))),
    "assembling-machine-1": (1, (("electronic-circuit", 3), ("iron-gear-wheel", 5), ("iron-plate", 9))),
}

_RAW_ITEMS: frozenset[str] = frozenset(
    {"iron-plate", "copper-plate", "stone", "wood", "coal", "iron-ore", "copper-ore"}
)

logger = logging.getLogger(__name__)


def _clip_thought(text: str) -> str:
    clean = " ".join(str(text).split())
    if len(clean) <= MAX_THOUGHT_LEN:
        return clean
    return clean[: MAX_THOUGHT_LEN - 1].rstrip() + "…"


def _strip_json_fences(raw: str) -> str:
    text = raw.strip()
    match = re.match(r"^```(?:json)?\s*(.*?)\s*```$", text, re.DOTALL | re.IGNORECASE)
    if match:
        return match.group(1).strip()
    return text


def _detect_gemini_available() -> bool:
    if not os.environ.get("GEMINI_API_KEY", "").strip():
        return False
    try:
        from google import genai  # noqa: F401
    except ImportError:
        return False
    return True


def resolve_mode(requested: str) -> Literal["gemini", "heuristic"]:
    if requested == "heuristic":
        return "heuristic"
    if requested == "gemini":
        if not _detect_gemini_available():
            raise RuntimeError(
                "Gemini mode requested, but GEMINI_API_KEY is unset or google-genai is not installed. "
                "Install `python -m pip install -e './bridge[llm]'` and export GEMINI_API_KEY, "
                "or run with `--mode heuristic`."
            )
        return "gemini"
    return "gemini" if _detect_gemini_available() else "heuristic"


def _is_rate_limit_error(exc: Exception) -> bool:
    text = f"{type(exc).__name__}: {exc}".lower()
    return "429" in text or "resource_exhausted" in text or "rate limit" in text or "quota" in text


def _extract_usage_tokens(resp: Any) -> tuple[int, int, int]:
    usage = getattr(resp, "usage_metadata", None)
    if usage is None:
        return 0, 0, 0
    in_tok = int(getattr(usage, "prompt_token_count", 0) or 0)
    out_tok = int(getattr(usage, "candidates_token_count", 0) or 0)
    cached_tok = int(getattr(usage, "cached_content_token_count", 0) or 0)
    return in_tok, out_tok, cached_tok


def _estimate_cost_usd(model: str, input_tokens: int, output_tokens: int, cached_tokens: int = 0) -> float:
    m = model.lower()
    if "pro" in m:
        in_rate, out_rate = 1.25 / 1_000_000, 5.0 / 1_000_000
    else:
        in_rate, out_rate = 0.15 / 1_000_000, 0.60 / 1_000_000
    billable_in = max(0, input_tokens - cached_tokens)
    cost = (billable_in * in_rate) + (cached_tokens * in_rate * 0.25) + (output_tokens * out_rate)
    return round(cost, 6)


async def _emit_llm_telemetry_safe(client: Any, record: dict[str, Any]) -> None:
    if client is None or not hasattr(client, "record_llm_call"):
        return
    with contextlib.suppress(Exception):
        await client.record_llm_call(record)


async def _safe_message_agent(
    client: Any,
    from_agent_id: str,
    to_agent_id: str,
    message: str,
    *,
    thought: str | None = None,
) -> None:
    if client is None or not hasattr(client, "message_agent") or from_agent_id == to_agent_id:
        return
    clean = " ".join(str(message).split())[:160]
    if not clean:
        return
    with contextlib.suppress(Exception):
        await client.message_agent(
            from_agent_id,
            to_agent_id,
            clean,
            thought=thought,
        )


async def craft_tree(
    handle: Any,
    recipe_name: str,
    count: int = 1,
    *,
    recipe_cache: dict[str, tuple[int, tuple[tuple[str, int], ...]]] | None = None,
    timeout_s: float = 45.0,
) -> dict[str, int]:
    """Bottom-up recursive crafting helper that crafts missing intermediates before target."""
    if count <= 0:
        return {}
    live_cache: dict[str, tuple[int, tuple[tuple[str, int], ...]]] = {}
    if recipe_cache:
        live_cache.update(recipe_cache)

    async def _lookup_recipe(name: str) -> tuple[int, tuple[tuple[str, int], ...]] | None:
        if name in live_cache:
            return live_cache[name]
        if hasattr(handle, "get_recipes"):
            with contextlib.suppress(Exception):
                resp = await handle.get_recipes(search=name, limit=30)
                data = resp.get("data") if isinstance(resp, Mapping) else {}
                for rec in (data.get("recipes") or []) if isinstance(data, Mapping) else []:
                    if not isinstance(rec, Mapping):
                        continue
                    rname = str(rec.get("name") or "")
                    if not rname:
                        continue
                    ings = tuple(
                        (str(i["name"]), max(1, int(math.ceil(float(i.get("amount", 1))))))
                        for i in (rec.get("ingredients") or [])
                        if isinstance(i, Mapping) and i.get("name")
                    )
                    prods = rec.get("products") or []
                    out_amt = 1
                    for p in prods:
                        if isinstance(p, Mapping) and p.get("name") == rname:
                            out_amt = max(1, int(math.floor(float(p.get("amount", 1)))))
                            break
                    live_cache[rname] = (out_amt, ings)
        if name in live_cache:
            return live_cache[name]
        return _BUILTIN_RECIPES.get(name)

    state = await handle.get_state()
    virtual_inv: dict[str, int] = {
        str(k): int(v) for k, v in (state.get("inventory") or {}).items()
    }
    craft_plan: list[tuple[str, int]] = []
    missing_raw: dict[str, int] = {}
    visiting: set[str] = set()

    async def _plan_item(item_name: str, needed: int, *, force_craft: bool = False) -> None:
        if needed <= 0:
            return
        if not force_craft:
            avail = virtual_inv.get(item_name, 0)
            if avail >= needed:
                virtual_inv[item_name] = avail - needed
                return
            if avail > 0:
                virtual_inv[item_name] = 0
                needed -= avail

        if item_name in _RAW_ITEMS or item_name in visiting:
            missing_raw[item_name] = missing_raw.get(item_name, 0) + needed
            return

        rec = await _lookup_recipe(item_name)
        if rec is None:
            missing_raw[item_name] = missing_raw.get(item_name, 0) + needed
            return

        out_amt, ingredients = rec
        crafts = math.ceil(needed / max(1, out_amt))
        visiting.add(item_name)
        for ing_name, ing_amt in ingredients:
            await _plan_item(ing_name, ing_amt * crafts, force_craft=False)
        visiting.discard(item_name)

        craft_plan.append((item_name, crafts))
        surplus = (crafts * out_amt) - needed
        if surplus > 0 and not force_craft:
            virtual_inv[item_name] = virtual_inv.get(item_name, 0) + surplus

    # Plan for `count` crafts of `recipe_name` (note: recipe_name craft_item takes craft count,
    # whereas intermediates are planned by missing item count).
    target_rec = await _lookup_recipe(recipe_name)
    if target_rec is None:
        # Unknown recipe in cache: attempt direct craft_item and let Factorio validate
        await handle.craft_item(
            recipe_name,
            count=count,
            timeout_s=timeout_s,
            thought=_clip_thought(f"Crafting {count}x {recipe_name}"),
        )
        return {recipe_name: count}

    target_yield, _ = target_rec
    await _plan_item(recipe_name, count * target_yield, force_craft=True)

    if missing_raw:
        summary = ", ".join(f"{k}:{v}" for k, v in sorted(missing_raw.items()))
        raise RuntimeError(f"craft_tree({recipe_name} x{count}) missing raw inputs: {summary}")

    crafted_totals: dict[str, int] = {}
    for rec_name, crafts in craft_plan:
        if crafts <= 0:
            continue
        remaining = crafts
        while remaining > 0:
            chunk = min(remaining, 50)
            await handle.craft_item(
                rec_name,
                count=chunk,
                timeout_s=timeout_s,
                thought=_clip_thought(f"Crafting {chunk}x {rec_name}"),
            )
            crafted_totals[rec_name] = crafted_totals.get(rec_name, 0) + chunk
            remaining -= chunk
    return crafted_totals


class _StuckBotWatchdog:
    """Detects unpaused assigned workers with zero progress for >= stuck_timeout_s or repeated failures."""

    def __init__(
        self,
        *,
        stuck_timeout_s: float = 25.0,
        max_consecutive_failures: int = 5,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.stuck_timeout_s = max(1.0, float(stuck_timeout_s))
        self.max_consecutive_failures = max(1, int(max_consecutive_failures))
        self._clock = clock
        self._last_sig: dict[str, tuple[Any, ...]] = {}
        self._last_change_at: dict[str, float] = {}
        self._consecutive_failures: dict[str, int] = {}
        self.recovery_count: int = 0

    def record_failure(self, agent_id: str) -> int:
        count = self._consecutive_failures.get(agent_id, 0) + 1
        self._consecutive_failures[agent_id] = count
        return count

    def clear_failures(self, agent_id: str) -> None:
        self._consecutive_failures.pop(agent_id, None)

    @staticmethod
    def _agent_signature(agent: Mapping[str, Any]) -> tuple[Any, ...]:
        pos = agent.get("position") or {}
        px = round(float(pos.get("x", 0.0)), 1) if isinstance(pos, Mapping) else 0.0
        py = round(float(pos.get("y", 0.0)), 1) if isinstance(pos, Mapping) else 0.0
        inv = agent.get("inventory")
        inv_sig = tuple(sorted((str(k), int(v)) for k, v in inv.items())) if isinstance(inv, Mapping) else ()
        # Exclude volatile task_id/status so rapid fail-retry loops (e.g., repeated PATH_NOT_FOUND)
        # do not reset the stuck timer; only non-zero task progress counts as progress.
        task = agent.get("active_task")
        if isinstance(task, Mapping):
            prog = round(float(task.get("progress") or 0.0), 2)
            task_sig = (task.get("kind"), prog) if prog > 0.0 else ()
        else:
            task_sig = ()
        stats = agent.get("stats")
        stats_sig = (
            (int(stats.get("mined", 0)), int(stats.get("crafted", 0)), int(stats.get("placed", 0)))
            if isinstance(stats, Mapping)
            else ()
        )
        return (px, py, inv_sig, task_sig, stats_sig)

    def check_agents(
        self,
        agents: Sequence[Mapping[str, Any]],
        assigned_agent_ids: set[str],
    ) -> list[str]:
        now = float(self._clock())
        stuck: list[str] = []
        active_ids: set[str] = set()

        for agent in agents:
            if not isinstance(agent, Mapping):
                continue
            aid = str(agent.get("id") or "")
            if not aid or aid not in assigned_agent_ids:
                continue
            active_ids.add(aid)
            if agent.get("paused"):
                # Paused bots are intentionally frozen — reset timer so resuming never false-triggers.
                self._last_change_at[aid] = now
                self._consecutive_failures.pop(aid, None)
                continue
            sig = self._agent_signature(agent)
            prev = self._last_sig.get(aid)
            if prev is None or prev != sig:
                self._last_sig[aid] = sig
                self._last_change_at[aid] = now
                if prev is not None:
                    self._consecutive_failures.pop(aid, None)
            elif (now - self._last_change_at.get(aid, now)) >= self.stuck_timeout_s:
                stuck.append(aid)
                self._last_change_at[aid] = now
                self._consecutive_failures.pop(aid, None)
                continue

            if self._consecutive_failures.get(aid, 0) >= self.max_consecutive_failures:
                stuck.append(aid)
                self._last_change_at[aid] = now
                self._consecutive_failures.pop(aid, None)

        for stale in list(self._last_sig):
            if stale not in active_ids:
                self._last_sig.pop(stale, None)
                self._last_change_at.pop(stale, None)
                self._consecutive_failures.pop(stale, None)
        return stuck

    async def recover_bot(
        self,
        client: Any,
        agent_id: str,
        *,
        reservations: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Cancel stuck task, release held reservation if tracked, and nudge bot 2 tiles (or clear tree)."""
        self.recovery_count += 1
        self._consecutive_failures.pop(agent_id, None)
        with contextlib.suppress(Exception):
            await client.cancel_task(agent_id, thought="Watchdog recovery")

        if reservations is not None and agent_id in reservations:
            rid = reservations.pop(agent_id)
            with contextlib.suppress(Exception):
                await client.release_reservation(rid)

        nudged = False
        with contextlib.suppress(Exception):
            st = await client.get_state(agent_id)
            pos = st.get("position") or {}
            px = float(pos.get("x", 0.0))
            py = float(pos.get("y", 0.0))
            for dx, dy in ((2.0, 0.0), (0.0, 2.0), (-2.0, 0.0), (0.0, -2.0)):
                try:
                    await client.move_to(
                        agent_id,
                        px + dx,
                        py + dy,
                        radius=1.0,
                        timeout_s=10.0,
                        thought="Watchdog unstuck nudge",
                    )
                    nudged = True
                    break
                except Exception:
                    continue
            if not nudged:
                with contextlib.suppress(Exception):
                    if hasattr(client, "mine_nearest"):
                        await client.mine_nearest(
                            agent_id,
                            entity_type="tree",
                            count=1,
                            radius=6.0,
                            timeout_s=12.0,
                            thought="Watchdog clearing tree",
                        )
                with contextlib.suppress(Exception):
                    await client.move_to(
                        agent_id,
                        0.0,
                        0.0,
                        radius=6.0,
                        timeout_s=20.0,
                        thought="Watchdog return to clear area",
                    )
                    nudged = True
        return {"agent_id": agent_id, "recovered": True, "nudged": nudged}


def build_initial_swarm_nodes(
    goal: str,
    *,
    preset: str = "smelting",
) -> list[MilestoneNode]:
    """Create the Milestone DAG for the requested preset (`smelting|steam_power|red_science|automation`)."""
    _ = goal
    # Factorio 2.1's `steam-power` trigger technology requires >= 50 iron-plate produced
    # before `pipe`, `offshore-pump`, `boiler`, and `steam-engine` recipes unlock.
    # For `steam_power`, 50 smelted plates + 16 starter plates from iron-1/copper-1 supply 66 plates
    # into the Shared Depot (42 for power buildings + up to 24 for connecting pipes).
    # For `red_science`/`automation`, produce >= 115 iron-plate and >= 35 copper-plate to cover
    # combined power-1 (~54 iron, 4 copper) + science-1 (~56 iron, 25 copper) with headroom.
    if preset == "smelting":
        iron_target = 10
        copper_target = 10
    elif preset == "steam_power":
        iron_target = 50
        copper_target = 10
    else:
        iron_target = 115
        copper_target = 35

    nodes: list[MilestoneNode] = [
        MilestoneNode(
            id="M0_recon",
            title="Map Coal, Iron, Copper & Water",
            role="scout",
            zone="origin",
            zone_center=Position(x=0.0, y=0.0),
            priority=100,
            depends_on=[],
            done_rule=DoneRule(
                kind="manual",
                min_value=0.0,
                description="Scan coal, iron-ore, copper-ore, and water shoreline",
            ),
        ),
        MilestoneNode(
            id="M1_iron_smelt",
            title=f"Smelt >= {iron_target} Iron Plates",
            role="smelter",
            zone="iron-patch",
            zone_center=Position(x=12.0, y=0.0),
            priority=85,
            depends_on=["M0_recon"],
            required_items=["burner-mining-drill", "stone-furnace"],
            done_rule=DoneRule(
                kind="item_produced_total",
                item="iron-plate",
                min_value=iron_target,
                baseline_mode="delta",
                description=f"Produce >= {iron_target} new iron-plate",
            ),
            invariant_rule=InvariantRule(
                kind="owned_entities",
                agent_id="iron-1",
                zone="iron-patch",
                min_value=2,
                entity_names=["stone-furnace", "burner-mining-drill"],
                alert_types=["ENTITY_LOST", "SECTOR_ATTACKED"],
                degrade_after_s=1.0,
                fast_trigger_on_alert=True,
                fast_degrade_after_s=0.0,
                description="Iron drill + furnace online (>=2 owned entities)",
            ),
        ),
        MilestoneNode(
            id="M2_copper_smelt",
            title=f"Smelt >= {copper_target} Copper Plates",
            role="smelter",
            zone="copper-patch",
            zone_center=Position(x=-12.0, y=0.0),
            priority=85,
            depends_on=["M0_recon"],
            required_items=["burner-mining-drill", "stone-furnace"],
            done_rule=DoneRule(
                kind="item_produced_total",
                item="copper-plate",
                min_value=copper_target,
                baseline_mode="delta",
                description=f"Produce >= {copper_target} new copper-plate",
            ),
            invariant_rule=InvariantRule(
                kind="owned_entities",
                agent_id="copper-1",
                zone="copper-patch",
                min_value=2,
                entity_names=["stone-furnace", "burner-mining-drill"],
                alert_types=["ENTITY_LOST", "SECTOR_ATTACKED"],
                degrade_after_s=1.0,
                fast_trigger_on_alert=True,
                fast_degrade_after_s=0.0,
                description="Copper drill + furnace online (>=2 owned entities)",
            ),
        ),
    ]

    if preset == "smelting":
        nodes.append(
            MilestoneNode(
                id="M3_swarm_sync",
                title="Perimeter Patrol & Final Sync",
                role="scout",
                zone="origin",
                zone_center=Position(x=0.0, y=0.0),
                priority=60,
                depends_on=["M1_iron_smelt", "M2_copper_smelt"],
                done_rule=DoneRule(
                    kind="manual",
                    min_value=0.0,
                    description="Complete perimeter patrol once both smelting lines are DONE",
                ),
            )
        )
        return nodes

    # steam_power, red_science, automation all include M3_steam_power
    nodes.append(
        MilestoneNode(
            id="M3_steam_power",
            title="Build Connected Steam Power Grid",
            role="power",
            zone="water-shore",
            zone_center=Position(x=0.0, y=24.0),
            priority=80,
            depends_on=["M1_iron_smelt", "M2_copper_smelt"],
            done_rule=DoneRule(
                kind="electric_connectivity",
                anchor_key="power_pole",
                source_key="steam_engine",
                min_production_watts=0.0,
                description="Offshore pump + boiler + steam-engine linked to electric pole grid",
            ),
        )
    )

    if preset in ("red_science", "automation"):
        nodes.append(
            MilestoneNode(
                id="M4_lab_and_red_science",
                title="Build Lab & Craft 10 Red Science",
                role="science",
                zone="lab-core",
                zone_center=Position(x=0.0, y=24.0),
                priority=75,
                depends_on=["M3_steam_power"],
                done_rule=DoneRule(
                    kind="all_of",
                    sub_rules=[
                        DoneRule(
                            kind="item_produced_total",
                            item="automation-science-pack",
                            min_value=10,
                            baseline_mode="delta",
                            description="Craft >= 10 automation-science-pack",
                        ),
                        DoneRule(
                            kind="electric_connectivity",
                            anchor_key="lab_anchor",
                            source_key="steam_engine",
                            min_production_watts=0.0,
                            description="Lab powered by steam-engine grid",
                        ),
                    ],
                    description="Powered lab + >= 10 automation-science-pack",
                ),
            )
        )

    if preset == "automation":
        nodes.append(
            MilestoneNode(
                id="M5_research_automation",
                title="Research Automation Technology",
                role="science",
                zone="lab-core",
                zone_center=Position(x=0.0, y=24.0),
                priority=70,
                depends_on=["M4_lab_and_red_science"],
                done_rule=DoneRule(
                    kind="research_complete",
                    technology="automation",
                    description="Complete 'automation' technology research",
                ),
            )
        )

    return nodes


def build_heuristic_recovery_patch(
    packet: EscalationPacket,
    reconciler: MilestoneDagReconciler,
) -> DagPatch | None:
    """Deterministic patch-only Coordinator policy for degraded nodes."""
    ops: list[DagPatchOp] = []
    reason_parts: list[str] = []

    for deg in packet.degraded_nodes:
        nid = str(deg.get("id") or "")
        node = reconciler.get_node(nid)
        if node is None:
            continue
        if nid == "M1_iron_smelt":
            rebuild_id = "M2a_rebuild_iron"
            target_agent = (
                (node.invariant_rule.agent_id if node.invariant_rule else None)
                or node.assigned_agent_id
                or "iron-1"
            )
            title = "Rebuild Iron Smelting Furnace"
        elif nid == "M2_copper_smelt":
            rebuild_id = "M2b_rebuild_copper"
            target_agent = (
                (node.invariant_rule.agent_id if node.invariant_rule else None)
                or node.assigned_agent_id
                or "copper-1"
            )
            title = "Rebuild Copper Smelting Furnace"
        else:
            rebuild_id = f"{nid}_recover_v{reconciler.dag_version + 1}"
            target_agent = node.assigned_agent_id or "iron-1"
            title = f"Recover {nid}"

        if reconciler.get_node(rebuild_id) is None:
            ops.append(
                DagPatchOp(
                    op="add_node",
                    node=MilestoneNode(
                        id=rebuild_id,
                        title=title,
                        role=node.role,
                        zone=node.zone,
                        zone_center=node.zone_center,
                        priority=95,
                        depends_on=[],
                        required_items=["stone-furnace", "coal"],
                        done_rule=DoneRule(
                            kind="owned_entities",
                            agent_id=target_agent,
                            min_value=2,
                            description=f"Restore {target_agent} smelting line (>=2 owned entities)",
                        ),
                    ),
                )
            )
            ops.append(
                DagPatchOp(
                    op="add_dependency",
                    node_id=nid,
                    depends_on_id=rebuild_id,
                )
            )
            reason_parts.append(f"Inject {rebuild_id} to recover {nid}")

    if not ops:
        return None

    return DagPatch(
        base_dag_version=reconciler.dag_version,
        scope="recovery",
        reason="; ".join(reason_parts)[:240] or packet.reason,
        author="coord-1",
        critical_override=True,
        ops=ops,
    )


async def _check_llm_budget_and_rpm(
    client: Any,
    *,
    call_timestamps: collections.deque[float],
    local_cost_usd: float,
    budget_cap_usd: float | None,
    max_rpm: int | None,
    clock: Callable[[], float] = time.monotonic,
) -> str | None:
    """Return fallback reason string when budget_cap_usd or max_rpm is exceeded, else None."""
    now = float(clock())
    while call_timestamps and (now - call_timestamps[0]) >= 60.0:
        call_timestamps.popleft()

    effective_cost = float(local_cost_usd)
    effective_rpm = len(call_timestamps)

    if client is not None and hasattr(client, "get_llm_summary"):
        with contextlib.suppress(Exception):
            summary = await client.get_llm_summary()
            if isinstance(summary, Mapping):
                effective_cost = max(effective_cost, float(summary.get("total_est_cost_usd") or 0.0))
                effective_rpm = max(effective_rpm, int(summary.get("calls_last_minute") or 0))

    if budget_cap_usd is not None and effective_cost >= float(budget_cap_usd):
        return f"budget_cap_exceeded (${effective_cost:.4f} >= ${float(budget_cap_usd):.4f})"
    if max_rpm is not None and effective_rpm >= int(max_rpm):
        return f"max_rpm_exceeded ({effective_rpm} >= {int(max_rpm)} rpm)"
    return None


class GeminiCoordinatorPolicy:
    """Event-driven Patch-Only Coordinator LLM with usage telemetry, budget/RPM guard & 429 circuit breaker."""

    def __init__(
        self,
        *,
        model: str = "gemini-2.5-flash",
        api_key: str | None = None,
        generate_fn: Callable[[str, str], Awaitable[str]] | None = None,
        telemetry_client: Any = None,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.model = model
        self._api_key = api_key or os.environ.get("GEMINI_API_KEY", "").strip()
        self._generate_fn = generate_fn
        self._telemetry_client = telemetry_client
        self.budget_cap_usd = budget_cap_usd
        self.max_rpm = max_rpm
        self._clock = clock
        self._call_timestamps: collections.deque[float] = collections.deque()
        self._local_cost_usd: float = 0.0
        self._client: Any = None
        self.consecutive_rate_limits: int = 0
        self.circuit_open: bool = False

    def _get_client(self) -> Any:
        if self._client is None:
            from google import genai

            self._client = genai.Client(api_key=self._api_key)
        return self._client

    async def _call_model(self, system_prompt: str, user_prompt: str) -> tuple[str, int, int, int]:
        if self._generate_fn is not None:
            text = await self._generate_fn(system_prompt, user_prompt)
            return text, 0, 0, 0

        from google.genai import types

        client = self._get_client()

        def _sync_call() -> tuple[str, int, int, int]:
            resp = client.models.generate_content(
                model=self.model,
                contents=user_prompt,
                config=types.GenerateContentConfig(
                    system_instruction=system_prompt,
                    response_mime_type="application/json",
                    temperature=0.1,
                ),
            )
            in_tok, out_tok, cached_tok = _extract_usage_tokens(resp)
            return str(resp.text or "{}"), in_tok, out_tok, cached_tok

        return await asyncio.to_thread(_sync_call)

    async def propose_patch(
        self,
        packet: EscalationPacket,
        reconciler: MilestoneDagReconciler,
        *,
        llm_frozen: bool = False,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
    ) -> DagPatch | None:
        cap = self.budget_cap_usd if budget_cap_usd is None else budget_cap_usd
        rpm_limit = self.max_rpm if max_rpm is None else max_rpm
        guard_reason: str | None = None
        if llm_frozen:
            guard_reason = "llm_frozen"
        elif self.circuit_open:
            guard_reason = "rate_limit_circuit_open"
        else:
            guard_reason = await _check_llm_budget_and_rpm(
                self._telemetry_client,
                call_timestamps=self._call_timestamps,
                local_cost_usd=self._local_cost_usd,
                budget_cap_usd=cap,
                max_rpm=rpm_limit,
                clock=self._clock,
            )

        if guard_reason is not None:
            logger.warning("Coordinator LLM bypassed (%s); falling back to heuristic patch", guard_reason)
            await _emit_llm_telemetry_safe(
                self._telemetry_client,
                {
                    "agent_id": "coord-1",
                    "role": "coordinator",
                    "model": self.model,
                    "purpose": f"patch:{packet.trigger}",
                    "latency_ms": 0.0,
                    "status": "fallback",
                    "digest_summary": packet.reason[:200],
                    "decision": "heuristic_fallback",
                    "rationale": guard_reason[:200],
                },
            )
            return build_heuristic_recovery_patch(packet, reconciler)

        system_prompt = (
            "You are the Factorio Swarm Patch-Only Coordinator. "
            "Respond ONLY with valid JSON matching DagPatch: "
            '{"base_dag_version": int, "scope": str, "reason": str, "author": "coord-1", '
            '"critical_override": bool, "ops": [{"op": "add_node"|"add_dependency"|"replace_blocked_node"|'
            '"remove_pending_node"|"reprioritize"|"assign_zone", ...}]}. '
            "Never modify RUNNING or DONE nodes and never create dependency cycles."
        )
        digest_json = json.dumps(packet.model_dump(), separators=(",", ":"))
        user_prompt = f"World Digest (<1.5KB): {digest_json}\nReturn a minimal recovery DagPatch JSON."
        reconciler.coordinator_llm_calls += 1
        self._call_timestamps.append(float(self._clock()))
        t0 = time.perf_counter()
        try:
            raw_text, in_tok, out_tok, cached_tok = await self._call_model(system_prompt, user_prompt)
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            est_cost = _estimate_cost_usd(self.model, in_tok, out_tok, cached_tok)
            self._local_cost_usd += est_cost
            self.consecutive_rate_limits = 0
            parsed = json.loads(_strip_json_fences(raw_text))
            if not isinstance(parsed, dict) or not parsed.get("ops"):
                await _emit_llm_telemetry_safe(
                    self._telemetry_client,
                    {
                        "agent_id": "coord-1",
                        "role": "coordinator",
                        "model": self.model,
                        "purpose": f"patch:{packet.trigger}",
                        "latency_ms": latency_ms,
                        "input_tokens": in_tok,
                        "output_tokens": out_tok,
                        "cached_tokens": cached_tok,
                        "est_cost_usd": est_cost,
                        "status": "fallback",
                        "digest_summary": packet.reason[:200],
                        "decision": "heuristic_fallback",
                    },
                )
                return build_heuristic_recovery_patch(packet, reconciler)
            patch = DagPatch.model_validate(parsed)
            await _emit_llm_telemetry_safe(
                self._telemetry_client,
                {
                    "agent_id": "coord-1",
                    "role": "coordinator",
                    "model": self.model,
                    "purpose": f"patch:{packet.trigger}",
                    "latency_ms": latency_ms,
                    "input_tokens": in_tok,
                    "output_tokens": out_tok,
                    "cached_tokens": cached_tok,
                    "est_cost_usd": est_cost,
                    "status": "ok",
                    "digest_summary": packet.reason[:200],
                    "decision": patch.reason[:200],
                },
            )
            return patch
        except Exception as exc:
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            is_429 = _is_rate_limit_error(exc)
            if is_429:
                self.consecutive_rate_limits += 1
                if self.consecutive_rate_limits >= RATE_LIMIT_BREAKER_THRESHOLD:
                    self.circuit_open = True
            await _emit_llm_telemetry_safe(
                self._telemetry_client,
                {
                    "agent_id": "coord-1",
                    "role": "coordinator",
                    "model": self.model,
                    "purpose": f"patch:{packet.trigger}",
                    "latency_ms": latency_ms,
                    "status": "rate_limited" if is_429 else "error",
                    "digest_summary": packet.reason[:200],
                    "decision": "heuristic_fallback",
                    "error_code": "RATE_LIMITED" if is_429 else type(exc).__name__,
                },
            )
            return build_heuristic_recovery_patch(packet, reconciler)


WORKER_TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "name": "move_to",
        "description": "Walk agent to target (x, y) coordinates.",
        "parameters": {
            "type": "object",
            "properties": {
                "x": {"type": "number"},
                "y": {"type": "number"},
                "radius": {"type": "number"},
                "thought": {"type": "string"},
            },
            "required": ["x", "y"],
        },
    },
    {
        "name": "mine_nearest",
        "description": "Mine nearest resource (coal, iron-ore, copper-ore) or entity_type (tree, simple-entity).",
        "parameters": {
            "type": "object",
            "properties": {
                "resource": {"type": "string"},
                "entity_type": {"type": "string"},
                "count": {"type": "integer"},
                "thought": {"type": "string"},
            },
        },
    },
    {
        "name": "place_entity",
        "description": "Place a building from inventory (burner-mining-drill, stone-furnace, boiler, steam-engine).",
        "parameters": {
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "x": {"type": "number"},
                "y": {"type": "number"},
                "direction": {"type": "string"},
                "thought": {"type": "string"},
            },
            "required": ["name", "x", "y"],
        },
    },
    {
        "name": "insert_items",
        "description": "Insert items (e.g., coal fuel) into a building by unit_number.",
        "parameters": {
            "type": "object",
            "properties": {
                "item": {"type": "string"},
                "count": {"type": "integer"},
                "unit_number": {"type": "integer"},
                "inventory": {"type": "string"},
                "thought": {"type": "string"},
            },
            "required": ["item", "count", "unit_number"],
        },
    },
    {
        "name": "scan_resources",
        "description": "Scan resource patches around the agent.",
        "parameters": {
            "type": "object",
            "properties": {
                "resource": {"type": "string"},
                "radius": {"type": "number"},
                "thought": {"type": "string"},
            },
        },
    },
    {
        "name": "scan_water_edges",
        "description": "Scan shoreline tiles for valid offshore-pump placements.",
        "parameters": {
            "type": "object",
            "properties": {
                "radius": {"type": "number"},
                "limit": {"type": "integer"},
                "thought": {"type": "string"},
            },
        },
    },
    {
        "name": "check_placement",
        "description": "Check whether an entity can be placed at (x, y).",
        "parameters": {
            "type": "object",
            "properties": {
                "name": {"type": "string"},
                "x": {"type": "number"},
                "y": {"type": "number"},
                "direction": {"type": "string"},
            },
            "required": ["name", "x", "y"],
        },
    },
    {
        "name": "wait_ticks",
        "description": "Wait N simulation ticks while machines smelt or craft.",
        "parameters": {
            "type": "object",
            "properties": {
                "ticks": {"type": "integer"},
                "thought": {"type": "string"},
            },
        },
    },
    {
        "name": "acknowledge_directive",
        "description": "Acknowledge a queued operator directive from the Dashboard.",
        "parameters": {
            "type": "object",
            "properties": {
                "directive_id": {"type": "string"},
                "status": {"type": "string"},
                "note": {"type": "string"},
            },
            "required": ["directive_id"],
        },
    },
    {
        "name": "say",
        "description": "Broadcast a short status message to in-game Factorio chat.",
        "parameters": {
            "type": "object",
            "properties": {
                "message": {"type": "string"},
                "thought": {"type": "string"},
            },
            "required": ["message"],
        },
    },
]


class GeminiWorkerAgent:
    """Short-context (<= 6 turns) concurrent worker LLM loop with telemetry, budget/RPM guard & 429 circuit breaker."""

    def __init__(
        self,
        agent_id: str,
        role: str,
        client: Any,
        *,
        model: str = "gemini-2.5-flash",
        max_history_turns: int = WORKER_CONTEXT_TURNS,
        error_backoff_s: float = 1.0,
        api_key: str | None = None,
        step_fn: Callable[[str, list[dict[str, Any]]], Awaitable[dict[str, Any]]] | None = None,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.agent_id = agent_id
        self.role = role
        self.client = client
        self.model = model
        self.max_history_turns = max_history_turns
        self.error_backoff_s = max(0.0, float(error_backoff_s))
        self._api_key = api_key or os.environ.get("GEMINI_API_KEY", "").strip()
        self._step_fn = step_fn
        self.budget_cap_usd = budget_cap_usd
        self.max_rpm = max_rpm
        self._clock = clock
        self._call_timestamps: collections.deque[float] = collections.deque()
        self._local_cost_usd: float = 0.0
        self._client: Any = None
        self.history: list[dict[str, Any]] = []
        self.consecutive_errors: int = 0
        self.consecutive_rate_limits: int = 0
        self.circuit_open: bool = False
        self.escalations: list[str] = []

    def _append_turn(self, entry: dict[str, Any]) -> None:
        self.history.append(entry)
        if len(self.history) > self.max_history_turns:
            self.history = self.history[-self.max_history_turns :]

    def _next_backoff_s(self) -> float:
        if self.error_backoff_s <= 0.0:
            return 0.0
        exponent = min(max(0, self.consecutive_errors - 1), 3)
        return min(5.0, self.error_backoff_s * (2**exponent))

    async def _ack_pending_directives(self, state: Mapping[str, Any]) -> list[str]:
        acked: list[str] = []
        pending = state.get("pending_directives")
        if not isinstance(pending, list):
            return acked
        for item in pending:
            if not isinstance(item, Mapping):
                continue
            did = str(item.get("directive_id") or "")
            text = str(item.get("text") or "")
            if not did:
                continue
            await self.client.acknowledge_directive(
                self.agent_id,
                did,
                status="acknowledged",
                note=f"{self.agent_id} received: {text[:40]}",
            )
            await self.client.set_thought(self.agent_id, _clip_thought(f"Dir: {text}"))
            acked.append(did)
        return acked

    async def _decide_tool_call(
        self,
        milestone: MilestoneNode,
        state: Mapping[str, Any],
        *,
        allowed_tools: frozenset[str] | set[str] | None = None,
    ) -> tuple[dict[str, Any], int, int, int]:
        system_prompt = (
            f"You are Factorio worker '{self.agent_id}' (role={self.role}). "
            f"Current milestone: {milestone.id} ({milestone.title}, zone={milestone.zone}). "
            "Pick ONE tool call to advance your milestone. Recover from OUT_OF_REACH or COLLISION locally. "
            "Include a concise <=48 char 'thought'."
        )
        compact_state = {
            "pos": state.get("position"),
            "inv": dict(list((state.get("inventory") or {}).items())[:8]),
            "owned": state.get("owned_entities", 0),
            "paused": state.get("paused", False),
            "milestone": milestone.id,
            "rule": milestone.done_rule.description or milestone.done_rule.kind,
        }
        window = list(self.history[-self.max_history_turns :])
        window.append({"state": compact_state})

        if self._step_fn is not None:
            decision = await self._step_fn(system_prompt, window)
            return decision, 0, 0, 0

        from google import genai
        from google.genai import types

        if self._client is None:
            self._client = genai.Client(api_key=self._api_key)

        schemas = (
            [s for s in WORKER_TOOL_SCHEMAS if s["name"] in allowed_tools]
            if allowed_tools is not None
            else WORKER_TOOL_SCHEMAS
        )
        decls = [
            types.FunctionDeclaration(
                name=schema["name"],
                description=schema["description"],
                parameters_json_schema=schema["parameters"],
            )
            for schema in schemas
        ]
        config = types.GenerateContentConfig(
            system_instruction=system_prompt,
            tools=[types.Tool(function_declarations=decls)],
            temperature=0.2,
        )
        prompt_text = json.dumps(window, separators=(",", ":"))

        def _sync_step() -> tuple[dict[str, Any], int, int, int]:
            resp = self._client.models.generate_content(
                model=self.model,
                contents=prompt_text,
                config=config,
            )
            in_tok, out_tok, cached_tok = _extract_usage_tokens(resp)
            calls = list(resp.function_calls or [])
            if calls:
                call = calls[0]
                return {"tool": call.name, "args": dict(call.args or {})}, in_tok, out_tok, cached_tok
            return (
                {"thought": _clip_thought(resp.text or f"Working {milestone.id}"), "tool": None, "args": {}},
                in_tok,
                out_tok,
                cached_tok,
            )

        return await asyncio.to_thread(_sync_step)

    async def execute_turn(
        self,
        milestone: MilestoneNode,
        *,
        allowed_tools: frozenset[str] | set[str] | None = None,
        llm_frozen: bool = False,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
    ) -> dict[str, Any]:
        """Run one bounded short-context worker turn with local error handling, budget/RPM guard & circuit breaker."""
        cap = self.budget_cap_usd if budget_cap_usd is None else budget_cap_usd
        rpm_limit = self.max_rpm if max_rpm is None else max_rpm
        guard_reason: str | None = None
        if llm_frozen:
            guard_reason = "llm_frozen"
        elif self.circuit_open:
            guard_reason = "rate_limit_circuit_open"
        else:
            guard_reason = await _check_llm_budget_and_rpm(
                self.client,
                call_timestamps=self._call_timestamps,
                local_cost_usd=self._local_cost_usd,
                budget_cap_usd=cap,
                max_rpm=rpm_limit,
                clock=self._clock,
            )

        if guard_reason is not None:
            logger.warning("Worker %s LLM turn bypassed (%s); using heuristic fallback", self.agent_id, guard_reason)
            await _emit_llm_telemetry_safe(
                self.client,
                {
                    "agent_id": self.agent_id,
                    "role": self.role,
                    "model": self.model,
                    "purpose": f"worker:{milestone.id}",
                    "latency_ms": 0.0,
                    "status": "fallback",
                    "decision": "heuristic_fallback",
                    "rationale": guard_reason[:200],
                },
            )
            return {
                "ok": True,
                "fallback": True,
                "reason": guard_reason,
                "acked_directives": [],
            }

        acked: list[str] = []
        try:
            state = await self.client.get_state(self.agent_id)
            acked = await self._ack_pending_directives(state)
        except Exception as exc:
            self.consecutive_errors += 1
            backoff_s = self._next_backoff_s()
            logger.warning(
                "Worker %s state fetch failed on %s: %s (backoff=%.2fs)",
                self.agent_id,
                milestone.id,
                exc,
                backoff_s,
            )
            self._append_turn({"tool": None, "ok": False, "code": "STATE_ERROR", "message": str(exc)[:120]})
            if self.consecutive_errors >= 3:
                self.escalations.append(f"{self.agent_id} state error on {milestone.id}: {type(exc).__name__}")
            if backoff_s > 0.0:
                await asyncio.sleep(backoff_s)
            return {
                "ok": False,
                "local_recovery": False,
                "code": "STATE_ERROR",
                "message": str(exc),
                "backoff_s": backoff_s,
                "acked_directives": acked,
            }

        if state.get("paused"):
            return {"ok": True, "paused": True, "acked_directives": acked}

        self._call_timestamps.append(float(self._clock()))
        t0 = time.perf_counter()
        try:
            decision, in_tok, out_tok, cached_tok = await self._decide_tool_call(
                milestone,
                state,
                allowed_tools=allowed_tools,
            )
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            est_cost = _estimate_cost_usd(self.model, in_tok, out_tok, cached_tok)
            self._local_cost_usd += est_cost
            self.consecutive_rate_limits = 0
            await _emit_llm_telemetry_safe(
                self.client,
                {
                    "agent_id": self.agent_id,
                    "role": self.role,
                    "model": self.model,
                    "purpose": f"worker:{milestone.id}",
                    "latency_ms": latency_ms,
                    "input_tokens": in_tok,
                    "output_tokens": out_tok,
                    "cached_tokens": cached_tok,
                    "est_cost_usd": est_cost,
                    "status": "ok",
                    "decision": str(decision.get("tool") or "noop") if isinstance(decision, Mapping) else "noop",
                },
            )
        except Exception as exc:
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            self.consecutive_errors += 1
            is_429 = _is_rate_limit_error(exc)
            if is_429:
                self.consecutive_rate_limits += 1
                if self.consecutive_rate_limits >= RATE_LIMIT_BREAKER_THRESHOLD:
                    self.circuit_open = True
            await _emit_llm_telemetry_safe(
                self.client,
                {
                    "agent_id": self.agent_id,
                    "role": self.role,
                    "model": self.model,
                    "purpose": f"worker:{milestone.id}",
                    "latency_ms": latency_ms,
                    "status": "rate_limited" if is_429 else "error",
                    "error_code": "RATE_LIMITED" if is_429 else type(exc).__name__,
                },
            )
            backoff_s = self._next_backoff_s()
            logger.warning(
                "Worker %s LLM call failed on %s: %s (backoff=%.2fs, circuit_open=%s)",
                self.agent_id,
                milestone.id,
                exc,
                backoff_s,
                self.circuit_open,
            )
            self._append_turn({"tool": None, "ok": False, "code": "LLM_ERROR", "message": str(exc)[:120]})
            if self.consecutive_errors >= 3 and not is_429:
                self.escalations.append(f"{self.agent_id} LLM error on {milestone.id}: {type(exc).__name__}")
            if backoff_s > 0.0:
                await asyncio.sleep(backoff_s)
            return {
                "ok": False,
                "local_recovery": False,
                "code": "RATE_LIMITED" if is_429 else "LLM_ERROR",
                "circuit_open": self.circuit_open,
                "message": str(exc),
                "backoff_s": backoff_s,
                "acked_directives": acked,
            }

        if not isinstance(decision, Mapping):
            decision = {}
        tool_name = decision.get("tool")
        raw_args = dict(decision.get("args") or {}) if isinstance(decision.get("args"), Mapping) else {}
        thought_raw = raw_args.get("thought") or decision.get("thought") or f"{milestone.id}"
        thought = _clip_thought(str(thought_raw))

        if not tool_name:
            with contextlib.suppress(Exception):
                await self.client.set_thought(self.agent_id, thought)
            self.consecutive_errors = 0
            self._append_turn({"milestone": milestone.id, "thought": thought, "result": "noop"})
            return {"ok": True, "tool": None, "thought": thought, "acked_directives": acked}

        if allowed_tools is not None and str(tool_name) not in allowed_tools:
            with contextlib.suppress(Exception):
                await self.client.set_thought(self.agent_id, thought)
            self._append_turn(
                {
                    "milestone": milestone.id,
                    "thought": thought,
                    "blocked_tool": str(tool_name),
                    "result": "advisory_only",
                }
            )
            return {
                "ok": True,
                "tool": None,
                "blocked_tool": str(tool_name),
                "thought": thought,
                "acked_directives": acked,
            }

        if tool_name == "acknowledge_directive":
            directive_id = raw_args.get("directive_id")
            if not isinstance(directive_id, str) or not directive_id.strip():
                self.consecutive_errors += 1
                self._append_turn(
                    {
                        "tool": tool_name,
                        "ok": False,
                        "code": "INVALID_ARGS",
                        "message": "Missing required 'directive_id'",
                    }
                )
                return {
                    "ok": False,
                    "local_recovery": False,
                    "code": "INVALID_ARGS",
                    "message": "acknowledge_directive requires a non-empty 'directive_id'",
                    "acked_directives": acked,
                }
            try:
                res = await self.client.acknowledge_directive(
                    self.agent_id,
                    directive_id.strip(),
                    status=str(raw_args.get("status") or "acknowledged"),
                    note=raw_args.get("note"),
                )
                self.consecutive_errors = 0
                self._append_turn({"tool": tool_name, "ok": True})
                return {"ok": True, "tool": tool_name, "data": res, "acked_directives": acked}
            except Exception as exc:
                self.consecutive_errors += 1
                backoff_s = self._next_backoff_s()
                self._append_turn({"tool": tool_name, "ok": False, "code": "DIRECTIVE_ERROR", "message": str(exc)[:120]})
                if backoff_s > 0.0:
                    await asyncio.sleep(backoff_s)
                return {
                    "ok": False,
                    "local_recovery": False,
                    "code": "DIRECTIVE_ERROR",
                    "message": str(exc),
                    "backoff_s": backoff_s,
                    "acked_directives": acked,
                }

        if tool_name != "check_placement":
            raw_args["thought"] = thought

        try:
            res = await self.client.call_action(self.agent_id, str(tool_name), raw_args)
            self.consecutive_errors = 0
            self._append_turn(
                {
                    "tool": tool_name,
                    "thought": thought,
                    "ok": True,
                    "status": (res.get("data") or {}).get("status") if isinstance(res, Mapping) else "ok",
                }
            )
            return {"ok": True, "tool": tool_name, "thought": thought, "data": res, "acked_directives": acked}
        except FactorioApiError as exc:
            recovery_hint = exc.hint
            if exc.code in ("OUT_OF_REACH", "COLLISION"):
                self._append_turn(
                    {
                        "tool": tool_name,
                        "ok": False,
                        "local_recovery": True,
                        "code": exc.code,
                        "hint": recovery_hint,
                        "details": exc.details,
                    }
                )
                return {
                    "ok": False,
                    "local_recovery": True,
                    "code": exc.code,
                    "hint": recovery_hint,
                    "acked_directives": acked,
                }
            self.consecutive_errors += 1
            self._append_turn({"tool": tool_name, "ok": False, "code": exc.code, "message": exc.message})
            if self.consecutive_errors >= 3:
                self.escalations.append(f"{self.agent_id} blocked on {milestone.id}: {exc.code}")
            return {
                "ok": False,
                "local_recovery": False,
                "code": exc.code,
                "message": exc.message,
                "acked_directives": acked,
            }
        except Exception as exc:
            self.consecutive_errors += 1
            backoff_s = self._next_backoff_s()
            logger.warning(
                "Worker %s action %s failed unexpectedly on %s: %s (backoff=%.2fs)",
                self.agent_id,
                tool_name,
                milestone.id,
                exc,
                backoff_s,
            )
            self._append_turn({"tool": tool_name, "ok": False, "code": "WORKER_ERROR", "message": str(exc)[:120]})
            if self.consecutive_errors >= 3:
                self.escalations.append(f"{self.agent_id} error on {milestone.id}: {type(exc).__name__}")
            if backoff_s > 0.0:
                await asyncio.sleep(backoff_s)
            return {
                "ok": False,
                "local_recovery": False,
                "code": "WORKER_ERROR",
                "message": str(exc),
                "backoff_s": backoff_s,
                "acked_directives": acked,
            }


@dataclass
class SwarmRuntimeState:
    patches: dict[str, dict[str, Any]] = field(default_factory=dict)
    water_edges: list[dict[str, Any]] = field(default_factory=list)
    sites: dict[str, dict[str, Any]] = field(default_factory=dict)
    depot: dict[str, Any] | None = None
    depot_stocked: set[str] = field(default_factory=set)
    scout_prestocked: bool = False
    power_site: dict[str, Any] | None = None
    lab_site: dict[str, Any] | None = None
    electric_connectivity: dict[str, int | None] = field(default_factory=dict)
    iron_agent_id: str = "iron-1"
    copper_agent_id: str = "copper-1"
    spawned_specialists: set[str] = field(default_factory=set)
    dispatched_comms: set[tuple[str, str]] = field(default_factory=set)
    reservations: dict[str, str] = field(default_factory=dict)
    active_alerts: list[dict[str, Any]] = field(default_factory=list)
    seen_alert_keys: set[tuple[Any, ...]] = field(default_factory=set)
    worker_escalations: list[str] = field(default_factory=list)
    llm_frozen: bool = False
    budget_cap_usd: float = 5.0
    max_rpm: int = 30
    control_goal_version: int = 1
    pending_goal_changed: bool = False
    pending_operator_replan: bool = False
    pending_operator_note: str | None = None
    fault_injected: bool = False
    fault_degraded_observed: bool = False
    fault_patch_applied: bool = False
    fault_recovered: bool = False
    dag_updates_published: int = 0
    ws_events_received: int = 0
    commands_processed: int = 0
    last_published_key: str = ""


async def _find_resource_patch(
    client: FactorioAgentClient,
    agent_id: str,
    resource: str,
) -> dict[str, Any]:
    centers: tuple[tuple[float | None, float | None], ...] = (
        (None, None),
        (48.0, 0.0),
        (-48.0, 0.0),
        (0.0, 48.0),
        (0.0, -48.0),
    )
    for cx, cy in centers:
        res = await client.scan_resources(
            agent_id,
            radius=64.0,
            resource=resource,
            limit=10,
            x=cx,
            y=cy,
            thought=_clip_thought(f"Scanning {resource}"),
        )
        patches = res["data"]["patches"]
        if patches:
            return patches[0]
    raise RuntimeError(f"No '{resource}' patch found within extended bounded scan around origin")


async def _find_water_edges(
    client: FactorioAgentClient,
    agent_id: str,
) -> list[dict[str, Any]]:
    centers: tuple[tuple[float | None, float | None], ...] = (
        (None, None),
        (56.0, 0.0),
        (-56.0, 0.0),
        (0.0, 56.0),
        (0.0, -56.0),
        (56.0, 56.0),
        (-56.0, 56.0),
        (56.0, -56.0),
        (-56.0, -56.0),
    )
    for cx, cy in centers:
        with contextlib.suppress(FactorioApiError):
            res = await client.scan_water_edges(
                agent_id,
                radius=64.0,
                limit=8,
                x=cx,
                y=cy,
                thought="Scanning water shoreline",
            )
            placements = res.get("data", {}).get("placements") or []
            if placements:
                return list(placements)
    return []


async def _find_drill_and_furnace_pair(
    client: FactorioAgentClient,
    agent_id: str,
    patch: dict[str, Any],
) -> tuple[tuple[float, float], str, tuple[float, float]] | None:
    bounds = patch["bounds"]
    anchor_x = int(round(patch["nearest_tile"]["x"]))
    anchor_y = int(round(patch["nearest_tile"]["y"]))
    cx = int(round(patch["center"]["x"]))
    cy = int(round(patch["center"]["y"]))

    candidates: list[tuple[int, int]] = []
    seen: set[tuple[int, int]] = set()
    for base_x, base_y in ((anchor_x, anchor_y), (cx, cy)):
        for r in range(0, 8):
            for dx in range(-r, r + 1):
                for dy in range(-r, r + 1):
                    px, py = base_x + dx, base_y + dy
                    if (px, py) in seen:
                        continue
                    if (
                        bounds["min_x"] - 1 <= px <= bounds["max_x"] + 1
                        and bounds["min_y"] - 1 <= py <= bounds["max_y"] + 1
                    ):
                        seen.add((px, py))
                        candidates.append((px, py))

    dir_offsets: tuple[tuple[str, int, int], ...] = (
        ("east", 2, 0),
        ("west", -2, 0),
        ("south", 0, 2),
        ("north", 0, -2),
    )
    for px, py in candidates[:45]:
        drill_check = (
            await client.check_placement(
                agent_id,
                "burner-mining-drill",
                float(px),
                float(py),
                direction="north",
            )
        )["data"]
        if not drill_check.get("can_place"):
            continue
        for direction, ox, oy in dir_offsets:
            fx, fy = float(px + ox), float(py + oy)
            furnace_check = (
                await client.check_placement(
                    agent_id,
                    "stone-furnace",
                    fx,
                    fy,
                    direction="north",
                )
            )["data"]
            if furnace_check.get("can_place"):
                return (float(px), float(py)), direction, (fx, fy)
    return None


def _patch_zone_area(patch: dict[str, Any], pad: float = 2.0) -> dict[str, dict[str, float]]:
    bounds = patch["bounds"]
    min_x = float(bounds["min_x"]) - pad
    min_y = float(bounds["min_y"]) - pad
    max_x = float(bounds["max_x"]) + pad
    max_y = float(bounds["max_y"]) + pad
    if max_x <= min_x:
        max_x = min_x + 4.0
    if max_y <= min_y:
        max_y = min_y + 4.0
    return {
        "left_top": {"x": round(min_x, 1), "y": round(min_y, 1)},
        "right_bottom": {"x": round(max_x, 1), "y": round(max_y, 1)},
    }


def _boxes_overlap(a: dict[str, dict[str, float]], b: dict[str, dict[str, float]]) -> bool:
    return (
        a["left_top"]["x"] < b["right_bottom"]["x"]
        and a["right_bottom"]["x"] > b["left_top"]["x"]
        and a["left_top"]["y"] < b["right_bottom"]["y"]
        and a["right_bottom"]["y"] > b["left_top"]["y"]
    )


async def _ack_directives_safe(client: FactorioAgentClient, agent_id: str) -> None:
    try:
        state = await client.get_state(agent_id)
        for directive in state.get("pending_directives") or []:
            did = directive.get("directive_id")
            text = str(directive.get("text") or "")
            if did:
                await client.acknowledge_directive(
                    agent_id,
                    str(did),
                    status="acknowledged",
                    note=f"Swarm worker {agent_id} ack: {text[:40]}",
                )
                await client.set_thought(agent_id, _clip_thought(f"Ack: {text}"))
    except FactorioApiError:
        pass


async def _wait_if_paused(client: FactorioAgentClient, agent_id: str, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            state = await client.get_state(agent_id)
            await _ack_directives_safe(client, agent_id)
            if not state.get("paused"):
                return
        except FactorioApiError:
            return
        await asyncio.sleep(0.5)


async def _cleanup_swarm(client: FactorioAgentClient) -> None:
    with contextlib.suppress(FactorioApiError, Exception):
        for res in await client.list_reservations():
            if res.get("agent_id") in ALL_SWARM_AGENT_IDS:
                with contextlib.suppress(FactorioApiError, Exception):
                    await client.release_reservation(res["reservation_id"])
    with contextlib.suppress(FactorioApiError, Exception):
        existing = {a["id"] for a in await client.list_agents()}
        for aid in ALL_SWARM_AGENT_IDS:
            if aid in existing:
                with contextlib.suppress(FactorioApiError, Exception):
                    await client.remove_agent(aid)


async def _move_to_resilient(
    client: FactorioAgentClient,
    agent_id: str,
    x: float,
    y: float,
    *,
    radius: float = 3.5,
    timeout_s: float = 35.0,
    thought: str = "Moving",
) -> None:
    """Walk to (x, y) with fallback widening, nearby offsets, tree clearing, and clear-waypoint staging."""
    bot = client.agent(agent_id)
    eff_radius = max(float(radius), 2.5)
    last_exc: FactorioApiError | None = None

    # 1. Direct attempt with practical arrival radius
    try:
        await bot.move_to(x, y, radius=eff_radius, timeout_s=timeout_s, thought=_clip_thought(thought))
        return
    except FactorioApiError as exc:
        if exc.code not in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
            raise
        last_exc = exc

    # 2. Retry with wider radius and cardinal offset targets around (x, y)
    for ox, oy, rad in (
        (0.0, 0.0, max(eff_radius, 5.0)),
        (3.5, 0.0, 4.0),
        (-3.5, 0.0, 4.0),
        (0.0, 3.5, 4.0),
        (0.0, -3.5, 4.0),
    ):
        try:
            await bot.move_to(
                x + ox,
                y + oy,
                radius=rad,
                timeout_s=timeout_s,
                thought=_clip_thought(f"Rerouting: {thought}"),
            )
            return
        except FactorioApiError as exc:
            if exc.code not in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
                raise
            last_exc = exc

    # 3. Clear an obstructing tree near the character and stage via a clear waypoint toward origin (0, 0)
    with contextlib.suppress(FactorioApiError):
        await bot.mine_nearest(
            entity_type="tree",
            count=1,
            radius=6.0,
            timeout_s=15.0,
            thought="Clearing obstructing tree",
        )
    with contextlib.suppress(FactorioApiError):
        st = await bot.get_state()
        pos = st.get("position") or {}
        cx = float(pos.get("x", 0.0))
        cy = float(pos.get("y", 0.0))
        # Stage halfway toward origin or directly toward origin with wide radius
        for wx, wy, wr in ((cx * 0.5, cy * 0.5, 5.0), (0.0, 0.0, 6.0)):
            try:
                await bot.move_to(wx, wy, radius=wr, timeout_s=25.0, thought="Staging to clear path")
                break
            except FactorioApiError:
                continue

    # 4. Final attempt from cleared staging point with generous arrival radius
    try:
        await bot.move_to(
            x,
            y,
            radius=max(eff_radius, 4.5),
            timeout_s=timeout_s,
            thought=_clip_thought(thought),
        )
        return
    except FactorioApiError as exc:
        if exc.code not in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
            raise
        last_exc = exc

    if last_exc is not None:
        raise last_exc


def _patch_candidate_points(patch: Mapping[str, Any]) -> list[tuple[float, float]]:
    """Return deduplicated walkable candidate points across a resource patch."""
    pts: list[tuple[float, float]] = []
    seen: set[tuple[int, int]] = set()

    def _add(px: float, py: float) -> None:
        key = (int(round(px)), int(round(py)))
        if key not in seen:
            seen.add(key)
            pts.append((float(px), float(py)))

    nt = patch.get("nearest_tile")
    if isinstance(nt, Mapping) and "x" in nt and "y" in nt:
        _add(float(nt["x"]), float(nt["y"]))
    ctr = patch.get("center")
    if isinstance(ctr, Mapping) and "x" in ctr and "y" in ctr:
        _add(float(ctr["x"]), float(ctr["y"]))
    bounds = patch.get("bounds")
    if isinstance(bounds, Mapping):
        min_x = float(bounds.get("min_x", 0.0))
        max_x = float(bounds.get("max_x", 0.0))
        min_y = float(bounds.get("min_y", 0.0))
        max_y = float(bounds.get("max_y", 0.0))
        mid_x = (min_x + max_x) * 0.5
        mid_y = (min_y + max_y) * 0.5
        for bx, by in ((min_x, mid_y), (max_x, mid_y), (mid_x, min_y), (mid_x, max_y)):
            _add(bx, by)
    return pts


async def _mine_resource_resilient(
    client: FactorioAgentClient,
    agent_id: str,
    resource: str,
    needed_total: int,
    primary_patch: Mapping[str, Any] | None = None,
    *,
    timeout_s: float = 45.0,
    thought: str | None = None,
) -> None:
    """Gather `resource` until inventory >= `needed_total`, trying multiple patch tiles and scanned patches."""
    bot = client.agent(agent_id)
    st = await bot.get_state()
    have = int((st.get("inventory") or {}).get(resource, 0))
    if have >= needed_total:
        return

    candidates: list[tuple[float, float]] = []
    if primary_patch is not None:
        candidates.extend(_patch_candidate_points(primary_patch))

    # Also scan around the agent's current position for closer reachable patches
    with contextlib.suppress(FactorioApiError):
        scan_res = await bot.scan_resources(radius=64.0, resource=resource, limit=5)
        for p in (scan_res.get("data") or {}).get("patches") or []:
            if isinstance(p, Mapping):
                for pt in _patch_candidate_points(p):
                    if pt not in candidates:
                        candidates.append(pt)

    if not candidates:
        found = await _find_resource_patch(client, agent_id, resource)
        candidates.extend(_patch_candidate_points(found))

    label = thought or f"Mining {resource}"
    last_exc: Exception | None = None
    for tx, ty in candidates[:8]:
        st = await bot.get_state()
        have = int((st.get("inventory") or {}).get(resource, 0))
        if have >= needed_total:
            return
        remaining = needed_total - have
        try:
            await _move_to_resilient(
                client,
                agent_id,
                tx,
                ty,
                radius=3.5,
                timeout_s=35.0,
                thought=label,
            )
            await bot.mine_nearest(
                resource=resource,
                count=remaining,
                radius=14.0,
                timeout_s=max(timeout_s, remaining * 3.0),
                thought=_clip_thought(f"Mining {remaining}x {resource}"),
            )
            st_after = await bot.get_state()
            if int((st_after.get("inventory") or {}).get(resource, 0)) >= needed_total:
                return
        except FactorioApiError as exc:
            last_exc = exc
            if exc.code == "AGENT_PAUSED":
                raise
            continue

    st_final = await bot.get_state()
    if int((st_final.get("inventory") or {}).get(resource, 0)) < needed_total:
        if last_exc is not None:
            raise last_exc
        raise RuntimeError(f"{agent_id}: failed to gather {needed_total}x {resource}")


async def _ensure_raw_resource(
    client: FactorioAgentClient,
    agent_id: str,
    item_name: str,
    needed: int,
    patches: Mapping[str, dict[str, Any]],
) -> None:
    """Gather raw coal/stone/wood/ore if character holds fewer than `needed`."""
    state = await client.get_state(agent_id)
    have = int((state.get("inventory") or {}).get(item_name, 0))
    if have >= needed:
        return
    bot = client.agent(agent_id)
    if item_name == "wood":
        # Find nearest tree via scan_entities(type="tree") and chop via mine_nearest(entity_type="tree")
        for radius in (32.0, 64.0):
            trees = (await bot.scan_entities(radius=radius, type="tree", limit=10))["data"].get("entities") or []
            if trees:
                for tree in trees[:6]:
                    cur = int(((await bot.get_state()).get("inventory") or {}).get("wood", 0))
                    if cur >= needed:
                        return
                    tpos = tree["position"]
                    with contextlib.suppress(FactorioApiError):
                        await _move_to_resilient(
                            client,
                            agent_id,
                            float(tpos["x"]),
                            float(tpos["y"]),
                            radius=3.0,
                            timeout_s=30.0,
                            thought="Moving to tree",
                        )
                        await bot.mine_nearest(
                            entity_type="tree",
                            count=1,
                            radius=8.0,
                            timeout_s=20.0,
                            thought="Chopping tree for wood",
                        )
                cur_end = int(((await bot.get_state()).get("inventory") or {}).get("wood", 0))
                if cur_end >= needed:
                    return
        raise RuntimeError(f"{agent_id}: no reachable trees found within radius 64 to gather wood")

    patch = patches.get(item_name)
    await _mine_resource_resilient(
        client,
        agent_id,
        item_name,
        needed,
        patch,
        thought=f"Gathering {item_name}",
    )


async def _ensure_stone_furnace(client: FactorioAgentClient, agent_id: str) -> None:
    """Ensure the worker holds at least 1 stone-furnace, mining stone & crafting if needed."""
    state = await client.get_state(agent_id)
    inv = state.get("inventory") or {}
    if int(inv.get("stone-furnace", 0)) >= 1:
        return
    bot = client.agent(agent_id)
    if int(inv.get("stone", 0)) < 5:
        await _mine_resource_resilient(
            client,
            agent_id,
            "stone",
            5,
            thought="Mining stone for furnace",
        )
    await bot.craft_item(
        "stone-furnace",
        count=1,
        timeout_s=20.0,
        thought="Crafting stone-furnace",
    )


def _boiler_water_ports(
    bx: float,
    by: float,
    bdir: str,
) -> tuple[tuple[tuple[float, float], tuple[float, float]], tuple[tuple[float, float], tuple[float, float]]]:
    """Return ((ext_port_1, int_port_1), (ext_port_2, int_port_2)) for Factorio 2.1 boiler water inlets."""
    if bdir == "north":
        return (
            ((bx - 2.0, by + 0.5), (bx - 1.0, by + 0.5)),
            ((bx + 2.0, by + 0.5), (bx + 1.0, by + 0.5)),
        )
    if bdir == "south":
        return (
            ((bx + 2.0, by - 0.5), (bx + 1.0, by - 0.5)),
            ((bx - 2.0, by - 0.5), (bx - 1.0, by - 0.5)),
        )
    if bdir == "east":
        return (
            ((bx - 0.5, by - 2.0), (bx - 0.5, by - 1.0)),
            ((bx - 0.5, by + 2.0), (bx - 0.5, by + 1.0)),
        )
    # west
    return (
        ((bx + 0.5, by + 2.0), (bx + 0.5, by + 1.0)),
        ((bx + 0.5, by - 2.0), (bx + 0.5, by - 1.0)),
    )


def _rect_tile_centers(cx: float, cy: float, width: int, height: int) -> set[tuple[float, float]]:
    """Return the set of 1x1 tile centers covered by an axis-aligned width x height entity."""
    min_x = cx - (width / 2.0) + 0.5
    min_y = cy - (height / 2.0) + 0.5
    return {
        (round(min_x + ix, 1), round(min_y + iy, 1))
        for ix in range(width)
        for iy in range(height)
    }


def _boiler_occupied_tiles(bx: float, by: float, bdir: str) -> set[tuple[float, float]]:
    if bdir in ("north", "south"):
        return _rect_tile_centers(bx, by, 3, 2)
    return _rect_tile_centers(bx, by, 2, 3)


def _steam_engine_occupied_tiles(ex: float, ey: float, edir: str) -> set[tuple[float, float]]:
    if edir in ("north", "south"):
        return _rect_tile_centers(ex, ey, 3, 5)
    return _rect_tile_centers(ex, ey, 5, 3)


async def _plan_pipe_route(
    bot: Any,
    start_tile: tuple[float, float],
    target_tiles: set[tuple[float, float]],
    blocked_tiles: set[tuple[float, float]],
    pipe_ok_cache: dict[tuple[float, float], bool],
    *,
    max_len: int = 12,
) -> list[tuple[float, float]] | None:
    """BFS a valid 1x1 pipe path from pump output tile `start_tile` to any tile in `target_tiles`."""
    start = (round(start_tile[0], 1), round(start_tile[1], 1))
    targets = {(round(tx, 1), round(ty, 1)) for tx, ty in target_tiles}
    blocked = {(round(bx, 1), round(by, 1)) for bx, by in blocked_tiles}

    if start in blocked:
        return None

    async def _can_place_pipe(tile: tuple[float, float]) -> bool:
        if tile in blocked:
            return False
        cached = pipe_ok_cache.get(tile)
        if cached is not None:
            return cached
        chk = (await bot.check_placement("pipe", tile[0], tile[1]))["data"]
        ok = bool(chk.get("can_place"))
        pipe_ok_cache[tile] = ok
        return ok

    if not await _can_place_pipe(start):
        return None
    if start in targets:
        return [start]

    queue: collections.deque[tuple[tuple[float, float], list[tuple[float, float]]]] = collections.deque(
        [(start, [start])]
    )
    visited: set[tuple[float, float]] = {start}
    expansions = 0
    while queue and expansions < 120:
        cur, path = queue.popleft()
        expansions += 1
        if len(path) >= max_len:
            continue
        cx, cy = cur
        # Sort neighbors toward nearest target for fast convergence
        neighbors = [
            (round(cx + 1.0, 1), cy),
            (round(cx - 1.0, 1), cy),
            (cx, round(cy + 1.0, 1)),
            (cx, round(cy - 1.0, 1)),
        ]
        neighbors.sort(
            key=lambda n: min(abs(n[0] - t[0]) + abs(n[1] - t[1]) for t in targets)
        )
        for nxt in neighbors:
            if nxt in visited or nxt in blocked:
                continue
            visited.add(nxt)
            if not await _can_place_pipe(nxt):
                continue
            new_path = [*path, nxt]
            if nxt in targets:
                return new_path
            queue.append((nxt, new_path))
    return None


class GeminiSwarmRunner:
    """Orchestrates the live multi-agent Factorio Swarm with MilestoneDagReconciler + PR-9 control plane."""

    def __init__(
        self,
        *,
        broker_url: str = "http://127.0.0.1:8000",
        mode: Literal["auto", "gemini", "heuristic"] = "auto",
        preset: Literal["smelting", "steam_power", "red_science", "automation"] = "smelting",
        goal: str | None = None,
        model: str = "gemini-2.5-flash",
        coordinator_model: str = "gemini-2.5-flash",
        duration: float = 180.0,
        inject_fault: bool = False,
        skip_cleanup: bool = False,
        escalation_backoff_s: float = MIN_ESCALATION_BACKOFF_S,
        stuck_timeout_s: float = 25.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.broker_url = broker_url.rstrip("/")
        self.mode: Literal["gemini", "heuristic"] = resolve_mode(mode)
        self.preset = preset
        self.goal = goal if goal is not None else DEFAULT_PRESET_GOALS.get(preset, DEFAULT_PRESET_GOALS["smelting"])
        self.model = model
        self.coordinator_model = coordinator_model
        self.duration = float(duration)
        self.inject_fault = inject_fault
        self.skip_cleanup = skip_cleanup
        self._escalation_backoff_s = max(MIN_ESCALATION_BACKOFF_S, float(escalation_backoff_s))
        self._clock = clock
        self._escalation_retry_after: dict[str, float] = {}

        self.reconciler = MilestoneDagReconciler(
            build_initial_swarm_nodes(self.goal, preset=preset),
            goal=self.goal,
            dag_version=1,
            cooldown_s=30.0,
            alert_ttl_s=ALERT_TTL_S,
            clock=clock,
        )
        self.state = SwarmRuntimeState()
        self.watchdog = _StuckBotWatchdog(stuck_timeout_s=stuck_timeout_s, clock=clock)
        self._coord_llm: GeminiCoordinatorPolicy | None = (
            GeminiCoordinatorPolicy(model=coordinator_model) if self.mode == "gemini" else None
        )
        self._worker_tasks: dict[str, asyncio.Task[None]] = {}
        self._run_deadline: float | None = None
        self._enable_specialist_spawn: bool = False
        self._stop_event = asyncio.Event()
        self._reconcile_lock = asyncio.Lock()

    def _prune_runtime_alerts(self) -> list[dict[str, Any]]:
        now = float(self._clock())
        fresh: list[dict[str, Any]] = []
        for alert in self.state.active_alerts:
            rec_at = alert.get("received_at")
            if isinstance(rec_at, (int, float)) and (now - float(rec_at)) > ALERT_TTL_S:
                continue
            fresh.append(alert)
        self.state.active_alerts = fresh
        return list(fresh)

    def _record_runtime_alert(self, payload: dict[str, Any], *, seq: int | None = None) -> None:
        key: tuple[Any, ...] = (
            ("seq", seq)
            if seq is not None
            else (
                "wid",
                payload.get("world_event_id"),
            )
            if payload.get("world_event_id") is not None
            else (
                "sig",
                payload.get("incident_type"),
                payload.get("unit_number"),
                payload.get("entity_name"),
                payload.get("zone"),
                payload.get("agent_id"),
            )
        )
        if key in self.state.seen_alert_keys:
            return
        self.state.seen_alert_keys.add(key)
        if len(self.state.seen_alert_keys) > 500:
            self.state.seen_alert_keys.clear()
        stamped = dict(payload)
        stamped["received_at"] = float(self._clock())
        if seq is not None:
            stamped["seq"] = seq
        self.state.active_alerts.append(stamped)

    def _is_llm_effectively_frozen(self) -> bool:
        if self.state.llm_frozen:
            return True
        if self._coord_llm is not None and bool(getattr(self._coord_llm, "circuit_open", False)):
            return True
        return False

    async def _publish_dag(self, client: FactorioAgentClient, *, force: bool = False) -> dict[str, Any]:
        snap = self.reconciler.snapshot()
        key = json.dumps(
            {
                "v": snap.dag_version,
                "goal": snap.goal,
                "llm": snap.coordinator_llm_calls,
                "nodes": [
                    (n.id, n.status, n.assigned_agent_id, n.degraded_reason, tuple(n.blocked_by))
                    for n in snap.nodes
                ],
            },
            sort_keys=True,
        )
        if not force and key == self.state.last_published_key:
            return snap.model_dump()
        self.state.last_published_key = key
        self.state.dag_updates_published += 1
        return await client.publish_dag_snapshot(snap)

    async def _ws_listener(self, client: FactorioAgentClient) -> None:
        try:
            async for env in client.stream_events():
                if self._stop_event.is_set():
                    break
                self.state.ws_events_received += 1
                kind = env.get("kind")
                seq = env.get("seq") if isinstance(env.get("seq"), int) else None
                payload = env.get("payload") or {}
                if kind == "alert" and isinstance(payload, dict):
                    self._record_runtime_alert(payload, seq=seq)
                elif kind == "world_event" and isinstance(payload, dict):
                    if payload.get("subtype") == "entity_died":
                        self._record_runtime_alert(
                            {
                                "incident_type": "ENTITY_LOST",
                                "entity_name": payload.get("entity_name"),
                                "agent_id": payload.get("agent_id"),
                                "owner_agent_id": payload.get("owner_agent_id"),
                                "position": payload.get("position"),
                                "world_event_id": payload.get("id"),
                            },
                            seq=seq,
                        )
                elif kind == "control" and isinstance(payload, dict):
                    action = payload.get("action")
                    if action == "goal_updated":
                        new_goal = str(payload.get("goal") or "").strip()
                        new_ver = int(payload.get("goal_version") or 0)
                        if new_goal and new_ver > self.state.control_goal_version:
                            self.state.control_goal_version = new_ver
                            self.goal = new_goal
                            self.reconciler.set_goal(new_goal)
                            self.state.pending_goal_changed = True
                    elif action == "swarm_control_updated":
                        ctrl = payload.get("control")
                        if isinstance(ctrl, Mapping):
                            if "llm_frozen" in ctrl:
                                self.state.llm_frozen = bool(ctrl["llm_frozen"])
                            if ctrl.get("policy_mode") == "heuristic":
                                self.state.llm_frozen = True
                            elif ctrl.get("policy_mode") == "gemini" and not ctrl.get("llm_frozen"):
                                self.state.llm_frozen = False
                            if ctrl.get("budget_cap_usd") is not None:
                                self.state.budget_cap_usd = float(ctrl["budget_cap_usd"])
                            if ctrl.get("max_rpm") is not None:
                                self.state.max_rpm = int(ctrl["max_rpm"])
        except (asyncio.CancelledError, FactorioApiError):
            pass

    async def _poll_control_plane(self, client: Any) -> None:
        """Poll SwarmControlState and execute queued SwarmCommandRecords cleanly."""
        if hasattr(client, "get_swarm_control"):
            with contextlib.suppress(Exception):
                ctrl = await client.get_swarm_control()
                if isinstance(ctrl, Mapping):
                    self.state.llm_frozen = bool(ctrl.get("llm_frozen", False)) or (
                        ctrl.get("policy_mode") == "heuristic"
                    )
                    if ctrl.get("budget_cap_usd") is not None:
                        self.state.budget_cap_usd = float(ctrl["budget_cap_usd"])
                    if ctrl.get("max_rpm") is not None:
                        self.state.max_rpm = int(ctrl["max_rpm"])
                    gv = int(ctrl.get("goal_version") or 1)
                    goal_text = str(ctrl.get("goal") or "").strip()
                    if goal_text and gv > self.state.control_goal_version:
                        self.state.control_goal_version = gv
                        self.goal = goal_text
                        async with self._reconcile_lock:
                            self.reconciler.set_goal(goal_text)
                        self.state.pending_goal_changed = True

        if not hasattr(client, "list_swarm_commands"):
            return
        commands: list[dict[str, Any]] = []
        with contextlib.suppress(Exception):
            commands = list(await client.list_swarm_commands(status="pending"))

        for cmd in commands:
            cid = str(cmd.get("command_id") or "")
            ctype = str(cmd.get("command") or "")
            aid = cmd.get("agent_id")
            nid = cmd.get("node_id")
            note = cmd.get("note")
            if not cid:
                continue
            ack_status: Literal["acknowledged", "failed"] = "acknowledged"
            ack_note = f"Executed {ctype}"
            try:
                if ctype == "reset_bot" and isinstance(aid, str) and aid:
                    await self.watchdog.recover_bot(
                        client,
                        aid,
                        reservations=self.state.reservations,
                    )
                    ack_note = f"Reset & nudged {aid}"
                elif ctype == "retry_node" and isinstance(nid, str) and nid:
                    async with self._reconcile_lock:
                        self.reconciler.reset_node(nid)
                    ack_note = f"Reset node {nid} to READY"
                elif ctype == "force_replan":
                    self.state.pending_operator_replan = True
                    self.state.pending_operator_note = str(note or "Operator force_replan")
                    ack_note = "Scheduled operator_replan escalation"
                elif ctype == "inject_fault":
                    target_aid = str(aid or self.state.iron_agent_id)
                    if self.state.sites.get(target_aid):
                        await self._inject_iron_fault(client, target_aid)
                    elif hasattr(client, "trigger_drill"):
                        await client.trigger_drill("furnace_loss", agent_id=target_aid)
                    ack_note = f"Injected fault for {target_aid}"
                elif ctype == "save_checkpoint":
                    raw_name = str(note or f"swarm-ckpt-{int(time.time())}")
                    safe_name = re.sub(r"[^A-Za-z0-9_-]", "-", raw_name)[:48] or "swarm-ckpt"
                    if hasattr(client, "save_checkpoint"):
                        await client.save_checkpoint(safe_name)
                    ack_note = f"Saved checkpoint {safe_name}"
                elif ctype == "stop_swarm":
                    self._stop_event.set()
                    ack_note = "Stopping swarm gracefully"
                else:
                    ack_status = "failed"
                    ack_note = f"Missing target or unsupported command {ctype}"
            except Exception as exc:
                ack_status = "failed"
                ack_note = f"{type(exc).__name__}: {exc}"[:200]

            self.state.commands_processed += 1
            if hasattr(client, "ack_swarm_command"):
                with contextlib.suppress(Exception):
                    await client.ack_swarm_command(cid, status=ack_status, note=ack_note)

    async def _spawn_unlocked_specialists_locked(
        self,
        client: FactorioAgentClient,
        deadline: float | None,
    ) -> bool:
        """Spawn unlocked specialists (called while holding _reconcile_lock, before assign_workers)."""
        if not self._enable_specialist_spawn:
            return False
        to_spawn: list[tuple[str, str, dict[str, float]]] = []
        m3 = self.reconciler.get_node("M3_steam_power")
        if (
            m3 is not None
            and m3.status in ("READY", "DEGRADED")
            and "power-1" not in self.state.spawned_specialists
        ):
            to_spawn.append(("power-1", "power", {"x": 0.0, "y": 4.0}))
        m4 = self.reconciler.get_node("M4_lab_and_red_science")
        m5 = self.reconciler.get_node("M5_research_automation")
        if (
            (
                (m4 is not None and m4.status in ("READY", "DEGRADED"))
                or (m5 is not None and m5.status in ("READY", "DEGRADED"))
            )
            and "science-1" not in self.state.spawned_specialists
        ):
            to_spawn.append(("science-1", "science", {"x": 3.0, "y": 4.0}))

        if not to_spawn:
            return False

        for agent_id, role, pos in to_spawn:
            with contextlib.suppress(FactorioApiError):
                await client.spawn_agent(
                    agent_id,
                    parent_agent_id="coord-1",
                    role=role,
                    starter_kit="empty",
                    position=pos,
                )
            self.state.spawned_specialists.add(agent_id)
            if agent_id not in self._worker_tasks:
                self._worker_tasks[agent_id] = asyncio.create_task(
                    self._worker_loop(client, agent_id, role, deadline),
                    name=f"worker-{agent_id}",
                )
            with contextlib.suppress(FactorioApiError):
                await client.say(
                    "coord-1",
                    f"Spawned specialist {agent_id} ({role}) for next phase!",
                    thought=_clip_thought(f"Spawned {agent_id}"),
                )
        return True

    async def _refresh_electric_connectivity(self, client: FactorioAgentClient) -> None:
        """Inspect steam-engine, power pole, and lab to maintain ground-truth electric_network_id map."""
        if not self.state.power_site and not self.state.lab_site:
            return
        inspector = "power-1" if "power-1" in self.state.spawned_specialists else "scout-1"
        if self.state.power_site:
            for key, field_name in (("steam_engine", "steam_engine_unit"), ("power_pole", "pole_unit")):
                unit = self.state.power_site.get(field_name)
                if unit:
                    try:
                        info = (await client.inspect_entity(inspector, unit_number=int(unit)))["data"]
                        self.state.electric_connectivity[key] = info.get("electric_network_id")
                    except FactorioApiError:
                        self.state.electric_connectivity[key] = None
        if self.state.lab_site and self.state.lab_site.get("lab_unit"):
            try:
                info = (
                    await client.inspect_entity(inspector, unit_number=int(self.state.lab_site["lab_unit"]))
                )["data"]
                self.state.electric_connectivity["lab_anchor"] = info.get("electric_network_id")
            except FactorioApiError:
                self.state.electric_connectivity["lab_anchor"] = None

    async def _reconcile_and_escalate(
        self,
        client: FactorioAgentClient,
        *,
        fresh: bool = True,
        force_publish: bool = False,
    ) -> dict[str, Any]:
        async with self._reconcile_lock:
            tel = await client.get_telemetry(fresh=fresh)
            active_alerts = self._prune_runtime_alerts()
            connectivity = dict(self.state.electric_connectivity) if self.state.electric_connectivity else None
            snap = self.reconciler.reconcile(
                tel,
                active_alerts=active_alerts,
                electric_network_connectivity=connectivity,
            )
            if any(n.status == "DEGRADED" for n in snap.nodes):
                self.state.fault_degraded_observed = True
                await self._publish_dag(client, force=True)

            goal_changed = self.state.pending_goal_changed
            operator_replan = self.state.pending_operator_replan
            operator_note = self.state.pending_operator_note
            self.state.pending_goal_changed = False
            self.state.pending_operator_replan = False
            self.state.pending_operator_note = None

            packet = self.reconciler.build_escalation_if_needed(
                tel,
                active_alerts=active_alerts,
                worker_escalations=list(self.state.worker_escalations),
                goal_changed=goal_changed,
                operator_replan=operator_replan,
                operator_note=operator_note,
            )
            self.state.worker_escalations.clear()

            if packet is not None and packet.trigger in (
                "worker_escalation",
                "hostile_alert",
                "goal_changed",
                "operator_replan",
            ):
                esc_key = (
                    f"{packet.trigger}:{packet.dag_version}:"
                    + ",".join(str(d.get("id") or "") for d in packet.degraded_nodes)
                )
                now = float(self._clock())
                retry_after = self._escalation_retry_after.get(esc_key, 0.0)
                if now >= retry_after:
                    patch: DagPatch | None = None
                    used_llm = False
                    frozen = self._is_llm_effectively_frozen()
                    if self._coord_llm is not None and not frozen:
                        used_llm = True
                        if hasattr(self._coord_llm, "budget_cap_usd"):
                            self._coord_llm.budget_cap_usd = self.state.budget_cap_usd
                        if hasattr(self._coord_llm, "max_rpm"):
                            self._coord_llm.max_rpm = self.state.max_rpm
                        try:
                            patch = await self._coord_llm.propose_patch(
                                packet,
                                self.reconciler,
                            )
                        except Exception as exc:
                            logger.warning(
                                "Coordinator LLM propose_patch failed (%s); falling back to heuristic recovery",
                                exc,
                            )
                            self._escalation_retry_after[esc_key] = now + self._escalation_backoff_s
                            patch = build_heuristic_recovery_patch(packet, self.reconciler)
                    else:
                        patch = build_heuristic_recovery_patch(packet, self.reconciler)

                    record = None
                    if patch is not None:
                        try:
                            record = self.reconciler.apply_patch(patch)
                        except DagPatchError as exc:
                            logger.warning("DAG patch rejected (%s): %s", exc.code, exc.message)
                            if used_llm:
                                fallback = build_heuristic_recovery_patch(packet, self.reconciler)
                                if fallback is not None:
                                    try:
                                        record = self.reconciler.apply_patch(fallback)
                                    except DagPatchError as fb_exc:
                                        logger.warning(
                                            "Heuristic fallback patch rejected (%s): %s",
                                            fb_exc.code,
                                            fb_exc.message,
                                        )
                            if record is None:
                                self._escalation_retry_after[esc_key] = now + self._escalation_backoff_s
                    elif used_llm:
                        self._escalation_retry_after[esc_key] = now + self._escalation_backoff_s

                    if record is not None:
                        self._escalation_retry_after.pop(esc_key, None)
                        self.state.fault_patch_applied = True
                        self.state.active_alerts.clear()
                        with contextlib.suppress(FactorioApiError):
                            await client.say(
                                "coord-1",
                                f"DAG v{record.dag_version} patch: {record.summary}",
                                thought=_clip_thought(f"Patched DAG v{record.dag_version}"),
                            )
                        for degraded_node in snap.nodes:
                            if degraded_node.status == "DEGRADED" and degraded_node.assigned_agent_id:
                                await _safe_message_agent(
                                    client,
                                    "coord-1",
                                    degraded_node.assigned_agent_id,
                                    f"Fault alert: {degraded_node.id} degraded — rebuild immediately!",
                                    thought="Fault rebuild alert",
                                )
                        snap = self.reconciler.reconcile(
                            tel,
                            electric_network_connectivity=connectivity,
                        )

            if await self._spawn_unlocked_specialists_locked(client, self._run_deadline):
                tel = await client.get_telemetry(fresh=True)

            self.reconciler.assign_workers(tel.get("agents", []), tel.get("reservations", []))
            active_agent_ids = {
                str(a.get("id")) for a in (tel.get("agents") or []) if isinstance(a, Mapping) and a.get("id")
            }
            for node in self.reconciler.nodes.values():
                assigned = node.assigned_agent_id
                if (
                    assigned
                    and assigned != "coord-1"
                    and assigned in active_agent_ids
                    and node.status in ("READY", "RUNNING", "DEGRADED")
                    and (assigned, node.id) not in self.state.dispatched_comms
                ):
                    self.state.dispatched_comms.add((assigned, node.id))
                    await _safe_message_agent(
                        client,
                        "coord-1",
                        assigned,
                        f"Assigned {node.id}: {node.title or node.zone}",
                        thought=_clip_thought(f"Dispatch {assigned}: {node.id}"),
                    )
            await self._publish_dag(client, force=force_publish)
            return tel

    async def _run_recon(self, client: FactorioAgentClient) -> None:
        scout = client.agent("scout-1")
        await _wait_if_paused(client, "scout-1", self._stop_event)
        await scout.say("Swarm recon online — scanning coal, iron, copper, water.", thought="Scanning resources")

        coal_patch = await _find_resource_patch(client, "scout-1", "coal")
        iron_patch = await _find_resource_patch(client, "scout-1", "iron-ore")
        copper_patch = await _find_resource_patch(client, "scout-1", "copper-ore")
        stone_patch: dict[str, Any] | None = None
        with contextlib.suppress(RuntimeError, FactorioApiError):
            stone_patch = await _find_resource_patch(client, "scout-1", "stone")
        water_edges = await _find_water_edges(client, "scout-1")

        self.state.patches = {
            "coal": coal_patch,
            "iron-ore": iron_patch,
            "copper-ore": copper_patch,
        }
        if stone_patch is not None:
            self.state.patches["stone"] = stone_patch
        self.state.water_edges = water_edges

        async with self._reconcile_lock:
            iron_node = self.reconciler.get_node("M1_iron_smelt")
            if iron_node is not None:
                iron_node.zone_center = Position(
                    x=float(iron_patch["center"]["x"]),
                    y=float(iron_patch["center"]["y"]),
                )
            copper_node = self.reconciler.get_node("M2_copper_smelt")
            if copper_node is not None:
                copper_node.zone_center = Position(
                    x=float(copper_patch["center"]["x"]),
                    y=float(copper_patch["center"]["y"]),
                )
            if water_edges:
                wpos = water_edges[0]["position"]
                for nid in ("M3_steam_power", "M4_lab_and_red_science", "M5_research_automation"):
                    node = self.reconciler.get_node(nid)
                    if node is not None:
                        node.zone_center = Position(x=float(wpos["x"]), y=float(wpos["y"]))

        with contextlib.suppress(FactorioApiError):
            await scout.add_chart_tag(
                iron_patch["center"]["x"],
                iron_patch["center"]["y"],
                text="Iron Smelting",
                icon="iron-plate",
                thought="Tagged iron patch",
            )
            await scout.add_chart_tag(
                copper_patch["center"]["x"],
                copper_patch["center"]["y"],
                text="Copper Smelting",
                icon="copper-plate",
                thought="Tagged copper patch",
            )
            if water_edges:
                wpos = water_edges[0]["position"]
                await scout.add_chart_tag(
                    wpos["x"],
                    wpos["y"],
                    text="Steam Power Shore",
                    icon="offshore-pump",
                    thought="Tagged water shore",
                )

        # In multi-phase presets, scout places a shared Depot wooden-chest near origin
        if self.preset != "smelting":
            with contextlib.suppress(Exception):
                await _ensure_raw_resource(client, "scout-1", "wood", 2, self.state.patches)
                await craft_tree(scout, "wooden-chest", 1)
                chk = (await scout.check_placement("wooden-chest", 4.5, 4.5))["data"]
                dx, dy = 4.5, 4.5
                if not chk.get("can_place") and chk.get("nearest_valid_position"):
                    dx = float(chk["nearest_valid_position"]["x"])
                    dy = float(chk["nearest_valid_position"]["y"])
                await scout.move_to(dx, dy, radius=3.5, timeout_s=25.0, thought="Placing shared Depot")
                placed = (await scout.place_entity("wooden-chest", dx, dy, thought="Built shared Depot"))["data"]
                self.state.depot = {
                    "unit_number": int(placed["unit_number"]),
                    "position": (dx, dy),
                }
                with contextlib.suppress(FactorioApiError):
                    await scout.add_chart_tag(dx, dy, text="Shared Depot", icon="wooden-chest")

        async with self._reconcile_lock:
            self.reconciler.mark_manual_done("M0_recon")
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _ensure_zone_reservation(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        *,
        label: str,
        area: dict[str, dict[str, float]],
        task_key: str,
        strict: bool = True,
        ttl_s: float = 300.0,
    ) -> str | None:
        """Reuse/renew an existing reservation for `agent_id` instead of leaking duplicates on retry."""
        existing_id = self.state.reservations.get(agent_id)
        if existing_id:
            try:
                await client.renew_reservation(existing_id, ttl_s=ttl_s)
                return existing_id
            except FactorioApiError:
                self.state.reservations.pop(agent_id, None)

        bot = client.agent(agent_id)
        try:
            res = await bot.reserve_zone(
                label=label,
                area=area,
                task_key=task_key,
                strict=strict,
                ttl_s=ttl_s,
            )
            rid = str(res["reservation"]["reservation_id"])
            self.state.reservations[agent_id] = rid
            return rid
        except FactorioApiError:
            return None

    async def _deposit_plates_to_depot(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        plate_name: str,
        furnace_unit: int,
    ) -> None:
        if not self.state.depot:
            return
        bot = client.agent(agent_id)
        site = self.state.sites.get(agent_id) or {}
        furnace_targets: list[tuple[int, tuple[float, float] | None]] = [
            (furnace_unit, site.get("furnace_pos"))
        ]
        for extra in site.get("extra_furnaces") or []:
            eunit = int(extra["unit_number"])
            if eunit != furnace_unit:
                furnace_targets.append((eunit, extra.get("pos")))
        for f_unit, f_pos in furnace_targets:
            for _ in range(3):
                try:
                    res = await bot.take_items(
                        plate_name,
                        count=100,
                        unit_number=f_unit,
                        inventory="output",
                        thought=_clip_thought(f"Collecting {plate_name}"),
                    )
                    taken = int((res.get("data") or {}).get("taken") or 0)
                    if taken < 100:
                        break
                except FactorioApiError as exc:
                    if exc.code == "OUT_OF_REACH" and f_pos is not None:
                        await _move_to_resilient(
                            client,
                            agent_id,
                            f_pos[0],
                            f_pos[1],
                            radius=4.0,
                            timeout_s=20.0,
                            thought=_clip_thought(f"Collecting {plate_name}"),
                        )
                        continue
                    break
        st = await bot.get_state()
        inv = st.get("inventory") or {}
        dx, dy = self.state.depot["position"]
        to_deposit = [
            (item, int(inv.get(item, 0)))
            for item in ("iron-plate", "copper-plate")
            if int(inv.get(item, 0)) > 0
        ]
        if to_deposit:
            await _move_to_resilient(
                client,
                agent_id,
                dx,
                dy,
                radius=3.5,
                timeout_s=30.0,
                thought="Hauling to Shared Depot",
            )
            deposited_parts: list[str] = []
            for item, qty in to_deposit:
                with contextlib.suppress(FactorioApiError):
                    await bot.insert_items(
                        item,
                        count=qty,
                        unit_number=int(self.state.depot["unit_number"]),
                        inventory="chest",
                        thought=_clip_thought(f"Deposited {qty}x {item}"),
                    )
                    deposited_parts.append(f"{qty} {item}")
            if deposited_parts:
                recipient = "power-1" if "power-1" in self.state.spawned_specialists else "coord-1"
                await _safe_message_agent(
                    client,
                    agent_id,
                    recipient,
                    f"Deposited {', '.join(deposited_parts)} at Shared Depot",
                    thought="Depot handoff sent",
                )
        self.state.depot_stocked.add(plate_name)

    async def _withdraw_plates_for_specialist(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        needed_items: Mapping[str, int],
    ) -> None:
        """Withdraw needed iron/copper plates from Shared Depot (waiting briefly for smelters) and/or furnaces."""
        bot = client.agent(agent_id)
        # Wait up to 20s for smelters to finish their Depot drop-off before checking furnaces
        if self.state.depot:
            wait_until = time.monotonic() + 20.0
            while (
                not {"iron-plate", "copper-plate"}.issubset(self.state.depot_stocked)
                and time.monotonic() < wait_until
                and not self._stop_event.is_set()
            ):
                await asyncio.sleep(0.5)

        for item_name, target_qty in needed_items.items():
            deadline = time.monotonic() + 90.0
            while time.monotonic() < deadline and not self._stop_event.is_set():
                st = await bot.get_state()
                have = int((st.get("inventory") or {}).get(item_name, 0))
                if have >= target_qty:
                    break
                want = target_qty - have

                # 1. Check Shared Depot first
                if self.state.depot:
                    dx, dy = self.state.depot["position"]
                    await _move_to_resilient(
                        client,
                        agent_id,
                        dx,
                        dy,
                        radius=4.0,
                        timeout_s=30.0,
                        thought="Withdrawing from Depot",
                    )
                    with contextlib.suppress(FactorioApiError):
                        await bot.take_items(
                            item_name,
                            count=want,
                            unit_number=int(self.state.depot["unit_number"]),
                            inventory="chest",
                            thought=_clip_thought(f"Taking {item_name}"),
                        )
                    st = await bot.get_state()
                    have = int((st.get("inventory") or {}).get(item_name, 0))
                    if have >= target_qty:
                        break

                # 2. Check the corresponding smelter's furnace outputs (primary + extra furnaces)
                owner_aid = self.state.iron_agent_id if item_name == "iron-plate" else self.state.copper_agent_id
                site = self.state.sites.get(owner_aid)
                if site and site.get("furnace_unit"):
                    furnace_list: list[tuple[int, tuple[float, float]]] = [
                        (int(site["furnace_unit"]), site["furnace_pos"])
                    ]
                    for extra in site.get("extra_furnaces") or []:
                        furnace_list.append((int(extra["unit_number"]), extra["pos"]))
                    for f_unit, (fx, fy) in furnace_list:
                        if have >= target_qty:
                            break
                        await _move_to_resilient(
                            client,
                            agent_id,
                            fx,
                            fy,
                            radius=4.0,
                            timeout_s=30.0,
                            thought=_clip_thought(f"Fetching {item_name}"),
                        )
                        with contextlib.suppress(FactorioApiError):
                            await bot.take_items(
                                item_name,
                                count=target_qty - have,
                                unit_number=f_unit,
                                inventory="output",
                                thought=_clip_thought(f"Taking {item_name}"),
                            )
                        st = await bot.get_state()
                        have = int((st.get("inventory") or {}).get(item_name, 0))
                    if have >= target_qty:
                        break
                await bot.wait_ticks(ticks=120, timeout_s=10.0, thought=_clip_thought(f"Waiting for {item_name}"))

    async def _run_smelter_milestone(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        *,
        milestone_id: str,
        ore_name: str,
        plate_name: str,
        target_plates: int = 10,
    ) -> None:
        async with self._reconcile_lock:
            node = self.reconciler.get_node(milestone_id)
            if node is not None and node.invariant_rule is not None:
                node.invariant_rule.agent_id = agent_id
        if milestone_id == "M1_iron_smelt":
            self.state.iron_agent_id = agent_id
        elif milestone_id == "M2_copper_smelt":
            self.state.copper_agent_id = agent_id

        bot = client.agent(agent_id)
        ore_patch = self.state.patches[ore_name]
        coal_patch = self.state.patches["coal"]
        other_ore = "copper-ore" if ore_name == "iron-ore" else "iron-ore"
        other_patch = self.state.patches[other_ore]

        area = _patch_zone_area(ore_patch, pad=2.0)
        other_area = _patch_zone_area(other_patch, pad=2.0)
        if _boxes_overlap(area, other_area):
            area = _patch_zone_area(ore_patch, pad=0.0)
        await self._ensure_zone_reservation(
            client,
            agent_id,
            label=f"{plate_name} zone",
            area=area,
            task_key=milestone_id,
            strict=True,
            ttl_s=300.0,
        )

        existing_site = self.state.sites.get(agent_id)
        if existing_site is None:
            use_extra_furnaces = target_plates >= 20 and "stone" in self.state.patches
            if use_extra_furnaces:
                st_stone = await bot.get_state()
                inv_stone = st_stone.get("inventory") or {}
                extra_furnaces_held = max(0, int(inv_stone.get("stone-furnace", 0)) - 1)
                stone_needed = max(0, 10 - extra_furnaces_held * 5)
                if int(inv_stone.get("stone", 0)) < stone_needed:
                    await _wait_if_paused(client, agent_id, self._stop_event)
                    await _mine_resource_resilient(
                        client,
                        agent_id,
                        "stone",
                        stone_needed,
                        self.state.patches.get("stone"),
                        timeout_s=45.0,
                        thought="Stone run for extra furnaces",
                    )

            # Give >=5 coal per furnace + >=3 for drill so smelting never stalls mid-target.
            coal_amount = 10 if not use_extra_furnaces else 18
            await _wait_if_paused(client, agent_id, self._stop_event)
            await _mine_resource_resilient(
                client,
                agent_id,
                "coal",
                coal_amount,
                coal_patch,
                timeout_s=50.0,
                thought=f"Coal run ({plate_name})",
            )

            await _wait_if_paused(client, agent_id, self._stop_event)
            await _move_to_resilient(
                client,
                agent_id,
                float(ore_patch["nearest_tile"]["x"]),
                float(ore_patch["nearest_tile"]["y"]),
                radius=3.5,
                timeout_s=35.0,
                thought=f"Heading to {ore_name}",
            )
            pair = await _find_drill_and_furnace_pair(client, agent_id, ore_patch)
            if pair is None:
                raise RuntimeError(f"{agent_id}: no valid drill+furnace placement on {ore_name}")
            (dx, dy), drill_dir, (fx, fy) = pair

            await _move_to_resilient(
                client,
                agent_id,
                (dx + fx) / 2.0,
                (dy + fy) / 2.0,
                radius=4.0,
                timeout_s=25.0,
                thought=f"Building {plate_name} line",
            )

            await _ensure_stone_furnace(client, agent_id)
            drill = (
                await bot.place_entity(
                    "burner-mining-drill",
                    dx,
                    dy,
                    direction=drill_dir,  # type: ignore[arg-type]
                    thought=_clip_thought(f"Placing {ore_name} drill"),
                )
            )["data"]
            drill_unit = int(drill["unit_number"])

            furnace = (
                await bot.place_entity(
                    "stone-furnace",
                    fx,
                    fy,
                    direction="north",
                    thought=_clip_thought(f"Placing {plate_name} furnace"),
                )
            )["data"]
            furnace_unit = int(furnace["unit_number"])

            drill_coal = 5 if not use_extra_furnaces else 3
            await bot.insert_items("coal", count=drill_coal, unit_number=drill_unit, inventory="fuel", thought="Fueling drill")
            await bot.insert_items("coal", count=5, unit_number=furnace_unit, inventory="fuel", thought="Fueling furnace")

            extra_furnaces: list[dict[str, Any]] = []
            if use_extra_furnaces:
                st_now = await bot.get_state()
                stone_have = int((st_now.get("inventory") or {}).get("stone", 0))
                to_craft = min(2, stone_have // 5)
                if to_craft > 0:
                    await bot.craft_item(
                        "stone-furnace",
                        count=to_craft,
                        timeout_s=15.0,
                        thought=f"Crafting {to_craft}x extra furnace",
                    )
                    for ox, oy in (
                        (2.0, 0.0),
                        (-2.0, 0.0),
                        (0.0, 2.0),
                        (0.0, -2.0),
                        (2.0, 2.0),
                        (-2.0, 2.0),
                        (2.0, -2.0),
                        (-2.0, -2.0),
                        (4.0, 0.0),
                        (-4.0, 0.0),
                    ):
                        if len(extra_furnaces) >= to_craft:
                            break
                        ex, ey = fx + ox, fy + oy
                        chk = (await bot.check_placement("stone-furnace", ex, ey, direction="north"))["data"]
                        if not chk.get("can_place"):
                            continue
                        try:
                            ef = (
                                await bot.place_entity(
                                    "stone-furnace",
                                    ex,
                                    ey,
                                    direction="north",
                                    thought="Placed extra furnace",
                                )
                            )["data"]
                        except FactorioApiError:
                            continue
                        eunit = int(ef["unit_number"])
                        with contextlib.suppress(FactorioApiError):
                            await bot.insert_items("coal", count=5, unit_number=eunit, inventory="fuel", thought="Fueling extra furnace")
                        extra_furnaces.append({"unit_number": eunit, "pos": (ex, ey)})

            self.state.sites[agent_id] = {
                "drill_unit": drill_unit,
                "drill_pos": (dx, dy),
                "drill_dir": drill_dir,
                "furnace_unit": furnace_unit,
                "furnace_pos": (fx, fy),
                "extra_furnaces": extra_furnaces,
            }
        else:
            furnace_unit = int(existing_site["furnace_unit"])
            extra_furnaces = list(existing_site.get("extra_furnaces") or [])

        # For larger plate targets (steam_power/red_science/automation), hand-mine ore
        # into the extra furnaces in parallel with the burner drill to triple smelting throughput.
        baseline = int(self.reconciler.production_baseline.get(plate_name, 0))
        deadline = time.monotonic() + (180.0 if target_plates >= 80 else 140.0)
        loop_iter = 0
        last_delta = 0
        while not self._stop_event.is_set() and time.monotonic() < deadline:
            loop_iter += 1
            await _wait_if_paused(client, agent_id, self._stop_event)

            # Periodically check & refuel furnaces for large targets so smelting never stalls
            if loop_iter % 4 == 0:
                site_now = self.state.sites.get(agent_id) or {}
                all_furnaces: list[tuple[int, tuple[float, float] | None]] = [
                    (furnace_unit, site_now.get("furnace_pos"))
                ]
                for ef in extra_furnaces:
                    all_furnaces.append((int(ef["unit_number"]), ef.get("pos")))
                for f_unit, f_pos in all_furnaces:
                    with contextlib.suppress(FactorioApiError):
                        info = (await bot.inspect_entity(unit_number=f_unit))["data"]
                        fuel_map = (info.get("inventories") or {}).get("fuel") or {}
                        if sum(int(v) for v in fuel_map.values()) < 2:
                            st_c = await bot.get_state()
                            if int((st_c.get("inventory") or {}).get("coal", 0)) < 5:
                                await _mine_resource_resilient(
                                    client,
                                    agent_id,
                                    "coal",
                                    10,
                                    coal_patch,
                                    thought="Refueling coal run",
                                )
                            if f_pos is not None:
                                await _move_to_resilient(client, agent_id, f_pos[0], f_pos[1], radius=4.0, timeout_s=20.0)
                            await bot.insert_items("coal", count=5, unit_number=f_unit, inventory="fuel", thought="Refueling furnace")

            if extra_furnaces and (target_plates - last_delta) > 4:
                batch_ore = min(3 * len(extra_furnaces), max(2, target_plates - last_delta))
                try:
                    await bot.mine_nearest(
                        resource=ore_name,
                        count=batch_ore,
                        radius=14.0,
                        timeout_s=30.0,
                        thought=_clip_thought(f"Hand-mining {ore_name}"),
                    )
                    st_ore = await bot.get_state()
                    ore_have = int((st_ore.get("inventory") or {}).get(ore_name, 0))
                    per_furnace = max(1, ore_have // len(extra_furnaces))
                    for ef in extra_furnaces:
                        if ore_have <= 0:
                            break
                        amt = min(per_furnace, ore_have)
                        try:
                            await bot.insert_items(
                                ore_name,
                                count=amt,
                                unit_number=int(ef["unit_number"]),
                                inventory="input",
                                thought=_clip_thought(f"Feeding {ore_name}"),
                            )
                        except FactorioApiError as exc:
                            if exc.code == "OUT_OF_REACH":
                                efx, efy = ef["pos"]
                                await _move_to_resilient(client, agent_id, efx, efy, radius=4.0, timeout_s=15.0)
                                with contextlib.suppress(FactorioApiError):
                                    await bot.insert_items(
                                        ore_name,
                                        count=amt,
                                        unit_number=int(ef["unit_number"]),
                                        inventory="input",
                                        thought=_clip_thought(f"Feeding {ore_name}"),
                                    )
                        ore_have -= amt
                except FactorioApiError:
                    await bot.wait_ticks(ticks=120, timeout_s=10.0, thought=_clip_thought(f"Smelting {plate_name}"))
            else:
                await bot.wait_ticks(ticks=120, timeout_s=12.0, thought=_clip_thought(f"Smelting {plate_name}"))
            tel = await self._reconcile_and_escalate(client, fresh=True)
            produced_total = int(tel.get("production", {}).get("items_produced_total", {}).get(plate_name, 0))
            last_delta = max(0, produced_total - baseline)
            if last_delta >= target_plates:
                break

        if self.preset != "smelting":
            await self._deposit_plates_to_depot(client, agent_id, plate_name, furnace_unit)

        rid = self.state.reservations.pop(agent_id, None)
        if rid:
            with contextlib.suppress(FactorioApiError):
                await client.release_reservation(rid)

        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _scout_prestock_depot(self, client: FactorioAgentClient) -> None:
        """While smelters run concurrently, scout pre-stocks stone, wood, and coal into Shared Depot."""
        self.state.scout_prestocked = True
        if not self.state.depot:
            return
        scout = client.agent("scout-1")
        with contextlib.suppress(Exception):
            await _ensure_raw_resource(client, "scout-1", "stone", 5, self.state.patches)
            await _ensure_raw_resource(client, "scout-1", "wood", 2, self.state.patches)
            await _ensure_raw_resource(client, "scout-1", "coal", 6, self.state.patches)
            dx, dy = self.state.depot["position"]
            await scout.move_to(dx, dy, radius=3.5, timeout_s=35.0, thought="Pre-stocking Shared Depot")
            st = await scout.get_state()
            inv = st.get("inventory") or {}
            for item in ("stone", "wood", "coal"):
                qty = int(inv.get(item, 0))
                if qty > 0:
                    with contextlib.suppress(FactorioApiError):
                        await scout.insert_items(
                            item,
                            count=qty,
                            unit_number=int(self.state.depot["unit_number"]),
                            inventory="chest",
                            thought=_clip_thought(f"Stocked {qty}x {item}"),
                        )
            self.state.depot_stocked.add("raw_bundle")

    async def _run_steam_power_milestone(self, client: FactorioAgentClient, agent_id: str) -> None:
        """Build plumbed offshore-pump -> pipe(s) -> boiler (fueled) -> steam-engine + pole & verify grid."""
        bot = client.agent(agent_id)
        await _wait_if_paused(client, agent_id, self._stop_event)
        await bot.say("Power engineer online — gathering materials for steam power!", thought="Starting steam power")

        # Check which buildings still need to be crafted (avoids re-withdrawing plates on retry).
        st_init = await bot.get_state()
        inv_init = st_init.get("inventory") or {}
        needed_buildings = [
            b
            for b in ("offshore-pump", "boiler", "steam-engine", "small-electric-pole")
            if int(inv_init.get(b, 0)) < 1
        ]
        # Reserve up to 14 extra iron-plate for connecting pipes from offshore-pump -> boiler.
        needed_iron = 56 if needed_buildings else max(0, 14 - int(inv_init.get("pipe", 0)))
        needed_copper = 4 if needed_buildings else 0
        if needed_iron > 0 or needed_copper > 0:
            withdraw_req: dict[str, int] = {}
            if needed_iron > 0:
                withdraw_req["iron-plate"] = needed_iron
            if needed_copper > 0:
                withdraw_req["copper-plate"] = needed_copper
            await self._withdraw_plates_for_specialist(client, agent_id, withdraw_req)

        if self.state.depot:
            dx, dy = self.state.depot["position"]
            await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=25.0, thought="Pulling fuel & stone")
            for raw_item, raw_qty in (("stone", 5), ("wood", 2), ("coal", 6)):
                with contextlib.suppress(FactorioApiError):
                    await bot.take_items(
                        raw_item,
                        count=raw_qty,
                        unit_number=int(self.state.depot["unit_number"]),
                        inventory="chest",
                        thought=_clip_thought(f"Taking {raw_item}"),
                    )
        if "boiler" in needed_buildings:
            await _ensure_raw_resource(client, agent_id, "stone", 5, self.state.patches)
        if "small-electric-pole" in needed_buildings:
            await _ensure_raw_resource(client, agent_id, "wood", 2, self.state.patches)
        await _ensure_raw_resource(client, agent_id, "coal", 6, self.state.patches)

        # Craft remaining power buildings bottom-up with craft_tree!
        for building in needed_buildings:
            await craft_tree(bot, building, 1)

        water_edges = self.state.water_edges or await _find_water_edges(client, agent_id)
        if not water_edges:
            raise RuntimeError(f"{agent_id}: scan_water_edges returned 0 shoreline placements")

        # Choose a reachable shoreline placement where offshore-pump + boiler + steam-engine
        # can be physically plumbed (direct coupling or BFS pipe route from pump output to boiler water port).
        orientations: tuple[tuple[str, str, float, float], ...] = (
            ("north", "north", 0.0, -3.5),
            ("south", "south", 0.0, 3.5),
            ("east", "east", 3.5, 0.0),
            ("west", "west", -3.5, 0.0),
        )

        chosen_plan: dict[str, Any] | None = None
        for edge in water_edges:
            ppos = edge["position"]
            cand_dir = str(edge["direction"])
            chk = (await bot.check_placement("offshore-pump", ppos["x"], ppos["y"], direction=cand_dir))["data"]  # type: ignore[arg-type]
            if not chk.get("can_place"):
                continue
            cand_out = edge.get("output_position") or ppos
            try:
                await _move_to_resilient(
                    client,
                    agent_id,
                    float(cand_out["x"]),
                    float(cand_out["y"]),
                    radius=4.5,
                    timeout_s=45.0,
                    thought="Walking to water shore",
                )
            except FactorioApiError:
                continue

            px, py = round(float(ppos["x"]), 1), round(float(ppos["y"]), 1)
            ox, oy = round(float(cand_out["x"]), 1), round(float(cand_out["y"]), 1)
            pipe_ok_cache: dict[tuple[float, float], bool] = {}

            for radius in range(1, 9):
                if chosen_plan is not None:
                    break
                for dx in range(-radius, radius + 1):
                    if chosen_plan is not None:
                        break
                    for dy in range(-radius, radius + 1):
                        if chosen_plan is not None:
                            break
                        if max(abs(dx), abs(dy)) != radius:
                            continue
                        for bdir, edir, ex_off, ey_off in orientations:
                            bx = math.floor(ox + dx) + (0.5 if bdir in ("north", "south") else 0.0)
                            by = math.floor(oy + dy) + (0.0 if bdir in ("north", "south") else 0.5)
                            ex, ey = bx + ex_off, by + ey_off

                            boiler_tiles = _boiler_occupied_tiles(bx, by, bdir)
                            engine_tiles = _steam_engine_occupied_tiles(ex, ey, edir)
                            if (px, py) in boiler_tiles or (px, py) in engine_tiles:
                                continue

                            bchk = (await bot.check_placement("boiler", bx, by, direction=bdir))["data"]  # type: ignore[arg-type]
                            if not bchk.get("can_place"):
                                continue
                            echk = (await bot.check_placement("steam-engine", ex, ey, direction=edir))["data"]  # type: ignore[arg-type]
                            if not echk.get("can_place"):
                                continue

                            ports = _boiler_water_ports(bx, by, bdir)
                            # Check 0-pipe direct coupling: pump sits on exterior water port and outputs into interior water port
                            direct_coupled = any(
                                (round(ext_p[0], 1), round(ext_p[1], 1)) == (px, py)
                                and (round(int_p[0], 1), round(int_p[1], 1)) == (ox, oy)
                                for ext_p, int_p in ports
                            )
                            if direct_coupled:
                                pipe_path: list[tuple[float, float]] | None = []
                            else:
                                blocked = {(px, py)} | boiler_tiles | engine_tiles
                                target_ports = {
                                    (round(ext_p[0], 1), round(ext_p[1], 1)) for ext_p, _ in ports
                                }
                                pipe_path = await _plan_pipe_route(
                                    bot,
                                    (ox, oy),
                                    target_ports,
                                    blocked,
                                    pipe_ok_cache,
                                    max_len=12,
                                )
                            if pipe_path is None:
                                continue

                            chosen_plan = {
                                "pump_pos": (px, py),
                                "pump_dir": cand_dir,
                                "pump_out": (ox, oy),
                                "boiler_pos": (bx, by),
                                "boiler_dir": bdir,
                                "engine_pos": (ex, ey),
                                "engine_dir": edir,
                                "pipe_path": pipe_path,
                                "direct_coupled": direct_coupled,
                            }
                            break
            if chosen_plan is not None:
                break

        if chosen_plan is None:
            raise RuntimeError(f"{agent_id}: could not find plumbed offshore-pump -> boiler -> steam-engine layout")

        px, py = chosen_plan["pump_pos"]
        pdir = chosen_plan["pump_dir"]
        bx, by = chosen_plan["boiler_pos"]
        boiler_dir = chosen_plan["boiler_dir"]
        ex, ey = chosen_plan["engine_pos"]
        engine_dir = chosen_plan["engine_dir"]
        pipe_path: list[tuple[float, float]] = list(chosen_plan["pipe_path"])

        # Craft exact number of pipes required for the planned water line
        if pipe_path:
            st_p = await bot.get_state()
            pipes_have = int((st_p.get("inventory") or {}).get("pipe", 0))
            pipes_needed = max(0, len(pipe_path) - pipes_have)
            if pipes_needed > 0:
                iron_have = int((st_p.get("inventory") or {}).get("iron-plate", 0))
                if iron_have < pipes_needed:
                    await self._withdraw_plates_for_specialist(
                        client,
                        agent_id,
                        {"iron-plate": pipes_needed},
                    )
                await craft_tree(bot, "pipe", pipes_needed)

        await _move_to_resilient(client, agent_id, px, py, radius=4.5, timeout_s=30.0, thought="Placing offshore-pump")
        pump_data = (
            await bot.place_entity("offshore-pump", px, py, direction=pdir, thought="Placed offshore-pump")  # type: ignore[arg-type]
        )["data"]
        pump_unit = int(pump_data["unit_number"])

        pipe_units: list[int] = []
        for pipe_x, pipe_y in pipe_path:
            try:
                pdata = (
                    await bot.place_entity("pipe", pipe_x, pipe_y, direction="north", thought="Plumbing water pipe")
                )["data"]
            except FactorioApiError as exc:
                if exc.code == "OUT_OF_REACH":
                    await _move_to_resilient(client, agent_id, pipe_x, pipe_y, radius=4.5, timeout_s=20.0, thought="Moving to place pipe")
                    pdata = (
                        await bot.place_entity("pipe", pipe_x, pipe_y, direction="north", thought="Plumbing water pipe")
                    )["data"]
                else:
                    raise
            pipe_units.append(int(pdata["unit_number"]))

        await _move_to_resilient(client, agent_id, bx, by, radius=4.5, timeout_s=30.0, thought="Placing boiler & steam engine")
        boiler_data = (
            await bot.place_entity("boiler", bx, by, direction=boiler_dir, thought="Placed boiler")  # type: ignore[arg-type]
        )["data"]
        boiler_unit = int(boiler_data["unit_number"])

        await bot.insert_items("coal", count=5, unit_number=boiler_unit, inventory="fuel", thought="Fueling boiler")

        await _move_to_resilient(client, agent_id, ex, ey, radius=4.5, timeout_s=30.0, thought="Placing steam-engine")
        engine_data = (
            await bot.place_entity("steam-engine", ex, ey, direction=engine_dir, thought="Placed steam-engine")  # type: ignore[arg-type]
        )["data"]
        engine_unit = int(engine_data["unit_number"])

        # Place small-electric-pole right next to steam-engine so both share the exact same electric_network_id!
        pole_unit: int | None = None
        pole_pos: tuple[float, float] | None = None
        for pdx, pdy in (
            (2.0, 0.0),
            (-2.0, 0.0),
            (0.0, 3.0),
            (0.0, -3.0),
            (2.0, 2.0),
            (-2.0, -2.0),
            (2.0, -2.0),
            (-2.0, 2.0),
            (3.0, 0.0),
            (-3.0, 0.0),
        ):
            cand_x, cand_y = math.floor(ex + pdx) + 0.5, math.floor(ey + pdy) + 0.5
            pchk = (await bot.check_placement("small-electric-pole", cand_x, cand_y))["data"]
            if pchk.get("can_place"):
                await _move_to_resilient(client, agent_id, cand_x, cand_y, radius=4.0, timeout_s=20.0, thought="Placing power pole")
                pdata = (
                    await bot.place_entity("small-electric-pole", cand_x, cand_y, thought="Linked electric grid")
                )["data"]
                pole_unit = int(pdata["unit_number"])
                pole_pos = (cand_x, cand_y)
                break
        if pole_unit is None or pole_pos is None:
            raise RuntimeError(f"{agent_id}: could not place small-electric-pole adjacent to steam-engine")

        # Let water fill the pipe -> boiler -> steam-engine for 60 ticks and inspect boiler/engine status!
        await bot.wait_ticks(ticks=60, timeout_s=10.0, thought="Pressurizing steam line")
        boiler_info: dict[str, Any] = {}
        engine_info: dict[str, Any] = {}
        with contextlib.suppress(FactorioApiError):
            boiler_info = (await bot.inspect_entity(unit_number=boiler_unit))["data"]
        with contextlib.suppress(FactorioApiError):
            engine_info = (await bot.inspect_entity(unit_number=engine_unit))["data"]
        boiler_fuel = sum(int(v) for v in ((boiler_info.get("inventories") or {}).get("fuel") or {}).values())
        boiler_status = str(boiler_info.get("status") or "")
        engine_status = str(engine_info.get("status") or "")

        self.state.power_site = {
            "pump_unit": pump_unit,
            "pump_pos": (px, py),
            "pipe_units": pipe_units,
            "pipes_placed": len(pipe_units),
            "direct_coupled": bool(chosen_plan["direct_coupled"]),
            "boiler_unit": boiler_unit,
            "boiler_pos": (bx, by),
            "boiler_dir": boiler_dir,
            "boiler_status": boiler_status,
            "boiler_fuel": boiler_fuel,
            "steam_engine_unit": engine_unit,
            "steam_engine_pos": (ex, ey),
            "steam_engine_dir": engine_dir,
            "steam_engine_status": engine_status,
            "pole_unit": pole_unit,
            "pole_pos": pole_pos,
        }
        await self._refresh_electric_connectivity(client)
        await bot.say(
            f"Steam power plumbed ({len(pipe_units)} pipes, boiler={boiler_status})! Grid #{self.state.electric_connectivity.get('steam_engine')} connected.",
            thought="Steam power connected!",
        )
        await _safe_message_agent(
            client,
            agent_id,
            "coord-1",
            f"Steam power online! Grid #{self.state.electric_connectivity.get('steam_engine')} ready for labs.",
            thought="Reported power online",
        )
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _run_lab_and_red_science(self, client: FactorioAgentClient, agent_id: str) -> None:
        """Build a powered Lab on the steam grid and craft 10 automation-science-pack via craft_tree."""
        bot = client.agent(agent_id)
        await _wait_if_paused(client, agent_id, self._stop_event)
        await bot.say("Science engineer online — building Lab & red science!", thought="Starting red science")

        # Raw requirements for 1 lab + 10 automation-science-pack:
        # lab: 10 circuits (10 iron + 15 copper), 10 gears (20 iron), 4 belts (2 crafts = 2 iron + 2 gears = 6 iron) -> 36 iron, 15 copper
        # 10 red science: 10 copper + 10 gears (20 iron) -> 20 iron, 10 copper
        # Total: ~56 iron-plate, ~25 copper-plate
        await self._withdraw_plates_for_specialist(
            client,
            agent_id,
            {"iron-plate": 56, "copper-plate": 25},
        )
        await craft_tree(bot, "lab", 1)
        await craft_tree(bot, "automation-science-pack", 10)

        anchor_x, anchor_y = (0.0, 0.0)
        if self.state.power_site and self.state.power_site.get("pole_pos"):
            anchor_x, anchor_y = self.state.power_site["pole_pos"]

        lab_unit: int | None = None
        lab_pos: tuple[float, float] | None = None
        for ldx, ldy in ((2.0, 0.0), (-2.0, 0.0), (0.0, 2.0), (0.0, -2.0), (2.0, 2.0), (-2.0, 2.0)):
            lx, ly = math.floor(anchor_x + ldx) + 0.5, math.floor(anchor_y + ldy) + 0.5
            chk = (await bot.check_placement("lab", lx, ly))["data"]
            if chk.get("can_place"):
                await bot.move_to(lx, ly, radius=4.5, timeout_s=35.0, thought="Placing research Lab")
                ldata = (await bot.place_entity("lab", lx, ly, thought="Placed Lab"))["data"]
                lab_unit = int(ldata["unit_number"])
                lab_pos = (lx, ly)
                break
        if lab_unit is None or lab_pos is None:
            raise RuntimeError(f"{agent_id}: could not place lab near power pole")

        await bot.insert_items(
            "automation-science-pack",
            count=10,
            unit_number=lab_unit,
            inventory="input",
            thought="Loaded 10 red science",
        )
        self.state.lab_site = {"lab_unit": lab_unit, "lab_pos": lab_pos}
        await self._refresh_electric_connectivity(client)
        await bot.say("Lab powered and loaded with 10 red science!", thought="Lab ready")
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _run_research_automation(self, client: FactorioAgentClient, agent_id: str) -> None:
        """Start `automation` research and wait until completed_technologies includes `automation`."""
        bot = client.agent(agent_id)
        await _wait_if_paused(client, agent_id, self._stop_event)
        with contextlib.suppress(FactorioApiError):
            await bot.set_research("automation", thought="Researching Automation")
        await bot.say("Researching Automation technology!", thought="Researching automation")

        deadline = time.monotonic() + 180.0
        while not self._stop_event.is_set() and time.monotonic() < deadline:
            await _wait_if_paused(client, agent_id, self._stop_event)
            await bot.wait_ticks(ticks=180, timeout_s=12.0, thought="Researching automation")
            tel = await self._reconcile_and_escalate(client, fresh=True)
            completed = (tel.get("research") or {}).get("completed_technologies") or []
            if "automation" in completed:
                await bot.say("Automation research COMPLETE!", thought="Automation complete!")
                break
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _inject_iron_fault(self, client: FactorioAgentClient, agent_id: str) -> None:
        """Intentionally remove the iron stone-furnace to trigger live DONE -> DEGRADED -> Patch -> Rebuild."""
        site = self.state.sites.get(agent_id)
        if not site:
            return
        bot = client.agent(agent_id)
        fx, fy = site["furnace_pos"]
        furnace_unit = int(site["furnace_unit"])

        await bot.move_to(fx, fy, radius=4.0, timeout_s=20.0, thought="Fault injection: furnace loss")
        await bot.pick_up_entity(unit_number=furnace_unit, thought="Simulating furnace loss")
        await bot.say("FAULT INJECTED: Iron furnace lost! Triggering DAG rollback.")
        self.state.fault_injected = True
        self._record_runtime_alert(
            {
                "incident_type": "ENTITY_LOST",
                "severity": "error",
                "zone": "iron-patch",
                "entity_name": "stone-furnace",
                "agent_id": agent_id,
                "owner_agent_id": agent_id,
                "position": {"x": fx, "y": fy},
            }
        )
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _rebuild_iron_furnace(self, client: FactorioAgentClient, agent_id: str) -> None:
        """Rebuild the lost iron stone-furnace to satisfy M2a_rebuild_iron and restore M1_iron_smelt."""
        site = self.state.sites.get(self.state.iron_agent_id) or self.state.sites.get(agent_id)
        if not site:
            return
        bot = client.agent(agent_id)
        fx, fy = site["furnace_pos"]
        await _wait_if_paused(client, agent_id, self._stop_event)
        await _ensure_stone_furnace(client, agent_id)
        await bot.move_to(fx, fy, radius=4.0, timeout_s=20.0, thought="Rebuilding iron furnace")
        rebuilt = (
            await bot.place_entity(
                "stone-furnace",
                fx,
                fy,
                direction="north",
                thought="Rebuilt iron furnace",
            )
        )["data"]
        new_unit = int(rebuilt["unit_number"])
        site["furnace_unit"] = new_unit
        with contextlib.suppress(FactorioApiError):
            await bot.insert_items(
                "coal",
                count=2,
                unit_number=new_unit,
                inventory="fuel",
                thought="Refueling rebuilt furnace",
            )
        await bot.say("Iron furnace rebuilt and online!")
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)
        async with self._reconcile_lock:
            m1 = self.reconciler.get_node("M1_iron_smelt")
            if m1 is not None and m1.status == "DONE":
                self.state.fault_recovered = True

    async def _run_final_sync(self, client: FactorioAgentClient) -> None:
        scout = client.agent("scout-1")
        await _wait_if_paused(client, "scout-1", self._stop_event)
        chk = (await scout.check_placement("wooden-chest", 6.0, 6.0))["data"]
        tx, ty = 6.0, 6.0
        if not chk.get("can_place") and chk.get("nearest_valid_position"):
            tx = float(chk["nearest_valid_position"]["x"])
            ty = float(chk["nearest_valid_position"]["y"])
        await scout.move_to(tx, ty, radius=2.5, timeout_s=25.0, thought="Final perimeter patrol")
        await scout.say("All smelting lines verified DONE. Swarm sync complete!")
        async with self._reconcile_lock:
            self.reconciler.mark_manual_done("M3_swarm_sync")
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _worker_loop(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        role: str,
        deadline: float | None,
    ) -> None:
        llm_worker: GeminiWorkerAgent | None = None
        if self.mode == "gemini":
            llm_worker = GeminiWorkerAgent(agent_id, role, client, model=self.model)

        while not self._stop_event.is_set():
            if deadline is not None and time.monotonic() >= deadline:
                break

            await _ack_directives_safe(client, agent_id)

            assigned_node: MilestoneNode | None = None
            m1_done = False
            async with self._reconcile_lock:
                for node in self.reconciler.nodes.values():
                    if node.assigned_agent_id == agent_id and node.status in ("RUNNING", "DEGRADED"):
                        assigned_node = node.model_copy(deep=True)
                        break
                m1 = self.reconciler.get_node("M1_iron_smelt")
                m1_done = m1 is not None and m1.status == "DONE"

            if assigned_node is None:
                if (
                    agent_id == "scout-1"
                    and self.preset != "smelting"
                    and self.state.depot is not None
                    and not self.state.scout_prestocked
                ):
                    await self._scout_prestock_depot(client)
                    continue
                if (
                    agent_id == self.state.iron_agent_id
                    and self.inject_fault
                    and not self.state.fault_injected
                    and m1_done
                ):
                    await self._inject_iron_fault(client, agent_id)
                    continue

                await asyncio.sleep(0.35)
                continue

            nid = assigned_node.id
            frozen = self._is_llm_effectively_frozen() or (
                llm_worker is not None and llm_worker.circuit_open
            )
            try:
                if nid == "M0_recon":
                    await self._run_recon(client)
                elif nid == "M1_iron_smelt":
                    if llm_worker is not None and not frozen and not self.state.sites.get(agent_id):
                        await llm_worker.execute_turn(
                            assigned_node,
                            allowed_tools=ADVISORY_WORKER_TOOLS,
                            llm_frozen=frozen,
                            budget_cap_usd=self.state.budget_cap_usd,
                            max_rpm=self.state.max_rpm,
                        )
                    target = int(assigned_node.done_rule.min_value or 10)
                    await self._run_smelter_milestone(
                        client,
                        agent_id,
                        milestone_id="M1_iron_smelt",
                        ore_name="iron-ore",
                        plate_name="iron-plate",
                        target_plates=target,
                    )
                elif nid == "M2_copper_smelt":
                    if llm_worker is not None and not frozen and not self.state.sites.get(agent_id):
                        await llm_worker.execute_turn(
                            assigned_node,
                            allowed_tools=ADVISORY_WORKER_TOOLS,
                            llm_frozen=frozen,
                            budget_cap_usd=self.state.budget_cap_usd,
                            max_rpm=self.state.max_rpm,
                        )
                    target = int(assigned_node.done_rule.min_value or 10)
                    await self._run_smelter_milestone(
                        client,
                        agent_id,
                        milestone_id="M2_copper_smelt",
                        ore_name="copper-ore",
                        plate_name="copper-plate",
                        target_plates=target,
                    )
                elif nid == "M2a_rebuild_iron" or nid.startswith("M1_iron_smelt_recover"):
                    await self._rebuild_iron_furnace(client, agent_id)
                elif nid == "M3_steam_power":
                    await self._run_steam_power_milestone(client, agent_id)
                elif nid == "M4_lab_and_red_science":
                    await self._run_lab_and_red_science(client, agent_id)
                elif nid == "M5_research_automation":
                    await self._run_research_automation(client, agent_id)
                elif nid == "M3_swarm_sync":
                    await self._run_final_sync(client)
                elif llm_worker is not None and not frozen:
                    await llm_worker.execute_turn(
                        assigned_node,
                        llm_frozen=frozen,
                        budget_cap_usd=self.state.budget_cap_usd,
                        max_rpm=self.state.max_rpm,
                    )
                    if llm_worker.escalations:
                        self.state.worker_escalations.extend(llm_worker.escalations)
                        llm_worker.escalations.clear()
                    await self._reconcile_and_escalate(client, fresh=True)
                else:
                    await asyncio.sleep(0.5)
                self.watchdog.clear_failures(agent_id)
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    await asyncio.sleep(0.75)
                else:
                    self.watchdog.record_failure(agent_id)
                    self.state.worker_escalations.append(f"{agent_id}/{nid}: {exc.code}")
                    await asyncio.sleep(0.5)

    async def run(self) -> dict[str, Any]:
        started_mono = time.monotonic()
        deadline = (started_mono + self.duration) if self.duration > 0 else None
        self._run_deadline = deadline
        self._enable_specialist_spawn = True

        async with FactorioAgentClient(self.broker_url, timeout_s=60.0) as client:
            if self._coord_llm is not None:
                self._coord_llm._telemetry_client = client
            await _cleanup_swarm(client)

            spawned = False
            ws_task: asyncio.Task[None] | None = None
            self._worker_tasks = {}
            try:
                health = await client.get_health()
                run_id = str(health.get("run_id") or "")

                # Sync control plane and run metadata best-effort
                if hasattr(client, "update_swarm_control"):
                    with contextlib.suppress(Exception):
                        ctrl = await client.update_swarm_control(
                            goal=self.goal,
                            preset=self.preset,
                            policy_mode=self.mode,
                        )
                        self.state.control_goal_version = int(ctrl.get("goal_version") or 1)
                if run_id and hasattr(client, "upsert_run_metadata"):
                    with contextlib.suppress(Exception):
                        await client.upsert_run_metadata(
                            run_id,
                            goal=self.goal,
                            mode=self.mode,
                            worker_model=self.model,
                            coordinator_model=self.coordinator_model,
                            tags=[self.preset, self.mode],
                        )

                spawned = True
                await client.spawn_agent(
                    "coord-1",
                    role="coordinator",
                    starter_kit="empty",
                    position={"x": 0.0, "y": 0.0},
                )
                await client.spawn_agent(
                    "iron-1",
                    parent_agent_id="coord-1",
                    role="smelter",
                    starter_kit="freeplay",
                    position={"x": 2.0, "y": 0.0},
                )
                await client.spawn_agent(
                    "copper-1",
                    parent_agent_id="coord-1",
                    role="smelter",
                    starter_kit="freeplay",
                    position={"x": -2.0, "y": 0.0},
                )
                await client.spawn_agent(
                    "scout-1",
                    parent_agent_id="coord-1",
                    role="scout",
                    starter_kit="empty",
                    position={"x": 0.0, "y": 3.0},
                )

                await client.say(
                    "coord-1",
                    f"Milestone Swarm online ({self.mode}/{self.preset}): {self.goal[:70]}",
                    thought=_clip_thought(f"DAG v1 ({self.preset})"),
                )

                # Capture production baseline on startup so existing saves always build fresh delta targets!
                initial_tel = await client.get_telemetry(fresh=True)
                self.reconciler.capture_production_baseline(initial_tel)
                start_tel = await self._reconcile_and_escalate(client, fresh=True, force_publish=True)
                start_tick = int(start_tel.get("tick", 0))

                ws_task = asyncio.create_task(self._ws_listener(client), name="ws-listener")
                self._worker_tasks = {
                    "scout-1": asyncio.create_task(
                        self._worker_loop(client, "scout-1", "scout", deadline),
                        name="worker-scout-1",
                    ),
                    "iron-1": asyncio.create_task(
                        self._worker_loop(client, "iron-1", "smelter", deadline),
                        name="worker-iron-1",
                    ),
                    "copper-1": asyncio.create_task(
                        self._worker_loop(client, "copper-1", "smelter", deadline),
                        name="worker-copper-1",
                    ),
                }

                while not self._stop_event.is_set():
                    if deadline is not None and time.monotonic() >= deadline:
                        break
                    for task in list(self._worker_tasks.values()):
                        if task.done() and not task.cancelled():
                            exc = task.exception()
                            if exc is not None:
                                logger.error("Worker task %s crashed unexpectedly: %r", task.get_name(), exc)
                                raise RuntimeError(
                                    f"Worker task {task.get_name()} failed unexpectedly: {exc}"
                                ) from exc
                    if ws_task.done() and not ws_task.cancelled():
                        ws_exc = ws_task.exception()
                        if ws_exc is not None:
                            logger.warning("WS listener exited with error: %r", ws_exc)

                    await self._poll_control_plane(client)
                    if self._stop_event.is_set():
                        break
                    await self._refresh_electric_connectivity(client)
                    tel = await self._reconcile_and_escalate(client, fresh=False)

                    # Stuck-bot watchdog check
                    async with self._reconcile_lock:
                        assigned_ids = {
                            n.assigned_agent_id
                            for n in self.reconciler.nodes.values()
                            if n.assigned_agent_id and n.status in ("RUNNING", "DEGRADED")
                        }
                    stuck_ids = self.watchdog.check_agents(tel.get("agents", []), assigned_ids)
                    for stuck_aid in stuck_ids:
                        logger.warning("Stuck-bot watchdog triggered for %s", stuck_aid)
                        await self.watchdog.recover_bot(
                            client,
                            stuck_aid,
                            reservations=self.state.reservations,
                        )

                    async with self._reconcile_lock:
                        snap = self.reconciler.snapshot()
                    all_done = bool(snap.nodes) and all(n.status == "DONE" for n in snap.nodes)
                    fault_finished = (not self.inject_fault) or self.state.fault_recovered
                    if all_done and fault_finished:
                        async with self._reconcile_lock:
                            await self._publish_dag(client, force=True)
                        if self.duration > 0:
                            break
                    await asyncio.sleep(0.5)

                self._stop_event.set()
                all_tasks = [*self._worker_tasks.values(), ws_task]
                for task in all_tasks:
                    if task is not None:
                        task.cancel()
                await asyncio.gather(
                    *(t for t in all_tasks if t is not None),
                    return_exceptions=True,
                )
                self._worker_tasks = {}
                ws_task = None

                end_tel = await client.get_telemetry(fresh=True)
                elapsed_s = max(0.01, time.monotonic() - started_mono)
                end_tick = int(end_tel.get("tick", start_tick))
                ups = (end_tick - start_tick) / elapsed_s
                prod_totals = end_tel.get("production", {}).get("items_produced_total", {})
                baseline = self.reconciler.production_baseline
                delta_iron = max(0, int(prod_totals.get("iron-plate", 0)) - int(baseline.get("iron-plate", 0)))
                delta_copper = max(0, int(prod_totals.get("copper-plate", 0)) - int(baseline.get("copper-plate", 0)))
                delta_red = max(
                    0,
                    int(prod_totals.get("automation-science-pack", 0))
                    - int(baseline.get("automation-science-pack", 0)),
                )
                async with self._reconcile_lock:
                    final_dag = self.reconciler.snapshot()

                agents_by_id = {a["id"]: a for a in end_tel.get("agents", [])}
                expected_children = list(("iron-1", "copper-1", "scout-1")) + sorted(self.state.spawned_specialists)
                hierarchy_ok = all(
                    agents_by_id.get(cid, {}).get("parent_agent_id") == "coord-1"
                    for cid in expected_children
                )

                report: dict[str, Any] = {
                    "ok": all(n.status == "DONE" for n in final_dag.nodes)
                    and delta_iron >= 10
                    and delta_copper >= 10
                    and ((not self.inject_fault) or self.state.fault_recovered),
                    "mode": self.mode,
                    "preset": self.preset,
                    "run_id": run_id,
                    "goal": self.goal,
                    "duration_s": round(elapsed_s, 2),
                    "ups": round(ups, 2),
                    "hierarchy_ok": hierarchy_ok,
                    "spawned_specialists": sorted(self.state.spawned_specialists),
                    "production": {
                        "iron-plate": delta_iron,
                        "copper-plate": delta_copper,
                        "automation-science-pack": delta_red,
                    },
                    "electric_connectivity": dict(self.state.electric_connectivity),
                    "power_plumbing": (
                        {
                            "pump_unit": self.state.power_site.get("pump_unit"),
                            "boiler_unit": self.state.power_site.get("boiler_unit"),
                            "steam_engine_unit": self.state.power_site.get("steam_engine_unit"),
                            "pole_unit": self.state.power_site.get("pole_unit"),
                            "pipes_placed": self.state.power_site.get("pipes_placed", 0),
                            "direct_coupled": self.state.power_site.get("direct_coupled", False),
                            "boiler_status": self.state.power_site.get("boiler_status", ""),
                            "boiler_fuel": self.state.power_site.get("boiler_fuel", 0),
                            "steam_engine_status": self.state.power_site.get("steam_engine_status", ""),
                        }
                        if self.state.power_site
                        else None
                    ),
                    "active_reservations": len(end_tel.get("reservations") or []),
                    "completed_technologies": list(
                        (end_tel.get("research") or {}).get("completed_technologies") or []
                    ),
                    "dag": {
                        "dag_version": final_dag.dag_version,
                        "coordinator_llm_calls": final_dag.coordinator_llm_calls,
                        "status_counts": final_dag.status_counts,
                        "node_statuses": {n.id: n.status for n in final_dag.nodes},
                        "patch_count": len(final_dag.patch_history),
                        "dag_updates_published": self.state.dag_updates_published,
                    },
                    "fault_injection": {
                        "enabled": self.inject_fault,
                        "injected": self.state.fault_injected,
                        "degraded_observed": self.state.fault_degraded_observed,
                        "patch_applied": self.state.fault_patch_applied,
                        "recovered": self.state.fault_recovered,
                    },
                    "watchdog_recoveries": self.watchdog.recovery_count,
                    "commands_processed": self.state.commands_processed,
                    "ws_events_received": self.state.ws_events_received,
                }
                return report
            finally:
                self._stop_event.set()
                pending_tasks = [t for t in (*self._worker_tasks.values(), ws_task) if t is not None]
                for task in pending_tasks:
                    task.cancel()
                if pending_tasks:
                    with contextlib.suppress(BaseException):
                        await asyncio.wait_for(
                            asyncio.gather(*pending_tasks, return_exceptions=True),
                            timeout=5.0,
                        )
                if spawned and not self.skip_cleanup:
                    with contextlib.suppress(BaseException):
                        await asyncio.wait_for(
                            asyncio.shield(_cleanup_swarm(client)),
                            timeout=15.0,
                        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the live multi-agent Factorio Milestone DAG + Gemini Swarm.",
    )
    parser.add_argument(
        "--broker-url",
        default=os.environ.get("FACTORIO_BROKER_URL", "http://127.0.0.1:8000"),
        help="FastAPI bridge broker URL (default: http://127.0.0.1:8000).",
    )
    parser.add_argument(
        "--mode",
        choices=("auto", "gemini", "heuristic"),
        default="auto",
        help="Execution policy mode (default: auto -> gemini when GEMINI_API_KEY + google-genai exist, else heuristic).",
    )
    parser.add_argument(
        "--preset",
        choices=("smelting", "steam_power", "red_science", "automation"),
        default="smelting",
        help="Progression preset (default: smelting for fast 90s smoke; automation for full 6-phase ladder).",
    )
    parser.add_argument(
        "--goal",
        default=None,
        help="High-level swarm objective shown in the Dashboard Milestone DAG tab.",
    )
    parser.add_argument(
        "--model",
        default=os.environ.get("GEMINI_MODEL", "gemini-2.5-flash"),
        help="Worker Gemini model name (default: gemini-2.5-flash).",
    )
    parser.add_argument(
        "--coordinator-model",
        default=os.environ.get("GEMINI_COORDINATOR_MODEL", "gemini-2.5-flash"),
        help="Coordinator Gemini model name (default: gemini-2.5-flash).",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=180.0,
        help="Maximum run duration in seconds (0 = continuous until Ctrl+C; default: 180).",
    )
    parser.add_argument(
        "--inject-fault",
        action="store_true",
        help="Inject a live iron furnace loss once iron smelting reaches DONE to demonstrate DAG rollback & recovery.",
    )
    parser.add_argument(
        "--skip-cleanup",
        action="store_true",
        help="Leave swarm agents spawned after completion for live inspection.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print structured JSON summary to stdout.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        runner = GeminiSwarmRunner(
            broker_url=args.broker_url,
            mode=args.mode,
            preset=args.preset,
            goal=args.goal,
            model=args.model,
            coordinator_model=args.coordinator_model,
            duration=args.duration,
            inject_fault=args.inject_fault,
            skip_cleanup=args.skip_cleanup,
        )
        report = asyncio.run(runner.run())
    except KeyboardInterrupt:
        print("Swarm interrupted by user.", file=sys.stderr)
        return 0
    except Exception as exc:
        traceback.print_exc(file=sys.stderr)
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(
            f"[SWARM {report['mode'].upper()}/{report['preset']}] ok={report['ok']} "
            f"DAG v{report['dag']['dag_version']} "
            f"iron-plate={report['production']['iron-plate']} "
            f"copper-plate={report['production']['copper-plate']} "
            f"ups={report['ups']} "
            f"fault_recovered={report['fault_injection']['recovered']}"
        )
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
