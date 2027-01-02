"""Live Multi-Agent Factorio Milestone DAG + Gemini Swarm Runner (PR-8, PR-9 & PR-12).

Drives a concurrent multi-bot swarm (`coord-1` coordinator + `iron-1`, `copper-1`,
`scout-1`, plus dynamically scaled `power-1`, `science-1`, and `builder-1` specialists
mounted under `parent_agent_id="coord-1"`) over the single-writer FastAPI broker
(`FactorioAgentClient` + `WS /ws/events` + `POST /api/dag` + PR-9 control plane).

Supports presets (`--preset smelting|steam_power|red_science|automation|green_science`)
and modes (`--mode auto|gemini|heuristic`):
- `smelting`: fast 90s concurrent iron + copper smelting smoke preset.
- `steam_power`: recon (with water edges) -> iron & copper + shared Depot -> steam power
  (`offshore-pump` + `boiler` + `steam-engine` + `small-electric-pole` grid connectivity).
- `red_science`: adds `lab` + `automation-science-pack` >= 10.
- `automation`: full 6-phase ladder through `M5_research_automation` (`completed_technologies`).
- `green_science`: upfront 5-district planned base + 7-agent swarm (`builder-1`) through
  1.8 MW steam power, 4 Labs, 6+ powered Assemblers, automated Red + Green Science, and
  dual-pack `landfill` research.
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
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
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
from factorio_bridge.dag import RuntimeBlocker  # noqa: E402
from factorio_bridge.layout import (  # noqa: E402
    BaseLayoutPlan,
    BaseLayoutPlanner,
    compute_pole_trunk,
    furnace_overlaps_ore,
)
from factorio_bridge.models import Position  # noqa: E402

SWARM_AGENT_IDS = ("coord-1", "iron-1", "copper-1", "scout-1")
ALL_SWARM_AGENT_IDS = (
    "coord-1",
    "iron-1",
    "copper-1",
    "scout-1",
    "power-1",
    "builder-1",
    "science-1",
)
MAX_THOUGHT_LEN = 48
MAX_COORD_SAY_LEN = 115
WORKER_CONTEXT_TURNS = 6
MIN_ESCALATION_BACKOFF_S = 5.0
ALERT_TTL_S = 15.0
RATE_LIMIT_BREAKER_THRESHOLD = 3
DEFAULT_PRESET_GOALS: dict[str, str] = {
    "smelting": "Smelt 10 iron-plate and 10 copper-plate concurrently",
    "steam_power": "Bootstrap iron/copper smelting, shared depot, and connected steam power",
    "red_science": "Build steam power, lab, and produce 10 automation-science-pack",
    "automation": "Reach Automation technology from fresh spawn via multi-agent swarm",
    "green_science": "Build planned base, 1.8 MW steam power, 4 Labs, 6+ Assemblers, Red & Green Science",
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
# Values remain 2-tuples (yield_count, ingredients) for backwards compatibility; crafting energy_s
# lives in _BUILTIN_RECIPE_ENERGY_S.
_BUILTIN_RECIPES: dict[str, tuple[int, tuple[tuple[str, int], ...]]] = {
    "wooden-chest": (1, (("wood", 2),)),
    "iron-chest": (1, (("iron-plate", 8),)),
    "iron-gear-wheel": (1, (("iron-plate", 2),)),
    "pipe": (1, (("iron-plate", 1),)),
    "copper-cable": (2, (("copper-plate", 1),)),
    "electronic-circuit": (1, (("iron-plate", 1), ("copper-cable", 3))),
    "transport-belt": (2, (("iron-plate", 1), ("iron-gear-wheel", 1))),
    "stone-furnace": (1, (("stone", 5),)),
    "burner-mining-drill": (1, (("iron-gear-wheel", 3), ("stone-furnace", 1), ("iron-plate", 3))),
    "electric-mining-drill": (1, (("electronic-circuit", 3), ("iron-gear-wheel", 5), ("iron-plate", 10))),
    "burner-inserter": (1, (("iron-plate", 1), ("iron-gear-wheel", 1))),
    "inserter": (1, (("electronic-circuit", 1), ("iron-gear-wheel", 1), ("iron-plate", 1))),
    "offshore-pump": (1, (("iron-gear-wheel", 2), ("pipe", 3))),
    "boiler": (1, (("stone-furnace", 1), ("pipe", 4))),
    "steam-engine": (1, (("iron-gear-wheel", 8), ("pipe", 5), ("iron-plate", 10))),
    "small-electric-pole": (2, (("wood", 1), ("copper-cable", 2))),
    "assembling-machine-1": (1, (("electronic-circuit", 3), ("iron-gear-wheel", 5), ("iron-plate", 9))),
    "lab": (1, (("electronic-circuit", 10), ("iron-gear-wheel", 10), ("transport-belt", 4))),
    "automation-science-pack": (1, (("copper-plate", 1), ("iron-gear-wheel", 1))),
    "logistic-science-pack": (1, (("inserter", 1), ("transport-belt", 1))),
}

_BUILTIN_RECIPE_ENERGY_S: dict[str, float] = {
    "wooden-chest": 0.5,
    "iron-chest": 0.5,
    "iron-gear-wheel": 0.5,
    "pipe": 0.5,
    "copper-cable": 0.5,
    "electronic-circuit": 0.5,
    "transport-belt": 0.5,
    "stone-furnace": 0.5,
    "burner-mining-drill": 2.0,
    "electric-mining-drill": 2.0,
    "burner-inserter": 0.5,
    "inserter": 0.5,
    "offshore-pump": 0.5,
    "boiler": 0.5,
    "steam-engine": 0.5,
    "small-electric-pole": 0.5,
    "assembling-machine-1": 0.5,
    "lab": 2.0,
    "automation-science-pack": 5.0,
    "logistic-science-pack": 6.0,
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


def _format_coord_opening(mode: str, preset: str, goal: str, *, max_len: int = MAX_COORD_SAY_LEN) -> str:
    """Format coord-1 opening announcement <= max_len chars without clipping mid-word."""
    prefix = f"Swarm online ({mode}/{preset}): "
    clean_goal = " ".join(str(goal).split())
    full = prefix + clean_goal
    if len(full) <= max_len:
        return full
    budget = max(0, max_len - len(prefix) - 3)
    if budget <= 0:
        return prefix.rstrip()[:max_len]
    cut = clean_goal[:budget]
    if " " in cut and len(clean_goal) > budget and clean_goal[budget] != " ":
        cut = cut.rsplit(" ", 1)[0]
    cut = cut.rstrip(" ,;:-")
    if not cut:
        cut = clean_goal[:budget].rstrip()
    return f"{prefix}{cut}..."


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
    state: Any = None,
) -> bool:
    if client is None or not hasattr(client, "message_agent") or from_agent_id == to_agent_id:
        return False
    clean = " ".join(str(message).split())[:160]
    if not clean:
        return False
    try:
        await client.message_agent(
            from_agent_id,
            to_agent_id,
            clean,
            thought=thought,
        )
        if state is not None and hasattr(state, "comms_sent"):
            state.comms_sent += 1
        return True
    except Exception:
        return False


@contextlib.contextmanager
def _suppress_non_pause(*exceptions: type[BaseException]) -> Iterator[None]:
    """Suppress `exceptions`, while ALWAYS re-raising FactorioApiError(code='AGENT_PAUSED')."""
    try:
        yield
    except FactorioApiError as exc:
        if exc.code == "AGENT_PAUSED":
            raise
        if not any(isinstance(exc, exc_type) for exc_type in exceptions):
            raise
    except exceptions:
        pass


async def craft_tree(
    handle: Any,
    recipe_name: str,
    count: int = 1,
    *,
    recipe_cache: dict[str, tuple[int, tuple[tuple[str, int], ...]]] | None = None,
    timeout_s: float = 45.0,
) -> dict[str, int]:
    """Bottom-up recursive crafting helper with dynamic energy_s chunking and timeout scaling."""
    if count <= 0:
        return {}
    live_cache: dict[str, tuple[int, tuple[tuple[str, int], ...]]] = {}
    energy_cache: dict[str, float] = dict(_BUILTIN_RECIPE_ENERGY_S)
    if recipe_cache:
        live_cache.update(recipe_cache)

    async def _lookup_recipe(name: str) -> tuple[int, tuple[tuple[str, int], ...]] | None:
        if name in live_cache:
            return live_cache[name]
        if hasattr(handle, "get_recipes"):
            with _suppress_non_pause(Exception):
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
                    raw_energy = rec.get("energy")
                    if isinstance(raw_energy, (int, float)) and raw_energy > 0:
                        energy_cache[rname] = float(raw_energy)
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
        # Unknown recipe in cache: attempt direct craft_item with safe dynamic timeout
        e_s = max(0.5, float(energy_cache.get(recipe_name, 1.0)))
        max_chunk = max(1, min(50, int(20.0 // e_s)))
        remaining = count
        while remaining > 0:
            chunk = min(remaining, max_chunk)
            chunk_timeout = max(timeout_s, chunk * e_s * 1.5 + 25.0)
            await handle.craft_item(
                recipe_name,
                count=chunk,
                timeout_s=chunk_timeout,
                thought=_clip_thought(f"Crafting {chunk}x {recipe_name}"),
            )
            remaining -= chunk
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
        e_s = max(0.1, float(energy_cache.get(rec_name, _BUILTIN_RECIPE_ENERGY_S.get(rec_name, 0.5))))
        max_chunk = max(1, min(50, int(20.0 // e_s)))
        remaining = crafts
        while remaining > 0:
            chunk = min(remaining, max_chunk)
            chunk_timeout = max(timeout_s, chunk * e_s * 1.5 + 25.0)
            await handle.craft_item(
                rec_name,
                count=chunk,
                timeout_s=chunk_timeout,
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
        lock: asyncio.Lock | None = None,
    ) -> dict[str, Any]:
        """Cancel stuck task, release held reservation if tracked, and nudge bot 2 tiles (synchronized via lock)."""

        async def _do_recover() -> dict[str, Any]:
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

        if lock is not None:
            async with lock:
                return await _do_recover()
        return await _do_recover()


def build_initial_swarm_nodes(
    goal: str,
    *,
    preset: str = "smelting",
) -> list[MilestoneNode]:
    """Create the Milestone DAG for the requested preset (`smelting|steam_power|red_science|automation|green_science`)."""
    _ = goal
    if preset == "green_science":
        return [
            MilestoneNode(
                id="M0_recon",
                title="Terrain Recon, 5-District Layout & Depot",
                role="scout",
                zone="depot",
                zone_center=Position(x=0.0, y=0.0),
                priority=100,
                depends_on=[],
                done_rule=DoneRule(
                    kind="manual",
                    min_value=0.0,
                    description="Scan resources/water/parcels, reserve 5 planned districts, build & stock Depot",
                ),
            ),
            MilestoneNode(
                id="M1a_iron_bootstrap",
                title="Off-Ore Iron Bootstrap (>= 50 Plates)",
                role="smelter",
                zone="iron",
                zone_center=Position(x=12.0, y=0.0),
                priority=90,
                depends_on=["M0_recon"],
                required_items=["burner-mining-drill", "stone-furnace"],
                done_rule=DoneRule(
                    kind="item_produced_total",
                    item="iron-plate",
                    min_value=50,
                    baseline_mode="delta",
                    description="Smelt >= 50 iron-plate off-ore (unlocks steam-power & unblocks M3)",
                ),
                invariant_rule=InvariantRule(
                    kind="owned_entities",
                    agent_id="iron-1",
                    zone="iron",
                    min_value=2,
                    entity_names=["stone-furnace", "burner-mining-drill"],
                    alert_types=["ENTITY_LOST", "SECTOR_ATTACKED"],
                    degrade_after_s=1.0,
                    fast_trigger_on_alert=True,
                    fast_degrade_after_s=0.0,
                    description="Iron off-ore smelting line online (>=2 owned entities)",
                ),
            ),
            MilestoneNode(
                id="M2a_copper_bootstrap",
                title="Off-Ore Copper Bootstrap (>= 20 Plates)",
                role="smelter",
                zone="copper",
                zone_center=Position(x=-12.0, y=0.0),
                priority=90,
                depends_on=["M0_recon"],
                required_items=["burner-mining-drill", "stone-furnace"],
                done_rule=DoneRule(
                    kind="item_produced_total",
                    item="copper-plate",
                    min_value=20,
                    baseline_mode="delta",
                    description="Smelt >= 20 copper-plate off-ore (unlocks electronics & unblocks M3)",
                ),
                invariant_rule=InvariantRule(
                    kind="owned_entities",
                    agent_id="copper-1",
                    zone="copper",
                    min_value=2,
                    entity_names=["stone-furnace", "burner-mining-drill"],
                    alert_types=["ENTITY_LOST", "SECTOR_ATTACKED"],
                    degrade_after_s=1.0,
                    fast_trigger_on_alert=True,
                    fast_degrade_after_s=0.0,
                    description="Copper off-ore smelting line online (>=2 owned entities)",
                ),
            ),
            MilestoneNode(
                id="M3_steam_power_grid",
                title="Build 1.8 MW Steam Strip & Pole Trunk",
                role="power",
                zone="power",
                zone_center=Position(x=0.0, y=24.0),
                priority=85,
                depends_on=["M1a_iron_bootstrap", "M2a_copper_bootstrap"],
                done_rule=DoneRule(
                    kind="all_of",
                    sub_rules=[
                        DoneRule(
                            kind="owned_entities",
                            entity_names=["steam-engine"],
                            min_value=2,
                            description=">= 2 steam engines built (1.8 MW)",
                        ),
                        DoneRule(
                            kind="electric_connectivity",
                            anchor_key="science_pole",
                            source_key="steam_engine",
                            min_production_watts=0.0,
                            description="Power Pole Trunk links steam-engine to Science District",
                        ),
                    ],
                    description="1.8 MW steam power + Power Pole Trunk connected to Science District",
                ),
                invariant_rule=InvariantRule(
                    kind="electric_connectivity",
                    anchor_key="science_pole",
                    source_key="steam_engine",
                    min_production_watts=0.0,
                    degrade_after_s=5.0,
                    description="Steam grid connected to Science District",
                ),
            ),
            MilestoneNode(
                id="M4_labs_and_automation",
                title="Build 4 Powered Labs & Research Automation",
                role="science",
                zone="science",
                zone_center=Position(x=0.0, y=16.0),
                priority=80,
                depends_on=["M3_steam_power_grid"],
                done_rule=DoneRule(
                    kind="all_of",
                    sub_rules=[
                        DoneRule(
                            kind="owned_entities",
                            entity_names=["lab"],
                            min_value=4,
                            description="Build >= 4 Labs in Science District",
                        ),
                        DoneRule(
                            kind="electric_connectivity",
                            anchor_key="lab_anchor",
                            source_key="steam_engine",
                            min_production_watts=0.0,
                            description="Labs powered on steam-engine grid",
                        ),
                        DoneRule(
                            kind="research_complete",
                            technology="automation",
                            description="Complete automation research (consumes 10 Red Science)",
                        ),
                    ],
                    description="4 powered Labs + 10 Red Science + Automation research",
                ),
            ),
            MilestoneNode(
                id="M5_automated_red_and_green_unlock",
                title="Automate Red Science & Unlock Green Science",
                role="assembler",
                zone="science",
                zone_center=Position(x=0.0, y=16.0),
                priority=75,
                depends_on=["M4_labs_and_automation"],
                done_rule=DoneRule(
                    kind="all_of",
                    sub_rules=[
                        DoneRule(
                            kind="owned_entities",
                            entity_names=["assembling-machine-1"],
                            min_value=2,
                            description="Build >= 2 powered assembling-machine-1",
                        ),
                        DoneRule(
                            kind="electric_connectivity",
                            anchor_key="assembler_anchor",
                            source_key="steam_engine",
                            min_production_watts=0.0,
                            description="Assemblers powered on steam-engine grid",
                        ),
                        DoneRule(
                            kind="item_produced_total",
                            item="automation-science-pack",
                            min_value=85,
                            baseline_mode="delta",
                            description="Produce >= 85 automation-science-pack total",
                        ),
                        DoneRule(
                            kind="research_complete",
                            technology="logistic-science-pack",
                            description="Complete logistic-science-pack research (75 Red)",
                        ),
                    ],
                    description="Powered Red Science assemblers + >=85 Red Science + logistic-science-pack unlocked",
                ),
            ),
            MilestoneNode(
                id="M6_automated_green_science_and_dual_lab",
                title="Automate Green Science & Dual-Pack Research",
                role="assembler",
                zone="science",
                zone_center=Position(x=0.0, y=16.0),
                priority=70,
                depends_on=["M5_automated_red_and_green_unlock"],
                done_rule=DoneRule(
                    kind="all_of",
                    sub_rules=[
                        DoneRule(
                            kind="owned_entities",
                            entity_names=["assembling-machine-1"],
                            min_value=6,
                            description="Build >= 6 powered assembling-machine-1",
                        ),
                        DoneRule(
                            kind="electric_connectivity",
                            anchor_key="assembler_anchor",
                            source_key="steam_engine",
                            min_production_watts=0.0,
                            description="All assemblers powered on steam-engine grid",
                        ),
                        DoneRule(
                            kind="item_produced_total",
                            item="logistic-science-pack",
                            min_value=10,
                            baseline_mode="delta",
                            description="Produce >= 10 logistic-science-pack through powered assemblers",
                        ),
                        DoneRule(
                            kind="manual",
                            min_value=0.0,
                            description="Verify live Red+Green landfill lab consumption (progress > 0, peak >= 150 kW)",
                        ),
                    ],
                    description=">= 6 powered assemblers, >= 10 Green Science, dual-pack landfill research active",
                ),
            ),
        ]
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
        self.last_call_failed: bool = False
        self.last_error_code: str | None = None
        self.last_error_message: str | None = None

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
        self.last_call_failed = False
        if not self.circuit_open:
            self.last_error_code = None
            self.last_error_message = None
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
            error_code = "RATE_LIMITED" if is_429 else type(exc).__name__
            self.last_call_failed = True
            self.last_error_code = error_code
            self.last_error_message = str(exc)[:240]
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
                    "error_code": error_code,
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
    {
        "name": "message_agent",
        "description": "Send a direct inter-bot operational message to another agent.",
        "parameters": {
            "type": "object",
            "properties": {
                "to_agent_id": {"type": "string"},
                "message": {"type": "string"},
                "thought": {"type": "string"},
            },
            "required": ["to_agent_id", "message"],
        },
    },
    {
        "name": "craft_item",
        "description": "Craft an item recipe in the character's crafting queue.",
        "parameters": {
            "type": "object",
            "properties": {
                "recipe": {"type": "string"},
                "count": {"type": "integer"},
                "thought": {"type": "string"},
            },
            "required": ["recipe"],
        },
    },
    {
        "name": "take_items",
        "description": "Take items from a building or chest inventory by unit_number.",
        "parameters": {
            "type": "object",
            "properties": {
                "item": {"type": "string"},
                "count": {"type": "integer"},
                "unit_number": {"type": "integer"},
                "inventory": {"type": "string"},
                "thought": {"type": "string"},
            },
            "required": ["item", "unit_number"],
        },
    },
    {
        "name": "set_recipe",
        "description": "Configure the crafting recipe of an assembling machine.",
        "parameters": {
            "type": "object",
            "properties": {
                "recipe": {"type": "string"},
                "unit_number": {"type": "integer"},
                "thought": {"type": "string"},
            },
            "required": ["unit_number"],
        },
    },
    {
        "name": "set_research",
        "description": "Set the player force's active research technology.",
        "parameters": {
            "type": "object",
            "properties": {
                "technology": {"type": "string"},
                "thought": {"type": "string"},
            },
            "required": ["technology"],
        },
    },
    {
        "name": "rotate_entity",
        "description": "Rotate an existing entity to a cardinal direction.",
        "parameters": {
            "type": "object",
            "properties": {
                "unit_number": {"type": "integer"},
                "direction": {"type": "string"},
                "reverse": {"type": "boolean"},
                "thought": {"type": "string"},
            },
            "required": ["unit_number"],
        },
    },
    {
        "name": "inspect_entity",
        "description": "Inspect a building's status, inventories, recipe, and electric_network_id.",
        "parameters": {
            "type": "object",
            "properties": {
                "unit_number": {"type": "integer"},
                "x": {"type": "number"},
                "y": {"type": "number"},
                "thought": {"type": "string"},
            },
        },
    },
    {
        "name": "scan_entities",
        "description": "Scan nearby entities filtered by name, type, or force.",
        "parameters": {
            "type": "object",
            "properties": {
                "radius": {"type": "number"},
                "name": {"type": "string"},
                "type": {"type": "string"},
                "force": {"type": "string"},
                "limit": {"type": "integer"},
                "thought": {"type": "string"},
            },
        },
    },
    {
        "name": "get_recipes",
        "description": "Query unlocked Factorio recipes, ingredients, and crafting energy.",
        "parameters": {
            "type": "object",
            "properties": {
                "search": {"type": "string"},
                "craftable_only": {"type": "boolean"},
                "limit": {"type": "integer"},
                "thought": {"type": "string"},
            },
        },
    },
    {
        "name": "get_technologies",
        "description": "Query researchable Factorio technologies and prerequisites.",
        "parameters": {
            "type": "object",
            "properties": {
                "search": {"type": "string"},
                "researchable_only": {"type": "boolean"},
                "limit": {"type": "integer"},
                "thought": {"type": "string"},
            },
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
        self.last_call_failed: bool = False
        self.last_error_code: str | None = None
        self.last_error_message: str | None = None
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
        self.last_call_failed = False
        if not self.circuit_open:
            self.last_error_code = None
            self.last_error_message = None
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
            code = "RATE_LIMITED" if is_429 else type(exc).__name__
            self.last_call_failed = True
            self.last_error_code = code
            self.last_error_message = str(exc)[:300]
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
                    "error_code": code,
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
    buildable_parcels: list[dict[str, Any]] = field(default_factory=list)
    layout_plan: BaseLayoutPlan | None = None
    sites: dict[str, dict[str, Any]] = field(default_factory=dict)
    depot: dict[str, Any] | None = None
    depot_stocked: set[str] = field(default_factory=set)
    scout_prestocked: bool = False
    coal_ring: dict[str, Any] | None = None
    power_site: dict[str, Any] | None = None
    lab_site: dict[str, Any] | None = None
    labs: list[dict[str, Any]] = field(default_factory=list)
    assemblers: list[dict[str, Any]] = field(default_factory=list)
    electric_connectivity: dict[str, int | None] = field(default_factory=dict)
    iron_agent_id: str = "iron-1"
    copper_agent_id: str = "copper-1"
    spawned_specialists: set[str] = field(default_factory=set)
    dispatched_comms: set[tuple[str, str]] = field(default_factory=set)
    reservations: dict[str, str] = field(default_factory=dict)
    district_reservations: list[str] = field(default_factory=list)
    reserved_districts: dict[str, str] = field(default_factory=dict)
    tagged_districts: set[str] = field(default_factory=set)
    last_district_renew_mono: float = 0.0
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
    comms_sent: int = 0
    power_watts_peak: float = 0.0
    map_seed: int | None = None
    iron_scaled: bool = False
    copper_scaled: bool = False
    iron_scale_attempts: int = 0
    copper_scale_attempts: int = 0
    copper_assisting_iron: bool = False
    power_iron_withdrawn: bool = False
    m6_recipes_applied: bool = False
    power_m4_packs_loaded: bool = False
    assembler_crafted_green_science: int = 0
    dual_lab_verified: bool = False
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
        with _suppress_non_pause(FactorioApiError):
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
    lock: asyncio.Lock | None = None,
) -> None:
    """Walk to (x, y) with fallback widening, nearby offsets, tree clearing, and clear-waypoint staging."""
    bot = client.agent(agent_id)
    eff_radius = max(float(radius), 1.5)
    last_exc: FactorioApiError | None = None

    async def _do_move(tx: float, ty: float, rad: float, t_s: float, msg: str) -> None:
        if lock is not None:
            async with lock:
                await bot.move_to(tx, ty, radius=rad, timeout_s=t_s, thought=_clip_thought(msg))
        else:
            await bot.move_to(tx, ty, radius=rad, timeout_s=t_s, thought=_clip_thought(msg))

    # 1. Direct attempt with practical arrival radius
    try:
        await _do_move(x, y, eff_radius, timeout_s, thought)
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
            await _do_move(x + ox, y + oy, rad, timeout_s, f"Rerouting: {thought}")
            return
        except FactorioApiError as exc:
            if exc.code not in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
                raise
            last_exc = exc

    # 3. Clear an obstructing tree near the character and stage via a clear waypoint toward origin (0, 0)
    with _suppress_non_pause(FactorioApiError):
        if lock is not None:
            async with lock:
                await bot.mine_nearest(
                    entity_type="tree",
                    count=1,
                    radius=6.0,
                    timeout_s=15.0,
                    thought="Clearing obstructing tree",
                )
        else:
            await bot.mine_nearest(
                entity_type="tree",
                count=1,
                radius=6.0,
                timeout_s=15.0,
                thought="Clearing obstructing tree",
            )
    with _suppress_non_pause(FactorioApiError):
        st = await bot.get_state()
        pos = st.get("position") or {}
        cx = float(pos.get("x", 0.0))
        cy = float(pos.get("y", 0.0))
        # Stage halfway toward origin or directly toward origin with wide radius
        for wx, wy, wr in ((cx * 0.5, cy * 0.5, 5.0), (0.0, 0.0, 6.0)):
            try:
                await _do_move(wx, wy, wr, 25.0, "Staging to clear path")
                break
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise
                continue

    # 4. Final attempt from cleared staging point with generous arrival radius
    try:
        await _do_move(x, y, max(eff_radius, 4.5), timeout_s, thought)
        return
    except FactorioApiError as exc:
        if exc.code not in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
            raise
        last_exc = exc

    if last_exc is not None:
        raise last_exc


def _drill_drop_tile(dx: float, dy: float, direction: str) -> tuple[float, float]:
    """Return the exact 1x1 container tile center where a 2x2 burner-mining-drill at (dx, dy) drops ore."""
    if direction == "east":
        return (round(dx + 1.5, 2), round(dy - 0.5, 2))
    if direction == "west":
        return (round(dx - 1.5, 2), round(dy + 0.5, 2))
    if direction == "south":
        return (round(dx + 0.5, 2), round(dy + 1.5, 2))
    # north
    return (round(dx - 0.5, 2), round(dy - 1.5, 2))


async def _clear_obstacles_at(
    client: FactorioAgentClient,
    agent_id: str,
    x: float,
    y: float,
    *,
    radius: float = 2.8,
    max_clears: int = 3,
    lock: asyncio.Lock | None = None,
) -> int:
    """Clear trees or rocks blocking a planned construction tile at (x, y)."""
    bot = client.agent(agent_id)
    cleared = 0
    for etype in ("tree", "simple-entity"):
        if cleared >= max_clears:
            break
        with _suppress_non_pause(FactorioApiError):
            ents = (
                await bot.scan_entities(radius=radius, type=etype, x=x, y=y, limit=max_clears)
            )["data"].get("entities") or []
            for ent in ents:
                if cleared >= max_clears:
                    break
                epos = ent.get("position") or {}
                ex, ey = float(epos.get("x", x)), float(epos.get("y", y))
                if math.hypot(ex - x, ey - y) > radius:
                    continue
                with _suppress_non_pause(FactorioApiError):
                    await _move_to_resilient(
                        client,
                        agent_id,
                        ex,
                        ey,
                        radius=3.0,
                        timeout_s=20.0,
                        thought=f"Clearing {etype}",
                        lock=lock,
                    )
                    if lock is not None:
                        async with lock:
                            await bot.mine_nearest(
                                entity_type=etype,  # type: ignore[arg-type]
                                count=1,
                                radius=6.0,
                                timeout_s=15.0,
                                thought=f"Clearing {etype}",
                            )
                    else:
                        await bot.mine_nearest(
                            entity_type=etype,  # type: ignore[arg-type]
                            count=1,
                            radius=6.0,
                            timeout_s=15.0,
                            thought=f"Clearing {etype}",
                        )
                    cleared += 1
    return cleared


async def _is_tile_off_ore(
    client: FactorioAgentClient,
    agent_id: str,
    fx: float,
    fy: float,
    patches: Mapping[str, dict[str, Any]],
) -> bool:
    """Return True iff a 2x2 stone-furnace centered at (fx, fy) overlaps ZERO ore tiles."""
    pos = Position(x=fx, y=fy)
    for patch in patches.values():
        bounds_raw = patch.get("bounds")
        if isinstance(bounds_raw, Mapping):
            from factorio_bridge.actions import PatchBounds

            if furnace_overlaps_ore(pos, PatchBounds.model_validate(bounds_raw)):
                return False
    bot = client.agent(agent_id)
    with _suppress_non_pause(FactorioApiError):
        res = (await bot.scan_entities(radius=2.2, type="resource", x=fx, y=fy, limit=15))["data"]
        for ent in res.get("entities") or []:
            epos = ent.get("position") or {}
            rx, ry = float(epos.get("x", 0.0)), float(epos.get("y", 0.0))
            if abs(rx - fx) < 1.55 and abs(ry - fy) < 1.55:
                return False
    return True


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
    lock: asyncio.Lock | None = None,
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
    with _suppress_non_pause(FactorioApiError):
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
                radius=1.8,
                timeout_s=35.0,
                thought=label,
                lock=lock,
            )
            if lock is not None:
                async with lock:
                    await bot.mine_nearest(
                        resource=resource,
                        count=remaining,
                        radius=14.0,
                        timeout_s=max(timeout_s, remaining * 3.0),
                        thought=_clip_thought(f"Mining {remaining}x {resource}"),
                    )
            else:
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
    *,
    lock: asyncio.Lock | None = None,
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
                    try:
                        await _move_to_resilient(
                            client,
                            agent_id,
                            float(tpos["x"]),
                            float(tpos["y"]),
                            radius=1.8,
                            timeout_s=30.0,
                            thought="Moving to tree",
                            lock=lock,
                        )
                        if lock is not None:
                            async with lock:
                                await bot.mine_nearest(
                                    entity_type="tree",
                                    count=1,
                                    radius=8.0,
                                    timeout_s=20.0,
                                    thought="Chopping tree for wood",
                                )
                        else:
                            await bot.mine_nearest(
                                entity_type="tree",
                                count=1,
                                radius=8.0,
                                timeout_s=20.0,
                                thought="Chopping tree for wood",
                            )
                    except FactorioApiError as exc:
                        if exc.code == "AGENT_PAUSED":
                            raise
                cur_end = int(((await bot.get_state()).get("inventory") or {}).get("wood", 0))
                if cur_end >= needed:
                    return
        raise RuntimeError(f"{agent_id}: no reachable trees found within radius 64 to gather wood")

    if item_name == "stone":
        # Fair-play Factorio boost: harvest nearby big-rock/huge-rock (20-50 stone in ~2s instead of 30s hand-mining!);
        # keep copper-1 off rocks during opening bootstrap (<15 stone) so it NEVER collides with iron-1's opening rock!
        if agent_id in ("iron-1", "power-1") or (agent_id == "copper-1" and needed >= 15):
            try:
                st_pos = (await bot.get_state()).get("position") or {}
                ax, ay = float(st_pos.get("x", 0.0)), float(st_pos.get("y", 0.0))
                rocks = (await bot.scan_entities(radius=64.0, type="simple-entity", limit=20))["data"].get("entities") or []
                stone_rocks = [r for r in rocks if "rock" in str(r.get("name") or "").lower()]
                stone_rocks.sort(
                    key=lambda r: math.hypot(
                        float((r.get("position") or {}).get("x", 0.0)) - ax,
                        float((r.get("position") or {}).get("y", 0.0)) - ay,
                    )
                )
                for rock in stone_rocks[:3]:
                    cur = int(((await bot.get_state()).get("inventory") or {}).get("stone", 0))
                    if cur >= needed:
                        return
                    rpos = rock["position"]
                    try:
                        await _move_to_resilient(
                            client,
                            agent_id,
                            float(rpos["x"]),
                            float(rpos["y"]),
                            radius=1.8,
                            timeout_s=30.0,
                            thought="Moving to stone rock",
                            lock=lock,
                        )
                        if lock is not None:
                            async with lock:
                                await bot.mine_nearest(
                                    entity_type="simple-entity",
                                    count=1,
                                    radius=8.0,
                                    timeout_s=20.0,
                                    thought="Harvesting stone rock",
                                )
                        else:
                            await bot.mine_nearest(
                                entity_type="simple-entity",
                                count=1,
                                radius=8.0,
                                timeout_s=20.0,
                                thought="Harvesting stone rock",
                            )
                    except FactorioApiError as exc:
                        if exc.code == "AGENT_PAUSED":
                            raise
                cur_after_rocks = int(((await bot.get_state()).get("inventory") or {}).get("stone", 0))
                if cur_after_rocks >= needed:
                    return
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise

    patch = patches.get(item_name)
    await _mine_resource_resilient(
        client,
        agent_id,
        item_name,
        needed,
        patch,
        thought=f"Gathering {item_name}",
        lock=lock,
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
    """Orchestrates the live multi-agent Factorio Swarm with MilestoneDagReconciler + PR-12 planned layout."""

    def __init__(
        self,
        *,
        broker_url: str = "http://127.0.0.1:8000",
        mode: Literal["auto", "gemini", "heuristic"] = "auto",
        preset: Literal["smelting", "steam_power", "red_science", "automation", "green_science"] = "smelting",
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
        self.requested_mode = mode
        self.mode: Literal["gemini", "heuristic"] = resolve_mode(mode)
        self._effective_policy_mode: Literal["gemini", "heuristic"] = self.mode
        self._llm_fallback_triggered: bool = False
        self._runner_state: Literal["idle", "starting", "running", "stopping", "completed", "failed"] = "idle"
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
        self._science_build_lock = asyncio.Lock()
        self._agent_locks: dict[str, asyncio.Lock] = {}
        self._path_error_streak: dict[str, int] = {}

    def _agent_lock(self, agent_id: str) -> asyncio.Lock:
        lock = self._agent_locks.get(agent_id)
        if lock is None:
            lock = asyncio.Lock()
            self._agent_locks[agent_id] = lock
        return lock

    def _next_path_backoff_s(self, agent_id: str) -> float:
        streak = self._path_error_streak.get(agent_id, 0) + 1
        self._path_error_streak[agent_id] = streak
        return min(4.0, float(2 ** (streak - 1)))

    def _clear_path_backoff(self, agent_id: str) -> None:
        self._path_error_streak.pop(agent_id, None)

    async def _set_node_blocker(
        self,
        client: Any,
        node_id: str,
        code: str,
        message: str,
        agent_id: str | None = None,
    ) -> None:
        async with self._reconcile_lock:
            node = self.reconciler.get_node(node_id)
            if node is None:
                return
            now_ms = int(time.time() * 1000)
            prev = node.blocker
            if prev is not None and prev.code == code:
                retry_count = prev.retry_count + 1
                since_ms = prev.since_ts_ms
            else:
                retry_count = 1
                since_ms = now_ms
            node.blocker = RuntimeBlocker(
                code=str(code)[:64],
                message=str(message)[:300],
                agent_id=agent_id,
                since_ts_ms=since_ms,
                retry_count=retry_count,
            )
            with contextlib.suppress(Exception):
                await self._publish_dag(client, force=True)

    async def _clear_node_blocker(self, client: Any, node_id: str) -> None:
        async with self._reconcile_lock:
            node = self.reconciler.get_node(node_id)
            if node is None or node.blocker is None:
                return
            node.blocker = None
            with contextlib.suppress(Exception):
                await self._publish_dag(client, force=True)

    async def _handle_llm_client_failure(
        self,
        client: Any,
        agent_id: str,
        node_id: str,
        error_code: str,
        message: str,
    ) -> None:
        """Surface Gemini ClientError/API failure as alert, update effective_policy_mode='heuristic'."""
        self._effective_policy_mode = "heuristic"
        self._llm_fallback_triggered = True
        self.state.llm_frozen = True
        self._record_runtime_alert(
            {
                "incident_type": "LLM_CLIENT_ERROR",
                "severity": "warning",
                "agent_id": agent_id,
                "entity_name": error_code,
                "message": message[:160],
            }
        )
        await self._set_node_blocker(client, node_id, error_code, message, agent_id=agent_id)
        if client is not None and hasattr(client, "update_swarm_control"):
            with contextlib.suppress(Exception):
                await client.update_swarm_control(
                    effective_policy_mode="heuristic",
                    llm_frozen=True,
                )

    def _get_owned_entity_counts(self) -> dict[str, int]:
        """Compute live counts of tracked key buildings for DoneRule(entity_names=...) evaluation."""
        counts: dict[str, int] = {}
        if self.state.power_site:
            se_units = list(self.state.power_site.get("steam_engine_units") or [])
            if not se_units and self.state.power_site.get("steam_engine_unit"):
                se_units = [self.state.power_site["steam_engine_unit"]]
            counts["steam-engine"] = len(se_units)
            if self.state.power_site.get("boiler_unit"):
                counts["boiler"] = 1
        lab_count = len(self.state.labs)
        if lab_count == 0 and self.state.lab_site and self.state.lab_site.get("lab_unit"):
            lab_count = 1
        if lab_count > 0:
            counts["lab"] = lab_count
        if self.state.assemblers:
            counts["assembling-machine-1"] = len(self.state.assemblers)
        furnaces = 0
        drills = 0
        for site in self.state.sites.values():
            if site.get("furnace_unit"):
                furnaces += 1
            furnaces += len(site.get("extra_furnaces") or [])
            if site.get("drill_unit"):
                drills += 1
            drills += len(site.get("extra_drills") or [])
        if self.state.coal_ring:
            drills += len(self.state.coal_ring.get("drill_units") or [])
        if furnaces > 0:
            counts["stone-furnace"] = furnaces
        if drills > 0:
            counts["burner-mining-drill"] = drills
        return counts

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
        if self._effective_policy_mode == "heuristic" and (
            self.mode == "gemini" or self._llm_fallback_triggered
        ):
            return True
        if self._coord_llm is not None and bool(getattr(self._coord_llm, "circuit_open", False)):
            return True
        return False

    async def _publish_dag(self, client: FactorioAgentClient, *, force: bool = False) -> dict[str, Any]:
        snap = self.reconciler.snapshot(
            preset=self.preset,
            mode=self._effective_policy_mode,
            map_seed=self.state.map_seed,
            runner_state=self._runner_state,
        )
        key = json.dumps(
            {
                "v": snap.dag_version,
                "goal": snap.goal,
                "preset": snap.preset,
                "mode": snap.mode,
                "runner_state": snap.runner_state,
                "llm": snap.coordinator_llm_calls,
                "nodes": [
                    (
                        n.id,
                        n.status,
                        n.assigned_agent_id,
                        n.degraded_reason,
                        tuple(n.blocked_by),
                        (n.blocker.code, n.blocker.retry_count) if n.blocker else None,
                    )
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
                            if (
                                ctrl.get("effective_policy_mode") == "heuristic"
                                or (
                                    self._effective_policy_mode == "heuristic"
                                    and (self.mode == "gemini" or self._llm_fallback_triggered)
                                )
                            ):
                                self.state.llm_frozen = True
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
                    self.state.llm_frozen = (
                        bool(ctrl.get("llm_frozen", False))
                        or (ctrl.get("policy_mode") == "heuristic")
                        or (ctrl.get("effective_policy_mode") == "heuristic")
                        or (
                            self._effective_policy_mode == "heuristic"
                            and (self.mode == "gemini" or self._llm_fallback_triggered)
                        )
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
                        lock=self._agent_lock(aid),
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
        depot_pos = self.state.depot["position"] if self.state.depot else (0.0, 4.0)
        dx, dy = float(depot_pos[0]), float(depot_pos[1])

        m3 = self.reconciler.get_node("M3_steam_power") or self.reconciler.get_node("M3_steam_power_grid")
        if (
            m3 is not None
            and m3.status in ("READY", "DEGRADED")
            and "power-1" not in self.state.spawned_specialists
        ):
            to_spawn.append(("power-1", "power", {"x": dx, "y": dy + 2.0}))

        m4 = self.reconciler.get_node("M4_lab_and_red_science") or self.reconciler.get_node("M4_labs_and_automation")
        m5_auto = self.reconciler.get_node("M5_research_automation")
        sci_pos = (
            {"x": float(self.state.layout_plan.science.center.x), "y": float(self.state.layout_plan.science.center.y)}
            if (self.preset == "green_science" and self.state.layout_plan is not None)
            else {"x": dx + 2.0, "y": dy + 2.0}
        )
        if (
            (
                (m4 is not None and m4.status in ("READY", "DEGRADED"))
                or (m5_auto is not None and m5_auto.status in ("READY", "DEGRADED"))
            )
            and "science-1" not in self.state.spawned_specialists
        ):
            to_spawn.append(("science-1", "science", sci_pos))

        m5_green = self.reconciler.get_node("M5_automated_red_and_green_unlock")
        m6_green = self.reconciler.get_node("M6_automated_green_science_and_dual_lab")
        if (
            (
                (m5_green is not None and m5_green.status in ("READY", "DEGRADED"))
                or (m6_green is not None and m6_green.status in ("READY", "DEGRADED"))
            )
            and "builder-1" not in self.state.spawned_specialists
        ):
            bpos = (
                {"x": float(self.state.layout_plan.science.center.x) + 2.0, "y": float(self.state.layout_plan.science.center.y)}
                if self.state.layout_plan is not None
                else {"x": dx - 2.0, "y": dy + 2.0}
            )
            to_spawn.append(("builder-1", "assembler", bpos))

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
        """Inspect steam-engines, power poles, labs, and assemblers for ground-truth electric_network_id map."""
        if not self.state.power_site and not self.state.lab_site and not self.state.labs and not self.state.assemblers:
            return
        candidates: list[str] = []
        for aid in (
            *(["power-1"] if "power-1" in self.state.spawned_specialists else []),
            "coord-1",
            "scout-1",
            "iron-1",
            "copper-1",
            *sorted(self.state.spawned_specialists),
        ):
            if aid not in candidates:
                candidates.append(aid)

        inspector_idx = 0

        async def _inspect_net_id(unit_number: int) -> tuple[bool, int | None]:
            """Return (paused_all, electric_network_id).

            Cycles to another unpaused agent on AGENT_PAUSED / AGENT_NOT_FOUND; if all
            candidate agents are paused, returns (True, None) so existing connectivity
            state is preserved rather than overwritten with None.
            """
            nonlocal inspector_idx
            while inspector_idx < len(candidates):
                aid = candidates[inspector_idx]
                try:
                    info = (await client.inspect_entity(aid, unit_number=unit_number))["data"]
                    return (False, info.get("electric_network_id"))
                except FactorioApiError as exc:
                    if exc.code in ("AGENT_PAUSED", "AGENT_NOT_FOUND"):
                        inspector_idx += 1
                        continue
                    return (False, None)
            return (True, None)

        if self.state.power_site:
            se_units = list(self.state.power_site.get("steam_engine_units") or [])
            if not se_units and self.state.power_site.get("steam_engine_unit"):
                se_units = [self.state.power_site["steam_engine_unit"]]
            se_nets: list[int | None] = []
            for unit in se_units:
                paused, net_id = await _inspect_net_id(int(unit))
                if paused:
                    return
                se_nets.append(net_id)
            if se_nets and all(n is not None and n == se_nets[0] for n in se_nets):
                self.state.electric_connectivity["steam_engine"] = se_nets[0]
            else:
                self.state.electric_connectivity["steam_engine"] = None

            for key, field_name in (("power_pole", "pole_unit"), ("science_pole", "science_pole_unit")):
                unit = self.state.power_site.get(field_name)
                if unit:
                    paused, net_id = await _inspect_net_id(int(unit))
                    if paused:
                        return
                    self.state.electric_connectivity[key] = net_id

        lab_units = [int(x["unit_number"]) for x in self.state.labs if x.get("unit_number")]
        if not lab_units and self.state.lab_site and self.state.lab_site.get("lab_unit"):
            lab_units = [int(self.state.lab_site["lab_unit"])]
        if lab_units:
            lab_nets: list[int | None] = []
            for unit in lab_units:
                paused, net_id = await _inspect_net_id(unit)
                if paused:
                    return
                lab_nets.append(net_id)
            if lab_nets and all(n is not None and n == lab_nets[0] for n in lab_nets):
                self.state.electric_connectivity["lab_anchor"] = lab_nets[0]
            else:
                self.state.electric_connectivity["lab_anchor"] = None

        asm_units = [int(x["unit_number"]) for x in self.state.assemblers if x.get("unit_number")]
        if asm_units:
            asm_nets: list[int | None] = []
            for unit in asm_units:
                paused, net_id = await _inspect_net_id(unit)
                if paused:
                    return
                asm_nets.append(net_id)
            if asm_nets and all(n is not None and n == asm_nets[0] for n in asm_nets):
                self.state.electric_connectivity["assembler_anchor"] = asm_nets[0]
            else:
                self.state.electric_connectivity["assembler_anchor"] = None

    async def _reconcile_and_escalate(
        self,
        client: FactorioAgentClient,
        *,
        fresh: bool = True,
        force_publish: bool = False,
    ) -> dict[str, Any]:
        async with self._reconcile_lock:
            tel = await client.get_telemetry(fresh=fresh)
            if tel.get("map_seed") is not None:
                self.state.map_seed = int(tel["map_seed"])
            prod_watts = float((tel.get("power") or {}).get("production_watts") or 0.0)
            if prod_watts > self.state.power_watts_peak:
                self.state.power_watts_peak = prod_watts

            active_alerts = self._prune_runtime_alerts()
            connectivity = dict(self.state.electric_connectivity) if self.state.electric_connectivity else None
            owned_counts = self._get_owned_entity_counts()
            snap = self.reconciler.reconcile(
                tel,
                active_alerts=active_alerts,
                electric_network_connectivity=connectivity,
                owned_entity_counts=owned_counts,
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
                            self._effective_policy_mode = "heuristic"
                            if self.mode == "gemini" or bool(getattr(self._coord_llm, "circuit_open", False)):
                                self._llm_fallback_triggered = True
                                self.state.llm_frozen = True
                            if hasattr(client, "update_swarm_control"):
                                with contextlib.suppress(Exception):
                                    await client.update_swarm_control(
                                        effective_policy_mode="heuristic",
                                        llm_frozen=self.state.llm_frozen,
                                    )
                            self._escalation_retry_after[esc_key] = now + self._escalation_backoff_s
                            patch = build_heuristic_recovery_patch(packet, self.reconciler)
                        else:
                            coord_failed = bool(getattr(self._coord_llm, "last_call_failed", False))
                            coord_circuit_open = bool(getattr(self._coord_llm, "circuit_open", False))
                            if coord_failed or coord_circuit_open:
                                err_code = str(
                                    getattr(self._coord_llm, "last_error_code", None)
                                    or ("RATE_LIMITED" if coord_circuit_open else "LLM_ERROR")
                                )
                                err_msg = str(
                                    getattr(self._coord_llm, "last_error_message", None)
                                    or "Coordinator LLM fell back to heuristic policy"
                                )
                                logger.warning(
                                    "Coordinator LLM fallback triggered (%s: %s); syncing effective_policy_mode='heuristic'",
                                    err_code,
                                    err_msg,
                                )
                                self._effective_policy_mode = "heuristic"
                                self._llm_fallback_triggered = True
                                self.state.llm_frozen = True
                                force_publish = True
                                self._record_runtime_alert(
                                    {
                                        "incident_type": "LLM_CLIENT_ERROR",
                                        "severity": "warning",
                                        "agent_id": "coord-1",
                                        "entity_name": err_code,
                                        "message": err_msg[:160],
                                    }
                                )
                                if hasattr(client, "update_swarm_control"):
                                    with contextlib.suppress(Exception):
                                        await client.update_swarm_control(
                                            effective_policy_mode="heuristic",
                                            llm_frozen=True,
                                        )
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
                                    state=self.state,
                                )
                        snap = self.reconciler.reconcile(
                            tel,
                            electric_network_connectivity=connectivity,
                            owned_entity_counts=owned_counts,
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
                        state=self.state,
                    )
            await self._publish_dag(client, force=force_publish)
            return tel

    async def _run_recon(self, client: FactorioAgentClient) -> None:
        scout = client.agent("scout-1")
        scout_lock = self._agent_lock("scout-1")
        await _wait_if_paused(client, "scout-1", self._stop_event)
        await scout.say("Swarm recon online — scanning resources, water, and buildable parcels.", thought="Scanning terrain")

        coal_patch = await _find_resource_patch(client, "scout-1", "coal")
        iron_patch = await _find_resource_patch(client, "scout-1", "iron-ore")
        copper_patch = await _find_resource_patch(client, "scout-1", "copper-ore")
        stone_patch: dict[str, Any] | None = None
        with _suppress_non_pause(RuntimeError, FactorioApiError):
            stone_patch = await _find_resource_patch(client, "scout-1", "stone")
        water_edges = await _find_water_edges(client, "scout-1")

        # Scan buildable parcels for Science & Assembly (16x14 within scan_buildable_area max width=16) and Shared Depot (6x6)
        parcels: list[dict[str, Any]] = []
        for rad, w, h in ((40.0, 16, 14), (32.0, 6, 6)):
            with _suppress_non_pause(FactorioApiError):
                bres = await scout.scan_buildable_area(
                    radius=rad,
                    width=w,
                    height=h,
                    avoid_resources=True,
                    max_results=6,
                    thought=_clip_thought(f"Scanning {w}x{h} parcel"),
                )
                for p in (bres.get("data") or {}).get("parcels") or []:
                    if isinstance(p, Mapping):
                        parcels.append(dict(p))

        self.state.patches = {
            "coal": coal_patch,
            "iron-ore": iron_patch,
            "copper-ore": copper_patch,
        }
        if stone_patch is not None:
            self.state.patches["stone"] = stone_patch
        self.state.water_edges = water_edges
        self.state.buildable_parcels = parcels

        # Run deterministic 5-district BaseLayoutPlanner upfront BEFORE any building begins!
        plan = BaseLayoutPlanner().plan(
            resources=self.state.patches,
            water_edges=water_edges,
            buildable_parcels=parcels,
            origin=Position(x=0.0, y=0.0),
        )
        self.state.layout_plan = plan

        # Register ALL 5 planned districts immediately under coord-1 (strict=False, ttl_s=600.0)
        district_specs: tuple[tuple[str, str, str], ...] = (
            ("depot", "Hub: Depot", "wooden-chest"),
            ("iron", "District: Iron Row", "iron-plate"),
            ("copper", "District: Copper Row", "copper-plate"),
            ("power", "District: Steam Strip", "steam-engine"),
            ("science", "District: Science & Assembly", "lab"),
        )
        # Tag all 5 districts first (re-raising AGENT_PAUSED and tracking tagged_districts so retries
        # tag any untagged districts), then commit district_reservations once all recon scans & tags succeed.
        for dkey, label, icon in district_specs:
            if dkey in self.state.tagged_districts:
                continue
            dplan = plan.districts[dkey]
            with _suppress_non_pause(FactorioApiError):
                await scout.add_chart_tag(
                    dplan.center.x,
                    dplan.center.y,
                    text=label,
                    icon=icon,
                    thought=_clip_thought(f"Tagged {label}"),
                )
                self.state.tagged_districts.add(dkey)

        for dkey, label, _icon in district_specs:
            if dkey in self.state.reserved_districts:
                continue
            dplan = plan.districts[dkey]
            with _suppress_non_pause(FactorioApiError):
                rres = await client.create_reservation(
                    "coord-1",
                    label=label,
                    area=dplan.area.model_dump(),
                    task_key=f"district:{dkey}",
                    strict=False,
                    ttl_s=600.0,
                )
                rid = str(rres["reservation"]["reservation_id"])
                self.state.reserved_districts[dkey] = rid
                self.state.district_reservations.append(rid)
        if self.state.district_reservations:
            self.state.last_district_renew_mono = time.monotonic()

        # Anchor DAG node zone_centers to planned district centers
        async with self._reconcile_lock:
            for nid in ("M1_iron_smelt", "M1a_iron_bootstrap"):
                node = self.reconciler.get_node(nid)
                if node is not None:
                    node.zone_center = plan.iron.center.model_copy(deep=True)
            for nid in ("M2_copper_smelt", "M2a_copper_bootstrap"):
                node = self.reconciler.get_node(nid)
                if node is not None:
                    node.zone_center = plan.copper.center.model_copy(deep=True)
            for nid in ("M3_steam_power", "M3_steam_power_grid"):
                node = self.reconciler.get_node(nid)
                if node is not None:
                    node.zone_center = plan.power.center.model_copy(deep=True)
            for nid in (
                "M4_lab_and_red_science",
                "M5_research_automation",
                "M4_labs_and_automation",
                "M5_automated_red_and_green_unlock",
                "M6_automated_green_science_and_dual_lab",
            ):
                node = self.reconciler.get_node(nid)
                if node is not None:
                    node.zone_center = plan.science.center.model_copy(deep=True)

        # Fast Depot bootstrap (~12-18s): gather wood right near origin to place Shared Depot immediately so
        # smelters launch at t=20s instead of waiting 54s; non-green_science presets pre-stock stone/coal concurrently!
        if self.preset != "smelting":
            try:
                if self.state.depot is None:
                    wood_needed = 10 if self.preset == "green_science" else 4
                    await _ensure_raw_resource(client, "scout-1", "wood", wood_needed, self.state.patches, lock=scout_lock)

                    await craft_tree(scout, "wooden-chest", 1)

                    # Verify plan.depot.chest_pos with check_placement, clearing obstacles or falling back inside depot.area
                    dx = float(plan.depot.chest_pos.x)
                    dy = float(plan.depot.chest_pos.y)
                    chk = (await scout.check_placement("wooden-chest", dx, dy))["data"]
                    if not chk.get("can_place"):
                        await _clear_obstacles_at(client, "scout-1", dx, dy, radius=2.5, lock=scout_lock)
                        chk = (await scout.check_placement("wooden-chest", dx, dy))["data"]
                    if not chk.get("can_place"):
                        found_depot = False
                        area = plan.depot.area
                        cx0 = math.floor(plan.depot.chest_pos.x) + 0.5
                        cy0 = math.floor(plan.depot.chest_pos.y) + 0.5
                        for ox in (0.0, 1.0, -1.0, 2.0, -2.0):
                            for oy in (0.0, 1.0, -1.0, 2.0, -2.0):
                                cand_x, cand_y = cx0 + ox, cy0 + oy
                                if not (
                                    area.left_top.x <= cand_x <= area.right_bottom.x
                                    and area.left_top.y <= cand_y <= area.right_bottom.y
                                ):
                                    continue
                                c2 = (await scout.check_placement("wooden-chest", cand_x, cand_y))["data"]
                                if c2.get("can_place"):
                                    dx, dy = cand_x, cand_y
                                    found_depot = True
                                    break
                            if found_depot:
                                break
                        if not found_depot and chk.get("nearest_valid_position"):
                            dx = float(chk["nearest_valid_position"]["x"])
                            dy = float(chk["nearest_valid_position"]["y"])

                    await _move_to_resilient(
                        client,
                        "scout-1",
                        dx,
                        dy,
                        radius=3.5,
                        timeout_s=30.0,
                        thought="Placing planned Depot",
                        lock=scout_lock,
                    )
                    placed = (await scout.place_entity("wooden-chest", dx, dy, thought="Built shared Depot"))["data"]
                    depot_unit = int(placed["unit_number"])
                    self.state.depot = {
                        "unit_number": depot_unit,
                        "position": (dx, dy),
                    }
                else:
                    depot_unit = int(self.state.depot["unit_number"])
                    dx, dy = self.state.depot["position"]
                # Immediately stock spare wood, stone, coal into Shared Depot (scout keeps its starter 8 iron-plate
                # to craft its 2nd coal-loop drill at t=25s as soon as copper-1 drops 2 starter iron-plate!)
                st_post = await scout.get_state()
                inv_post = st_post.get("inventory") or {}
                stocked_parts: list[str] = []
                for item in ("stone", "wood", "coal"):
                    qty = int(inv_post.get(item, 0))
                    keep = 4 if (self.preset == "green_science" and item == "coal") else 0
                    put_qty = max(0, qty - keep)
                    if put_qty > 0:
                        try:
                            await scout.insert_items(
                                item,
                                count=put_qty,
                                unit_number=depot_unit,
                                inventory="chest",
                                thought=_clip_thought(f"Stocked {put_qty}x {item}"),
                            )
                            stocked_parts.append(f"{put_qty} {item}")
                        except FactorioApiError as exc:
                            if exc.code == "AGENT_PAUSED":
                                raise
                if self.preset == "green_science":
                    self.state.scout_prestocked = True
                    self.state.depot_stocked.add("raw_bundle")
                stock_summary = ", ".join(stocked_parts) if stocked_parts else "ready"
                await _safe_message_agent(
                    client,
                    "scout-1",
                    "coord-1",
                    f"5 districts planned & reserved! Depot at ({dx:.0f},{dy:.0f}) stocked ({stock_summary}).",
                    thought="Reported layout & Depot",
                    state=self.state,
                )
                await _safe_message_agent(
                    client,
                    "scout-1",
                    "iron-1",
                    f"Iron Row off-ore ({plan.iron.side}) at ({plan.iron.center.x:.0f},{plan.iron.center.y:.0f}); Depot ({dx:.0f},{dy:.0f}).",
                    thought="Sent Iron Row plan",
                    state=self.state,
                )
                await _safe_message_agent(
                    client,
                    "scout-1",
                    "copper-1",
                    f"Copper Row off-ore ({plan.copper.side}) at ({plan.copper.center.x:.0f},{plan.copper.center.y:.0f}); Depot ({dx:.0f},{dy:.0f}).",
                    thought="Sent Copper Row plan",
                    state=self.state,
                )
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED" or self.state.depot is None:
                    raise
            except Exception:
                if self.state.depot is None:
                    raise
        else:
            await _safe_message_agent(
                client,
                "scout-1",
                "coord-1",
                f"Recon complete: 5 districts planned (Iron {plan.iron.side}, Copper {plan.copper.side}).",
                thought="Reported recon plan",
                state=self.state,
            )

        if self.preset != "smelting" and self.state.depot is None:
            raise RuntimeError("M0_recon cannot complete without a placed Shared Depot")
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
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise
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
        except FactorioApiError as exc:
            if exc.code == "AGENT_PAUSED":
                raise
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
        lock = self._agent_lock(agent_id)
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
                    if exc.code == "AGENT_PAUSED":
                        raise
                    if exc.code == "OUT_OF_REACH" and f_pos is not None:
                        await _move_to_resilient(
                            client,
                            agent_id,
                            f_pos[0],
                            f_pos[1],
                            radius=4.0,
                            timeout_s=20.0,
                            thought=_clip_thought(f"Collecting {plate_name}"),
                            lock=lock,
                        )
                        continue
                    break
        st = await bot.get_state()
        inv = st.get("inventory") or {}
        dx, dy = self.state.depot["position"]
        # In green_science, copper-1 keeps its own starter iron-plate to craft extra copper drills!
        deposit_items = (plate_name,) if self.preset == "green_science" else ("iron-plate", "copper-plate")
        to_deposit = [
            (item, int(inv.get(item, 0)))
            for item in deposit_items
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
                lock=lock,
            )
            deposited_parts: list[str] = []
            for item, qty in to_deposit:
                with _suppress_non_pause(FactorioApiError):
                    await bot.insert_items(
                        item,
                        count=qty,
                        unit_number=int(self.state.depot["unit_number"]),
                        inventory="chest",
                        thought=_clip_thought(f"Deposited {qty}x {item}"),
                    )
                    deposited_parts.append(f"{qty} {item}")
            if deposited_parts:
                if "builder-1" in self.state.spawned_specialists:
                    recipient = "builder-1"
                elif "science-1" in self.state.spawned_specialists:
                    recipient = "science-1"
                elif "power-1" in self.state.spawned_specialists:
                    recipient = "power-1"
                else:
                    recipient = "coord-1"
                await _safe_message_agent(
                    client,
                    agent_id,
                    recipient,
                    f"Deposited {', '.join(deposited_parts)} at Shared Depot",
                    thought="Depot handoff sent",
                    state=self.state,
                )
        self.state.depot_stocked.add(plate_name)

    async def _get_coal_for_agent(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        needed_total: int,
    ) -> None:
        """Obtain coal from Shared Depot (inspected remotely), 4-drill coal ring, huge-rock, or coal patch."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        st = await bot.get_state()
        have = int((st.get("inventory") or {}).get("coal", 0))
        if have >= needed_total:
            return
        if self.state.depot:
            d_unit = int(self.state.depot["unit_number"])
            depot_coal = 0
            with _suppress_non_pause(FactorioApiError):
                d_info = (await bot.inspect_entity(unit_number=d_unit))["data"]
                depot_coal = int(((d_info.get("inventories") or {}).get("chest") or {}).get("coal", 0))
            if depot_coal > 0:
                dx, dy = self.state.depot["position"]
                with _suppress_non_pause(FactorioApiError):
                    await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=25.0, thought="Grabbing coal from Depot", lock=lock)
                    await bot.take_items(
                        "coal",
                        count=needed_total - have,
                        unit_number=d_unit,
                        inventory="chest",
                        thought="Taking coal from Depot",
                    )
                    st = await bot.get_state()
                    have = int((st.get("inventory") or {}).get("coal", 0))
                    if have >= needed_total or (have >= 10 and self.state.coal_ring is not None):
                        return
        if self.state.coal_ring and self.state.coal_ring.get("drill_units"):
            rcx, rcy = self.state.coal_ring["center"]
            with _suppress_non_pause(FactorioApiError):
                await _move_to_resilient(client, agent_id, rcx, rcy, radius=4.5, timeout_s=30.0, thought="Collecting coal from ring", lock=lock)
                for d_unit in self.state.coal_ring["drill_units"]:
                    if have >= needed_total:
                        break
                    info = (await bot.inspect_entity(unit_number=int(d_unit)))["data"]
                    fuel_coal = int(((info.get("inventories") or {}).get("fuel") or {}).get("coal", 0))
                    takeable = max(0, fuel_coal - 5)
                    if takeable > 0:
                        await bot.take_items(
                            "coal",
                            count=min(takeable, needed_total - have),
                            unit_number=int(d_unit),
                            inventory="fuel",
                            thought="Harvesting coal ring",
                        )
                        st = await bot.get_state()
                        have = int((st.get("inventory") or {}).get("coal", 0))
                if have >= needed_total or (have >= 8 and self.state.coal_ring is not None):
                    return
        # Check for huge-rock nearby (drops 24-50 coal AND stone in ~3s!); skip copper-1 to avoid iron-1 rock race!
        if agent_id != "copper-1":
            with _suppress_non_pause(FactorioApiError):
                rocks = (await bot.scan_entities(radius=56.0, type="simple-entity", limit=15))["data"].get("entities") or []
                for rock in rocks:
                    if "huge-rock" not in str(rock.get("name") or "").lower():
                        continue
                    rpos = rock["position"]
                    await _move_to_resilient(client, agent_id, float(rpos["x"]), float(rpos["y"]), radius=1.8, timeout_s=30.0, thought="Harvesting huge-rock", lock=lock)
                    if lock is not None:
                        async with lock:
                            await bot.mine_nearest(entity_type="simple-entity", count=1, radius=8.0, timeout_s=20.0, thought="Harvesting coal+stone rock")
                    else:
                        await bot.mine_nearest(entity_type="simple-entity", count=1, radius=8.0, timeout_s=20.0, thought="Harvesting coal+stone rock")
                    st = await bot.get_state()
                    have = int((st.get("inventory") or {}).get("coal", 0))
                    if have >= needed_total:
                        return
        await _mine_resource_resilient(
            client,
            agent_id,
            "coal",
            min(needed_total, 6) if self.state.coal_ring is not None else needed_total,
            self.state.patches.get("coal"),
            timeout_s=50.0,
            thought="Mining coal",
            lock=lock,
        )

    async def _get_stone_for_agent(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        needed_total: int,
    ) -> None:
        """Obtain stone from Shared Depot first (stocked from northern boulders by scout-1), else rocks/patch."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        st = await bot.get_state()
        have = int((st.get("inventory") or {}).get("stone", 0))
        if have >= needed_total:
            return
        if self.state.depot:
            d_unit = int(self.state.depot["unit_number"])
            depot_stone = 0
            with _suppress_non_pause(FactorioApiError):
                d_info = (await bot.inspect_entity(unit_number=d_unit))["data"]
                depot_stone = int(((d_info.get("inventories") or {}).get("chest") or {}).get("stone", 0))
            if depot_stone > 0:
                dx, dy = self.state.depot["position"]
                with _suppress_non_pause(FactorioApiError):
                    await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=25.0, thought="Grabbing stone from Depot", lock=lock)
                    await bot.take_items(
                        "stone",
                        count=min(depot_stone, needed_total - have),
                        unit_number=d_unit,
                        inventory="chest",
                        thought="Taking stone from Depot",
                    )
                    st = await bot.get_state()
                    if int((st.get("inventory") or {}).get("stone", 0)) >= needed_total:
                        return
        await _ensure_raw_resource(
            client,
            agent_id,
            "stone",
            needed_total,
            self.state.patches,
            lock=lock,
        )

    @staticmethod
    def _outside_row_pos(pos: tuple[float, float], side: str) -> tuple[float, float]:
        """Stand 4.5 tiles strictly OUTSIDE the off-ore furnace row so bots NEVER overlap a furnace/drill box."""
        if side == "west":
            return (pos[0] - 4.5, pos[1])
        if side == "east":
            return (pos[0] + 4.5, pos[1])
        if side == "north":
            return (pos[0], pos[1] - 4.5)
        return (pos[0], pos[1] + 4.5)

    async def _refuel_smelting_site(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        site: dict[str, Any],
        *,
        min_fuel: int = 3,
        refuel_qty: int = 8,
    ) -> None:
        """Refuel BOTH burner-mining-drills AND stone-furnaces whenever fuel < min_fuel."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        targets: list[tuple[int, tuple[float, float] | None, str]] = []
        if site.get("drill_unit"):
            targets.append((int(site["drill_unit"]), site.get("drill_pos"), "drill"))
        for ed in site.get("extra_drills") or []:
            targets.append((int(ed["unit_number"]), ed.get("pos"), "drill"))
        if site.get("furnace_unit"):
            targets.append((int(site["furnace_unit"]), site.get("furnace_pos"), "furnace"))
        for ef in site.get("extra_furnaces") or []:
            targets.append((int(ef["unit_number"]), ef.get("pos"), "furnace"))

        low_targets: list[tuple[int, tuple[float, float] | None, str]] = []
        for unit, pos, kind in targets:
            with _suppress_non_pause(FactorioApiError):
                info = (await bot.inspect_entity(unit_number=unit))["data"]
                fuel_map = (info.get("inventories") or {}).get("fuel") or {}
                if sum(int(v) for v in fuel_map.values()) < min_fuel:
                    low_targets.append((unit, pos, kind))

        if not low_targets:
            return
        # 1 coal = 4 MJ -> powers a stone-furnace for 44.4s and a burner-drill for 26.7s!
        # Once the autonomous coal ring is online, fill drills/furnaces with 10 coal (4.5 min of fuel!) in ONE grab;
        # before the coal ring is online, keep hand-mined batches compact (4 coal, cap 14)!
        has_coal_supply = self.state.coal_ring is not None
        eff_refuel = 10 if has_coal_supply else min(refuel_qty, 4)
        max_batch = 40 if has_coal_supply else 14
        needed_coal = min(max_batch, max(eff_refuel, len(low_targets) * eff_refuel))
        st_c = await bot.get_state()
        if int((st_c.get("inventory") or {}).get("coal", 0)) < eff_refuel:
            await self._get_coal_for_agent(client, agent_id, max(needed_coal, 8))

        row_side = str(site.get("side") or "west")
        st_pos = (await bot.get_state()).get("position") or {}
        cur_x, cur_y = float(st_pos.get("x", 0.0)), float(st_pos.get("y", 0.0))

        # Distribute coal EVENLY across EVERY low target so NO furnace/drill ever starves cold while another hoards 10 coal!
        remaining_targets = len(low_targets)
        for unit, pos, kind in low_targets:
            st_c = await bot.get_state()
            coal_have = int((st_c.get("inventory") or {}).get("coal", 0))
            if coal_have < 1:
                break
            fair_share = max(1, coal_have // max(1, remaining_targets))
            amt = min(eff_refuel, fair_share, coal_have)
            remaining_targets -= 1
            if pos is not None and math.hypot(cur_x - pos[0], cur_y - pos[1]) > 8.5:
                wx, wy = self._outside_row_pos(pos, row_side)
                await _move_to_resilient(
                    client,
                    agent_id,
                    wx,
                    wy,
                    radius=1.5,
                    timeout_s=20.0,
                    thought=_clip_thought(f"Moving to refuel {kind}"),
                    lock=lock,
                )
                cur_x, cur_y = wx, wy
            try:
                await bot.insert_items(
                    "coal",
                    count=amt,
                    unit_number=unit,
                    inventory="fuel",
                    thought=_clip_thought(f"Refueling {kind}"),
                )
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise
                if exc.code == "OUT_OF_REACH" and pos is not None:
                    wx, wy = self._outside_row_pos(pos, row_side)
                    await _move_to_resilient(
                        client,
                        agent_id,
                        wx,
                        wy,
                        radius=1.5,
                        timeout_s=20.0,
                        thought=_clip_thought(f"Moving to refuel {kind}"),
                        lock=lock,
                    )
                    cur_x, cur_y = wx, wy
                    with _suppress_non_pause(FactorioApiError):
                        await bot.insert_items(
                            "coal",
                            count=amt,
                            unit_number=unit,
                            inventory="fuel",
                            thought=_clip_thought(f"Refueling {kind}"),
                        )

    async def _find_off_ore_furnace_slots(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        ore_name: str,
        count: int,
        *,
        exclude_positions: Sequence[tuple[float, float]] = (),
    ) -> list[tuple[float, float]]:
        """Find `count` verified strictly OFF-ORE stone-furnace positions from BaseLayoutPlan + perimeter fallbacks."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        patch = self.state.patches[ore_name]
        plan = self.state.layout_plan
        smelt_plan = (
            plan.iron if (plan is not None and ore_name == "iron-ore")
            else plan.copper if (plan is not None and ore_name == "copper-ore")
            else None
        )

        raw_candidates: list[tuple[float, float]] = []
        if smelt_plan is not None:
            for fp in smelt_plan.furnace_positions:
                raw_candidates.append((float(fp.x), float(fp.y)))
            # Generate extended off-ore row slots (for scaling up to 8-10 furnaces!)
            b = smelt_plan.ore_bounds
            cx = round(patch["center"]["x"] * 2.0) / 2.0
            cy = round(patch["center"]["y"] * 2.0) / 2.0
            side = smelt_plan.side
            if side in ("east", "west"):
                sign = 1.0 if side == "east" else -1.0
                base_x = (b.max_x + 2.5) if side == "east" else (b.min_x - 2.5)
                for row_off in (0.0, 3.0, 6.0):
                    fx = round((base_x + sign * row_off) * 2.0) / 2.0
                    for dy in (-7.5, -4.5, -1.5, 1.5, 4.5, 7.5, 10.5, -10.5):
                        raw_candidates.append((fx, round((cy + dy) * 2.0) / 2.0))
            else:
                sign = 1.0 if side == "south" else -1.0
                base_y = (b.max_y + 2.5) if side == "south" else (b.min_y - 2.5)
                for row_off in (0.0, 3.0, 6.0):
                    fy = round((base_y + sign * row_off) * 2.0) / 2.0
                    for dx in (-7.5, -4.5, -1.5, 1.5, 4.5, 7.5, 10.5, -10.5):
                        raw_candidates.append((round((cx + dx) * 2.0) / 2.0, fy))

        # Fallback: verified perimeter_clear_tiles from scan_resources
        for pt in patch.get("perimeter_clear_tiles") or []:
            if isinstance(pt, Mapping) and "x" in pt and "y" in pt:
                raw_candidates.append((float(pt["x"]), float(pt["y"])))

        # Additional off-ore ring fallback outside patch bounds on all 4 sides
        bounds = patch["bounds"]
        mid_x = round(((float(bounds["min_x"]) + float(bounds["max_x"])) / 2.0) * 2.0) / 2.0
        mid_y = round(((float(bounds["min_y"]) + float(bounds["max_y"])) / 2.0) * 2.0) / 2.0
        for extra in (3.0, 6.0):
            for offset in (-6.0, -3.0, 0.0, 3.0, 6.0):
                raw_candidates.append((float(bounds["max_x"]) + extra, mid_y + offset))
                raw_candidates.append((float(bounds["min_x"]) - extra, mid_y + offset))
                raw_candidates.append((mid_x + offset, float(bounds["max_y"]) + extra))
                raw_candidates.append((mid_x + offset, float(bounds["min_y"]) - extra))

        chosen: list[tuple[float, float]] = []
        seen: set[tuple[int, int]] = set()
        used = list(exclude_positions)

        for cx_f, cy_f in raw_candidates:
            if len(chosen) >= count:
                break
            # Snap 2x2 stone-furnace center to integer grid for clean alignment
            fx, fy = float(round(cx_f)), float(round(cy_f))
            key = (int(fx), int(fy))
            if key in seen:
                continue
            seen.add(key)
            if any(abs(fx - ux) < 2.0 and abs(fy - uy) < 2.0 for ux, uy in used):
                continue
            if not await _is_tile_off_ore(client, agent_id, fx, fy, self.state.patches):
                continue
            chk = (await bot.check_placement("stone-furnace", fx, fy, direction="north"))["data"]
            if not chk.get("can_place"):
                # Try clearing obstructing tree/rock on planned off-ore slot
                cleared = await _clear_obstacles_at(client, agent_id, fx, fy, radius=2.2, max_clears=2, lock=lock)
                if cleared > 0:
                    chk = (await bot.check_placement("stone-furnace", fx, fy, direction="north"))["data"]
            if not chk.get("can_place"):
                continue
            chosen.append((fx, fy))
            used.append((fx, fy))
        return chosen

    async def _find_drill_on_patch(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        ore_name: str,
        preferred_dir: str,
        *,
        with_chest: bool = False,
        exclude_positions: Sequence[tuple[float, float]] = (),
    ) -> tuple[tuple[float, float], str, tuple[float, float] | None] | None:
        """Find a valid burner-mining-drill placement on `ore_name` patch (facing preferred_dir) + optional drop chest tile."""
        bot = client.agent(agent_id)
        patch = self.state.patches[ore_name]
        bounds = patch["bounds"]
        cx = int(round(patch["center"]["x"]))
        cy = int(round(patch["center"]["y"]))

        # Bias search toward the planned smelting side edge of the ore patch!
        if preferred_dir == "east":
            anchor = (int(round(bounds["max_x"] - 1)), cy)
        elif preferred_dir == "west":
            anchor = (int(round(bounds["min_x"] + 1)), cy)
        elif preferred_dir == "south":
            anchor = (cx, int(round(bounds["max_y"] - 1)))
        else:
            anchor = (cx, int(round(bounds["min_y"] + 1)))

        candidates: list[tuple[int, int]] = []
        seen: set[tuple[int, int]] = set()
        for bx, by in (anchor, (cx, cy)):
            for r in range(0, 11):
                for dx in range(-r, r + 1):
                    for dy in range(-r, r + 1):
                        px, py = bx + dx, by + dy
                        if (px, py) in seen:
                            continue
                        if (
                            bounds["min_x"] - 1 <= px <= bounds["max_x"] + 1
                            and bounds["min_y"] - 1 <= py <= bounds["max_y"] + 1
                        ):
                            seen.add((px, py))
                            candidates.append((px, py))

        dirs = (preferred_dir, "east", "west", "south", "north")
        for px, py in candidates[:160]:
            if any(abs(px - ux) < 2.2 and abs(py - uy) < 2.2 for ux, uy in exclude_positions):
                continue
            dchk = (
                await bot.check_placement("burner-mining-drill", float(px), float(py), direction=preferred_dir)  # type: ignore[arg-type]
            )["data"]
            if not dchk.get("can_place"):
                continue
            if not with_chest:
                return (float(px), float(py)), preferred_dir, None
            for d in dirs:
                tx, ty = _drill_drop_tile(float(px), float(py), d)
                cchk = (await bot.check_placement("wooden-chest", tx, ty))["data"]
                if cchk.get("can_place"):
                    return (float(px), float(py)), d, (tx, ty)
        return None

    async def _withdraw_plates_for_specialist(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        needed_items: Mapping[str, int],
    ) -> None:
        """Withdraw needed iron/copper plates from Shared Depot and/or furnaces (inspecting remotely first!)."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        wanted_keys = set(needed_items.keys())
        if self.state.depot:
            wait_until = time.monotonic() + 12.0
            while (
                not wanted_keys.issubset(self.state.depot_stocked)
                and time.monotonic() < wait_until
                and not self._stop_event.is_set()
            ):
                await asyncio.sleep(0.5)

        for item_name, target_qty in needed_items.items():
            deadline = time.monotonic() + 240.0
            while time.monotonic() < deadline and not self._stop_event.is_set():
                st = await bot.get_state()
                have = int((st.get("inventory") or {}).get(item_name, 0))
                if have >= target_qty:
                    break
                want = target_qty - have
                took_any = False

                # 1. Inspect Shared Depot remotely first; only walk if it holds `item_name`
                if self.state.depot:
                    d_unit = int(self.state.depot["unit_number"])
                    depot_avail = 0
                    with _suppress_non_pause(FactorioApiError):
                        d_info = (await bot.inspect_entity(unit_number=d_unit))["data"]
                        depot_avail = int(((d_info.get("inventories") or {}).get("chest") or {}).get(item_name, 0))
                    if depot_avail > 0:
                        dx, dy = self.state.depot["position"]
                        await _move_to_resilient(
                            client,
                            agent_id,
                            dx,
                            dy,
                            radius=4.0,
                            timeout_s=30.0,
                            thought="Withdrawing from Depot",
                            lock=lock,
                        )
                        with _suppress_non_pause(FactorioApiError):
                            res = await bot.take_items(
                                item_name,
                                count=want,
                                unit_number=d_unit,
                                inventory="chest",
                                thought=_clip_thought(f"Taking {item_name}"),
                            )
                            if int((res.get("data") or {}).get("taken") or 0) > 0:
                                took_any = True
                        st = await bot.get_state()
                        have = int((st.get("inventory") or {}).get(item_name, 0))
                        if have >= target_qty:
                            break

                # 2. For non-green_science presets (where smelters stop after their milestone), also check furnaces
                #    (In green_science, smelters continuously haul 40-60 plate batches to Shared Depot so specialists stay clear of furnace rows!)
                owner_aid = self.state.iron_agent_id if item_name == "iron-plate" else self.state.copper_agent_id
                site = self.state.sites.get(owner_aid) if self.preset != "green_science" else None
                if site and site.get("furnace_unit"):
                    furnace_list: list[tuple[int, tuple[float, float]]] = [
                        (int(site["furnace_unit"]), site["furnace_pos"])
                    ]
                    for extra in site.get("extra_furnaces") or []:
                        furnace_list.append((int(extra["unit_number"]), extra["pos"]))
                    ready_furnaces: list[tuple[int, tuple[float, float], int]] = []
                    for f_unit, fpos in furnace_list:
                        with _suppress_non_pause(FactorioApiError):
                            f_info = (await bot.inspect_entity(unit_number=f_unit))["data"]
                            avail = int(((f_info.get("inventories") or {}).get("output") or {}).get(item_name, 0))
                            if avail >= 3:
                                ready_furnaces.append((f_unit, fpos, avail))
                    total_ready = sum(a for _, _, a in ready_furnaces)
                    row_side = str(site.get("side") or "west")
                    if total_ready >= min(8, target_qty - have):
                        for f_unit, (fx, fy), _ in ready_furnaces:
                            if have >= target_qty:
                                break
                            wx, wy = self._outside_row_pos((fx, fy), row_side)
                            await _move_to_resilient(
                                client,
                                agent_id,
                                wx,
                                wy,
                                radius=1.5,
                                timeout_s=30.0,
                                thought=_clip_thought(f"Fetching {item_name}"),
                                lock=lock,
                            )
                            with _suppress_non_pause(FactorioApiError):
                                res = await bot.take_items(
                                    item_name,
                                    count=target_qty - have,
                                    unit_number=f_unit,
                                    inventory="output",
                                    thought=_clip_thought(f"Taking {item_name}"),
                                )
                                if int((res.get("data") or {}).get("taken") or 0) > 0:
                                    took_any = True
                            st = await bot.get_state()
                            have = int((st.get("inventory") or {}).get(item_name, 0))
                        if have >= target_qty:
                            break
                if not took_any:
                    await bot.wait_ticks(ticks=120, timeout_s=10.0, thought=_clip_thought(f"Waiting for {item_name}"))

    async def _grab_available_plates(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        wanted_items: Mapping[str, int],
        *,
        max_wait_s: float = 5.0,
        min_depot_reserve: Mapping[str, int] | None = None,
    ) -> dict[str, int]:
        """Non-blocking Depot withdrawal for continuous feeding loops (respecting optional reserve for builders)."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        taken_totals: dict[str, int] = {k: 0 for k in wanted_items}
        if not self.state.depot:
            return taken_totals
        d_unit = int(self.state.depot["unit_number"])
        dx, dy = self.state.depot["position"]
        reserves = min_depot_reserve or {}
        deadline = time.monotonic() + max_wait_s
        while not self._stop_event.is_set():
            st = await bot.get_state()
            inv = st.get("inventory") or {}
            needs = {k: max(0, v - int(inv.get(k, 0))) for k, v in wanted_items.items()}
            if all(v <= 0 for v in needs.values()):
                return taken_totals
            depot_inv: dict[str, int] = {}
            with _suppress_non_pause(FactorioApiError):
                d_info = (await bot.inspect_entity(unit_number=d_unit))["data"]
                depot_inv = ((d_info.get("inventories") or {}).get("chest") or {})
            grabbable: dict[str, int] = {}
            for k, need in needs.items():
                if need <= 0:
                    continue
                avail = max(0, int(depot_inv.get(k, 0)) - int(reserves.get(k, 0)))
                if avail > 0:
                    grabbable[k] = min(need, avail)
            if grabbable:
                await _move_to_resilient(
                    client,
                    agent_id,
                    dx,
                    dy,
                    radius=4.0,
                    timeout_s=25.0,
                    thought="Pulling plates from Depot",
                    lock=lock,
                )
                for iname, qty in grabbable.items():
                    with _suppress_non_pause(FactorioApiError):
                        res = await bot.take_items(
                            iname,
                            count=qty,
                            unit_number=d_unit,
                            inventory="chest",
                            thought=_clip_thought(f"Taking {iname}"),
                        )
                        taken_totals[iname] += int((res.get("data") or {}).get("taken") or 0)
                return taken_totals
            if time.monotonic() >= deadline:
                return taken_totals
            await bot.wait_ticks(ticks=60, timeout_s=6.0, thought="Awaiting Depot plates")
        return taken_totals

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
        if milestone_id in ("M1_iron_smelt", "M1a_iron_bootstrap"):
            self.state.iron_agent_id = agent_id
        elif milestone_id in ("M2_copper_smelt", "M2a_copper_bootstrap"):
            self.state.copper_agent_id = agent_id

        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        ore_patch = self.state.patches[ore_name]
        other_ore = "copper-ore" if ore_name == "iron-ore" else "iron-ore"
        other_patch = self.state.patches[other_ore]
        plan = self.state.layout_plan
        smelt_plan = (
            plan.iron if (plan is not None and ore_name == "iron-ore")
            else plan.copper if (plan is not None and ore_name == "copper-ore")
            else None
        )
        preferred_side = smelt_plan.side if smelt_plan is not None else "east"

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
            strict=not bool(self.state.district_reservations),
            ttl_s=300.0,
        )

        existing_site = self.state.sites.get(agent_id)
        if existing_site is None:
            # In green_science, copper-1 spawns 7 tiles from Shared Depot with 8 unused starter iron-plate:
            # drop them into Shared Depot right away so scout-1 can craft its 2nd coal-loop drill at t=23s!
            if self.preset == "green_science" and ore_name == "copper-ore" and self.state.depot:
                st_cu0 = await bot.get_state()
                cu_iron0 = int((st_cu0.get("inventory") or {}).get("iron-plate", 0))
                if cu_iron0 >= 2:
                    dx_d, dy_d = self.state.depot["position"]
                    with _suppress_non_pause(FactorioApiError):
                        await _move_to_resilient(client, agent_id, dx_d, dy_d, radius=4.0, timeout_s=15.0, thought="Sharing starter iron", lock=lock)
                        await bot.insert_items("iron-plate", count=cu_iron0, unit_number=int(self.state.depot["unit_number"]), inventory="chest", thought="Shared starter iron")
            # Build 4 off-ore furnaces for iron (high demand) and 2 for copper bootstrap (scales to 4 after M3 withdraws!)
            if self.preset == "green_science":
                desired_furnaces = 4 if ore_name == "iron-ore" else 2
            elif target_plates >= 20 and "stone" in self.state.patches:
                desired_furnaces = 3
            else:
                desired_furnaces = 1

            if desired_furnaces > 1 and "stone" in self.state.patches:
                st_stone = await bot.get_state()
                inv_stone = st_stone.get("inventory") or {}
                furnaces_held = int(inv_stone.get("stone-furnace", 0))
                need_craft_f = max(0, desired_furnaces - furnaces_held)
                stone_needed = need_craft_f * 5
                if int(inv_stone.get("stone", 0)) < stone_needed:
                    await _wait_if_paused(client, agent_id, self._stop_event)
                    await _ensure_raw_resource(
                        client,
                        agent_id,
                        "stone",
                        stone_needed,
                        self.state.patches,
                        lock=lock,
                    )

            coal_amount = 8 if (ore_name == "copper-ore" and desired_furnaces <= 2) else (10 if desired_furnaces == 1 else (desired_furnaces * 4 + 4))
            await _wait_if_paused(client, agent_id, self._stop_event)
            await self._get_coal_for_agent(client, agent_id, coal_amount)

            await _wait_if_paused(client, agent_id, self._stop_event)
            anchor_pos = smelt_plan.center if smelt_plan is not None else Position(
                x=float(ore_patch["nearest_tile"]["x"]),
                y=float(ore_patch["nearest_tile"]["y"]),
            )
            await _move_to_resilient(
                client,
                agent_id,
                anchor_pos.x,
                anchor_pos.y,
                radius=4.5,
                timeout_s=35.0,
                thought=f"Heading to {ore_name} row",
                lock=lock,
            )

            # 1. Place ALL stone-furnaces STRICTLY OFF-ORE using BaseLayoutPlan positions!
            off_ore_slots = await self._find_off_ore_furnace_slots(
                client,
                agent_id,
                ore_name,
                desired_furnaces,
            )
            if not off_ore_slots:
                raise RuntimeError(f"{agent_id}: no valid off-ore stone-furnace slots near {ore_name}")

            # 2. Place burner-mining-drill on ore patch edge facing `preferred_side`
            #    (check if a direct-insert off-ore furnace works first, else drop into wooden-chest!)
            drill_unit: int | None = None
            drill_pos: tuple[float, float] = (0.0, 0.0)
            drill_dir: str = preferred_side
            drill_chest_unit: int | None = None
            drill_chest_pos: tuple[float, float] | None = None
            direct_furnace_slot: tuple[float, float] | None = None

            # Check if an off-ore direct-insertion pair exists along the patch edge
            dir_vec = {"east": (2.0, 0.0), "west": (-2.0, 0.0), "south": (0.0, 2.0), "north": (0.0, -2.0)}
            dvx, dvy = dir_vec.get(preferred_side, (2.0, 0.0))
            for cand_fx, cand_fy in off_ore_slots[:4]:
                cand_dx, cand_dy = cand_fx - dvx, cand_fy - dvy
                dchk = (
                    await bot.check_placement("burner-mining-drill", cand_dx, cand_dy, direction=preferred_side)  # type: ignore[arg-type]
                )["data"]
                if dchk.get("can_place"):
                    drill_pos = (cand_dx, cand_dy)
                    drill_dir = preferred_side
                    direct_furnace_slot = (cand_fx, cand_fy)
                    break

            if direct_furnace_slot is None:
                # Place drill on patch edge facing preferred_side with optional wooden-chest receiver
                st_ch = await bot.get_state()
                has_chest = int((st_ch.get("inventory") or {}).get("wooden-chest", 0)) >= 1
                found_drill = await self._find_drill_on_patch(
                    client,
                    agent_id,
                    ore_name,
                    preferred_side,
                    with_chest=has_chest,
                )
                if found_drill is None and has_chest:
                    found_drill = await self._find_drill_on_patch(
                        client,
                        agent_id,
                        ore_name,
                        preferred_side,
                        with_chest=False,
                    )
                if found_drill is None:
                    raise RuntimeError(f"{agent_id}: no valid burner-mining-drill placement on {ore_name}")
                drill_pos, drill_dir, drill_chest_pos = found_drill

            wx_d, wy_d = self._outside_row_pos(drill_pos, preferred_side)
            await _move_to_resilient(
                client,
                agent_id,
                wx_d,
                wy_d,
                radius=1.5,
                timeout_s=25.0,
                thought=f"Placing {ore_name} drill",
                lock=lock,
            )
            drill = (
                await bot.place_entity(
                    "burner-mining-drill",
                    drill_pos[0],
                    drill_pos[1],
                    direction=drill_dir,  # type: ignore[arg-type]
                    thought=_clip_thought(f"Placing {ore_name} drill"),
                )
            )["data"]
            drill_unit = int(drill["unit_number"])
            st_cd = await bot.get_state()
            coal_d = int((st_cd.get("inventory") or {}).get("coal", 0))
            if coal_d > 0:
                await bot.insert_items("coal", count=min(4, coal_d), unit_number=drill_unit, inventory="fuel", thought="Fueling drill")

            if drill_chest_pos is not None:
                with _suppress_non_pause(FactorioApiError):
                    ch_data = (
                        await bot.place_entity(
                            "wooden-chest",
                            drill_chest_pos[0],
                            drill_chest_pos[1],
                            thought="Drill output chest",
                        )
                    )["data"]
                    drill_chest_unit = int(ch_data["unit_number"])

            # Craft remaining off-ore furnaces needed
            st_f = await bot.get_state()
            inv_f = st_f.get("inventory") or {}
            have_f = int(inv_f.get("stone-furnace", 0))
            if have_f < 1:
                await _ensure_stone_furnace(client, agent_id)
                st_f = await bot.get_state()
                inv_f = st_f.get("inventory") or {}
                have_f = int(inv_f.get("stone-furnace", 0))
            extra_craft = min(len(off_ore_slots) - have_f, int(inv_f.get("stone", 0)) // 5)
            if extra_craft > 0:
                await bot.craft_item(
                    "stone-furnace",
                    count=extra_craft,
                    timeout_s=20.0,
                    thought=f"Crafting {extra_craft}x furnace",
                )

            # Place primary furnace (preferring direct_furnace_slot if we matched direct insertion)
            ordered_slots = list(off_ore_slots)
            if direct_furnace_slot is not None and direct_furnace_slot in ordered_slots:
                ordered_slots.remove(direct_furnace_slot)
                ordered_slots.insert(0, direct_furnace_slot)

            placed_furnaces: list[dict[str, Any]] = []
            try:
                for fx, fy in ordered_slots:
                    st_cur = await bot.get_state()
                    if int((st_cur.get("inventory") or {}).get("stone-furnace", 0)) < 1:
                        break
                    wx, wy = self._outside_row_pos((fx, fy), preferred_side)
                    await _move_to_resilient(
                        client,
                        agent_id,
                        wx,
                        wy,
                        radius=1.5,
                        timeout_s=25.0,
                        thought=f"Placing off-ore {plate_name} furnace",
                        lock=lock,
                    )
                    try:
                        fdata = (
                            await bot.place_entity(
                                "stone-furnace",
                                fx,
                                fy,
                                direction="north",
                                thought=_clip_thought(f"Off-ore {plate_name} furnace"),
                            )
                        )["data"]
                    except FactorioApiError as exc:
                        if exc.code == "AGENT_PAUSED":
                            raise
                        continue
                    funit = int(fdata["unit_number"])
                    placed_furnaces.append({"unit_number": funit, "pos": (fx, fy)})
                    with _suppress_non_pause(FactorioApiError):
                        st_cf = await bot.get_state()
                        coal_f = int((st_cf.get("inventory") or {}).get("coal", 0))
                        if coal_f > 0:
                            await bot.insert_items("coal", count=min(4, coal_f), unit_number=funit, inventory="fuel", thought="Fueling furnace")
            finally:
                if placed_furnaces and agent_id not in self.state.sites:
                    furnace_unit = int(placed_furnaces[0]["unit_number"])
                    furnace_pos = placed_furnaces[0]["pos"]
                    extra_furnaces = placed_furnaces[1:]
                    drill_chests: list[dict[str, Any]] = []
                    if drill_chest_unit is not None and drill_chest_pos is not None:
                        drill_chests.append({"unit_number": drill_chest_unit, "pos": drill_chest_pos})
                    self.state.sites[agent_id] = {
                        "ore_name": ore_name,
                        "plate_name": plate_name,
                        "side": preferred_side,
                        "drill_unit": drill_unit,
                        "drill_pos": drill_pos,
                        "drill_dir": drill_dir,
                        "extra_drills": [],
                        "drill_chests": drill_chests,
                        "direct_insert": direct_furnace_slot is not None,
                        "direct_furnace_positions": {furnace_pos} if direct_furnace_slot is not None else set(),
                        "furnace_unit": furnace_unit,
                        "furnace_pos": furnace_pos,
                        "extra_furnaces": extra_furnaces,
                    }

            if not placed_furnaces:
                raise RuntimeError(f"{agent_id}: failed to place any off-ore stone-furnace")

            furnace_unit = int(placed_furnaces[0]["unit_number"])
            extra_furnaces = placed_furnaces[1:]
            await _safe_message_agent(
                client,
                agent_id,
                "coord-1",
                f"{plate_name} row online OFF-ORE ({len(placed_furnaces)} furnaces, side={preferred_side}).",
                thought="Smelting row online",
                state=self.state,
            )
        else:
            furnace_unit = int(existing_site["furnace_unit"])
            extra_furnaces = list(existing_site.get("extra_furnaces") or [])

        # Smelt until target_plates is reached, pulling ore from drill chests + hand-mining to feed all off-ore furnaces
        baseline = int(self.reconciler.production_baseline.get(plate_name, 0))
        deadline = time.monotonic() + (180.0 if target_plates >= 80 else 140.0)
        loop_iter = 0
        last_delta = 0
        halfway_announced = False
        while not self._stop_event.is_set() and time.monotonic() < deadline:
            loop_iter += 1
            await _wait_if_paused(client, agent_id, self._stop_event)
            site_now = self.state.sites.get(agent_id) or {}

            # Refuel BOTH drills AND furnaces whenever fuel < 3!
            if loop_iter % 3 == 0:
                await self._refuel_smelting_site(client, agent_id, site_now, min_fuel=3, refuel_qty=4)

            # In green_science iron bootstrap, craft 1 extra drill using 8 starter iron + 1 smelted plate
            if (
                self.preset == "green_science"
                and ore_name == "iron-ore"
                and last_delta >= 2
                and (1 + len(site_now.get("extra_drills") or [])) < 2
            ):
                with _suppress_non_pause(Exception):
                    await self._scale_smelting_row(
                        client,
                        agent_id,
                        ore_name="iron-ore",
                        target_furnaces=4,
                        target_drills=2,
                    )
                site_now = self.state.sites.get(agent_id) or {}
                extra_furnaces = list(site_now.get("extra_furnaces") or [])

            # Collect ore from drill chests if any, and feed all off-ore furnaces that aren't direct-inserted
            direct_pos_set = set(site_now.get("direct_furnace_positions") or set())
            if site_now.get("direct_insert"):
                direct_pos_set.add(site_now.get("furnace_pos"))
            all_f_now = [{"unit_number": furnace_unit, "pos": site_now.get("furnace_pos")}] + list(extra_furnaces)
            feed_furnaces = [f for f in all_f_now if f.get("pos") not in direct_pos_set]

            if feed_furnaces and (target_plates - last_delta) > 2:
                # 1. Pull mined ore from drill output chests first (instant!) — approach from safe row side!
                for dc in site_now.get("drill_chests") or []:
                    with _suppress_non_pause(FactorioApiError):
                        cpos = dc["pos"]
                        await _move_to_resilient(client, agent_id, cpos[0], cpos[1], radius=1.8, timeout_s=15.0, thought="Collecting drill ore", lock=lock)
                        await bot.take_items(ore_name, count=100, unit_number=int(dc["unit_number"]), inventory="chest", thought=f"Taking {ore_name}")

                st_ore = await bot.get_state()
                ore_have = int((st_ore.get("inventory") or {}).get(ore_name, 0))
                want_batch = min(4 * len(feed_furnaces), max(6, target_plates - last_delta))
                if ore_have < want_batch:
                    try:
                        await _mine_resource_resilient(
                            client,
                            agent_id,
                            ore_name,
                            want_batch,
                            ore_patch,
                            timeout_s=35.0,
                            thought=_clip_thought(f"Mining {ore_name}"),
                            lock=lock,
                        )
                    except FactorioApiError as exc:
                        if exc.code == "AGENT_PAUSED":
                            raise
                        await bot.wait_ticks(ticks=60, timeout_s=10.0, thought=_clip_thought(f"Smelting {plate_name}"))

                st_ore = await bot.get_state()
                ore_have = int((st_ore.get("inventory") or {}).get(ore_name, 0))
                if ore_have > 0:
                    cur_p = st_ore.get("position") or {}
                    cur_x, cur_y = float(cur_p.get("x", 0.0)), float(cur_p.get("y", 0.0))
                    per_f = max(1, ore_have // len(feed_furnaces))
                    for ef in feed_furnaces:
                        if ore_have <= 0:
                            break
                        amt = min(per_f, ore_have)
                        fpos = ef.get("pos")
                        if fpos is not None and math.hypot(cur_x - fpos[0], cur_y - fpos[1]) > 8.5:
                            wx, wy = self._outside_row_pos(fpos, preferred_side)
                            await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=15.0, lock=lock)
                            cur_x, cur_y = wx, wy
                        try:
                            await bot.insert_items(
                                ore_name,
                                count=amt,
                                unit_number=int(ef["unit_number"]),
                                inventory="input",
                                thought=_clip_thought(f"Feeding {ore_name}"),
                            )
                        except FactorioApiError as exc:
                            if exc.code == "AGENT_PAUSED":
                                raise
                            if exc.code == "OUT_OF_REACH" and fpos is not None:
                                wx, wy = self._outside_row_pos(fpos, preferred_side)
                                await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=15.0, lock=lock)
                                cur_x, cur_y = wx, wy
                                with _suppress_non_pause(FactorioApiError):
                                    await bot.insert_items(
                                        ore_name,
                                        count=amt,
                                        unit_number=int(ef["unit_number"]),
                                        inventory="input",
                                        thought=_clip_thought(f"Feeding {ore_name}"),
                                    )
                        ore_have -= amt
                await bot.wait_ticks(ticks=20, timeout_s=6.0, thought=_clip_thought(f"Smelting {plate_name}"))
            else:
                await bot.wait_ticks(ticks=120, timeout_s=12.0, thought=_clip_thought(f"Smelting {plate_name}"))

            tel = await self._reconcile_and_escalate(client, fresh=True)
            produced_total = int(tel.get("production", {}).get("items_produced_total", {}).get(plate_name, 0))
            last_delta = max(0, produced_total - baseline)
            if not halfway_announced and target_plates >= 20 and last_delta >= target_plates // 2:
                halfway_announced = True
                await _safe_message_agent(
                    client,
                    agent_id,
                    "coord-1",
                    f"{plate_name} bootstrap 50%+ ({last_delta}/{target_plates}) smelting smoothly.",
                    thought="50% smelting progress",
                    state=self.state,
                )
            if last_delta >= target_plates:
                break

        if self.preset != "smelting":
            await self._deposit_plates_to_depot(client, agent_id, plate_name, furnace_unit)

        rid = self.state.reservations.pop(agent_id, None)
        if rid:
            with contextlib.suppress(FactorioApiError):
                await client.release_reservation(rid)

        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _scale_smelting_row(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        *,
        ore_name: str,
        target_furnaces: int,
        target_drills: int,
    ) -> bool:
        """Expand an existing off-ore smelting site to `target_furnaces` + `target_drills`, standing safely OUTSIDE the row. Returns True once fully scaled."""
        site = self.state.sites.get(agent_id)
        if not site:
            return False
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        plan = self.state.layout_plan
        smelt_plan = (
            plan.iron if (plan is not None and ore_name == "iron-ore")
            else plan.copper if (plan is not None and ore_name == "copper-ore")
            else None
        )
        preferred_side = str(site.get("side") or (smelt_plan.side if smelt_plan is not None else "east"))

        # Build direct-insertion off-ore furnace + drill pairs (and/or drill->chest pairs) for autonomous high throughput!
        existing_f_positions = [site["furnace_pos"]] + [ef["pos"] for ef in site.get("extra_furnaces") or []]
        need_f = max(0, target_furnaces - len(existing_f_positions))
        existing_d_positions = [site["drill_pos"]] + [ed["pos"] for ed in site.get("extra_drills") or []]
        need_d = max(0, target_drills - len(existing_d_positions))
        if need_f == 0 and need_d == 0:
            return True

        plate_name = "iron-plate" if ore_name == "iron-ore" else "copper-plate"
        prehaul_min = 16 if ore_name == "iron-ore" else 10
        # For copper-1, flush finished copper plates to Shared Depot BEFORE spending 30-50s scaling furnaces/drills
        # (iron-1 keeps its own furnace iron during scaling so it can craft drills #3..#10 right away!)
        if ore_name != "iron-ore" and self.state.depot and self.state.power_iron_withdrawn:
            with _suppress_non_pause(Exception):
                all_f_pre = [{"unit_number": int(site["furnace_unit"]), "pos": site["furnace_pos"]}] + list(site.get("extra_furnaces") or [])
                for ef in all_f_pre:
                    f_unit = int(ef["unit_number"])
                    f_pos = ef.get("pos")
                    if f_pos is not None:
                        f_info = (await bot.inspect_entity(unit_number=f_unit))["data"]
                        if int(((f_info.get("inventories") or {}).get("output") or {}).get(plate_name, 0)) >= 2:
                            wx, wy = self._outside_row_pos(f_pos, preferred_side)
                            await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=15.0, lock=lock)
                            await bot.take_items(plate_name, count=100, unit_number=f_unit, inventory="output", thought=f"Pre-hauling {plate_name}")
                st_pre = await bot.get_state()
                pre_plates = int((st_pre.get("inventory") or {}).get(plate_name, 0))
                if pre_plates >= prehaul_min:
                    dx, dy = self.state.depot["position"]
                    await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=25.0, thought=f"Hauling {pre_plates} {plate_name}", lock=lock)
                    await bot.insert_items(plate_name, count=pre_plates, unit_number=int(self.state.depot["unit_number"]), inventory="chest", thought=f"Deposited {pre_plates} {plate_name}")
                    await _safe_message_agent(client, agent_id, "science-1", f"Delivered {pre_plates} {plate_name} to Shared Depot.", thought="Plate haul delivered", state=self.state)

        # Build furnaces FIRST (pull pre-stocked stone from Shared Depot in 1s instead of 40s hand-mining!)
        if need_f > 0:
            with _suppress_non_pause(Exception):
                st_s = await bot.get_state()
                if int((st_s.get("inventory") or {}).get("stone", 0)) < need_f * 5:
                    await self._get_stone_for_agent(client, agent_id, need_f * 5)
                st = await bot.get_state()
                can_craft = min(need_f, int((st.get("inventory") or {}).get("stone", 0)) // 5)
                if can_craft > 0:
                    await bot.craft_item("stone-furnace", count=can_craft, timeout_s=20.0, thought=f"Crafting {can_craft}x furnace")
                    slots = await self._find_off_ore_furnace_slots(
                        client,
                        agent_id,
                        ore_name,
                        can_craft,
                        exclude_positions=existing_f_positions,
                    )
                    for fx, fy in slots:
                        wx, wy = self._outside_row_pos((fx, fy), preferred_side)
                        await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=20.0, thought="Placing off-ore furnace", lock=lock)
                        with _suppress_non_pause(FactorioApiError):
                            ef = (await bot.place_entity("stone-furnace", fx, fy, direction="north", thought="Scaled off-ore furnace"))["data"]
                            eunit = int(ef["unit_number"])
                            site.setdefault("extra_furnaces", []).append({"unit_number": eunit, "pos": (fx, fy)})
                            existing_f_positions.append((fx, fy))

        if need_d > 0:
            # Craft extra burner-mining-drills (each = 9 iron-plate + 5 stone) and place on patch!
            with _suppress_non_pause(Exception):
                iron_need = need_d * 9
                # Collect iron-plate from our own furnaces (if iron site) or Shared Depot (inspect remotely first!)
                if ore_name == "iron-ore":
                    f_list = [(int(site["furnace_unit"]), site["furnace_pos"])] + [
                        (int(ef["unit_number"]), ef["pos"]) for ef in site.get("extra_furnaces") or []
                    ]
                    for f_unit, f_pos in f_list:
                        st = await bot.get_state()
                        if int((st.get("inventory") or {}).get("iron-plate", 0)) >= iron_need:
                            break
                        f_info = (await bot.inspect_entity(unit_number=f_unit))["data"]
                        if int(((f_info.get("inventories") or {}).get("output") or {}).get("iron-plate", 0)) > 0:
                            wx, wy = self._outside_row_pos(f_pos, preferred_side)
                            await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=20.0, lock=lock)
                            with _suppress_non_pause(FactorioApiError):
                                await bot.take_items("iron-plate", count=iron_need, unit_number=f_unit, inventory="output")
                st = await bot.get_state()
                # NEVER steal iron-plate BACK from Shared Depot if we are iron-1 (iron-1 pulls from its own furnaces only!).
                # For copper-1, once power-1 has withdrawn its iron, immediately take up to 27 iron-plate so copper scales to 4 drills (60/min)!
                if ore_name != "iron-ore" and int((st.get("inventory") or {}).get("iron-plate", 0)) < iron_need and self.state.depot:
                    d_unit = int(self.state.depot["unit_number"])
                    d_info = (await bot.inspect_entity(unit_number=d_unit))["data"]
                    depot_iron = int(((d_info.get("inventories") or {}).get("chest") or {}).get("iron-plate", 0))
                    min_reserve = 0 if self.state.power_iron_withdrawn else 80
                    if depot_iron > min_reserve:
                        dx, dy = self.state.depot["position"]
                        await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=25.0, lock=lock)
                        with _suppress_non_pause(FactorioApiError):
                            await bot.take_items("iron-plate", count=min(iron_need, depot_iron - min_reserve), unit_number=d_unit, inventory="chest")

                st = await bot.get_state()
                inv = st.get("inventory") or {}
                iron_drills = min(need_d, int(inv.get("iron-plate", 0)) // 9)
                if iron_drills > 0 and int(inv.get("stone", 0)) < iron_drills * 5:
                    await self._get_stone_for_agent(client, agent_id, iron_drills * 5)
                    st = await bot.get_state()
                    inv = st.get("inventory") or {}
                craftable_d = min(need_d, int(inv.get("iron-plate", 0)) // 9, int(inv.get("stone", 0)) // 5)
                if craftable_d > 0:
                    await craft_tree(bot, "burner-mining-drill", craftable_d)
                    dir_vec = {"east": (2.0, 0.0), "west": (-2.0, 0.0), "south": (0.0, 2.0), "north": (0.0, -2.0)}
                    dvx, dvy = dir_vec.get(preferred_side, (2.0, 0.0))
                    placed_d = 0

                    # 1. First try direct-insertion into EVERY existing off-ore furnace along the patch edge!
                    #    ALWAYS stand strictly OUTSIDE the furnace row (_outside_row_pos) so bot NEVER boxes itself in!
                    for fx, fy in list(existing_f_positions):
                        if placed_d >= craftable_d:
                            break
                        cand_dx, cand_dy = fx - dvx, fy - dvy
                        if any(abs(cand_dx - ux) < 1.8 and abs(cand_dy - uy) < 1.8 for ux, uy in existing_d_positions):
                            continue
                        dchk = (
                            await bot.check_placement("burner-mining-drill", cand_dx, cand_dy, direction=preferred_side)  # type: ignore[arg-type]
                        )["data"]
                        if not dchk.get("can_place"):
                            continue
                        wx, wy = self._outside_row_pos((fx, fy), preferred_side)
                        await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=20.0, thought="Placing direct-insert drill", lock=lock)
                        with _suppress_non_pause(FactorioApiError):
                            ddata = (
                                await bot.place_entity("burner-mining-drill", cand_dx, cand_dy, direction=preferred_side, thought="Direct-insert ore drill")  # type: ignore[arg-type]
                            )["data"]
                            dunit = int(ddata["unit_number"])
                            site.setdefault("extra_drills", []).append({"unit_number": dunit, "pos": (cand_dx, cand_dy)})
                            site.setdefault("direct_furnace_positions", set()).add((fx, fy))
                            existing_d_positions.append((cand_dx, cand_dy))
                            placed_d += 1

                    # 2. For any remaining crafted drills, pair with a wooden-chest on the patch so they mine continuously!
                    rem_d = craftable_d - placed_d
                    if rem_d > 0:
                        with _suppress_non_pause(Exception):
                            await _ensure_raw_resource(client, agent_id, "wood", rem_d * 2, self.state.patches, lock=lock)
                            await craft_tree(bot, "wooden-chest", rem_d)
                        failed_positions: list[tuple[float, float]] = []
                        for _ in range(rem_d * 3):
                            if placed_d >= craftable_d:
                                break
                            found = await self._find_drill_on_patch(
                                client,
                                agent_id,
                                ore_name,
                                preferred_side,
                                with_chest=True,
                                exclude_positions=[*existing_d_positions, *failed_positions],
                            )
                            if found is None:
                                break
                            (dx, dy), ddir, cpos = found
                            wx, wy = self._outside_row_pos((dx, dy), preferred_side)
                            await _move_to_resilient(client, agent_id, wx, wy, radius=4.5, timeout_s=20.0, lock=lock)
                            try:
                                ddata = (await bot.place_entity("burner-mining-drill", dx, dy, direction=ddir, thought="Scaled ore drill"))["data"]  # type: ignore[arg-type]
                            except FactorioApiError as exc:
                                if exc.code == "AGENT_PAUSED":
                                    raise
                                failed_positions.append((dx, dy))
                                continue
                            dunit = int(ddata["unit_number"])
                            site.setdefault("extra_drills", []).append({"unit_number": dunit, "pos": (dx, dy)})
                            existing_d_positions.append((dx, dy))
                            placed_d += 1
                            if cpos is not None:
                                with _suppress_non_pause(FactorioApiError):
                                    cdata = (await bot.place_entity("wooden-chest", cpos[0], cpos[1], thought="Drill chest"))["data"]
                                    site.setdefault("drill_chests", []).append({"unit_number": int(cdata["unit_number"]), "pos": cpos})

        # Mark scaled once furnaces are built and target drill count is reached (8+ iron drills = 120-135/min, 4+ copper drills = 60/min)
        min_good_drills = min(target_drills, 8 if ore_name == "iron-ore" else 4)
        fully_scaled = len(existing_f_positions) >= target_furnaces and len(existing_d_positions) >= min_good_drills

        # Deliver finished plates to Depot right away once iron has >= 4 drills (or for copper always!)
        # (prevents any post-M3 iron blackout while science-1 is building Lab #1!)
        ready_to_flush = (ore_name != "iron-ore") or len(existing_d_positions) >= 4 or fully_scaled
        if self.state.depot and self.state.power_iron_withdrawn and ready_to_flush:
            with _suppress_non_pause(Exception):
                all_f_quick = [{"unit_number": int(site["furnace_unit"]), "pos": site["furnace_pos"]}] + list(site.get("extra_furnaces") or [])
                for ef in all_f_quick:
                    f_unit = int(ef["unit_number"])
                    f_pos = ef.get("pos")
                    if f_pos is not None:
                        f_info = (await bot.inspect_entity(unit_number=f_unit))["data"]
                        if int(((f_info.get("inventories") or {}).get("output") or {}).get(plate_name, 0)) >= 2:
                            wx, wy = self._outside_row_pos(f_pos, preferred_side)
                            await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=15.0, lock=lock)
                            await bot.take_items(plate_name, count=100, unit_number=f_unit, inventory="output", thought=f"Pre-hauling {plate_name}")
                st_q = await bot.get_state()
                q_plates = int((st_q.get("inventory") or {}).get(plate_name, 0))
                if q_plates >= prehaul_min:
                    dx, dy = self.state.depot["position"]
                    await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=25.0, thought=f"Hauling {q_plates} {plate_name}", lock=lock)
                    await bot.insert_items(plate_name, count=q_plates, unit_number=int(self.state.depot["unit_number"]), inventory="chest", thought=f"Deposited {q_plates} {plate_name}")
                    await _safe_message_agent(client, agent_id, "science-1", f"Delivered {q_plates} {plate_name} to Shared Depot.", thought="Plate haul delivered", state=self.state)

        await self._refuel_smelting_site(client, agent_id, site, min_fuel=3, refuel_qty=4)
        if fully_scaled or (need_f > 0 and len(existing_f_positions) >= target_furnaces):
            await _safe_message_agent(
                client,
                agent_id,
                "coord-1",
                f"Scaled {ore_name} row: {len(existing_f_positions)} off-ore furnaces + {len(existing_d_positions)} drills online!",
                thought="Smelting row scaled",
                state=self.state,
            )
        return fully_scaled

    async def _run_continuous_smelting_cycle(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        target_site_owner: str,
        *,
        ore_name: str,
        plate_name: str,
    ) -> None:
        """One fast cycle: refuel drills+furnaces, pull drill chest ore + hand-mine into off-ore furnaces, haul plates to Depot."""
        site = self.state.sites.get(target_site_owner)
        if not site:
            await asyncio.sleep(1.0)
            return
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        ore_patch = self.state.patches[ore_name]
        site_side = str(site.get("side") or "west")

        # Hold iron briefly ONLY during the opening 2-wave ramp to 8 drills (t=155..225s, using scout's 80 Depot stone);
        # once >= 8 drills are online (or 2 waves done), NEVER hold iron again — pump 130 Fe/min continuously!
        cur_drills_cnt = 1 + len(site.get("extra_drills") or [])
        hold_iron_for_drills = (
            plate_name == "iron-plate"
            and agent_id == target_site_owner
            and self.state.power_iron_withdrawn
            and not self.state.iron_scaled
            and cur_drills_cnt < 8
            and self.state.iron_scale_attempts < 2
        )

        # Deliver any finished plates ALREADY sitting in our furnaces right away before refueling
        # (prevents iron/copper delivery blackouts while science-1 / builder-1 are pulling from Depot!)
        if self.state.depot and self.state.power_iron_withdrawn and not hold_iron_for_drills:
            pre_thresh = 26 if plate_name == "iron-plate" else 12
            with _suppress_non_pause(Exception):
                all_f_quick = [{"unit_number": int(site["furnace_unit"]), "pos": site["furnace_pos"]}] + list(site.get("extra_furnaces") or [])
                for ef in all_f_quick:
                    f_unit = int(ef["unit_number"])
                    f_pos = ef.get("pos")
                    if f_pos is not None:
                        f_info = (await bot.inspect_entity(unit_number=f_unit))["data"]
                        if int(((f_info.get("inventories") or {}).get("output") or {}).get(plate_name, 0)) >= 3:
                            wx, wy = self._outside_row_pos(f_pos, site_side)
                            await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=15.0, lock=lock)
                            await bot.take_items(plate_name, count=100, unit_number=f_unit, inventory="output", thought=f"Pre-hauling {plate_name}")
                st_q = await bot.get_state()
                q_plates = int((st_q.get("inventory") or {}).get(plate_name, 0))
                if q_plates >= pre_thresh:
                    dx, dy = self.state.depot["position"]
                    await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=25.0, thought=f"Hauling {q_plates} {plate_name}", lock=lock)
                    await bot.insert_items(plate_name, count=q_plates, unit_number=int(self.state.depot["unit_number"]), inventory="chest", thought=f"Deposited {q_plates} {plate_name}")
                    recipient_q = (
                        "builder-1" if "builder-1" in self.state.spawned_specialists
                        else "science-1" if "science-1" in self.state.spawned_specialists
                        else "coord-1"
                    )
                    await _safe_message_agent(client, agent_id, recipient_q, f"Delivered {q_plates} {plate_name} to Shared Depot.", thought="Plate haul delivered", state=self.state)

        await self._refuel_smelting_site(client, agent_id, site, min_fuel=3, refuel_qty=4)

        # Collect ore from drill output chests (inspect remotely first so we NEVER walk to empty chests or trigger ITEM_NOT_FOUND!)
        for dc in site.get("drill_chests") or []:
            with _suppress_non_pause(FactorioApiError):
                c_unit = int(dc["unit_number"])
                c_info = (await bot.inspect_entity(unit_number=c_unit))["data"]
                avail_ore = int(((c_info.get("inventories") or {}).get("chest") or {}).get(ore_name, 0))
                if avail_ore < 3:
                    continue
                cpos = dc["pos"]
                await _move_to_resilient(client, agent_id, cpos[0], cpos[1], radius=1.8, timeout_s=20.0, thought="Collecting drill ore", lock=lock)
                await bot.take_items(ore_name, count=150, unit_number=c_unit, inventory="chest", thought=f"Taking {ore_name}")

        all_furnaces: list[dict[str, Any]] = [{"unit_number": int(site["furnace_unit"]), "pos": site["furnace_pos"]}]
        all_furnaces.extend(site.get("extra_furnaces") or [])
        # Only hand-mine into furnaces that do NOT already have a direct-insertion drill feeding them!
        direct_positions = set(site.get("direct_furnace_positions") or set())
        if site.get("direct_insert"):
            direct_positions.add(site["furnace_pos"])
        feed_furnaces = [f for f in all_furnaces if f.get("pos") not in direct_positions]

        st = await bot.get_state()
        ore_have = int((st.get("inventory") or {}).get(ore_name, 0))
        total_drills = 1 + len(site.get("extra_drills") or [])
        # Once >= 4 drills are running, rely on autonomous drill chests (ZERO slow hand-mining!)
        # With 1-3 drills, hand-mine a fast 12-ore top-up so all 4-8 furnaces run at full speed!
        if feed_furnaces and total_drills < 4 and ore_have < min(12, len(feed_furnaces) * 3):
            want_mine = min(12, len(feed_furnaces) * 3)
            with _suppress_non_pause(Exception):
                await _mine_resource_resilient(
                    client,
                    agent_id,
                    ore_name,
                    want_mine,
                    ore_patch,
                    timeout_s=25.0,
                    thought=_clip_thought(f"Topping up {ore_name}"),
                    lock=lock,
                )
        st = await bot.get_state()
        ore_have = int((st.get("inventory") or {}).get(ore_name, 0))
        if ore_have > 0 and feed_furnaces:
            cur_fp = st.get("position") or {}
            fx_cur, fy_cur = float(cur_fp.get("x", 0.0)), float(cur_fp.get("y", 0.0))
            per_f = max(1, ore_have // len(feed_furnaces))
            for ef in feed_furnaces:
                if ore_have <= 0:
                    break
                amt = min(per_f, ore_have)
                fpos = ef.get("pos")
                if fpos is not None and math.hypot(fx_cur - fpos[0], fy_cur - fpos[1]) > 8.5:
                    wx, wy = self._outside_row_pos(fpos, site_side)
                    await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=15.0, lock=lock)
                    fx_cur, fy_cur = wx, wy
                try:
                    await bot.insert_items(ore_name, count=amt, unit_number=int(ef["unit_number"]), inventory="input", thought=f"Feeding {ore_name}")
                except FactorioApiError as exc:
                    if exc.code == "AGENT_PAUSED":
                        raise
                    if exc.code == "OUT_OF_REACH" and fpos is not None:
                        wx, wy = self._outside_row_pos(fpos, site_side)
                        await _move_to_resilient(client, agent_id, wx, wy, radius=1.5, timeout_s=15.0, lock=lock)
                        fx_cur, fy_cur = wx, wy
                        with _suppress_non_pause(FactorioApiError):
                            await bot.insert_items(ore_name, count=amt, unit_number=int(ef["unit_number"]), inventory="input", thought=f"Feeding {ore_name}")
                ore_have -= amt

        # Collect finished plates from furnaces that actually have output (avoids ITEM_NOT_FOUND spam & wasted walks!)
        row_side = str(site.get("side") or "west")
        st_cur = await bot.get_state()
        cur_p = st_cur.get("position") or {}
        cur_x, cur_y = float(cur_p.get("x", 0.0)), float(cur_p.get("y", 0.0))
        for ef in all_furnaces:
            f_unit = int(ef["unit_number"])
            f_pos = ef.get("pos")
            avail_out = 0
            with _suppress_non_pause(FactorioApiError):
                f_info = (await bot.inspect_entity(unit_number=f_unit))["data"]
                avail_out = int(((f_info.get("inventories") or {}).get("output") or {}).get(plate_name, 0))
            if avail_out <= 0:
                continue
            if f_pos is not None and math.hypot(cur_x - f_pos[0], cur_y - f_pos[1]) > 8.5:
                wx, wy = self._outside_row_pos(f_pos, row_side)
                await _move_to_resilient(client, agent_id, wx, wy, radius=3.0, timeout_s=15.0, thought=f"Walking to {plate_name} row", lock=lock)
                cur_x, cur_y = wx, wy
            try:
                await bot.take_items(plate_name, count=100, unit_number=f_unit, inventory="output", thought=f"Collecting {plate_name}")
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise
                if exc.code == "OUT_OF_REACH" and f_pos is not None:
                    wx, wy = self._outside_row_pos(f_pos, row_side)
                    await _move_to_resilient(client, agent_id, wx, wy, radius=3.0, timeout_s=15.0, lock=lock)
                    cur_x, cur_y = wx, wy
                    with _suppress_non_pause(FactorioApiError):
                        await bot.take_items(plate_name, count=100, unit_number=f_unit, inventory="output", thought=f"Collecting {plate_name}")

        st_p = await bot.get_state()
        inv_p = st_p.get("inventory") or {}
        plates_held = int(inv_p.get(plate_name, 0))
        haul_thresh = 28 if (plate_name == "iron-plate" and self.state.power_iron_withdrawn) else (12 if plate_name == "copper-plate" else 10)
        if plates_held >= haul_thresh and self.state.depot and not hold_iron_for_drills:
            dx, dy = self.state.depot["position"]
            await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=30.0, thought=f"Hauling {plates_held} {plate_name}", lock=lock)
            with _suppress_non_pause(FactorioApiError):
                await bot.insert_items(
                    plate_name,
                    count=plates_held,
                    unit_number=int(self.state.depot["unit_number"]),
                    inventory="chest",
                    thought=_clip_thought(f"Deposited {plates_held} {plate_name}"),
                )
                recipient = (
                    "builder-1" if "builder-1" in self.state.spawned_specialists
                    else "science-1" if "science-1" in self.state.spawned_specialists
                    else "power-1" if "power-1" in self.state.spawned_specialists
                    else "coord-1"
                )
                await _safe_message_agent(
                    client,
                    agent_id,
                    recipient,
                    f"Delivered {plates_held} {plate_name} to Shared Depot.",
                    thought="Plate haul delivered",
                    state=self.state,
                )
        else:
            await bot.wait_ticks(ticks=45, timeout_s=8.0, thought=_clip_thought(f"Smelting {plate_name}"))

    async def _run_scout_coal_logistics(self, client: FactorioAgentClient) -> None:
        """Build instant 2-drill self-feeding coal loop at t=35s -> expand to 4-drill E->S->W->N ring (60 coal/min) and haul to Depot & Boiler!"""
        scout = client.agent("scout-1")
        lock = self._agent_lock("scout-1")
        coal_patch = self.state.patches.get("coal")
        if coal_patch is None:
            await asyncio.sleep(1.0)
            return

        # 1. Stage 1 (t=20s..42s): Craft 2nd burner-mining-drill (using scout's 8 starter iron + 1 from Depot + starter furnace!)
        #    and build an immediate 2-drill self-feeding coal loop (E <-> W) at (rx, ry) & (rx+2, ry) -> 30 coal/min!
        if self.state.coal_ring is None:
            st = await scout.get_state()
            inv = st.get("inventory") or {}
            have_drills = int(inv.get("burner-mining-drill", 0))
            if have_drills < 2:
                need_iron = max(0, (2 - have_drills) * 9 - int(inv.get("iron-plate", 0)))
                if need_iron > 0 and self.state.depot:
                    d_unit = int(self.state.depot["unit_number"])
                    depot_iron = 0
                    with _suppress_non_pause(FactorioApiError):
                        d_inv = ((await scout.inspect_entity(unit_number=d_unit))["data"].get("inventories") or {}).get("chest") or {}
                        depot_iron = int(d_inv.get("iron-plate", 0))
                    if depot_iron >= need_iron:
                        dx, dy = self.state.depot["position"]
                        await _move_to_resilient(client, "scout-1", dx, dy, radius=4.0, timeout_s=20.0, thought="Grabbing iron for coal loop", lock=lock)
                        with _suppress_non_pause(FactorioApiError):
                            await scout.take_items("iron-plate", count=need_iron, unit_number=d_unit, inventory="chest", thought="Took iron for coal loop")
                st2 = await scout.get_state()
                inv2 = st2.get("inventory") or {}
                if int(inv2.get("iron-plate", 0)) < (2 - have_drills) * 9:
                    await scout.wait_ticks(ticks=60, timeout_s=8.0, thought="Waiting for 1 iron")
                    return
                need_stone = max(0, (2 - have_drills) * 5 - int(inv2.get("stone", 0)) - int(inv2.get("stone-furnace", 0)) * 5)
                if need_stone > 0:
                    await _ensure_raw_resource(client, "scout-1", "stone", need_stone, self.state.patches, lock=lock)
                await craft_tree(scout, "burner-mining-drill", 2 - have_drills)
                st = await scout.get_state()
                have_drills = int((st.get("inventory") or {}).get("burner-mining-drill", 0))
            if have_drills < 2:
                await scout.wait_ticks(ticks=60, timeout_s=8.0, thought="Awaiting 2nd coal drill")
                return
            # Ensure >= 4 coal to kickstart the 2-drill self-feeding loop
            await _mine_resource_resilient(client, "scout-1", "coal", 4, coal_patch, timeout_s=25.0, thought="Kickstart coal", lock=lock)

            # Find a clear 4x4 block on the coal patch for the full 2x2 ring:
            # (x,y) E -> (x+2,y) S -> (x+2,y+2) W -> (x,y+2) N
            cx = int(round(coal_patch["center"]["x"]))
            cy = int(round(coal_patch["center"]["y"]))
            await _move_to_resilient(client, "scout-1", float(cx), float(cy), radius=4.5, timeout_s=35.0, thought="Moving to coal patch", lock=lock)

            ring_anchor: tuple[float, float] | None = None
            for r in range(0, 6):
                if ring_anchor is not None:
                    break
                for ox in range(-r, r + 1):
                    if ring_anchor is not None:
                        break
                    for oy in range(-r, r + 1):
                        rx, ry = float(cx + ox), float(cy + oy)
                        ring_specs = (
                            (rx, ry, "east"),
                            (rx + 2.0, ry, "south"),
                            (rx + 2.0, ry + 2.0, "west"),
                            (rx, ry + 2.0, "north"),
                        )
                        all_ok = True
                        for px, py, pdir in ring_specs:
                            chk = (await scout.check_placement("burner-mining-drill", px, py, direction=pdir))["data"]  # type: ignore[arg-type]
                            if not chk.get("can_place"):
                                all_ok = False
                                break
                        if all_ok:
                            ring_anchor = (rx, ry)
                            break

            if ring_anchor is not None:
                rx, ry = ring_anchor
                stand_pos = (rx - 3.0, ry + 1.0)
                await _move_to_resilient(client, "scout-1", stand_pos[0], stand_pos[1], radius=1.5, timeout_s=25.0, thought="Building 2-drill coal loop", lock=lock)
                drill_units: list[int] = []
                for px, py, pdir in ((rx, ry, "east"), (rx + 2.0, ry, "west")):
                    ddata = (
                        await scout.place_entity("burner-mining-drill", px, py, direction=pdir, thought="Placing coal loop drill")  # type: ignore[arg-type]
                    )["data"]
                    dunit = int(ddata["unit_number"])
                    drill_units.append(dunit)
                self.state.coal_ring = {
                    "anchor": (rx, ry),
                    "center": stand_pos,
                    "drill_units": drill_units,
                    "expanded": False,
                }
                for dunit in drill_units:
                    with _suppress_non_pause(FactorioApiError):
                        await scout.insert_items("coal", count=2, unit_number=dunit, inventory="fuel", thought="Kickstarting coal loop")
                await _safe_message_agent(
                    client,
                    "scout-1",
                    "coord-1",
                    f"2-drill self-feeding coal loop online at ({rx:.0f},{ry:.0f}) — 30 coal/min autonomous! Will expand to 4-drill ring after M3.",
                    thought="Coal loop online!",
                    state=self.state,
                )
                return

        # 2. Stage 2 (once power-1 withdrew iron AND copper-1 scaled to >=3 drills, or Depot has >=55 iron):
        #    expand 2-drill loop -> exact 4-drill E->S->W->N ring (60 coal/min)!
        if self.state.coal_ring and not self.state.coal_ring.get("expanded") and self.state.power_iron_withdrawn:
            st = await scout.get_state()
            inv = st.get("inventory") or {}
            have_drills = int(inv.get("burner-mining-drill", 0))
            need_drills = max(0, 2 - have_drills)
            if need_drills > 0:
                need_iron = max(0, need_drills * 9 - int(inv.get("iron-plate", 0)))
                if need_iron > 0 and self.state.depot:
                    d_unit = int(self.state.depot["unit_number"])
                    depot_iron = 0
                    with _suppress_non_pause(FactorioApiError):
                        d_info = (await scout.inspect_entity(unit_number=d_unit))["data"]
                        depot_iron = int(((d_info.get("inventories") or {}).get("chest") or {}).get("iron-plate", 0))
                    can_expand = (len(self.state.labs) >= 1 and depot_iron >= need_iron) or depot_iron >= (need_iron + 45)
                    if can_expand and depot_iron >= need_iron:
                        dx, dy = self.state.depot["position"]
                        await _move_to_resilient(client, "scout-1", dx, dy, radius=4.0, timeout_s=25.0, thought="Getting iron for 4-drill ring", lock=lock)
                        with _suppress_non_pause(FactorioApiError):
                            await scout.take_items("iron-plate", count=need_iron, unit_number=d_unit, inventory="chest", thought="Taking iron for ring")
                st2 = await scout.get_state()
                inv2 = st2.get("inventory") or {}
                if int(inv2.get("iron-plate", 0)) >= need_drills * 9:
                    need_stone = max(0, need_drills * 5 - int(inv2.get("stone", 0)) - int(inv2.get("stone-furnace", 0)) * 5)
                    if need_stone > 0:
                        await self._get_stone_for_agent(client, "scout-1", need_stone)
                    await craft_tree(scout, "burner-mining-drill", need_drills)
                    st = await scout.get_state()
                    have_drills = int((st.get("inventory") or {}).get("burner-mining-drill", 0))

            if have_drills >= 2:
                rx, ry = self.state.coal_ring["anchor"]
                stand_pos = self.state.coal_ring["center"]
                await _move_to_resilient(client, "scout-1", stand_pos[0], stand_pos[1], radius=1.5, timeout_s=25.0, thought="Expanding to 4-drill coal ring", lock=lock)
                # Rotate drill #2 at (rx+2, ry) from west -> south to close the E -> S -> W -> N cycle!
                d2_unit = int(self.state.coal_ring["drill_units"][1])
                with _suppress_non_pause(FactorioApiError):
                    await scout.rotate_entity(unit_number=d2_unit, direction="south", thought="Closing coal ring cycle")
                for px, py, pdir in ((rx + 2.0, ry + 2.0, "west"), (rx, ry + 2.0, "north")):
                    with _suppress_non_pause(FactorioApiError):
                        ddata = (
                            await scout.place_entity("burner-mining-drill", px, py, direction=pdir, thought="Placing coal ring drill")  # type: ignore[arg-type]
                        )["data"]
                        dunit = int(ddata["unit_number"])
                        self.state.coal_ring["drill_units"].append(dunit)
                        with _suppress_non_pause(FactorioApiError):
                            await scout.insert_items("coal", count=2, unit_number=dunit, inventory="fuel", thought="Kickstarting coal ring")
                self.state.coal_ring["expanded"] = True
                await scout.say("4-drill self-feeding coal ring online (1.0 coal/s)!", thought="Coal ring online!")
                await _safe_message_agent(
                    client,
                    "scout-1",
                    "coord-1",
                    f"4-drill self-feeding coal ring online at ({rx:.0f},{ry:.0f}) — 60 coal/min autonomous!",
                    thought="Reported coal ring",
                    state=self.state,
                )
                return

        # 3. Harvest northern boulders around the coal patch (80 tiles north of iron/copper -> ZERO rock collision!)
        #    and stock 70+ stone & bonus coal into Shared Depot at t=60s so iron-1 & copper-1 scale in 15s instead of 90s!
        if "power_stone" not in self.state.depot_stocked and self.state.depot:
            with _suppress_non_pause(Exception):
                st_pos = (await scout.get_state()).get("position") or {}
                ax, ay = float(st_pos.get("x", 0.0)), float(st_pos.get("y", 0.0))
                rocks = (await scout.scan_entities(radius=64.0, type="simple-entity", limit=25))["data"].get("entities") or []
                stone_rocks = [r for r in rocks if "rock" in str(r.get("name") or "").lower()]
                stone_rocks.sort(
                    key=lambda r: math.hypot(
                        float((r.get("position") or {}).get("x", 0.0)) - ax,
                        float((r.get("position") or {}).get("y", 0.0)) - ay,
                    )
                )
                for rock in stone_rocks[:4]:
                    cur_st = int(((await scout.get_state()).get("inventory") or {}).get("stone", 0))
                    if cur_st >= 75:
                        break
                    rpos = rock["position"]
                    with _suppress_non_pause(FactorioApiError):
                        await _move_to_resilient(
                            client,
                            "scout-1",
                            float(rpos["x"]),
                            float(rpos["y"]),
                            radius=1.8,
                            timeout_s=25.0,
                            thought="Harvesting northern boulder",
                            lock=lock,
                        )
                        if lock is not None:
                            async with lock:
                                await scout.mine_nearest(
                                    entity_type="simple-entity",
                                    count=1,
                                    radius=8.0,
                                    timeout_s=20.0,
                                    thought="Mining boulder for Depot stone",
                                )
                        else:
                            await scout.mine_nearest(
                                entity_type="simple-entity",
                                count=1,
                                radius=8.0,
                                timeout_s=20.0,
                                thought="Mining boulder for Depot stone",
                            )
                st_b = await scout.get_state()
                inv_b = st_b.get("inventory") or {}
                if int(inv_b.get("stone", 0)) < 5:
                    await _ensure_raw_resource(client, "scout-1", "stone", 5, self.state.patches, lock=lock)
                    st_b = await scout.get_state()
                    inv_b = st_b.get("inventory") or {}
                dx, dy = self.state.depot["position"]
                await _move_to_resilient(client, "scout-1", dx, dy, radius=4.0, timeout_s=30.0, thought="Stocking Depot stone & coal", lock=lock)
                stone_dep = int(inv_b.get("stone", 0))
                coal_dep = max(0, int(inv_b.get("coal", 0)) - 2)
                if stone_dep > 0:
                    await scout.insert_items("stone", count=stone_dep, unit_number=int(self.state.depot["unit_number"]), inventory="chest", thought=f"Stocked {stone_dep} Depot stone")
                if coal_dep > 0:
                    await scout.insert_items("coal", count=coal_dep, unit_number=int(self.state.depot["unit_number"]), inventory="chest", thought=f"Stocked {coal_dep} Depot coal")
                self.state.depot_stocked.add("power_stone")

        # 4. Harvest surplus coal from the self-feeding coal ring (leaving >= 5 coal per drill) and deliver to Boiler + Depot!
        if self.state.coal_ring and self.state.coal_ring.get("drill_units"):
            rcx, rcy = self.state.coal_ring["center"]
            await _move_to_resilient(client, "scout-1", rcx, rcy, radius=4.5, timeout_s=30.0, thought="Harvesting coal ring", lock=lock)
            total_taken = 0
            for dunit in self.state.coal_ring["drill_units"]:
                with _suppress_non_pause(FactorioApiError):
                    info = (await scout.inspect_entity(unit_number=int(dunit)))["data"]
                    fuel_coal = int(((info.get("inventories") or {}).get("fuel") or {}).get("coal", 0))
                    if fuel_coal < 2:
                        await scout.insert_items("coal", count=2, unit_number=int(dunit), inventory="fuel", thought="Restarting ring drill")
                    elif fuel_coal > 5:
                        res = await scout.take_items("coal", count=fuel_coal - 3, unit_number=int(dunit), inventory="fuel", thought="Harvesting surplus coal")
                        total_taken += int((res.get("data") or {}).get("taken") or 0)

            st_sc = await scout.get_state()
            coal_held = int((st_sc.get("inventory") or {}).get("coal", 0))
            if coal_held >= 8:
                # Only divert coal to Boiler coal chest when Boiler chest drops below 10 coal (never walk 45 tiles for +1 coal!);
                # route 100% of remaining coal to Shared Depot so iron-1 & copper-1 NEVER walk 160 tiles north for coal!
                if self.state.power_site and self.state.power_site.get("coal_chest_unit"):
                    b_chest = int(self.state.power_site["coal_chest_unit"])
                    bx, by = self.state.power_site["coal_chest_pos"]
                    boiler_chest_coal = 0
                    with _suppress_non_pause(FactorioApiError):
                        b_info = (await scout.inspect_entity(unit_number=b_chest))["data"]
                        boiler_chest_coal = int(((b_info.get("inventories") or {}).get("chest") or {}).get("coal", 0))
                    if boiler_chest_coal < 10:
                        boiler_amt = min(25 - boiler_chest_coal, max(10, coal_held // 2), coal_held)
                        if boiler_amt > 0:
                            await _move_to_resilient(client, "scout-1", bx, by, radius=4.5, timeout_s=30.0, thought="Stocking boiler coal chest", lock=lock)
                            with _suppress_non_pause(FactorioApiError):
                                await scout.insert_items("coal", count=boiler_amt, unit_number=b_chest, inventory="chest", thought=f"Stocked {boiler_amt} boiler coal")
                                coal_held -= boiler_amt
                                await _safe_message_agent(
                                    client,
                                    "scout-1",
                                    "power-1",
                                    f"Restocked Boiler coal chest with +{boiler_amt} coal from coal ring.",
                                    thought="Boiler coal restocked",
                                    state=self.state,
                                )
                if coal_held > 0 and self.state.depot:
                    dx, dy = self.state.depot["position"]
                    await _move_to_resilient(client, "scout-1", dx, dy, radius=4.0, timeout_s=30.0, thought="Stocking Depot coal", lock=lock)
                    with _suppress_non_pause(FactorioApiError):
                        await scout.insert_items("coal", count=coal_held, unit_number=int(self.state.depot["unit_number"]), inventory="chest", thought=f"Stocked {coal_held} Depot coal")
            else:
                await scout.wait_ticks(ticks=120, timeout_s=10.0, thought="Coal ring mining")

    async def _scout_prestock_depot(self, client: FactorioAgentClient) -> None:
        """While smelters run concurrently, scout pre-stocks stone, wood, and coal into Shared Depot."""
        if not self.state.depot:
            self.state.scout_prestocked = True
            return
        scout = client.agent("scout-1")
        try:
            with _suppress_non_pause(Exception):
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
                        with _suppress_non_pause(FactorioApiError):
                            await scout.insert_items(
                                item,
                                count=qty,
                                unit_number=int(self.state.depot["unit_number"]),
                                inventory="chest",
                                thought=_clip_thought(f"Stocked {qty}x {item}"),
                            )
                self.state.depot_stocked.add("raw_bundle")
            self.state.scout_prestocked = True
        except FactorioApiError as exc:
            if exc.code == "AGENT_PAUSED":
                await asyncio.sleep(0.75)
                return
            self.state.scout_prestocked = True

    async def _place_pole_at(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        x: float,
        y: float,
        *,
        prev_pos: tuple[float, float] | None = None,
    ) -> tuple[int, tuple[float, float]] | None:
        """Place a small-electric-pole at (x, y), clearing trees/rocks or nudging within <= 7.2 wire reach."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        tx = math.floor(x) + 0.5
        ty = math.floor(y) + 0.5

        st = await bot.get_state()
        if int((st.get("inventory") or {}).get("small-electric-pole", 0)) < 1:
            with _suppress_non_pause(Exception):
                await _ensure_raw_resource(client, agent_id, "wood", 2, self.state.patches, lock=lock)
                await self._withdraw_plates_for_specialist(client, agent_id, {"copper-plate": 2})
                await craft_tree(bot, "small-electric-pole", 2)

        offsets = (
            (0.0, 0.0),
            (1.0, 0.0),
            (-1.0, 0.0),
            (0.0, 1.0),
            (0.0, -1.0),
            (1.0, 1.0),
            (-1.0, -1.0),
            (1.0, -1.0),
            (-1.0, 1.0),
        )
        for ox, oy in offsets:
            cx, cy = tx + ox, ty + oy
            if prev_pos is not None and math.hypot(cx - prev_pos[0], cy - prev_pos[1]) > 7.2:
                continue
            chk = (await bot.check_placement("small-electric-pole", cx, cy))["data"]
            if not chk.get("can_place") and ox == 0.0 and oy == 0.0:
                await _clear_obstacles_at(client, agent_id, cx, cy, radius=2.2, max_clears=2, lock=lock)
                chk = (await bot.check_placement("small-electric-pole", cx, cy))["data"]
            if chk.get("can_place"):
                await _move_to_resilient(client, agent_id, cx, cy, radius=4.5, timeout_s=25.0, thought="Placing trunk pole", lock=lock)
                try:
                    pdata = (await bot.place_entity("small-electric-pole", cx, cy, thought="Placed power pole"))["data"]
                    return int(pdata["unit_number"]), (cx, cy)
                except FactorioApiError as exc:
                    if exc.code == "AGENT_PAUSED":
                        raise
                    continue
        return None

    async def _run_steam_power_milestone(self, client: FactorioAgentClient, agent_id: str) -> None:
        """Build plumbed offshore-pump -> straight pipe(s) -> boiler -> steam-engine(s) + pole trunk & verify grid."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        is_green = self.preset == "green_science"
        desired_engines = 2 if is_green else 1

        await _wait_if_paused(client, agent_id, self._stop_event)
        await bot.say(
            f"Power engineer online — building {'1.8 MW steam strip + Pole Trunk' if is_green else 'steam power'}!",
            thought="Starting steam power",
        )

        # Estimate required power poles for trunk + science local poles
        plan = self.state.layout_plan
        est_poles = (len(plan.all_poles) + 1) if (is_green and plan is not None) else 2
        pole_crafts = max(1, math.ceil(est_poles / 2))

        st_init = await bot.get_state()
        inv_init = st_init.get("inventory") or {}
        need_pump = max(0, 1 - int(inv_init.get("offshore-pump", 0)))
        need_boiler = max(0, 1 - int(inv_init.get("boiler", 0)))
        need_engines = max(0, desired_engines - int(inv_init.get("steam-engine", 0)))
        need_poles = max(0, pole_crafts * 2 - int(inv_init.get("small-electric-pole", 0)))
        need_inserter = max(0, (1 if is_green else 0) - int(inv_init.get("burner-inserter", 0)))
        need_chest = max(0, (1 if is_green else 0) - int(inv_init.get("wooden-chest", 0)))

        # Iron budget: pump(7) + boiler(4) + engine(31 each) + burner-inserter(3) + pipes(1 for planned strip; BFS withdraws more if needed)
        needed_iron = (
            need_pump * 7
            + need_boiler * 4
            + need_engines * 31
            + need_inserter * 3
            + max(0, (1 if is_green else 10) - int(inv_init.get("pipe", 0)))
        )
        needed_copper = max(0, math.ceil(need_poles / 2))
        if needed_iron > 0 or needed_copper > 0:
            withdraw_req: dict[str, int] = {}
            if needed_iron > 0:
                withdraw_req["iron-plate"] = needed_iron
            if needed_copper > 0:
                withdraw_req["copper-plate"] = needed_copper
            await self._withdraw_plates_for_specialist(client, agent_id, withdraw_req)
        self.state.power_iron_withdrawn = True

        needed_wood = math.ceil(need_poles / 2) + need_chest * 2
        needed_coal = 12 if is_green else 8
        if self.state.depot:
            dx, dy = self.state.depot["position"]
            await _move_to_resilient(client, agent_id, dx, dy, radius=4.0, timeout_s=25.0, thought="Pulling fuel & wood", lock=lock)
            for raw_item, raw_qty in (("stone", 5), ("wood", max(2, needed_wood)), ("coal", needed_coal)):
                with _suppress_non_pause(FactorioApiError):
                    await bot.take_items(
                        raw_item,
                        count=raw_qty,
                        unit_number=int(self.state.depot["unit_number"]),
                        inventory="chest",
                        thought=_clip_thought(f"Taking {raw_item}"),
                    )
        if need_boiler > 0 and int(inv_init.get("stone-furnace", 0)) < 1:
            await _ensure_raw_resource(client, agent_id, "stone", 5, self.state.patches, lock=lock)
        if needed_wood > 0:
            await _ensure_raw_resource(client, agent_id, "wood", needed_wood, self.state.patches, lock=lock)
        await self._get_coal_for_agent(client, agent_id, needed_coal)

        if need_pump > 0:
            await craft_tree(bot, "offshore-pump", need_pump)
        if need_boiler > 0:
            await craft_tree(bot, "boiler", need_boiler)
        if need_engines > 0:
            await craft_tree(bot, "steam-engine", need_engines)
        if need_inserter > 0:
            await craft_tree(bot, "burner-inserter", need_inserter)
        if need_chest > 0:
            await craft_tree(bot, "wooden-chest", need_chest)
        if need_poles > 0:
            await craft_tree(bot, "small-electric-pole", math.ceil(need_poles / 2))

        water_edges = self.state.water_edges or await _find_water_edges(client, agent_id)
        if not water_edges:
            raise RuntimeError(f"{agent_id}: scan_water_edges returned 0 shoreline placements")

        # 1. Try BaseLayoutPlanner perpendicular inland power strip candidates FIRST (clearing trees when needed!)
        planner = BaseLayoutPlanner()
        power_candidates: list[Any] = []
        if plan is not None:
            power_candidates.append(plan.power)
        for edge in water_edges:
            from factorio_bridge.actions import WaterEdgePlacement

            we = WaterEdgePlacement.model_validate(edge)
            for perp_sign in (1.0, -1.0):
                cand = planner._build_power_candidate(we, perp_sign)
                power_candidates.append(cand)

        chosen_plan: dict[str, Any] | None = None
        for pplan in power_candidates:
            px, py = round(float(pplan.pump_pos.x), 1), round(float(pplan.pump_pos.y), 1)
            pdir = str(pplan.pump_dir)
            chk_pump = (await bot.check_placement("offshore-pump", px, py, direction=pdir))["data"]  # type: ignore[arg-type]
            if not chk_pump.get("can_place"):
                continue

            bx, by = round(float(pplan.boiler_pos.x), 1), round(float(pplan.boiler_pos.y), 1)
            bdir = str(pplan.boiler_dir)
            eng_positions = [
                (round(float(ep.x), 1), round(float(ep.y), 1))
                for ep in pplan.steam_engine_positions[:desired_engines]
            ]
            pipe_path_cand = [(round(float(pp.x), 1), round(float(pp.y), 1)) for pp in pplan.pipe_positions]

            # Walk near the shoreline candidate and clear trees/rocks if needed before rejecting!
            try:
                await _move_to_resilient(client, agent_id, bx, by, radius=5.0, timeout_s=40.0, thought="Checking planned Steam Strip", lock=lock)
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise
                continue

            all_clear = True
            for tx, ty in pipe_path_cand:
                pchk = (await bot.check_placement("pipe", tx, ty))["data"]
                if not pchk.get("can_place"):
                    await _clear_obstacles_at(client, agent_id, tx, ty, radius=2.0, max_clears=2, lock=lock)
                    pchk = (await bot.check_placement("pipe", tx, ty))["data"]
                if not pchk.get("can_place"):
                    all_clear = False
                    break
            if not all_clear:
                continue

            bchk = (await bot.check_placement("boiler", bx, by, direction=bdir))["data"]  # type: ignore[arg-type]
            if not bchk.get("can_place"):
                await _clear_obstacles_at(client, agent_id, bx, by, radius=3.0, max_clears=3, lock=lock)
                bchk = (await bot.check_placement("boiler", bx, by, direction=bdir))["data"]  # type: ignore[arg-type]
            if not bchk.get("can_place"):
                continue

            for ex, ey in eng_positions:
                echk = (await bot.check_placement("steam-engine", ex, ey, direction=bdir))["data"]  # type: ignore[arg-type]
                if not echk.get("can_place"):
                    await _clear_obstacles_at(client, agent_id, ex, ey, radius=3.5, max_clears=3, lock=lock)
                    echk = (await bot.check_placement("steam-engine", ex, ey, direction=bdir))["data"]  # type: ignore[arg-type]
                if not echk.get("can_place"):
                    all_clear = False
                    break
            if not all_clear:
                continue

            chosen_plan = {
                "pump_pos": (px, py),
                "pump_dir": pdir,
                "boiler_pos": (bx, by),
                "boiler_dir": bdir,
                "engine_positions": eng_positions,
                "engine_dir": bdir,
                "pipe_path": pipe_path_cand,
                "direct_coupled": len(pipe_path_cand) == 0,
                "primary_pole_pos": (float(pplan.primary_pole_pos.x), float(pplan.primary_pole_pos.y)),
            }
            break

        # 2. Fallback to BFS shoreline plumbing search if every perpendicular strip was obstructed by cliffs/water
        if chosen_plan is None:
            orientations: tuple[tuple[str, str, float, float, float, float], ...] = (
                ("north", "north", 0.0, -3.5, 0.0, -5.0),
                ("south", "south", 0.0, 3.5, 0.0, 5.0),
                ("east", "east", 3.5, 0.0, 5.0, 0.0),
                ("west", "west", -3.5, 0.0, -5.0, 0.0),
            )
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
                        lock=lock,
                    )
                except FactorioApiError as exc:
                    if exc.code == "AGENT_PAUSED":
                        raise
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
                            for bdir, edir, ex_off, ey_off, e2_dx, e2_dy in orientations:
                                bx = math.floor(ox + dx) + (0.5 if bdir in ("north", "south") else 0.0)
                                by = math.floor(oy + dy) + (0.0 if bdir in ("north", "south") else 0.5)
                                e1 = (bx + ex_off, by + ey_off)
                                eng_list = [e1]
                                if desired_engines >= 2:
                                    eng_list.append((e1[0] + e2_dx, e1[1] + e2_dy))

                                boiler_tiles = _boiler_occupied_tiles(bx, by, bdir)
                                all_eng_tiles: set[tuple[float, float]] = set()
                                for ex, ey in eng_list:
                                    all_eng_tiles |= _steam_engine_occupied_tiles(ex, ey, edir)
                                if (px, py) in boiler_tiles or (px, py) in all_eng_tiles:
                                    continue

                                bchk = (await bot.check_placement("boiler", bx, by, direction=bdir))["data"]  # type: ignore[arg-type]
                                if not bchk.get("can_place"):
                                    continue
                                eng_ok = True
                                for ex, ey in eng_list:
                                    echk = (await bot.check_placement("steam-engine", ex, ey, direction=edir))["data"]  # type: ignore[arg-type]
                                    if not echk.get("can_place"):
                                        eng_ok = False
                                        break
                                if not eng_ok:
                                    continue

                                ports = _boiler_water_ports(bx, by, bdir)
                                direct_coupled = any(
                                    (round(ext_p[0], 1), round(ext_p[1], 1)) == (px, py)
                                    and (round(int_p[0], 1), round(int_p[1], 1)) == (ox, oy)
                                    for ext_p, int_p in ports
                                )
                                if direct_coupled:
                                    pipe_path: list[tuple[float, float]] | None = []
                                else:
                                    blocked = {(px, py)} | boiler_tiles | all_eng_tiles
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
                                    "boiler_pos": (bx, by),
                                    "boiler_dir": bdir,
                                    "engine_positions": eng_list,
                                    "engine_dir": edir,
                                    "pipe_path": pipe_path,
                                    "direct_coupled": direct_coupled,
                                    "primary_pole_pos": None,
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
        engine_positions: list[tuple[float, float]] = list(chosen_plan["engine_positions"])
        engine_dir = chosen_plan["engine_dir"]
        pipe_path = list(chosen_plan["pipe_path"])

        if pipe_path:
            st_p = await bot.get_state()
            pipes_have = int((st_p.get("inventory") or {}).get("pipe", 0))
            pipes_needed = max(0, len(pipe_path) - pipes_have)
            if pipes_needed > 0:
                iron_have = int((st_p.get("inventory") or {}).get("iron-plate", 0))
                if iron_have < pipes_needed:
                    await self._withdraw_plates_for_specialist(client, agent_id, {"iron-plate": pipes_needed})
                await craft_tree(bot, "pipe", pipes_needed)

        await _move_to_resilient(client, agent_id, px, py, radius=4.5, timeout_s=30.0, thought="Placing offshore-pump", lock=lock)
        pump_data = (
            await bot.place_entity("offshore-pump", px, py, direction=pdir, thought="Placed offshore-pump")  # type: ignore[arg-type]
        )["data"]
        pump_unit = int(pump_data["unit_number"])

        pipe_units: list[int] = []
        for pipe_x, pipe_y in pipe_path:
            try:
                pdata = (await bot.place_entity("pipe", pipe_x, pipe_y, direction="north", thought="Plumbing water pipe"))["data"]
            except FactorioApiError as exc:
                if exc.code == "OUT_OF_REACH":
                    await _move_to_resilient(client, agent_id, pipe_x, pipe_y, radius=4.5, timeout_s=20.0, thought="Moving to place pipe", lock=lock)
                    pdata = (await bot.place_entity("pipe", pipe_x, pipe_y, direction="north", thought="Plumbing water pipe"))["data"]
                else:
                    raise
            pipe_units.append(int(pdata["unit_number"]))

        await _move_to_resilient(client, agent_id, bx, by, radius=4.5, timeout_s=30.0, thought="Placing boiler & steam engines", lock=lock)
        boiler_data = (
            await bot.place_entity("boiler", bx, by, direction=boiler_dir, thought="Placed boiler")  # type: ignore[arg-type]
        )["data"]
        boiler_unit = int(boiler_data["unit_number"])
        st_bcoal = await bot.get_state()
        coal_for_boiler = min(
            8 if is_green else 5,
            int((st_bcoal.get("inventory") or {}).get("coal", 0)),
        )
        if coal_for_boiler > 0:
            await bot.insert_items(
                "coal",
                count=coal_for_boiler,
                unit_number=boiler_unit,
                inventory="fuel",
                thought="Fueling boiler",
            )

        # Place 1 or 2 steam engines in series (1.8 MW in green_science!)
        steam_engine_units: list[int] = []
        for idx, (ex, ey) in enumerate(engine_positions):
            await _move_to_resilient(client, agent_id, ex, ey, radius=4.5, timeout_s=30.0, thought=f"Placing steam-engine #{idx + 1}", lock=lock)
            edata = (
                await bot.place_entity("steam-engine", ex, ey, direction=engine_dir, thought=f"Placed steam-engine #{idx + 1}")  # type: ignore[arg-type]
            )["data"]
            steam_engine_units.append(int(edata["unit_number"]))

        engine_unit = steam_engine_units[0]
        ex, ey = engine_positions[0]

        # In green_science: place coal chest + burner-inserter auto-feeder next to boiler!
        coal_chest_unit: int | None = None
        coal_chest_pos: tuple[float, float] | None = None
        inserter_unit: int | None = None
        if is_green:
            # Candidate (inserter_pos, chest_pos, initial_dir) adjacent to boiler
            feeder_cands: list[tuple[tuple[float, float], tuple[float, float], str]] = []
            if boiler_dir in ("east", "west"):
                feeder_cands.extend(
                    [
                        ((bx + 0.5, by + 2.0), (bx + 0.5, by + 3.0), "south"),
                        ((bx + 0.5, by - 2.0), (bx + 0.5, by - 3.0), "north"),
                        ((bx - 0.5, by + 2.0), (bx - 0.5, by + 3.0), "south"),
                        ((bx - 0.5, by - 2.0), (bx - 0.5, by - 3.0), "north"),
                    ]
                )
            else:
                feeder_cands.extend(
                    [
                        ((bx + 2.0, by + 0.5), (bx + 3.0, by + 0.5), "east"),
                        ((bx - 2.0, by + 0.5), (bx - 3.0, by + 0.5), "west"),
                        ((bx + 2.0, by - 0.5), (bx + 3.0, by - 0.5), "east"),
                        ((bx - 2.0, by - 0.5), (bx - 3.0, by - 0.5), "west"),
                    ]
                )
            for (ix, iy), (cx_f, cy_f), idir in feeder_cands:
                ix_s, iy_s = math.floor(ix) + 0.5, math.floor(iy) + 0.5
                cx_s, cy_s = math.floor(cx_f) + 0.5, math.floor(cy_f) + 0.5
                ichk = (await bot.check_placement("burner-inserter", ix_s, iy_s, direction=idir))["data"]  # type: ignore[arg-type]
                cchk = (await bot.check_placement("wooden-chest", cx_s, cy_s))["data"]
                if ichk.get("can_place") and cchk.get("can_place"):
                    await _move_to_resilient(client, agent_id, ix_s, iy_s, radius=4.5, timeout_s=20.0, thought="Placing boiler auto-feeder", lock=lock)
                    with _suppress_non_pause(FactorioApiError):
                        ch_d = (await bot.place_entity("wooden-chest", cx_s, cy_s, thought="Placed boiler coal chest"))["data"]
                        ins_d = (await bot.place_entity("burner-inserter", ix_s, iy_s, direction=idir, thought="Placed boiler auto-feeder"))["data"]  # type: ignore[arg-type]
                        coal_chest_unit = int(ch_d["unit_number"])
                        coal_chest_pos = (cx_s, cy_s)
                        inserter_unit = int(ins_d["unit_number"])
                        st_coal = await bot.get_state()
                        coal_left = int((st_coal.get("inventory") or {}).get("coal", 0))
                        if coal_left >= 2:
                            await bot.insert_items("coal", count=2, unit_number=inserter_unit, inventory="fuel", thought="Fueling auto-feeder")
                            coal_left -= 2
                        if coal_left > 0:
                            await bot.insert_items("coal", count=coal_left, unit_number=coal_chest_unit, inventory="chest", thought="Stocked boiler chest")
                        break

        # Place primary small-electric-pole covering ALL steam engines!
        pole_unit: int | None = None
        pole_pos: tuple[float, float] | None = None
        primary_candidates: list[tuple[float, float]] = []
        if chosen_plan.get("primary_pole_pos") is not None:
            primary_candidates.append(chosen_plan["primary_pole_pos"])
        mid_ex = sum(p[0] for p in engine_positions) / len(engine_positions)
        mid_ey = sum(p[1] for p in engine_positions) / len(engine_positions)
        for pdx, pdy in (
            (0.0, -2.0),
            (0.0, 2.0),
            (2.0, 0.0),
            (-2.0, 0.0),
            (0.0, -3.0),
            (0.0, 3.0),
            (2.0, 2.0),
            (-2.0, -2.0),
            (2.0, -2.0),
            (-2.0, 2.0),
            (3.0, 0.0),
            (-3.0, 0.0),
        ):
            primary_candidates.append((math.floor(mid_ex + pdx) + 0.5, math.floor(mid_ey + pdy) + 0.5))

        for cand_x, cand_y in primary_candidates:
            placed_pole = await self._place_pole_at(client, agent_id, cand_x, cand_y)
            if placed_pole is not None:
                pole_unit, pole_pos = placed_pole
                break
        if pole_unit is None or pole_pos is None:
            raise RuntimeError(f"{agent_id}: could not place small-electric-pole adjacent to steam-engine")

        # Verify both steam engines share the primary pole's electric_network_id; add local engine pole if needed!
        trunk_poles: list[dict[str, Any]] = [{"unit_number": pole_unit, "pos": pole_pos}]
        se_net_id: int | None = None
        with _suppress_non_pause(FactorioApiError):
            se_info0 = (await bot.inspect_entity(unit_number=steam_engine_units[0]))["data"]
            se_net_id = se_info0.get("electric_network_id")
        for se_idx, se_u in enumerate(steam_engine_units):
            with _suppress_non_pause(FactorioApiError):
                se_i = (await bot.inspect_entity(unit_number=se_u))["data"]
                if se_i.get("electric_network_id") is None or (se_net_id is not None and se_i.get("electric_network_id") != se_net_id):
                    epx, epy = engine_positions[se_idx]
                    extra_p = await self._place_pole_at(client, agent_id, epx, epy - 2.0, prev_pos=pole_pos)
                    if extra_p is None:
                        extra_p = await self._place_pole_at(client, agent_id, epx, epy + 2.0, prev_pos=pole_pos)
                    if extra_p is not None:
                        trunk_poles.append({"unit_number": extra_p[0], "pos": extra_p[1]})

        # Route Power Pole Trunk from primary_pole -> Science & Assembly District (+ all 6 local science poles) in green_science!
        science_pole_unit: int | None = None
        science_poles: list[dict[str, Any]] = []
        if is_green and plan is not None:
            trunk_pts = compute_pole_trunk(
                Position(x=pole_pos[0], y=pole_pos[1]),
                plan.science.science_pole_pos,
                max_hop=6.8,
            )
            prev_pos = pole_pos
            for pt in trunk_pts[1:]:
                dist_hop = math.hypot(pt.x - prev_pos[0], pt.y - prev_pos[1])
                if dist_hop > 7.0:
                    mid = await self._place_pole_at(
                        client,
                        agent_id,
                        (prev_pos[0] + pt.x) / 2.0,
                        (prev_pos[1] + pt.y) / 2.0,
                        prev_pos=prev_pos,
                    )
                    if mid is not None:
                        trunk_poles.append({"unit_number": mid[0], "pos": mid[1]})
                        prev_pos = mid[1]
                placed_t = await self._place_pole_at(client, agent_id, pt.x, pt.y, prev_pos=prev_pos)
                if placed_t is not None:
                    trunk_poles.append({"unit_number": placed_t[0], "pos": placed_t[1]})
                    prev_pos = placed_t[1]

            # Place all 6 local poles inside Science & Assembly District (covering all 4 labs & 8 assemblers!)
            for lp_idx, lp in enumerate(plan.science.local_poles):
                # Skip if already placed within 0.6 tiles (e.g., science_pole_pos == local_poles[0])
                existing_near = next(
                    (p for p in trunk_poles if math.hypot(p["pos"][0] - lp.x, p["pos"][1] - lp.y) <= 1.2),
                    None,
                )
                if existing_near is not None:
                    science_poles.append(existing_near)
                    if lp_idx == 0:
                        science_pole_unit = int(existing_near["unit_number"])
                    continue
                placed_lp = await self._place_pole_at(client, agent_id, lp.x, lp.y)
                if placed_lp is not None:
                    rec = {"unit_number": placed_lp[0], "pos": placed_lp[1]}
                    science_poles.append(rec)
                    trunk_poles.append(rec)
                    if lp_idx == 0 or science_pole_unit is None:
                        science_pole_unit = placed_lp[0]

            # Self-healing connectivity verification: ensure science_pole shares steam_engine electric_network_id!
            with _suppress_non_pause(FactorioApiError):
                se_net = (await bot.inspect_entity(unit_number=engine_unit))["data"].get("electric_network_id")
                if se_net is not None and science_pole_unit is not None:
                    sp_net = (await bot.inspect_entity(unit_number=science_pole_unit))["data"].get("electric_network_id")
                    if sp_net != se_net:
                        # Walk trunk_poles and bridge the first disconnected hop
                        last_good = pole_pos
                        for tp in trunk_poles[1:]:
                            tp_info = (await bot.inspect_entity(unit_number=int(tp["unit_number"])))["data"]
                            if tp_info.get("electric_network_id") == se_net:
                                last_good = tp["pos"]
                            else:
                                bridge_pts = compute_pole_trunk(
                                    Position(x=last_good[0], y=last_good[1]),
                                    Position(x=tp["pos"][0], y=tp["pos"][1]),
                                    max_hop=6.2,
                                )
                                prev_b = last_good
                                for bp in bridge_pts[1:-1]:
                                    res_b = await self._place_pole_at(client, agent_id, bp.x, bp.y, prev_pos=prev_b)
                                    if res_b is not None:
                                        prev_b = res_b[1]
                                        trunk_poles.append({"unit_number": res_b[0], "pos": res_b[1]})
                                break

        # Inspect boiler & engine status after pressurization
        await bot.wait_ticks(ticks=60, timeout_s=10.0, thought="Pressurizing steam line")
        boiler_info: dict[str, Any] = {}
        engine_info: dict[str, Any] = {}
        with _suppress_non_pause(FactorioApiError):
            boiler_info = (await bot.inspect_entity(unit_number=boiler_unit))["data"]
        with _suppress_non_pause(FactorioApiError):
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
            "coal_chest_unit": coal_chest_unit,
            "coal_chest_pos": coal_chest_pos,
            "inserter_unit": inserter_unit,
            "steam_engine_unit": engine_unit,
            "steam_engine_units": steam_engine_units,
            "steam_engine_pos": (ex, ey),
            "steam_engine_positions": engine_positions,
            "steam_engine_dir": engine_dir,
            "steam_engine_status": engine_status,
            "pole_unit": pole_unit,
            "pole_pos": pole_pos,
            "science_pole_unit": science_pole_unit,
            "science_poles": science_poles,
            "trunk_poles": trunk_poles,
        }
        await self._refresh_electric_connectivity(client)
        net_lbl = self.state.electric_connectivity.get("steam_engine")
        await bot.say(
            f"Steam power plumbed ({len(steam_engine_units)}x engine, {len(pipe_units)} pipe, {len(trunk_poles)} poles)! Grid #{net_lbl} live.",
            thought="Steam power connected!",
        )
        await _safe_message_agent(
            client,
            agent_id,
            "coord-1",
            f"1.8 MW steam grid ({len(steam_engine_units)}x steam-engine) & Power Pole Trunk live! Grid #{net_lbl} reaches Science District.",
            thought="Reported power grid live",
            state=self.state,
        )
        if "science-1" in self.state.spawned_specialists:
            await _safe_message_agent(
                client,
                agent_id,
                "science-1",
                f"Science District powered on Grid #{net_lbl} — clear to place 4 Labs!",
                thought="Notified science-1",
                state=self.state,
            )
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _claim_and_place_lab(
        self,
        client: FactorioAgentClient,
        agent_id: str,
    ) -> dict[str, Any] | None:
        """Atomically claim the next open Lab slot (< 4), craft 1 Lab, and place it on the Science District grid."""
        plan = self.state.layout_plan
        lab_targets = (
            [(float(p.x), float(p.y)) for p in plan.science.lab_positions]
            if plan is not None
            else [(4.5, 16.5), (8.5, 16.5), (12.5, 16.5), (16.5, 16.5)]
        )
        async with self._science_build_lock:
            used_slots = {int(lab.get("slot", -1)) for lab in self.state.labs}
            pending = getattr(self, "_pending_lab_slots", set())
            next_slot = next((i for i in range(4) if i not in used_slots and i not in pending), None)
            if next_slot is None:
                return None
            pending.add(next_slot)
            self._pending_lab_slots = pending

        bot = client.agent(agent_id)
        try:
            st = await bot.get_state()
            if int((st.get("inventory") or {}).get("lab", 0)) < 1:
                await self._withdraw_plates_for_specialist(client, agent_id, {"iron-plate": 36, "copper-plate": 15})
                await craft_tree(bot, "lab", 1)
            target = lab_targets[next_slot] if next_slot < len(lab_targets) else lab_targets[-1]
            fallbacks = [p for i, p in enumerate(lab_targets) if i != next_slot]
            lab_rec = await self._place_science_building(client, agent_id, "lab", target, fallback_positions=fallbacks)
            lab_rec["slot"] = next_slot
            async with self._science_build_lock:
                self.state.labs.append(lab_rec)
                if self.state.lab_site is None:
                    self.state.lab_site = {"lab_unit": lab_rec["unit_number"], "lab_pos": lab_rec["pos"]}
            await self._refresh_electric_connectivity(client)
            await self._reconcile_and_escalate(client, fresh=True, force_publish=True)
            return lab_rec
        finally:
            async with self._science_build_lock:
                getattr(self, "_pending_lab_slots", set()).discard(next_slot)

    async def _claim_and_place_assembler(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        target_count: int,
        recipe_for_slot: Callable[[int], str] | None = None,
    ) -> dict[str, Any] | None:
        """Atomically claim the next open Assembler slot (< target_count), craft & place assembling-machine-1."""
        plan = self.state.layout_plan
        asm_targets = (
            [(float(p.x), float(p.y)) for p in plan.science.assembler_positions]
            if plan is not None
            else [(4.5 + i * 4.0, 21.5) for i in range(4)] + [(4.5 + i * 4.0, 25.5) for i in range(4)]
        )
        async with self._science_build_lock:
            used_slots = {int(a.get("slot", -1)) for a in self.state.assemblers}
            pending = getattr(self, "_pending_asm_slots", set())
            next_slot = next((i for i in range(target_count) if i not in used_slots and i not in pending), None)
            if next_slot is None:
                return None
            pending.add(next_slot)
            self._pending_asm_slots = pending

        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        try:
            st = await bot.get_state()
            if int((st.get("inventory") or {}).get("assembling-machine-1", 0)) < 1:
                await self._withdraw_plates_for_specialist(client, agent_id, {"iron-plate": 22, "copper-plate": 5})
                await craft_tree(bot, "assembling-machine-1", 1)
            target = asm_targets[next_slot] if next_slot < len(asm_targets) else asm_targets[-1]
            asm_rec = await self._place_science_building(client, agent_id, "assembling-machine-1", target)
            asm_rec["slot"] = next_slot
            async with self._science_build_lock:
                self.state.assemblers.append(asm_rec)
                self.state.assemblers.sort(key=lambda a: int(a.get("slot", 99)))
            if recipe_for_slot is not None and asm_rec.get("recipe") is None and not self.state.m6_recipes_applied:
                rec_name = recipe_for_slot(next_slot)
                ax, ay = asm_rec["pos"]
                await _move_to_resilient(client, agent_id, ax, ay, radius=4.5, timeout_s=20.0, thought=f"Setting {rec_name}", lock=lock)
                if asm_rec.get("recipe") is None and not self.state.m6_recipes_applied:
                    try:
                        await bot.set_recipe(recipe=rec_name, unit_number=int(asm_rec["unit_number"]), thought=_clip_thought(f"Set {rec_name}"))
                        asm_rec["recipe"] = rec_name
                    except FactorioApiError as exc:
                        if exc.code == "AGENT_PAUSED":
                            raise
            await self._refresh_electric_connectivity(client)
            await self._reconcile_and_escalate(client, fresh=True, force_publish=True)
            return asm_rec
        finally:
            async with self._science_build_lock:
                getattr(self, "_pending_asm_slots", set()).discard(next_slot)

    async def _power_upkeep_cycle(self, client: FactorioAgentClient, agent_id: str) -> None:
        """Keep boiler stocked AND collaborate on Science District (Labs in M4, Assemblers + Red/Green feeds in M5/M6)!"""
        if not self.state.power_site:
            await asyncio.sleep(1.0)
            return
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        boiler_unit = self.state.power_site.get("boiler_unit")
        if boiler_unit:
            with _suppress_non_pause(FactorioApiError):
                info = (await bot.inspect_entity(unit_number=int(boiler_unit)))["data"]
                fuel = sum(int(v) for v in ((info.get("inventories") or {}).get("fuel") or {}).values())
                if fuel < 5:
                    await self._get_coal_for_agent(client, agent_id, 15)
                    st_pcoal = await bot.get_state()
                    coal_refuel = min(10, int((st_pcoal.get("inventory") or {}).get("coal", 0)))
                    if coal_refuel > 0:
                        bx, by = self.state.power_site["boiler_pos"]
                        await _move_to_resilient(client, agent_id, bx, by, radius=4.5, timeout_s=25.0, thought="Refueling boiler", lock=lock)
                        await bot.insert_items("coal", count=coal_refuel, unit_number=int(boiler_unit), inventory="fuel", thought="Refueled boiler")

        # Collaborative boost in green_science: help science-1 & builder-1 on the Science District grid!
        if self.preset == "green_science":
            async with self._reconcile_lock:
                m4 = self.reconciler.get_node("M4_labs_and_automation")
                m5 = self.reconciler.get_node("M5_automated_red_and_green_unlock")
                m6 = self.reconciler.get_node("M6_automated_green_science_and_dual_lab")
                m4_st = m4.status if m4 else "PENDING"
                m5_st = m5.status if m5 else "PENDING"
                m6_st = m6.status if m6 else "PENDING"

            # 1. During M4: build Lab #2..#4 concurrently with science-1, and craft 5 Red Science once >= 2 Labs exist
            #    (or immediately if Lab #1 exists and Depot has 10-35 iron) so packs split across 2-4 Labs (120-240 kW)!
            if m4_st == "RUNNING":
                d_iron, d_copper = 0, 0
                if self.state.depot:
                    with _suppress_non_pause(FactorioApiError):
                        d_inv = ((await bot.inspect_entity(unit_number=int(self.state.depot["unit_number"])))["data"].get("inventories") or {}).get("chest") or {}
                        d_iron = int(d_inv.get("iron-plate", 0))
                        d_copper = int(d_inv.get("copper-plate", 0))
                if len(self.state.labs) >= 2 and not self.state.power_m4_packs_loaded and d_iron >= 10 and d_copper >= 5:
                    with _suppress_non_pause(Exception):
                        await self._withdraw_plates_for_specialist(client, agent_id, {"iron-plate": 10, "copper-plate": 5})
                        await craft_tree(bot, "automation-science-pack", 5)
                        await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")
                        with _suppress_non_pause(FactorioApiError):
                            await bot.set_research("automation", thought="Starting automation")
                        self.state.power_m4_packs_loaded = True
                    return
                if len(self.state.labs) < 4 and d_iron >= 36 and d_copper >= 15 and (len(self.state.labs) >= 1 or bool(getattr(self, "_pending_lab_slots", set())) or d_iron >= 72):
                    placed = await self._claim_and_place_lab(client, agent_id)
                    if placed is not None:
                        await _safe_message_agent(
                            client,
                            agent_id,
                            "science-1",
                            f"Assisted Science District: placed Lab #{len(self.state.labs)} on Grid #{self.state.electric_connectivity.get('lab_anchor')}!",
                            thought="Assisted Lab build",
                            state=self.state,
                        )
                        return
                if len(self.state.labs) == 1 and not self.state.power_m4_packs_loaded and d_iron >= 10 and d_copper >= 5:
                    with _suppress_non_pause(Exception):
                        await self._withdraw_plates_for_specialist(client, agent_id, {"iron-plate": 10, "copper-plate": 5})
                        await craft_tree(bot, "automation-science-pack", 5)
                        await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")
                        with _suppress_non_pause(FactorioApiError):
                            await bot.set_research("automation", thought="Starting automation")
                        self.state.power_m4_packs_loaded = True
                    return

            # 2. During M5: help builder-1 place up to 8 powered assemblers AND immediately feed Red Science assemblers!
            if m5_st == "RUNNING":
                if len(self.state.assemblers) < 8 and self.state.depot and not self.state.m6_recipes_applied:
                    d_iron, d_copper = 0, 0
                    with _suppress_non_pause(FactorioApiError):
                        d_inv = ((await bot.inspect_entity(unit_number=int(self.state.depot["unit_number"])))["data"].get("inventories") or {}).get("chest") or {}
                        d_iron = int(d_inv.get("iron-plate", 0))
                        d_copper = int(d_inv.get("copper-plate", 0))
                    if d_iron >= 22 and d_copper >= 5:
                        placed_a = await self._claim_and_place_assembler(
                            client,
                            agent_id,
                            8,
                            recipe_for_slot=lambda _s: "automation-science-pack",
                        )
                        if placed_a is not None:
                            return
                # Feed gears + copper-plate into Red Science assemblers (reserve 24 iron + 6 copper while < 8 assemblers so builder-1 NEVER starves!)
                red_asms = [a for a in list(self.state.assemblers) if a.get("recipe") == "automation-science-pack"]
                if red_asms:
                    reserve_m5 = {"iron-plate": 24, "copper-plate": 6} if len(self.state.assemblers) < 8 else None
                    with _suppress_non_pause(Exception):
                        await self._grab_available_plates(
                            client,
                            agent_id,
                            {"iron-plate": 36, "copper-plate": 18},
                            max_wait_s=4.0,
                            min_depot_reserve=reserve_m5,
                        )
                        st_p = await bot.get_state()
                        iron_p = int((st_p.get("inventory") or {}).get("iron-plate", 0))
                        if iron_p >= 8:
                            await bot.craft_item("iron-gear-wheel", count=min(14, iron_p // 2), timeout_s=25.0, thought="Crafting gears for Red")
                        for asm in red_asms:
                            await self._feed_assembler(client, agent_id, asm, {"iron-gear-wheel": 4, "copper-plate": 4})
                    return

            # 3. During M6: help builder-1 feed iron/copper/gears into Green Science chain (prioritize inserter & cable; never waste iron on excess belts!)
            if m6_st == "RUNNING" and self.state.m6_recipes_applied and len(self.state.assemblers) >= 6:
                with _suppress_non_pause(Exception):
                    await self._grab_available_plates(client, agent_id, {"iron-plate": 36, "copper-plate": 18}, max_wait_s=4.0)
                    st_p = await bot.get_state()
                    iron_p = int((st_p.get("inventory") or {}).get("iron-plate", 0))
                    if iron_p >= 12 and int((st_p.get("inventory") or {}).get("iron-gear-wheel", 0)) < 12:
                        await bot.craft_item("iron-gear-wheel", count=min(8, iron_p // 4), timeout_s=25.0, thought="Supplying M6 gears")
                    for asm in list(self.state.assemblers):
                        rec = asm.get("recipe")
                        if rec == "copper-cable":
                            await self._feed_assembler(client, agent_id, asm, {"copper-plate": 12})
                        elif rec == "inserter":
                            await self._feed_assembler(client, agent_id, asm, {"iron-plate": 12, "iron-gear-wheel": 12})
                return

        await bot.wait_ticks(ticks=180, timeout_s=15.0, thought="Monitoring steam grid")

    async def _place_science_building(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        name: str,
        target_pos: tuple[float, float],
        *,
        fallback_positions: Sequence[tuple[float, float]] = (),
    ) -> dict[str, Any]:
        """Place a 3x3 lab or assembling-machine-1 INSIDE Science District and guarantee steam-grid connectivity."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        plan = self.state.layout_plan
        candidates = [target_pos, *fallback_positions]
        # Add in-district offsets (prefer south/east/west inside Science District so we NEVER wander off the power grid!)
        tx0, ty0 = target_pos
        for ox, oy in ((0.0, 3.0), (3.0, 0.0), (-3.0, 0.0), (0.0, 4.0), (4.0, 0.0), (-4.0, 0.0), (4.0, 4.0), (-4.0, 4.0)):
            cx_c, cy_c = tx0 + ox, ty0 + oy
            if plan is not None:
                sa = plan.science.area
                if not (sa.left_top.x + 1.0 <= cx_c <= sa.right_bottom.x - 1.0 and sa.left_top.y + 1.0 <= cy_c <= sa.right_bottom.y - 1.0):
                    continue
            candidates.append((cx_c, cy_c))
        # Final unconstrained fallback only if every in-district slot was blocked
        for ox, oy in ((0.0, 4.0), (4.0, 0.0), (-4.0, 0.0), (0.0, -4.0)):
            candidates.append((tx0 + ox, ty0 + oy))

        placed_unit: int | None = None
        placed_pos: tuple[float, float] | None = None
        for cx, cy in candidates:
            sx, sy = math.floor(cx) + 0.5, math.floor(cy) + 0.5
            chk = (await bot.check_placement(name, sx, sy))["data"]
            if not chk.get("can_place"):
                await _clear_obstacles_at(client, agent_id, sx, sy, radius=3.0, max_clears=3, lock=lock)
                chk = (await bot.check_placement(name, sx, sy))["data"]
            if not chk.get("can_place"):
                continue
            # Stand strictly outside the 3x3 building footprint (3.0 tiles south) so bot NEVER places a Lab/Assembler on itself!
            await _move_to_resilient(client, agent_id, sx, sy + 3.0, radius=1.5, timeout_s=30.0, thought=f"Placing {name}", lock=lock)
            try:
                res = (await bot.place_entity(name, sx, sy, thought=f"Placed {name}"))["data"]
                placed_unit = int(res["unit_number"])
                placed_pos = (sx, sy)
                break
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise
                continue

        if placed_unit is None or placed_pos is None:
            raise RuntimeError(f"{agent_id}: failed to place {name} near {target_pos}")

        # Guarantee electric_network_id matches steam_engine: if disconnected, bridge from nearest Grid #1 pole!
        # Non-fatal post-placement check so an AGENT_PAUSED here never orphans the already-placed building before caller tracks it.
        se_net = self.state.electric_connectivity.get("steam_engine")
        with contextlib.suppress(FactorioApiError):
            info = (await bot.inspect_entity(unit_number=placed_unit))["data"]
            cur_net = info.get("electric_network_id")
            if se_net is not None and cur_net != se_net:
                px, py = placed_pos
                trunk_poles = list((self.state.power_site or {}).get("trunk_poles") or [])
                nearest_pole_pos: tuple[float, float] | None = None
                if trunk_poles:
                    nearest_pole = min(trunk_poles, key=lambda p: math.hypot(p["pos"][0] - px, p["pos"][1] - py))
                    nearest_pole_pos = nearest_pole["pos"]
                if nearest_pole_pos is not None:
                    # Target a clear pole tile 2 tiles adjacent to the building and bridge from nearest_pole_pos!
                    for pdx, pdy in ((0.0, 2.0), (2.0, 0.0), (-2.0, 0.0), (0.0, -2.0)):
                        goal_p = Position(x=px + pdx, y=py + pdy)
                        pts = compute_pole_trunk(Position(x=nearest_pole_pos[0], y=nearest_pole_pos[1]), goal_p, max_hop=6.2)
                        prev_b = nearest_pole_pos
                        for bp in pts[1:]:
                            res_p = await self._place_pole_at(client, agent_id, bp.x, bp.y, prev_pos=prev_b)
                            if res_p is not None:
                                prev_b = res_p[1]
                                if self.state.power_site is not None:
                                    self.state.power_site.setdefault("trunk_poles", []).append({"unit_number": res_p[0], "pos": res_p[1]})
                        info2 = (await bot.inspect_entity(unit_number=placed_unit))["data"]
                        if info2.get("electric_network_id") == se_net:
                            break
                else:
                    for pdx, pdy in ((2.0, 0.0), (-2.0, 0.0), (0.0, 2.0), (0.0, -2.0)):
                        res_p = await self._place_pole_at(client, agent_id, px + pdx, py + pdy)
                        if res_p is not None:
                            break
        return {"unit_number": placed_unit, "pos": placed_pos, "name": name, "recipe": None}

    async def _run_labs_and_automation_m4(self, client: FactorioAgentClient, agent_id: str) -> None:
        """M4_labs_and_automation (green_science): build 4 powered Labs (collaborating with power-1), complete automation."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)

        await _wait_if_paused(client, agent_id, self._stop_event)
        await bot.say("Science engineer online — building 4 powered Labs & Automation!", thought="Starting M4 Labs")

        # 1. Build Lab #1 + craft 5 automation-science-pack (power-1 builds Lab #2 + 5 packs so 2+ Labs research in parallel!)
        if len(self.state.labs) < 1:
            lab1 = await self._claim_and_place_lab(client, agent_id)
            if lab1 is not None:
                await self._withdraw_plates_for_specialist(client, agent_id, {"iron-plate": 10, "copper-plate": 5})
                await craft_tree(bot, "automation-science-pack", 5)
                await _move_to_resilient(client, agent_id, lab1["pos"][0], lab1["pos"][1], radius=4.5, timeout_s=25.0, thought="Loading Lab #1", lock=lock)
                await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")
                with _suppress_non_pause(FactorioApiError):
                    await bot.set_research("automation", thought="Researching Automation")
                await _safe_message_agent(
                    client,
                    agent_id,
                    "coord-1",
                    f"Lab #1 powered on Grid #{self.state.electric_connectivity.get('lab_anchor')} & automation research started! Scaling to 4 Labs.",
                    thought="Lab #1 researching",
                    state=self.state,
                )

        # 2. Build remaining Labs until all 4 Lab slots are placed or actively claimed by power-1!
        while len(self.state.labs) < 4 and not self._stop_event.is_set():
            await _wait_if_paused(client, agent_id, self._stop_event)
            placed = await self._claim_and_place_lab(client, agent_id)
            if placed is None:
                # All remaining Lab slots are currently being built by power-1 — proceed immediately to finish Red Science!
                break

        # 3. Ensure enough Red Science is loaded across all Labs and wait for all 4 Labs + `automation` to finish!
        deadline = time.monotonic() + 180.0
        topup_done = False
        while not self._stop_event.is_set() and time.monotonic() < deadline:
            await _wait_if_paused(client, agent_id, self._stop_event)
            tel = await self._reconcile_and_escalate(client, fresh=True)
            completed = (tel.get("research") or {}).get("completed_technologies") or []
            if "automation" in completed and len(self.state.labs) >= 4:
                break
            cur_res = (tel.get("research") or {}).get("current_research")
            if cur_res != "automation" and "automation" not in completed:
                with _suppress_non_pause(FactorioApiError):
                    await bot.set_research("automation", thought="Researching Automation")
            # Check Lab pack distribution: rebalance from full Labs into empty Labs so all 2-4 Labs research concurrently (120-240 kW)!
            if "automation" not in completed and self.state.labs:
                lab_counts: list[tuple[int, dict[str, Any]]] = []
                for lab in list(self.state.labs):
                    cnt = 0
                    with _suppress_non_pause(FactorioApiError):
                        info = (await bot.inspect_entity(unit_number=int(lab["unit_number"])))["data"]
                        cnt = int(((info.get("inventories") or {}).get("input") or {}).get("automation-science-pack", 0))
                    lab_counts.append((cnt, lab))
                lab_packs = sum(c for c, _ in lab_counts)
                empty_labs = [lab for c, lab in lab_counts if c == 0]
                full_labs = [(c, lab) for c, lab in lab_counts if c >= 2]
                if empty_labs and full_labs:
                    full_labs.sort(key=lambda pair: pair[0], reverse=True)
                    src_cnt, src_lab = full_labs[0]
                    move_qty = min(src_cnt - 1, len(empty_labs))
                    if move_qty > 0:
                        with _suppress_non_pause(FactorioApiError):
                            sx, sy = src_lab["pos"]
                            await _move_to_resilient(client, agent_id, sx, sy, radius=4.5, timeout_s=15.0, thought="Rebalancing Labs", lock=lock)
                            await bot.take_items("automation-science-pack", count=move_qty, unit_number=int(src_lab["unit_number"]), inventory="input", thought="Splitting Red packs")
                            await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")
                res_prog = float((tel.get("research") or {}).get("research_progress") or 0.0)
                if not topup_done and lab_packs == 0 and res_prog < 0.95:
                    need_packs = max(2, min(6, int(math.ceil((1.0 - res_prog) * 10.0)) + 1))
                    with _suppress_non_pause(Exception):
                        await self._withdraw_plates_for_specialist(
                            client,
                            agent_id,
                            {"iron-plate": need_packs * 2, "copper-plate": need_packs},
                        )
                        await craft_tree(bot, "automation-science-pack", need_packs)
                        await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")
                        topup_done = True
            # If power-1 didn't finish slot #4 (e.g. withdrew coal), claim any open slot now!
            if len(self.state.labs) < 4:
                await self._claim_and_place_lab(client, agent_id)
            await bot.wait_ticks(ticks=90, timeout_s=10.0, thought="Completing automation")

        await bot.say("4x Labs online & Automation technology COMPLETE!", thought="Automation complete!")
        await _safe_message_agent(
            client,
            agent_id,
            "coord-1",
            "4x Labs powered & automation unlocked! Ready for builder-1 8-assembler line.",
            thought="Automation unlocked",
            state=self.state,
        )
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _distribute_packs_to_labs(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        pack_name: str,
    ) -> int:
        """Distribute held science packs evenly across all placed Labs (prioritizing empty Labs first!) so all 4 consume concurrently."""
        if not self.state.labs:
            return 0
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        st = await bot.get_state()
        held = int((st.get("inventory") or {}).get(pack_name, 0))
        if held <= 0:
            return 0
        # Sort Labs by fewest existing `pack_name` in input inventory so empty Labs ALWAYS get loaded first!
        lab_loads: list[tuple[int, dict[str, Any]]] = []
        for lab in list(self.state.labs):
            cur_cnt = 0
            with _suppress_non_pause(FactorioApiError):
                info = (await bot.inspect_entity(unit_number=int(lab["unit_number"])))["data"]
                cur_cnt = int(((info.get("inventories") or {}).get("input") or {}).get(pack_name, 0))
            lab_loads.append((cur_cnt, lab))
        lab_loads.sort(key=lambda pair: pair[0])
        ordered_labs = [lab for _, lab in lab_loads]

        inserted_total = 0
        per_lab = max(1, math.ceil(held / len(ordered_labs)))
        cur_p = st.get("position") or {}
        cur_x, cur_y = float(cur_p.get("x", 0.0)), float(cur_p.get("y", 0.0))
        for lab in ordered_labs:
            if held <= 0:
                break
            amt = min(per_lab, held)
            lx, ly = lab["pos"]
            lunit = int(lab["unit_number"])
            if math.hypot(cur_x - lx, cur_y - ly) > 8.5:
                await _move_to_resilient(client, agent_id, lx, ly, radius=4.5, timeout_s=20.0, thought="Moving to Labs", lock=lock)
                cur_x, cur_y = lx, ly
            try:
                await bot.insert_items(pack_name, count=amt, unit_number=lunit, inventory="input", thought=f"Loading {pack_name}")
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise
                if exc.code == "OUT_OF_REACH":
                    await _move_to_resilient(client, agent_id, lx, ly, radius=4.5, timeout_s=20.0, thought="Moving to Labs", lock=lock)
                    cur_x, cur_y = lx, ly
                    with _suppress_non_pause(FactorioApiError):
                        await bot.insert_items(pack_name, count=amt, unit_number=lunit, inventory="input", thought=f"Loading {pack_name}")
                else:
                    continue
            held -= amt
            inserted_total += amt
        return inserted_total

    async def _science_support_cycle(self, client: FactorioAgentClient, agent_id: str) -> None:
        """Continuous science-1 helper during M5 & M6: feeds Red Science assemblers and loads machine-crafted Red/Green into 4 Labs."""
        bot = client.agent(agent_id)
        tel = await client.get_telemetry(fresh=True)
        research = tel.get("research") or {}
        completed = set(research.get("completed_technologies") or [])
        cur_research = research.get("current_research")

        # Phase M5: research logistic-science-pack (75 Red Science on 4 Labs = ~94s) using 100% machine-crafted Red Science!
        if "logistic-science-pack" not in completed:
            if cur_research != "logistic-science-pack":
                with _suppress_non_pause(FactorioApiError):
                    await bot.set_research("logistic-science-pack", thought="Researching Green Science")
                    await _safe_message_agent(
                        client,
                        agent_id,
                        "coord-1",
                        "Started logistic-science-pack research across 4 powered Labs!",
                        thought="Researching Green Science",
                        state=self.state,
                    )
            # 1. During M5: let builder-1 & power-1 build all 8 assemblers while science-1 IMMEDIATELY feeds gears + copper
            #    into placed Red Science assemblers (reserving 24 iron + 6 copper until 8 assemblers exist so builder-1 NEVER starves!)
            red_asms = [a for a in list(self.state.assemblers) if a.get("recipe") == "automation-science-pack"]
            if red_asms:
                reserve_sci = {"iron-plate": 24, "copper-plate": 8} if len(self.state.assemblers) < 6 else None
                with _suppress_non_pause(Exception):
                    await self._grab_available_plates(
                        client,
                        agent_id,
                        {"iron-plate": 36, "copper-plate": 18},
                        max_wait_s=4.0,
                        min_depot_reserve=reserve_sci,
                    )
                    st_s = await bot.get_state()
                    iron_s = int((st_s.get("inventory") or {}).get("iron-plate", 0))
                    if iron_s >= 8:
                        await bot.craft_item("iron-gear-wheel", count=min(16, iron_s // 2), timeout_s=25.0, thought="Gears for Red assemblers")
                    for asm in reversed(red_asms):
                        await self._feed_assembler(client, agent_id, asm, {"iron-gear-wheel": 4, "copper-plate": 4})
                for asm in red_asms:
                    await self._collect_assembler_output(client, agent_id, asm, "automation-science-pack", 50)
                await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")
            else:
                await bot.wait_ticks(ticks=60, timeout_s=8.0, thought="Waiting for assemblers")
            await self._reconcile_and_escalate(client, fresh=True)
            return

        # Phase M6: logistic-science-pack unlocked! Collect assembler-crafted Green + Red Science & drive dual-pack landfill!
        for asm in list(self.state.assemblers):
            rec = asm.get("recipe")
            if rec in ("logistic-science-pack", "automation-science-pack"):
                taken = await self._collect_assembler_output(client, agent_id, asm, str(rec), 50)
                if rec == "logistic-science-pack" and taken > 0:
                    self.state.assembler_crafted_green_science += taken

        loaded_red = await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")
        loaded_green = await self._distribute_packs_to_labs(client, agent_id, "logistic-science-pack")

        if cur_research != "landfill":
            with _suppress_non_pause(FactorioApiError):
                await bot.set_research("landfill", thought="Starting dual-pack landfill")
                await _safe_message_agent(
                    client,
                    agent_id,
                    "coord-1",
                    "logistic-science-pack unlocked! Dual-pack landfill research active on 4 powered Labs.",
                    thought="Landfill research active",
                    state=self.state,
                )
        if loaded_green > 0 or loaded_red > 0:
            await self._reconcile_and_escalate(client, fresh=True)
        await bot.wait_ticks(ticks=90, timeout_s=10.0, thought="Dual-pack lab research")

    async def _ensure_assemblers_built(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        recipe_slots: Sequence[str],
    ) -> None:
        """Build/configure powered assembling-machine-1s on plan.science.assembler_positions matching `recipe_slots`."""
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)

        # Build any missing assemblers up to len(recipe_slots) (power-1 may also claim slots concurrently!)
        while len(self.state.assemblers) < len(recipe_slots) and not self._stop_event.is_set():
            await _wait_if_paused(client, agent_id, self._stop_event)
            placed = await self._claim_and_place_assembler(
                client,
                agent_id,
                len(recipe_slots),
                recipe_for_slot=lambda s: recipe_slots[s] if s < len(recipe_slots) else recipe_slots[-1],
            )
            if placed is None:
                await asyncio.sleep(0.5)

        # Configure recipes on every assembler slot
        for idx, wanted_recipe in enumerate(recipe_slots):
            if idx >= len(self.state.assemblers):
                break
            asm = self.state.assemblers[idx]
            if asm.get("recipe") == wanted_recipe:
                continue
            ax, ay = asm["pos"]
            aunit = int(asm["unit_number"])
            await _move_to_resilient(client, agent_id, ax, ay, radius=4.5, timeout_s=20.0, thought=f"Setting {wanted_recipe}", lock=lock)
            try:
                await bot.set_recipe(recipe=wanted_recipe, unit_number=aunit, thought=_clip_thought(f"Set {wanted_recipe}"))
                asm["recipe"] = wanted_recipe
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise

        await self._refresh_electric_connectivity(client)

    async def _feed_assembler(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        asm: Mapping[str, Any],
        items: Mapping[str, int],
    ) -> None:
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        ax, ay = asm["pos"]
        aunit = int(asm["unit_number"])
        for iname, qty in items.items():
            if qty <= 0:
                continue
            st = await bot.get_state()
            have = int((st.get("inventory") or {}).get(iname, 0))
            amt = min(qty, have)
            if amt <= 0:
                continue
            try:
                await bot.insert_items(iname, count=amt, unit_number=aunit, inventory="input", thought=_clip_thought(f"Feed {iname}"))
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    raise
                if exc.code == "OUT_OF_REACH":
                    await _move_to_resilient(client, agent_id, ax, ay, radius=4.5, timeout_s=20.0, lock=lock)
                    with _suppress_non_pause(FactorioApiError):
                        await bot.insert_items(iname, count=amt, unit_number=aunit, inventory="input", thought=_clip_thought(f"Feed {iname}"))

    async def _collect_assembler_output(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        asm: Mapping[str, Any],
        item_name: str,
        count: int = 50,
    ) -> int:
        bot = client.agent(agent_id)
        lock = self._agent_lock(agent_id)
        ax, ay = asm["pos"]
        aunit = int(asm["unit_number"])
        avail = 0
        with _suppress_non_pause(FactorioApiError):
            info = (await bot.inspect_entity(unit_number=aunit))["data"]
            avail = int(((info.get("inventories") or {}).get("output") or {}).get(item_name, 0))
        if avail <= 0:
            return 0
        try:
            res = await bot.take_items(item_name, count=min(count, avail), unit_number=aunit, inventory="output", thought=_clip_thought(f"Take {item_name}"))
            return int((res.get("data") or {}).get("taken") or 0)
        except FactorioApiError as exc:
            if exc.code == "AGENT_PAUSED":
                raise
            if exc.code == "OUT_OF_REACH":
                await _move_to_resilient(client, agent_id, ax, ay, radius=4.5, timeout_s=20.0, lock=lock)
                with _suppress_non_pause(FactorioApiError):
                    res = await bot.take_items(item_name, count=min(count, avail), unit_number=aunit, inventory="output", thought=_clip_thought(f"Take {item_name}"))
                    return int((res.get("data") or {}).get("taken") or 0)
        return 0

    async def _run_automated_red_and_green_unlock_m5(self, client: FactorioAgentClient, agent_id: str) -> None:
        """M5 (builder-1): build 8 powered Red Science assemblers (48/min -> 85 in 106s!) while 4 Labs unlock logistic-science-pack."""
        bot = client.agent(agent_id)
        await _wait_if_paused(client, agent_id, self._stop_event)
        await bot.say("Builder online — deploying 8x powered Red Science assemblers!", thought="Starting M5 Assemblers")

        # 6-8 powered assemblers ALL crafting automation-science-pack -> 36-48 machine-crafted Red/min!
        # Build first 2 immediately, scale synchronously to 6 (all inside planned Science pole grid!),
        # and let power-1 opportunistically add #7/#8 while builder-1 IMMEDIATELY saturates all Red Science assemblers!
        m5_recipes = ["automation-science-pack"] * 8
        await self._ensure_assemblers_built(client, agent_id, m5_recipes[:2])
        await _safe_message_agent(
            client,
            agent_id,
            "science-1",
            "Red Science assemblers powered on Science District grid!",
            thought="Notified science-1",
            state=self.state,
        )
        await _safe_message_agent(
            client,
            agent_id,
            "coord-1",
            f"First 2 powered assemblers online (Grid #{self.state.electric_connectivity.get('assembler_anchor')}); scaling to 6+ with power-1!",
            thought="Reported assemblers online",
            state=self.state,
        )
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

        # Scale synchronously to 6 powered assemblers (power-1 builds concurrently & may add #7/#8!)
        await self._ensure_assemblers_built(client, agent_id, m5_recipes[:6])
        await _safe_message_agent(
            client,
            agent_id,
            "coord-1",
            f"{len(self.state.assemblers)}x powered assembling-machine-1 online (Red Science line active)!",
            thought="6+ assemblers online",
            state=self.state,
        )
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

        # Saturate all 8 Red Science assemblers until >= 85 machine-crafted Red Science & logistic-science-pack unlocked!
        base_red = int(self.reconciler.production_baseline.get("automation-science-pack", 0))
        deadline = time.monotonic() + 360.0
        while not self._stop_event.is_set() and time.monotonic() < deadline:
            await _wait_if_paused(client, agent_id, self._stop_event)
            tel = await self._reconcile_and_escalate(client, fresh=True)
            completed = set((tel.get("research") or {}).get("completed_technologies") or [])
            prod = (tel.get("production") or {}).get("items_produced_total") or {}
            delta_red = max(0, int(prod.get("automation-science-pack", 0)) - base_red)
            if "logistic-science-pack" in completed and delta_red >= 85:
                break

            with _suppress_non_pause(Exception):
                await self._grab_available_plates(client, agent_id, {"iron-plate": 48, "copper-plate": 24}, max_wait_s=4.0)

            # Fast-craft iron-gear-wheel (0.5s each -> 16 gears in 8s) to keep all 8 Red assemblers 100% saturated!
            st_b = await bot.get_state()
            inv_b = st_b.get("inventory") or {}
            iron_b = int(inv_b.get("iron-plate", 0))
            if int(inv_b.get("iron-gear-wheel", 0)) < 32 and iron_b >= 8:
                with _suppress_non_pause(Exception):
                    await bot.craft_item("iron-gear-wheel", count=min(16, iron_b // 2), timeout_s=25.0, thought="Supplying Red gears")

            for asm in self.state.assemblers[:8]:
                await self._feed_assembler(client, agent_id, asm, {"copper-plate": 4, "iron-gear-wheel": 4})

            # Collect finished machine-crafted Red Science and distribute across all 4 powered Labs!
            for asm in self.state.assemblers[:8]:
                await self._collect_assembler_output(client, agent_id, asm, "automation-science-pack", 20)
            await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")

            await bot.wait_ticks(ticks=75, timeout_s=10.0, thought="Automating Red Science")

        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _run_automated_green_science_m6(self, client: FactorioAgentClient, agent_id: str) -> None:
        """M6 (builder-1): retask 8 powered assemblers across all 6 recipes + 3x Green Science (12 packs in 48s!), verify dual-pack landfill."""
        bot = client.agent(agent_id)
        await _wait_if_paused(client, agent_id, self._stop_event)
        await bot.say("Green Science unlocked! Switching 8x assemblers to full Red & Green lines!", thought="Starting M6 Green Science")

        # 7-8 powered assemblers covering ALL 6 required recipes + 2-3 parallel logistic-science-pack assemblers (10-15 Green/min)!
        m6_target = max(7, min(8, len(self.state.assemblers)))
        m6_recipes = [
            "copper-cable",
            "electronic-circuit",
            "transport-belt",
            "inserter",
            "automation-science-pack",
            "logistic-science-pack",
            "logistic-science-pack",
            "logistic-science-pack",
        ][:m6_target]
        await self._ensure_assemblers_built(client, agent_id, m6_recipes)
        self.state.m6_recipes_applied = True
        await _safe_message_agent(
            client,
            agent_id,
            "science-1",
            "8x powered assemblers configured for Red + Green Science (3x logistic-science-pack)! Feeds active.",
            thought="Green assemblers online",
            state=self.state,
        )
        await _safe_message_agent(
            client,
            agent_id,
            "coord-1",
            "M6 Green Science line live: copper-cable, circuit, belt, inserter, Red & 3x Green assemblers!",
            thought="Reported M6 line online",
            state=self.state,
        )
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

        base_green = int(self.reconciler.production_baseline.get("logistic-science-pack", 0))
        deadline = time.monotonic() + 300.0
        while not self._stop_event.is_set() and time.monotonic() < deadline:
            await _wait_if_paused(client, agent_id, self._stop_event)
            tel = await self._reconcile_and_escalate(client, fresh=True)
            prod = (tel.get("production") or {}).get("items_produced_total") or {}
            delta_green = max(0, int(prod.get("logistic-science-pack", 0)) - base_green)
            research = tel.get("research") or {}
            cur_res = research.get("current_research")
            res_prog = float(research.get("research_progress") or 0.0)
            completed_techs = set(research.get("completed_technologies") or [])

            asms_by_recipe: dict[str, list[dict[str, Any]]] = {}
            for asm in list(self.state.assemblers):
                rec = str(asm.get("recipe") or "")
                if rec:
                    asms_by_recipe.setdefault(rec, []).append(asm)
            cable_asms = asms_by_recipe.get("copper-cable", [])
            circuit_asms = asms_by_recipe.get("electronic-circuit", [])
            belt_asms = asms_by_recipe.get("transport-belt", [])
            inserter_asms = asms_by_recipe.get("inserter", [])
            red_asms = asms_by_recipe.get("automation-science-pack", [])
            green_slots = asms_by_recipe.get("logistic-science-pack", [])

            if delta_green >= 10 and self.state.assembler_crafted_green_science < 10:
                drained_green = 0
                for ga in green_slots:
                    taken_g = await self._collect_assembler_output(client, agent_id, ga, "logistic-science-pack", 20)
                    self.state.assembler_crafted_green_science += taken_g
                    drained_green += taken_g
                if drained_green > 0:
                    await self._distribute_packs_to_labs(client, agent_id, "logistic-science-pack")

            if (
                delta_green >= 10
                and self.state.assembler_crafted_green_science >= 10
                and ((cur_res == "landfill" and res_prog > 0.0) or "landfill" in completed_techs)
                and self.state.power_watts_peak >= 150_000.0
            ):
                for ga in green_slots:
                    taken_g = await self._collect_assembler_output(client, agent_id, ga, "logistic-science-pack", 20)
                    self.state.assembler_crafted_green_science += taken_g
                self.state.dual_lab_verified = True
                async with self._reconcile_lock:
                    m6 = self.reconciler.get_node("M6_automated_green_science_and_dual_lab")
                    if m6 is not None:
                        for sub in m6.done_rule.sub_rules:
                            if sub.kind == "manual":
                                sub.min_value = 1.0
                await bot.say(
                    f"Green Science ({delta_green}) & dual-pack landfill research ({res_prog * 100:.1f}%) VERIFIED! Peak {self.state.power_watts_peak / 1000:.0f} kW!",
                    thought="Red & Green verified!",
                )
                await _safe_message_agent(
                    client,
                    agent_id,
                    "coord-1",
                    f"M6 COMPLETE: {delta_green} assembler-crafted Green Science, landfill {res_prog * 100:.1f}%, peak {self.state.power_watts_peak / 1000:.0f} kW!",
                    thought="Reported M6 complete",
                    state=self.state,
                )
                break

            # Pull raw iron & copper plates from Shared Depot (non-blocking) to drive the 8-assembler chain!
            with _suppress_non_pause(Exception):
                await self._grab_available_plates(client, agent_id, {"iron-plate": 48, "copper-plate": 24}, max_wait_s=4.0)

            # Craft iron-gear-wheel (0.5s each) while ALWAYS keeping at least half of held iron-plate raw for circuits/belts/inserters!
            st_b = await bot.get_state()
            inv_b = st_b.get("inventory") or {}
            iron_b = int(inv_b.get("iron-plate", 0))
            gears_b = int(inv_b.get("iron-gear-wheel", 0))
            belts_b = int(inv_b.get("transport-belt", 0))
            if gears_b < 16 and iron_b >= 8:
                with _suppress_non_pause(Exception):
                    await bot.craft_item("iron-gear-wheel", count=min(12, iron_b // 4), timeout_s=25.0, thought="Supplying gears")

            # Feed upstream assemblers strictly by configured recipe without starving inserter_asms of gears
            for asm in cable_asms:
                await self._feed_assembler(client, agent_id, asm, {"copper-plate": 24})
            if belts_b < 16:
                for asm in belt_asms:
                    await self._feed_assembler(client, agent_id, asm, {"iron-plate": 6, "iron-gear-wheel": 6})
            st_pre_red = await bot.get_state()
            if int((st_pre_red.get("inventory") or {}).get("iron-gear-wheel", 0)) >= 12:
                for asm in red_asms:
                    await self._feed_assembler(client, agent_id, asm, {"copper-plate": 4, "iron-gear-wheel": 4})
            if cable_asms or (belt_asms and belts_b < 16):
                await bot.wait_ticks(ticks=75, timeout_s=8.0, thought="Producing cable & belts")
            for asm in cable_asms:
                await self._collect_assembler_output(client, agent_id, asm, "copper-cable", 60)
            for asm in belt_asms:
                await self._collect_assembler_output(client, agent_id, asm, "transport-belt", 40)

            if circuit_asms:
                st_cir = await bot.get_state()
                inv_cir = st_cir.get("inventory") or {}
                cir_have = int(inv_cir.get("electronic-circuit", 0))
                if cir_have < 14:
                    # Keep at least half of held raw iron-plate for inserter_asms!
                    iron_for_cir = min(8, max(2, int(inv_cir.get("iron-plate", 0)) // 2))
                    for asm in circuit_asms:
                        await self._feed_assembler(
                            client,
                            agent_id,
                            asm,
                            {"iron-plate": iron_for_cir, "copper-cable": 24},
                        )
                    await bot.wait_ticks(ticks=75, timeout_s=8.0, thought="Producing circuits")
                for asm in circuit_asms:
                    await self._collect_assembler_output(client, agent_id, asm, "electronic-circuit", 30)

            if inserter_asms:
                st_ins = await bot.get_state()
                inv_ins = st_ins.get("inventory") or {}
                if int(inv_ins.get("iron-gear-wheel", 0)) < 12 and int(inv_ins.get("iron-plate", 0)) >= 8:
                    with _suppress_non_pause(Exception):
                        await bot.craft_item(
                            "iron-gear-wheel",
                            count=min(10, int(inv_ins.get("iron-plate", 0)) // 4),
                            timeout_s=25.0,
                            thought="Gears for inserters",
                        )
                for asm in inserter_asms:
                    await self._feed_assembler(
                        client,
                        agent_id,
                        asm,
                        {"electronic-circuit": 16, "iron-gear-wheel": 16, "iron-plate": 16},
                    )
                await bot.wait_ticks(ticks=90, timeout_s=8.0, thought="Producing inserters")
                for asm in inserter_asms:
                    await self._collect_assembler_output(client, agent_id, asm, "inserter", 30)

            # Feed ALL Green Science assemblers evenly with machine-crafted inserters & belts!
            st_g = await bot.get_state()
            inv_g = st_g.get("inventory") or {}
            ins_have = int(inv_g.get("inserter", 0))
            belt_have = int(inv_g.get("transport-belt", 0))
            pairs = min(ins_have, belt_have)
            if pairs > 0 and green_slots:
                per_g = max(1, math.ceil(pairs / len(green_slots)))
                rem_p = pairs
                for ga in green_slots:
                    if rem_p <= 0:
                        break
                    amt = min(per_g, rem_p)
                    await self._feed_assembler(client, agent_id, ga, {"inserter": amt, "transport-belt": amt})
                    rem_p -= amt

            # Collect finished Red & Green Science packs from powered assemblers and load into the 4 Labs!
            for ga in green_slots:
                taken_g = await self._collect_assembler_output(client, agent_id, ga, "logistic-science-pack", 20)
                self.state.assembler_crafted_green_science += taken_g
            for asm in red_asms:
                await self._collect_assembler_output(client, agent_id, asm, "automation-science-pack", 20)

            await self._distribute_packs_to_labs(client, agent_id, "automation-science-pack")
            await self._distribute_packs_to_labs(client, agent_id, "logistic-science-pack")
            if cur_res != "landfill":
                with _suppress_non_pause(FactorioApiError):
                    await bot.set_research("landfill", thought="Researching landfill")

            await bot.wait_ticks(ticks=75, timeout_s=10.0, thought="Automating Green Science")

        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

    async def _count_furnaces_on_ore(self, client: FactorioAgentClient) -> int:
        """Live ground-truth check: count how many placed stone-furnaces overlap any resource tile."""
        furnace_positions: list[tuple[float, float]] = []
        seen_units: set[int] = set()
        for site in self.state.sites.values():
            fu = site.get("furnace_unit")
            fp = site.get("furnace_pos")
            if fu and fp and int(fu) not in seen_units:
                seen_units.add(int(fu))
                furnace_positions.append((float(fp[0]), float(fp[1])))
            for ef in site.get("extra_furnaces") or []:
                eu = ef.get("unit_number")
                ep = ef.get("pos")
                if eu and ep and int(eu) not in seen_units:
                    seen_units.add(int(eu))
                    furnace_positions.append((float(ep[0]), float(ep[1])))

        candidates: list[str] = []
        for aid in (
            "coord-1",
            "scout-1",
            "power-1",
            "iron-1",
            "copper-1",
            *sorted(self.state.spawned_specialists),
        ):
            if aid not in candidates:
                candidates.append(aid)

        scanner_idx = 0

        async def _scan_with_unpaused(**scan_kwargs: Any) -> dict[str, Any] | None:
            nonlocal scanner_idx
            while scanner_idx < len(candidates):
                aid = candidates[scanner_idx]
                try:
                    return (await client.scan_entities(aid, **scan_kwargs))["data"]
                except FactorioApiError as exc:
                    if exc.code in ("AGENT_PAUSED", "AGENT_NOT_FOUND"):
                        scanner_idx += 1
                        continue
                    return None
            return None

        # Also scan player-force stone-furnaces around known patches to be 100% comprehensive
        for patch in self.state.patches.values():
            ctr = patch.get("center") or {}
            if "x" not in ctr or "y" not in ctr:
                continue
            res = await _scan_with_unpaused(
                radius=40.0,
                name="stone-furnace",
                force="player",
                x=float(ctr["x"]),
                y=float(ctr["y"]),
                limit=50,
            )
            if res is None:
                continue
            for ent in res.get("entities") or []:
                u = ent.get("unit_number")
                epos = ent.get("position") or {}
                if u and int(u) not in seen_units and "x" in epos and "y" in epos:
                    seen_units.add(int(u))
                    furnace_positions.append((float(epos["x"]), float(epos["y"])))

        on_ore = 0
        for fx, fy in furnace_positions:
            res = await _scan_with_unpaused(
                radius=2.2,
                type="resource",
                x=fx,
                y=fy,
                limit=15,
            )
            if res is None:
                continue
            overlaps = any(
                abs(float((e.get("position") or {}).get("x", 999.0)) - fx) < 1.5
                and abs(float((e.get("position") or {}).get("y", 999.0)) - fy) < 1.5
                for e in (res.get("entities") or [])
            )
            if overlaps:
                on_ore += 1
        return on_ore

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
        with _suppress_non_pause(FactorioApiError):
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
        with _suppress_non_pause(FactorioApiError):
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
            m1 = self.reconciler.get_node("M1_iron_smelt") or self.reconciler.get_node("M1a_iron_bootstrap")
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
                if self.preset == "green_science" and self.state.depot is not None:
                    await _wait_if_paused(client, agent_id, self._stop_event)
                    if self._stop_event.is_set():
                        break
                    # Continuous specialist background loops in pipelined green_science mode!
                    if agent_id == "scout-1":
                        try:
                            await self._run_scout_coal_logistics(client)
                        except FactorioApiError as exc:
                            await asyncio.sleep(0.75 if exc.code == "AGENT_PAUSED" else 0.5)
                        except RuntimeError:
                            await asyncio.sleep(0.5)
                        continue
                    if agent_id == self.state.iron_agent_id and self.state.sites.get(agent_id):
                        # Feed Shared Depot FIRST until power-1 has withdrawn its iron (eliminates M3 starvation!),
                        # then execute AT MOST 2 fast Depot-stone waves straight to 8 furnaces + 8 drills (~125-135 Fe/min by t=225s!)
                        if not self.state.iron_scaled and self.state.power_iron_withdrawn and self.state.iron_scale_attempts < 2:
                            ir_site = self.state.sites[agent_id]
                            ir_f = 1 + len(ir_site.get("extra_furnaces") or [])
                            ir_d = 1 + len(ir_site.get("extra_drills") or [])
                            wave_target_d = 8
                            can_scale_ir = ir_f < 8
                            if not can_scale_ir and ir_d < wave_target_d:
                                avail_fe = 0
                                try:
                                    with _suppress_non_pause(FactorioApiError):
                                        st_fe = await client.agent(agent_id).get_state()
                                        avail_fe += int((st_fe.get("inventory") or {}).get("iron-plate", 0))
                                        f_all = [int(ir_site["furnace_unit"])] + [int(ef["unit_number"]) for ef in ir_site.get("extra_furnaces") or []]
                                        for fu in f_all:
                                            fi = (await client.inspect_entity(agent_id, unit_number=fu))["data"]
                                            avail_fe += int(((fi.get("inventories") or {}).get("output") or {}).get("iron-plate", 0))
                                except FactorioApiError:
                                    await asyncio.sleep(0.75)
                                    continue
                                min_wave = min((wave_target_d - ir_d) * 9, 27)
                                can_scale_ir = avail_fe >= min_wave
                            if can_scale_ir:
                                self.state.iron_scale_attempts += 1
                                try:
                                    with _suppress_non_pause(Exception):
                                        scaled_ok = await self._scale_smelting_row(
                                            client,
                                            agent_id,
                                            ore_name="iron-ore",
                                            target_furnaces=8,
                                            target_drills=wave_target_d,
                                        )
                                        if scaled_ok:
                                            self.state.iron_scaled = True
                                except FactorioApiError:
                                    self.state.iron_scale_attempts = max(0, self.state.iron_scale_attempts - 1)
                                    await asyncio.sleep(0.75)
                                    continue
                                if self.state.iron_scale_attempts >= 2:
                                    self.state.iron_scaled = True
                        try:
                            await self._run_continuous_smelting_cycle(
                                client,
                                agent_id,
                                agent_id,
                                ore_name="iron-ore",
                                plate_name="iron-plate",
                            )
                            self._clear_path_backoff(agent_id)
                        except FactorioApiError as exc:
                            if exc.code in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
                                await asyncio.sleep(self._next_path_backoff_s(agent_id))
                            elif exc.code == "AGENT_PAUSED":
                                await asyncio.sleep(0.75)
                            else:
                                await asyncio.sleep(0.5)
                        except RuntimeError:
                            await asyncio.sleep(0.5)
                        continue
                    if agent_id == self.state.copper_agent_id and self.state.sites.get(agent_id):
                        if not self.state.copper_scaled and self.state.power_iron_withdrawn:
                            # Scale copper to 4 off-ore furnaces + 4 drills (60 copper-plate/min = 240 in 4 min!)
                            # Grab drills as soon as Depot has >= 9 iron (once Lab #1 is placed/claimed or Depot >= 45 iron)!
                            cu_site = self.state.sites[agent_id]
                            cu_f = 1 + len(cu_site.get("extra_furnaces") or [])
                            cu_d = 1 + len(cu_site.get("extra_drills") or [])
                            can_scale_cu = cu_f < 4
                            if not can_scale_cu and cu_d < 4 and self.state.depot:
                                try:
                                    with _suppress_non_pause(FactorioApiError):
                                        d_inv = ((await client.inspect_entity(agent_id, unit_number=int(self.state.depot["unit_number"])))["data"].get("inventories") or {}).get("chest") or {}
                                        d_fe = int(d_inv.get("iron-plate", 0))
                                        lab1_clear = len(self.state.labs) >= 1 or bool(getattr(self, "_pending_lab_slots", set())) or d_fe >= 45
                                        can_scale_cu = lab1_clear and d_fe >= 9
                                except FactorioApiError:
                                    await asyncio.sleep(0.75)
                                    continue
                            if can_scale_cu:
                                try:
                                    with _suppress_non_pause(Exception):
                                        self.state.copper_scaled = await self._scale_smelting_row(
                                            client,
                                            agent_id,
                                            ore_name="copper-ore",
                                            target_furnaces=4,
                                            target_drills=4,
                                        )
                                except FactorioApiError:
                                    await asyncio.sleep(0.75)
                                    continue
                        # Once copper production >= 280 AND Shared Depot holds a >= 40 copper reserve,
                        # work-steal to assist iron smelting & Depot haul; resume copper whenever Depot dips < 40!
                        tel_c = await client.get_telemetry(fresh=False)
                        prod_c = (tel_c.get("production") or {}).get("items_produced_total") or {}
                        base_cu = int(self.reconciler.production_baseline.get("copper-plate", 0))
                        delta_cu = max(0, int(prod_c.get("copper-plate", 0)) - base_cu)
                        depot_cu = 0
                        if delta_cu >= 280 and self.state.depot:
                            try:
                                d_info_c = (
                                    await client.inspect_entity(
                                        agent_id,
                                        unit_number=int(self.state.depot["unit_number"]),
                                    )
                                )["data"]
                                depot_cu = int(
                                    ((d_info_c.get("inventories") or {}).get("chest") or {}).get("copper-plate", 0)
                                )
                            except FactorioApiError as exc:
                                if exc.code == "AGENT_PAUSED":
                                    await asyncio.sleep(0.75)
                                    continue
                        if delta_cu >= 280 and depot_cu >= 40 and self.state.sites.get(self.state.iron_agent_id):
                            if not self.state.copper_assisting_iron:
                                self.state.copper_assisting_iron = True
                                await _safe_message_agent(
                                    client,
                                    agent_id,
                                    self.state.iron_agent_id,
                                    f"Copper target met ({delta_cu} plates) — work-stealing to assist iron smelting & Depot haul!",
                                    thought="Assisting iron-1",
                                    state=self.state,
                                )
                            try:
                                await self._run_continuous_smelting_cycle(
                                    client,
                                    agent_id,
                                    self.state.iron_agent_id,
                                    ore_name="iron-ore",
                                    plate_name="iron-plate",
                                )
                                self._clear_path_backoff(agent_id)
                            except FactorioApiError as exc:
                                if exc.code in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
                                    await asyncio.sleep(self._next_path_backoff_s(agent_id))
                                elif exc.code == "AGENT_PAUSED":
                                    await asyncio.sleep(0.75)
                                else:
                                    await asyncio.sleep(0.5)
                            except RuntimeError:
                                await asyncio.sleep(0.5)
                        else:
                            try:
                                await self._run_continuous_smelting_cycle(
                                    client,
                                    agent_id,
                                    agent_id,
                                    ore_name="copper-ore",
                                    plate_name="copper-plate",
                                )
                                self._clear_path_backoff(agent_id)
                            except FactorioApiError as exc:
                                if exc.code in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
                                    await asyncio.sleep(self._next_path_backoff_s(agent_id))
                                elif exc.code == "AGENT_PAUSED":
                                    await asyncio.sleep(0.75)
                                else:
                                    await asyncio.sleep(0.5)
                            except RuntimeError:
                                await asyncio.sleep(0.5)
                        continue
                    if agent_id == "power-1" and self.state.power_site:
                        try:
                            await self._power_upkeep_cycle(client, agent_id)
                        except FactorioApiError as exc:
                            await asyncio.sleep(0.75 if exc.code == "AGENT_PAUSED" else 0.5)
                        except RuntimeError:
                            await asyncio.sleep(0.5)
                        continue
                    async with self._reconcile_lock:
                        m4_node = self.reconciler.get_node("M4_labs_and_automation")
                        m4_done = m4_node is not None and m4_node.status == "DONE"
                    if agent_id in ("science-1", "builder-1") and self.state.labs and m4_done:
                        try:
                            await self._science_support_cycle(client, agent_id)
                        except FactorioApiError as exc:
                            await asyncio.sleep(0.75 if exc.code == "AGENT_PAUSED" else 0.5)
                        except RuntimeError:
                            await asyncio.sleep(0.5)
                        continue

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
                elif nid in ("M1_iron_smelt", "M1a_iron_bootstrap"):
                    if llm_worker is not None and not frozen and not self.state.sites.get(agent_id):
                        res_llm = await llm_worker.execute_turn(
                            assigned_node,
                            allowed_tools=ADVISORY_WORKER_TOOLS,
                            llm_frozen=frozen,
                            budget_cap_usd=self.state.budget_cap_usd,
                            max_rpm=self.state.max_rpm,
                        )
                        if not res_llm.get("ok") and res_llm.get("code") in ("LLM_ERROR", "RATE_LIMITED"):
                            await self._handle_llm_client_failure(
                                client,
                                agent_id,
                                nid,
                                str(res_llm.get("code") or "ClientError"),
                                str(res_llm.get("message") or res_llm.get("code")),
                            )
                    target = int(assigned_node.done_rule.min_value or 10)
                    await self._run_smelter_milestone(
                        client,
                        agent_id,
                        milestone_id=nid,
                        ore_name="iron-ore",
                        plate_name="iron-plate",
                        target_plates=target,
                    )
                elif nid in ("M2_copper_smelt", "M2a_copper_bootstrap"):
                    if llm_worker is not None and not frozen and not self.state.sites.get(agent_id):
                        res_llm = await llm_worker.execute_turn(
                            assigned_node,
                            allowed_tools=ADVISORY_WORKER_TOOLS,
                            llm_frozen=frozen,
                            budget_cap_usd=self.state.budget_cap_usd,
                            max_rpm=self.state.max_rpm,
                        )
                        if not res_llm.get("ok") and res_llm.get("code") in ("LLM_ERROR", "RATE_LIMITED"):
                            await self._handle_llm_client_failure(
                                client,
                                agent_id,
                                nid,
                                str(res_llm.get("code") or "ClientError"),
                                str(res_llm.get("message") or res_llm.get("code")),
                            )
                    target = int(assigned_node.done_rule.min_value or 10)
                    await self._run_smelter_milestone(
                        client,
                        agent_id,
                        milestone_id=nid,
                        ore_name="copper-ore",
                        plate_name="copper-plate",
                        target_plates=target,
                    )
                elif (
                    nid == "M2a_rebuild_iron"
                    or nid.startswith("M1_iron_smelt_recover")
                    or nid.startswith("M1a_iron_bootstrap_recover")
                ):
                    await self._rebuild_iron_furnace(client, agent_id)
                elif nid in ("M3_steam_power", "M3_steam_power_grid"):
                    await self._run_steam_power_milestone(client, agent_id)
                elif nid == "M4_lab_and_red_science":
                    await self._run_lab_and_red_science(client, agent_id)
                elif nid == "M5_research_automation":
                    await self._run_research_automation(client, agent_id)
                elif nid == "M4_labs_and_automation":
                    await self._run_labs_and_automation_m4(client, agent_id)
                elif nid == "M5_automated_red_and_green_unlock":
                    await self._run_automated_red_and_green_unlock_m5(client, agent_id)
                elif nid == "M6_automated_green_science_and_dual_lab":
                    await self._run_automated_green_science_m6(client, agent_id)
                elif nid == "M3_swarm_sync":
                    await self._run_final_sync(client)
                elif llm_worker is not None and not frozen:
                    res_llm = await llm_worker.execute_turn(
                        assigned_node,
                        llm_frozen=frozen,
                        budget_cap_usd=self.state.budget_cap_usd,
                        max_rpm=self.state.max_rpm,
                    )
                    if not res_llm.get("ok") and res_llm.get("code") in ("LLM_ERROR", "RATE_LIMITED"):
                        await self._handle_llm_client_failure(
                            client,
                            agent_id,
                            nid,
                            str(res_llm.get("code") or "ClientError"),
                            str(res_llm.get("message") or res_llm.get("code")),
                        )
                    if llm_worker.escalations:
                        self.state.worker_escalations.extend(llm_worker.escalations)
                        llm_worker.escalations.clear()
                    await self._reconcile_and_escalate(client, fresh=True)
                else:
                    await asyncio.sleep(0.5)
                self.watchdog.clear_failures(agent_id)
                self._clear_path_backoff(agent_id)
                await self._clear_node_blocker(client, nid)
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    await asyncio.sleep(0.75)
                else:
                    self.watchdog.record_failure(agent_id)
                    self.state.worker_escalations.append(f"{agent_id}/{nid}: {exc.code}")
                    await self._set_node_blocker(client, nid, exc.code, exc.message, agent_id=agent_id)
                    await _safe_message_agent(
                        client,
                        agent_id,
                        "coord-1",
                        f"Blocker on {nid}: {exc.code} — retrying with recovery.",
                        thought=f"Blocker: {exc.code}",
                        state=self.state,
                    )
                    if exc.code in ("PATH_NOT_FOUND", "PATH_BLOCKED"):
                        backoff = self._next_path_backoff_s(agent_id)
                        await asyncio.sleep(backoff)
                    else:
                        await asyncio.sleep(0.5)
            except RuntimeError as exc:
                self.watchdog.record_failure(agent_id)
                self.state.worker_escalations.append(f"{agent_id}/{nid}: {exc}")
                await self._set_node_blocker(client, nid, "RUNTIME_RETRY", str(exc)[:240], agent_id=agent_id)
                await asyncio.sleep(2.0)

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
                if health.get("map_seed") is not None:
                    self.state.map_seed = int(health["map_seed"])
                self._runner_state = "running"

                # Sync control plane and run metadata best-effort
                if hasattr(client, "update_swarm_control"):
                    with contextlib.suppress(Exception):
                        ctrl = await client.update_swarm_control(
                            goal=self.goal,
                            preset=self.preset,
                            mode=self.requested_mode,
                            policy_mode=self.mode,
                            effective_policy_mode=self._effective_policy_mode,
                            runner_state="running",
                        )
                        self.state.control_goal_version = int(ctrl.get("goal_version") or 1)
                if run_id and hasattr(client, "upsert_run_metadata"):
                    with contextlib.suppress(Exception):
                        await client.upsert_run_metadata(
                            run_id,
                            goal=self.goal,
                            mode=self._effective_policy_mode,
                            worker_model=self.model,
                            coordinator_model=self.coordinator_model,
                            tags=[self.preset, self._effective_policy_mode],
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
                    starter_kit="freeplay" if self.preset == "green_science" else "empty",
                    position={"x": 0.0, "y": 3.0},
                )

                await client.say(
                    "coord-1",
                    _format_coord_opening(self._effective_policy_mode, self.preset, self.goal),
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
                    if (
                        self.state.district_reservations
                        and (time.monotonic() - self.state.last_district_renew_mono) >= 240.0
                    ):
                        for rid in list(self.state.district_reservations):
                            with contextlib.suppress(FactorioApiError, Exception):
                                await client.renew_reservation(rid, ttl_s=600.0)
                        self.state.last_district_renew_mono = time.monotonic()
                    await self._refresh_electric_connectivity(client)
                    tel = await self._reconcile_and_escalate(client, fresh=False)

                    # Stuck-bot watchdog check (synchronized with per-agent lock!)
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
                            lock=self._agent_lock(stuck_aid),
                        )

                    async with self._reconcile_lock:
                        snap = self.reconciler.snapshot(
                            preset=self.preset,
                            mode=self._effective_policy_mode,
                            map_seed=self.state.map_seed,
                            runner_state=self._runner_state,
                        )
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

                # Release all planned district reservations and worker reservations cleanly before final snapshot!
                for rid in list(self.state.district_reservations):
                    with contextlib.suppress(FactorioApiError, Exception):
                        await client.release_reservation(rid)
                self.state.district_reservations.clear()
                self.state.reserved_districts.clear()
                for rid in list(self.state.reservations.values()):
                    with contextlib.suppress(FactorioApiError, Exception):
                        await client.release_reservation(rid)
                self.state.reservations.clear()

                await self._refresh_electric_connectivity(client)
                furnaces_on_ore = await self._count_furnaces_on_ore(client)

                end_tel = await client.get_telemetry(fresh=True)
                prod_watts_end = float((end_tel.get("power") or {}).get("production_watts") or 0.0)
                if prod_watts_end > self.state.power_watts_peak:
                    self.state.power_watts_peak = prod_watts_end

                elapsed_s = max(0.01, time.monotonic() - started_mono)
                end_tick = int(end_tel.get("tick", start_tick))
                ups = (end_tick - start_tick) / elapsed_s
                prod_totals = end_tel.get("production", {}).get("items_produced_total", {})
                baseline = self.reconciler.production_baseline

                def _delta(item: str) -> int:
                    return max(0, int(prod_totals.get(item, 0)) - int(baseline.get(item, 0)))

                delta_iron = _delta("iron-plate")
                delta_copper = _delta("copper-plate")
                delta_red = _delta("automation-science-pack")
                delta_green = _delta("logistic-science-pack")

                async with self._reconcile_lock:
                    final_dag = self.reconciler.snapshot(
                        preset=self.preset,
                        mode=self._effective_policy_mode,
                        map_seed=self.state.map_seed,
                        runner_state=self._runner_state,
                    )

                ok_run = (
                    all(n.status == "DONE" for n in final_dag.nodes)
                    and delta_iron >= 10
                    and delta_copper >= 10
                    and ((not self.inject_fault) or self.state.fault_recovered)
                )
                self._runner_state = "completed" if ok_run else "failed"
                if hasattr(client, "update_swarm_control"):
                    with contextlib.suppress(Exception):
                        await client.update_swarm_control(
                            effective_policy_mode=self._effective_policy_mode,
                            runner_state=self._runner_state,
                        )
                async with self._reconcile_lock:
                    await self._publish_dag(client, force=True)
                    final_dag = self.reconciler.snapshot(
                        preset=self.preset,
                        mode=self._effective_policy_mode,
                        map_seed=self.state.map_seed,
                        runner_state=self._runner_state,
                    )

                agents_by_id = {a["id"]: a for a in end_tel.get("agents", [])}
                expected_children = list(("iron-1", "copper-1", "scout-1")) + sorted(self.state.spawned_specialists)
                hierarchy_ok = all(
                    agents_by_id.get(cid, {}).get("parent_agent_id") == "coord-1"
                    for cid in expected_children
                )

                owned_counts = self._get_owned_entity_counts()
                assembler_recipes = [
                    str(a.get("recipe")) for a in self.state.assemblers if a.get("recipe")
                ]
                layout_districts = (
                    {
                        k: {
                            "center": d.center.model_dump(),
                            "area": d.area.model_dump(),
                        }
                        for k, d in self.state.layout_plan.districts.items()
                    }
                    if self.state.layout_plan is not None
                    else {}
                )
                research_info = end_tel.get("research") or {}

                report: dict[str, Any] = {
                    "ok": ok_run,
                    "mode": self.mode,
                    "effective_policy_mode": self._effective_policy_mode,
                    "runner_state": self._runner_state,
                    "preset": self.preset,
                    "map_seed": self.state.map_seed,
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
                        "logistic-science-pack": delta_green,
                        "assembling-machine-1": _delta("assembling-machine-1"),
                        "lab": _delta("lab"),
                        "electronic-circuit": _delta("electronic-circuit"),
                        "transport-belt": _delta("transport-belt"),
                        "inserter": _delta("inserter"),
                    },
                    "entities": {
                        "steam_engines": owned_counts.get("steam-engine", 0),
                        "labs": owned_counts.get("lab", 0),
                        "assemblers": owned_counts.get("assembling-machine-1", 0),
                        "furnaces": owned_counts.get("stone-furnace", 0),
                        "drills": owned_counts.get("burner-mining-drill", 0),
                    },
                    "power_watts_peak": round(self.state.power_watts_peak, 1),
                    "assembler_recipes": assembler_recipes,
                    "assembler_crafted_green_science": self.state.assembler_crafted_green_science,
                    "furnaces_on_ore_count": furnaces_on_ore,
                    "comms_sent": self.state.comms_sent,
                    "layout_districts": layout_districts,
                    "electric_connectivity": dict(self.state.electric_connectivity),
                    "power_plumbing": (
                        {
                            "pump_unit": self.state.power_site.get("pump_unit"),
                            "boiler_unit": self.state.power_site.get("boiler_unit"),
                            "steam_engine_unit": self.state.power_site.get("steam_engine_unit"),
                            "steam_engine_units": list(self.state.power_site.get("steam_engine_units") or []),
                            "pole_unit": self.state.power_site.get("pole_unit"),
                            "science_pole_unit": self.state.power_site.get("science_pole_unit"),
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
                    "completed_technologies": list(research_info.get("completed_technologies") or []),
                    "research": {
                        "current_research": research_info.get("current_research"),
                        "research_progress": float(research_info.get("research_progress") or 0.0),
                        "completed_technologies": list(research_info.get("completed_technologies") or []),
                    },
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
            except Exception:
                self._runner_state = "failed"
                if hasattr(client, "update_swarm_control"):
                    with contextlib.suppress(Exception):
                        await client.update_swarm_control(
                            effective_policy_mode=self._effective_policy_mode,
                            runner_state="failed",
                        )
                with contextlib.suppress(Exception):
                    async with self._reconcile_lock:
                        await self._publish_dag(client, force=True)
                raise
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
        choices=("smelting", "steam_power", "red_science", "automation", "green_science"),
        default="smelting",
        help="Progression preset (default: smelting; green_science for full 7-agent Red+Green Science).",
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
        default=None,
        help="Maximum run duration in seconds (0 = continuous; default: 900 for green_science, 180 otherwise).",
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
    resolved_duration = (
        float(args.duration)
        if args.duration is not None
        else (900.0 if args.preset == "green_science" else 180.0)
    )
    try:
        runner = GeminiSwarmRunner(
            broker_url=args.broker_url,
            mode=args.mode,
            preset=args.preset,
            goal=args.goal,
            model=args.model,
            coordinator_model=args.coordinator_model,
            duration=resolved_duration,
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
