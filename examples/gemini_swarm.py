"""Live Multi-Agent Factorio Milestone DAG + Gemini Swarm Runner.

Drives a concurrent multi-bot swarm (`coord-1` coordinator + `iron-1`, `copper-1`,
and `scout-1` mounted under `parent_agent_id="coord-1"`) over the single-writer
FastAPI broker (`FactorioAgentClient` + `WS /ws/events` + `POST /api/dag`).

Supports two modes (`--mode auto|gemini|heuristic`):
- `gemini`: Event-driven Patch-Only Coordinator LLM (woken ONLY on MilestoneDagReconciler
  escalations with a < 1.5 KB World Digest) + concurrent short-context (<= 6 turns)
  Worker LLM loops calling Factorio SDK tools with local error recovery.
- `heuristic`: Zero-API-key deterministic tactical runner exercising the exact same
  MilestoneDagReconciler, patch-only updates, cost-bid worker allocation, live WS stream,
  and Dashboard `dag_update` publishing.

Pass `--inject-fault` to intentionally remove the iron furnace once iron smelting reaches
DONE, demonstrating live DONE -> DEGRADED -> Coordinator Patch -> rebuild -> DONE recovery.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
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
MAX_THOUGHT_LEN = 48
WORKER_CONTEXT_TURNS = 6
MIN_ESCALATION_BACKOFF_S = 5.0
ADVISORY_WORKER_TOOLS: frozenset[str] = frozenset(
    {
        "scan_resources",
        "check_placement",
        "move_to",
        "mine_nearest",
        "wait_ticks",
        "acknowledge_directive",
        "say",
    }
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


def build_initial_swarm_nodes(goal: str) -> list[MilestoneNode]:
    """Create the default concurrent iron + copper smelting Milestone DAG."""
    _ = goal
    return [
        MilestoneNode(
            id="M0_recon",
            title="Map Coal, Iron & Copper Patches",
            role="scout",
            zone="origin",
            zone_center=Position(x=0.0, y=0.0),
            priority=100,
            depends_on=[],
            done_rule=DoneRule(
                kind="manual",
                min_value=0.0,
                description="Scan and tag coal, iron-ore, and copper-ore patches",
            ),
        ),
        MilestoneNode(
            id="M1_iron_smelt",
            title="Smelt >= 10 Iron Plates",
            role="smelter",
            zone="iron-patch",
            zone_center=Position(x=12.0, y=0.0),
            priority=85,
            depends_on=["M0_recon"],
            required_items=["burner-mining-drill", "stone-furnace"],
            done_rule=DoneRule(
                kind="item_produced_total",
                item="iron-plate",
                min_value=10,
                description="Produce >= 10 iron-plate",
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
            title="Smelt >= 10 Copper Plates",
            role="smelter",
            zone="copper-patch",
            zone_center=Position(x=-12.0, y=0.0),
            priority=85,
            depends_on=["M0_recon"],
            required_items=["burner-mining-drill", "stone-furnace"],
            done_rule=DoneRule(
                kind="item_produced_total",
                item="copper-plate",
                min_value=10,
                description="Produce >= 10 copper-plate",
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
        ),
    ]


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


class GeminiCoordinatorPolicy:
    """Event-driven Patch-Only Coordinator LLM (woken ONLY by EscalationPackets)."""

    def __init__(
        self,
        *,
        model: str = "gemini-2.5-flash",
        api_key: str | None = None,
        generate_fn: Callable[[str, str], Awaitable[str]] | None = None,
    ) -> None:
        self.model = model
        self._api_key = api_key or os.environ.get("GEMINI_API_KEY", "").strip()
        self._generate_fn = generate_fn
        self._client: Any = None

    def _get_client(self) -> Any:
        if self._client is None:
            from google import genai

            self._client = genai.Client(api_key=self._api_key)
        return self._client

    async def _call_model(self, system_prompt: str, user_prompt: str) -> str:
        if self._generate_fn is not None:
            return await self._generate_fn(system_prompt, user_prompt)

        from google.genai import types

        client = self._get_client()

        def _sync_call() -> str:
            resp = client.models.generate_content(
                model=self.model,
                contents=user_prompt,
                config=types.GenerateContentConfig(
                    system_instruction=system_prompt,
                    response_mime_type="application/json",
                    temperature=0.1,
                ),
            )
            return str(resp.text or "{}")

        return await asyncio.to_thread(_sync_call)

    async def propose_patch(
        self,
        packet: EscalationPacket,
        reconciler: MilestoneDagReconciler,
    ) -> DagPatch | None:
        system_prompt = (
            "You are the Factorio Swarm Patch-Only Coordinator. "
            "Respond ONLY with valid JSON matching DagPatch: "
            '{"base_dag_version": int, "scope": str, "reason": str, "author": "coord-1", '
            '"critical_override": bool, "ops": [{"op": "add_node"|"add_dependency"|"replace_blocked_node"|'
            '"reprioritize"|"assign_zone", ...}]}. '
            "Never modify RUNNING or DONE nodes and never create dependency cycles."
        )
        digest_json = json.dumps(packet.model_dump(), separators=(",", ":"))
        user_prompt = f"World Digest (<1.5KB): {digest_json}\nReturn a minimal recovery DagPatch JSON."
        reconciler.coordinator_llm_calls += 1
        try:
            raw_text = await self._call_model(system_prompt, user_prompt)
            parsed = json.loads(_strip_json_fences(raw_text))
            if not isinstance(parsed, dict) or not parsed.get("ops"):
                return build_heuristic_recovery_patch(packet, reconciler)
            return DagPatch.model_validate(parsed)
        except Exception:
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
        "description": "Mine nearest resource (coal, iron-ore, copper-ore).",
        "parameters": {
            "type": "object",
            "properties": {
                "resource": {"type": "string"},
                "count": {"type": "integer"},
                "thought": {"type": "string"},
            },
            "required": ["resource"],
        },
    },
    {
        "name": "place_entity",
        "description": "Place a building from inventory (burner-mining-drill, stone-furnace).",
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
    """Short-context (<= 6 turns) concurrent worker LLM loop with local error recovery."""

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
    ) -> None:
        self.agent_id = agent_id
        self.role = role
        self.client = client
        self.model = model
        self.max_history_turns = max_history_turns
        self.error_backoff_s = max(0.0, float(error_backoff_s))
        self._api_key = api_key or os.environ.get("GEMINI_API_KEY", "").strip()
        self._step_fn = step_fn
        self._client: Any = None
        self.history: list[dict[str, Any]] = []
        self.consecutive_errors: int = 0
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
    ) -> dict[str, Any]:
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
            return await self._step_fn(system_prompt, window)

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

        def _sync_step() -> dict[str, Any]:
            resp = self._client.models.generate_content(
                model=self.model,
                contents=prompt_text,
                config=config,
            )
            calls = list(resp.function_calls or [])
            if calls:
                call = calls[0]
                return {"tool": call.name, "args": dict(call.args or {})}
            return {"thought": _clip_thought(resp.text or f"Working {milestone.id}"), "tool": None, "args": {}}

        return await asyncio.to_thread(_sync_step)

    async def execute_turn(
        self,
        milestone: MilestoneNode,
        *,
        allowed_tools: frozenset[str] | set[str] | None = None,
    ) -> dict[str, Any]:
        """Run one bounded short-context worker turn with local error handling."""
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

        try:
            decision = await self._decide_tool_call(milestone, state, allowed_tools=allowed_tools)
        except Exception as exc:
            self.consecutive_errors += 1
            backoff_s = self._next_backoff_s()
            logger.warning(
                "Worker %s LLM call failed on %s: %s (backoff=%.2fs)",
                self.agent_id,
                milestone.id,
                exc,
                backoff_s,
            )
            self._append_turn({"tool": None, "ok": False, "code": "LLM_ERROR", "message": str(exc)[:120]})
            if self.consecutive_errors >= 3:
                self.escalations.append(f"{self.agent_id} LLM error on {milestone.id}: {type(exc).__name__}")
            if backoff_s > 0.0:
                await asyncio.sleep(backoff_s)
            return {
                "ok": False,
                "local_recovery": False,
                "code": "LLM_ERROR",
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
            # Handle OUT_OF_REACH / COLLISION locally inside short-context worker without waking Coordinator!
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
    sites: dict[str, dict[str, Any]] = field(default_factory=dict)
    iron_agent_id: str = "iron-1"
    copper_agent_id: str = "copper-1"
    reservations: dict[str, str] = field(default_factory=dict)
    active_alerts: list[dict[str, Any]] = field(default_factory=list)
    worker_escalations: list[str] = field(default_factory=list)
    fault_injected: bool = False
    fault_degraded_observed: bool = False
    fault_patch_applied: bool = False
    fault_recovered: bool = False
    dag_updates_published: int = 0
    ws_events_received: int = 0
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
            if res.get("agent_id") in SWARM_AGENT_IDS:
                with contextlib.suppress(FactorioApiError, Exception):
                    await client.release_reservation(res["reservation_id"])
    with contextlib.suppress(FactorioApiError, Exception):
        existing = {a["id"] for a in await client.list_agents()}
        for aid in SWARM_AGENT_IDS:
            if aid in existing:
                with contextlib.suppress(FactorioApiError, Exception):
                    await client.remove_agent(aid)


async def _ensure_stone_furnace(client: FactorioAgentClient, agent_id: str) -> None:
    """Ensure the worker holds at least 1 stone-furnace, mining stone & crafting if needed."""
    state = await client.get_state(agent_id)
    inv = state.get("inventory") or {}
    if int(inv.get("stone-furnace", 0)) >= 1:
        return
    bot = client.agent(agent_id)
    stone_have = int(inv.get("stone", 0))
    if stone_have < 5:
        stone_patch = await _find_resource_patch(client, agent_id, "stone")
        await bot.move_to(
            stone_patch["nearest_tile"]["x"],
            stone_patch["nearest_tile"]["y"],
            radius=2.0,
            timeout_s=35.0,
            thought="Mining stone for furnace",
        )
        await bot.mine_nearest(
            resource="stone",
            count=5 - stone_have,
            timeout_s=35.0,
            thought="Gathering stone",
        )
    await bot.craft_item(
        "stone-furnace",
        count=1,
        timeout_s=20.0,
        thought="Crafting stone-furnace",
    )


class GeminiSwarmRunner:
    """Orchestrates the live multi-agent Factorio Swarm with MilestoneDagReconciler."""

    def __init__(
        self,
        *,
        broker_url: str = "http://127.0.0.1:8000",
        mode: Literal["auto", "gemini", "heuristic"] = "auto",
        goal: str = "Smelt 10 iron-plate and 10 copper-plate concurrently",
        model: str = "gemini-2.5-flash",
        coordinator_model: str = "gemini-2.5-flash",
        duration: float = 180.0,
        inject_fault: bool = False,
        skip_cleanup: bool = False,
        escalation_backoff_s: float = MIN_ESCALATION_BACKOFF_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.broker_url = broker_url.rstrip("/")
        self.mode: Literal["gemini", "heuristic"] = resolve_mode(mode)
        self.goal = goal
        self.model = model
        self.coordinator_model = coordinator_model
        self.duration = float(duration)
        self.inject_fault = inject_fault
        self.skip_cleanup = skip_cleanup
        self._escalation_backoff_s = max(MIN_ESCALATION_BACKOFF_S, float(escalation_backoff_s))
        self._clock = clock
        self._escalation_retry_after: dict[str, float] = {}

        self.reconciler = MilestoneDagReconciler(
            build_initial_swarm_nodes(goal),
            goal=goal,
            dag_version=1,
            cooldown_s=30.0,
            clock=clock,
        )
        self.state = SwarmRuntimeState()
        self._coord_llm: GeminiCoordinatorPolicy | None = (
            GeminiCoordinatorPolicy(model=coordinator_model) if self.mode == "gemini" else None
        )
        self._stop_event = asyncio.Event()
        self._reconcile_lock = asyncio.Lock()

    async def _publish_dag(self, client: FactorioAgentClient, *, force: bool = False) -> dict[str, Any]:
        snap = self.reconciler.snapshot()
        key = json.dumps(
            {
                "v": snap.dag_version,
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
                payload = env.get("payload") or {}
                if kind == "alert" and isinstance(payload, dict):
                    self.state.active_alerts.append(payload)
                elif kind == "world_event" and isinstance(payload, dict):
                    if payload.get("subtype") == "entity_died":
                        self.state.active_alerts.append(
                            {
                                "incident_type": "ENTITY_LOST",
                                "entity_name": payload.get("entity_name"),
                                "agent_id": payload.get("agent_id"),
                                "owner_agent_id": payload.get("owner_agent_id"),
                                "position": payload.get("position"),
                            }
                        )
        except (asyncio.CancelledError, FactorioApiError):
            pass

    async def _reconcile_and_escalate(
        self,
        client: FactorioAgentClient,
        *,
        fresh: bool = True,
        force_publish: bool = False,
    ) -> dict[str, Any]:
        async with self._reconcile_lock:
            tel = await client.get_telemetry(fresh=fresh)
            snap = self.reconciler.reconcile(
                tel,
                active_alerts=list(self.state.active_alerts),
            )
            if any(n.status == "DEGRADED" for n in snap.nodes):
                self.state.fault_degraded_observed = True
                # Publish the DEGRADED + BLOCKED crisis frame BEFORE applying Coordinator patch!
                await self._publish_dag(client, force=True)

            packet = self.reconciler.build_escalation_if_needed(
                tel,
                active_alerts=list(self.state.active_alerts),
                worker_escalations=list(self.state.worker_escalations),
            )
            self.state.worker_escalations.clear()

            if packet is not None and packet.trigger in ("worker_escalation", "hostile_alert"):
                esc_key = (
                    f"{packet.trigger}:{packet.dag_version}:"
                    + ",".join(str(d.get("id") or "") for d in packet.degraded_nodes)
                )
                now = float(self._clock())
                retry_after = self._escalation_retry_after.get(esc_key, 0.0)
                if now >= retry_after:
                    patch: DagPatch | None = None
                    used_llm = False
                    if self._coord_llm is not None:
                        used_llm = True
                        try:
                            patch = await self._coord_llm.propose_patch(packet, self.reconciler)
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
                        # Clear handled transient fault alerts once recovery node is patched in.
                        self.state.active_alerts.clear()
                        with contextlib.suppress(FactorioApiError):
                            await client.say(
                                "coord-1",
                                f"DAG v{record.dag_version} patch: {record.summary}",
                                thought=_clip_thought(f"Patched DAG v{record.dag_version}"),
                            )
                        snap = self.reconciler.reconcile(tel)

            # Assign workers deterministically (< 1 ms)
            self.reconciler.assign_workers(tel.get("agents", []), tel.get("reservations", []))
            await self._publish_dag(client, force=force_publish)
            return tel

    async def _run_recon(self, client: FactorioAgentClient) -> None:
        scout = client.agent("scout-1")
        await _wait_if_paused(client, "scout-1", self._stop_event)
        await scout.say("Swarm recon online — scanning coal, iron, copper.", thought="Scanning resources")

        coal_patch = await _find_resource_patch(client, "scout-1", "coal")
        iron_patch = await _find_resource_patch(client, "scout-1", "iron-ore")
        copper_patch = await _find_resource_patch(client, "scout-1", "copper-ore")

        self.state.patches = {
            "coal": coal_patch,
            "iron-ore": iron_patch,
            "copper-ore": copper_patch,
        }

        # Update DAG zone centers with real discovered patch coordinates!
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

        async with self._reconcile_lock:
            self.reconciler.mark_manual_done("M0_recon")
        await self._reconcile_and_escalate(client, fresh=True, force_publish=True)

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
        # Bind invariant agent_id to the winning cost-bid agent dynamically.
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

        # Reserve non-overlapping zone
        area = _patch_zone_area(ore_patch, pad=2.0)
        other_area = _patch_zone_area(other_patch, pad=2.0)
        if _boxes_overlap(area, other_area):
            area = _patch_zone_area(ore_patch, pad=0.0)
        with contextlib.suppress(FactorioApiError):
            res = await bot.reserve_zone(
                label=f"{plate_name} zone",
                area=area,
                task_key=milestone_id,
                strict=True,
                ttl_s=300.0,
            )
            self.state.reservations[agent_id] = res["reservation"]["reservation_id"]

        coal_target = coal_patch["nearest_tile"] if ore_name == "iron-ore" else coal_patch["center"]
        await _wait_if_paused(client, agent_id, self._stop_event)

        # 1. Walk to coal and mine 10 coal (leaves spare fuel for fault rebuild!)
        await bot.move_to(
            coal_target["x"],
            coal_target["y"],
            radius=1.8,
            timeout_s=35.0,
            thought=_clip_thought(f"Coal run ({plate_name})"),
        )
        await bot.mine_nearest(
            resource="coal",
            count=10,
            timeout_s=40.0,
            thought="Mining coal for smelting",
        )

        # 2. Walk to assigned ore patch and find drill + furnace placement pair
        await _wait_if_paused(client, agent_id, self._stop_event)
        await bot.move_to(
            ore_patch["nearest_tile"]["x"],
            ore_patch["nearest_tile"]["y"],
            radius=2.0,
            timeout_s=35.0,
            thought=_clip_thought(f"Heading to {ore_name}"),
        )
        pair = await _find_drill_and_furnace_pair(client, agent_id, ore_patch)
        if pair is None:
            raise RuntimeError(f"{agent_id}: no valid drill+furnace placement on {ore_name}")
        (dx, dy), drill_dir, (fx, fy) = pair

        await bot.move_to(
            (dx + fx) / 2.0,
            (dy + fy) / 2.0,
            radius=4.0,
            timeout_s=25.0,
            thought=_clip_thought(f"Building {plate_name} line"),
        )

        # 3. Ensure furnace is present, then place burner-mining-drill and stone-furnace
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

        self.state.sites[agent_id] = {
            "drill_unit": drill_unit,
            "drill_pos": (dx, dy),
            "drill_dir": drill_dir,
            "furnace_unit": furnace_unit,
            "furnace_pos": (fx, fy),
        }

        # 4. Fuel drill and furnace
        await bot.insert_items("coal", count=4, unit_number=drill_unit, inventory="fuel", thought="Fueling drill")
        await bot.insert_items("coal", count=4, unit_number=furnace_unit, inventory="fuel", thought="Fueling furnace")

        # 5. Smelt until target_plates reached in LuaFlowStatistics
        deadline = time.monotonic() + 115.0
        while not self._stop_event.is_set() and time.monotonic() < deadline:
            await _wait_if_paused(client, agent_id, self._stop_event)
            await bot.wait_ticks(ticks=180, timeout_s=12.0, thought=_clip_thought(f"Smelting {plate_name}"))
            tel = await self._reconcile_and_escalate(client, fresh=True)
            produced = int(tel.get("production", {}).get("items_produced_total", {}).get(plate_name, 0))
            if produced >= target_plates:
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
        self.state.active_alerts.append(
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

            # Find milestone assigned to this worker under reconciler lock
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
                # Check if fault injection should fire once M1_iron_smelt is DONE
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
            try:
                if nid == "M0_recon":
                    await self._run_recon(client)
                elif nid == "M1_iron_smelt":
                    if llm_worker is not None and not self.state.sites.get(agent_id):
                        # Advisory/non-starter-wasting Gemini turn before deterministic smelting placement
                        await llm_worker.execute_turn(assigned_node, allowed_tools=ADVISORY_WORKER_TOOLS)
                    await self._run_smelter_milestone(
                        client,
                        agent_id,
                        milestone_id="M1_iron_smelt",
                        ore_name="iron-ore",
                        plate_name="iron-plate",
                        target_plates=10,
                    )
                elif nid == "M2_copper_smelt":
                    if llm_worker is not None and not self.state.sites.get(agent_id):
                        await llm_worker.execute_turn(assigned_node, allowed_tools=ADVISORY_WORKER_TOOLS)
                    await self._run_smelter_milestone(
                        client,
                        agent_id,
                        milestone_id="M2_copper_smelt",
                        ore_name="copper-ore",
                        plate_name="copper-plate",
                        target_plates=10,
                    )
                elif nid == "M2a_rebuild_iron" or nid.startswith("M1_iron_smelt_recover"):
                    await self._rebuild_iron_furnace(client, agent_id)
                elif nid == "M3_swarm_sync":
                    await self._run_final_sync(client)
                elif llm_worker is not None:
                    await llm_worker.execute_turn(assigned_node)
                    if llm_worker.escalations:
                        self.state.worker_escalations.extend(llm_worker.escalations)
                        llm_worker.escalations.clear()
                    await self._reconcile_and_escalate(client, fresh=True)
                else:
                    await asyncio.sleep(0.5)
            except FactorioApiError as exc:
                if exc.code == "AGENT_PAUSED":
                    await asyncio.sleep(0.75)
                else:
                    self.state.worker_escalations.append(f"{agent_id}/{nid}: {exc.code}")
                    await asyncio.sleep(0.5)

    async def run(self) -> dict[str, Any]:
        started_mono = time.monotonic()
        deadline = (started_mono + self.duration) if self.duration > 0 else None

        async with FactorioAgentClient(self.broker_url, timeout_s=60.0) as client:
            await _cleanup_swarm(client)

            spawned = False
            ws_task: asyncio.Task[None] | None = None
            worker_tasks: list[asyncio.Task[None]] = []
            try:
                health = await client.get_health()
                run_id = str(health.get("run_id") or "")

                # Spawn coord-1 + 3 sub-agents with parent_agent_id="coord-1"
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
                    f"Milestone Swarm online ({self.mode} mode): {self.goal[:80]}",
                    thought=_clip_thought(f"DAG v1 ({self.mode})"),
                )

                start_tel = await self._reconcile_and_escalate(client, fresh=True, force_publish=True)
                start_tick = int(start_tel.get("tick", 0))

                ws_task = asyncio.create_task(self._ws_listener(client), name="ws-listener")
                worker_tasks = [
                    asyncio.create_task(
                        self._worker_loop(client, "scout-1", "scout", deadline),
                        name="worker-scout-1",
                    ),
                    asyncio.create_task(
                        self._worker_loop(client, "iron-1", "smelter", deadline),
                        name="worker-iron-1",
                    ),
                    asyncio.create_task(
                        self._worker_loop(client, "copper-1", "smelter", deadline),
                        name="worker-copper-1",
                    ),
                ]

                while not self._stop_event.is_set():
                    if deadline is not None and time.monotonic() >= deadline:
                        break
                    for task in worker_tasks:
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

                    await self._reconcile_and_escalate(client, fresh=False)
                    async with self._reconcile_lock:
                        snap = self.reconciler.snapshot()
                    all_done = bool(snap.nodes) and all(n.status == "DONE" for n in snap.nodes)
                    fault_finished = (not self.inject_fault) or self.state.fault_recovered
                    if all_done and fault_finished:
                        # Publish final all-DONE DAG snapshot
                        async with self._reconcile_lock:
                            await self._publish_dag(client, force=True)
                        if self.duration > 0:
                            break
                    await asyncio.sleep(0.5)

                # Gracefully stop tasks before reading final telemetry
                self._stop_event.set()
                for task in (*worker_tasks, ws_task):
                    if task is not None:
                        task.cancel()
                await asyncio.gather(
                    *(t for t in (*worker_tasks, ws_task) if t is not None),
                    return_exceptions=True,
                )
                worker_tasks = []
                ws_task = None

                end_tel = await client.get_telemetry(fresh=True)
                elapsed_s = max(0.01, time.monotonic() - started_mono)
                end_tick = int(end_tel.get("tick", start_tick))
                ups = (end_tick - start_tick) / elapsed_s
                prod_totals = end_tel.get("production", {}).get("items_produced_total", {})
                async with self._reconcile_lock:
                    final_dag = self.reconciler.snapshot()

                agents_by_id = {a["id"]: a for a in end_tel.get("agents", [])}
                hierarchy_ok = all(
                    agents_by_id.get(cid, {}).get("parent_agent_id") == "coord-1"
                    for cid in ("iron-1", "copper-1", "scout-1")
                )

                report: dict[str, Any] = {
                    "ok": all(n.status == "DONE" for n in final_dag.nodes)
                    and int(prod_totals.get("iron-plate", 0)) >= 10
                    and int(prod_totals.get("copper-plate", 0)) >= 10
                    and ((not self.inject_fault) or self.state.fault_recovered),
                    "mode": self.mode,
                    "run_id": run_id,
                    "goal": self.goal,
                    "duration_s": round(elapsed_s, 2),
                    "ups": round(ups, 2),
                    "hierarchy_ok": hierarchy_ok,
                    "production": {
                        "iron-plate": int(prod_totals.get("iron-plate", 0)),
                        "copper-plate": int(prod_totals.get("copper-plate", 0)),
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
                    "ws_events_received": self.state.ws_events_received,
                }
                return report
            finally:
                self._stop_event.set()
                pending_tasks = [t for t in (*worker_tasks, ws_task) if t is not None]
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
        "--goal",
        default="Smelt 10 iron-plate and 10 copper-plate concurrently",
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
            f"[SWARM {report['mode'].upper()}] ok={report['ok']} "
            f"DAG v{report['dag']['dag_version']} "
            f"iron-plate={report['production']['iron-plate']} "
            f"copper-plate={report['production']['copper-plate']} "
            f"ups={report['ups']} "
            f"fault_recovered={report['fault_injection']['recovered']}"
        )
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
