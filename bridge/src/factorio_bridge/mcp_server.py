"""HTTP-only FastMCP server wrapper for Factorio 2.1 AI agents.

All gameplay action tools are generated directly from `ACTION_REGISTRY` in
`factorio_bridge.actions` so tool schemas stay synchronized with REST and Lua.
The server never opens a direct RCON connection (ADR-0001 / ADR-0004).
"""

from __future__ import annotations

import argparse
import contextlib
import inspect
import json
import os
import re
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, Literal

import httpx
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel, Field

from factorio_bridge.actions import ACTION_REGISTRY, ActionSpec
from factorio_bridge.sdk import (
    DEFAULT_BROKER_URL,
    FactorioAgentClient,
    FactorioApiError,
)

MAX_MCP_RESPONSE_BYTES = 1950
MAX_THOUGHT_CHARS = 48
SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

ADMIN_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "pause_agent",
        "resume_agent",
        "send_directive",
        "toggle_overlay",
        "reset_world",
    }
)

FACTORIO_GUIDE_URI = "factorio://guide"

FACTORIO_GUIDE_MARKDOWN = """# Factorio 2.1 Agent Gameplay Guide

## Quick-Start Loop
1. Call `spawn_agent(agent_id="eng-1")` once. Your session binds `agent_id` automatically for later calls.
2. Call `scan_resources(resource="iron-ore")` and `scan_resources(resource="coal")` to find clustered ore patches.
3. Call `move_to(x=..., y=...)` toward a patch's `nearest_tile`, then `mine_nearest(resource="iron-ore", count=5)`.
4. Inspect recipes with `get_recipes(craftable_only=true)` and hand-craft with `craft_item(recipe=..., count=1)`.
5. Check placement with `check_placement(name=..., x=..., y=..., direction=...)` before `place_entity`.
6. Transfer fuel/ore/plates using `insert_items` and `take_items`, targeting entities by `unit_number` from `scan_entities` or `place_entity`.

## Coordinate System & Directions
- `+X` is **east**, `-X` is **west**, `+Y` is **south**, `-Y` is **north**.
- Always pass cardinal string directions: `"north"`, `"east"`, `"south"`, or `"west"`. Never pass Factorio 1.1 numeric direction codes.

## Fair-Play Constraints
- You control a real `character` entity: walking follows pathfinding around trees/rocks/water, mining takes real mining time within resource reach (~2.7 tiles), and crafting/building consume real inventory items.
- Use `mine_nearest` only for natural entities (`resource`, `tree`, rocks). Use `pick_up_entity` to deconstruct placed buildings.
- Multi-tick actions (`move_to`, `mine_nearest`, `craft_item`, `wait_ticks`) default to `await_completion=true`. Long tasks return a non-error progress snapshot when `timeout_s` elapses; monitor with `get_task_status` or abort with `cancel_task`.

## Multi-Agent Coordination
- Claim a work zone or `task_key` with `reserve_zone` (default 120 s TTL; set `strict=true` to reject overlapping claims with `RESERVATION_CONFLICT`), inspect active claims via `list_reservations`, and free them via `release_reservation`.
- Broadcast short updates in game chat with `say(message=...)`, send direct bot-to-bot messages (with speech bubble and 3s comm line) via `message_agent(to_agent_id=..., message=...)`, and place shared map markers with `add_chart_tag(x=..., y=..., text=..., icon=...)`.

## Directives & Error Recovery
- Check `pending_directives` returned in `get_agent_state`, `get_pending_directives`, and every action reply.
- After handling an operator instruction, call `acknowledge_directive(directive_id=..., status="acknowledged", note=...)`.
- Every error returns `{code, message, details, hint}`:
  - `OUT_OF_REACH`: call `move_to` closer to the target coordinates.
  - `COLLISION`: retry at `details.nearest_valid_position` or call `check_placement`.
  - `MISSING_ITEM`: mine, smelt, or craft the exact missing item counts in `details`.
  - `AGENT_PAUSED`: wait until the operator resumes the agent.
"""


def _clip_thought(text: str) -> str:
    single = " ".join(text.split())
    if len(single) <= MAX_THOUGHT_CHARS:
        return single
    return single[: MAX_THOUGHT_CHARS - 3].rstrip() + "..."


def _fmt_coord(value: Any) -> str:
    if isinstance(value, (int, float)):
        return f"{value:.0f}" if abs(value - round(value)) < 0.05 else f"{value:.1f}"
    return str(value)


def generate_default_thought(action: str, params: dict[str, Any]) -> str:
    """Build a concise <=48-char thought label when a gameplay tool omits `thought`."""
    if action == "move_to":
        return _clip_thought(f"Moving to ({_fmt_coord(params.get('x'))}, {_fmt_coord(params.get('y'))})")
    if action == "mine_nearest":
        target = params.get("resource") or params.get("name") or params.get("entity_type") or "resource"
        count = params.get("count", 1)
        return _clip_thought(f"Mining {count}x {target}")
    if action == "craft_item":
        return _clip_thought(f"Crafting {params.get('count', 1)}x {params.get('recipe', 'item')}")
    if action == "place_entity":
        direction = params.get("direction", "north")
        return _clip_thought(f"Placing {params.get('name', 'entity')} ({direction})")
    if action == "rotate_entity":
        direction = params.get("direction") or ("ccw" if params.get("reverse") else "cw")
        return _clip_thought(f"Rotating entity ({direction})")
    if action == "pick_up_entity":
        unit = params.get("unit_number")
        suffix = f"#{unit}" if unit is not None else f"({_fmt_coord(params.get('x'))},{_fmt_coord(params.get('y'))})"
        return _clip_thought(f"Picking up entity {suffix}")
    if action == "repair_entity":
        unit = params.get("unit_number")
        suffix = f"#{unit}" if unit is not None else f"({_fmt_coord(params.get('x'))},{_fmt_coord(params.get('y'))})"
        return _clip_thought(f"Repairing entity {suffix}")
    if action == "insert_items":
        return _clip_thought(f"Inserting {params.get('count', 1)}x {params.get('item', 'item')}")
    if action == "take_items":
        return _clip_thought(f"Taking {params.get('count', 50)}x {params.get('item', 'item')}")
    if action == "set_recipe":
        recipe = params.get("recipe") or "clear"
        return _clip_thought(f"Setting recipe: {recipe}")
    if action == "set_research":
        return _clip_thought(f"Researching {params.get('technology', 'tech')}")
    if action == "cancel_task":
        return "Cancelling active task"
    if action == "get_task_status":
        return "Checking task status"
    if action == "wait_ticks":
        return _clip_thought(f"Waiting {params.get('ticks', 60)} ticks")
    if action == "scan_resources":
        res = params.get("resource") or "resources"
        return _clip_thought(f"Scanning {res} patches")
    if action == "scan_entities":
        ent = params.get("name") or params.get("type") or "entities"
        return _clip_thought(f"Scanning nearby {ent}")
    if action == "scan_hostiles":
        return _clip_thought(f"Scanning hostiles (r={_fmt_coord(params.get('radius', 48))})")
    if action == "scan_water_edges":
        return _clip_thought(f"Scanning water edges (r={_fmt_coord(params.get('radius', 48))})")
    if action == "scan_buildable_area":
        w = params.get("width", 8)
        h = params.get("height", 8)
        return _clip_thought(f"Scanning {w}x{h} buildable parcels")
    if action == "inspect_entity":
        unit = params.get("unit_number")
        return _clip_thought(f"Inspecting entity #{unit}" if unit is not None else "Inspecting entity")
    if action == "check_placement":
        return _clip_thought(f"Checking build: {params.get('name', 'entity')}")
    if action == "get_recipes":
        search = params.get("search") or params.get("category") or "recipes"
        return _clip_thought(f"Listing {search}")
    if action == "get_technologies":
        search = params.get("search") or "technologies"
        return _clip_thought(f"Listing {search}")
    if action == "say":
        msg = params.get("message") or "chat"
        return _clip_thought(f"Saying: {msg}")
    if action == "message_agent":
        to_id = params.get("to_agent_id") or "agent"
        msg = params.get("message") or "ping"
        return _clip_thought(f"To {to_id}: {msg}")
    if action == "add_chart_tag":
        label = params.get("text") or params.get("icon") or "marker"
        return _clip_thought(f"Tagging map: {label}")
    return _clip_thought(action.replace("_", " ").capitalize())


def _dump_compact(payload: dict[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def _trim_large_lists(obj: Any, max_items: int) -> Any:
    if isinstance(obj, list):
        if len(obj) > max_items:
            return [_trim_large_lists(item, max_items) for item in obj[:max_items]]
        return [_trim_large_lists(item, max_items) for item in obj]
    if isinstance(obj, dict):
        return {k: _trim_large_lists(v, max_items) for k, v in obj.items()}
    return obj


def _truncate_utf8(text: str, max_bytes: int) -> str:
    if max_bytes <= 0:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    ellipsis = "..."
    if max_bytes <= len(ellipsis):
        return raw[:max_bytes].decode("utf-8", errors="ignore")
    clipped = raw[: max_bytes - len(ellipsis)].decode("utf-8", errors="ignore")
    return clipped + ellipsis


def _validate_identifier(value: str, *, field_name: str) -> str:
    if not isinstance(value, str) or not SAFE_IDENTIFIER_RE.fullmatch(value):
        raise FactorioApiError(
            status_code=400,
            code="INVALID_PARAMS",
            message=f"Invalid {field_name}: must match ^[A-Za-z0-9_-]{{1,64}}$.",
            details={"field": field_name, "value": str(value)[:80]},
            hint=f"Use 1-64 ASCII letters, digits, underscores, or hyphens for {field_name}.",
        )
    return value


def format_mcp_response(payload: dict[str, Any], *, max_bytes: int = MAX_MCP_RESPONSE_BYTES) -> str:
    """Serialize response as compact JSON, trimming list tails and oversized errors to `max_bytes`."""
    encoded = _dump_compact(payload)
    if len(encoded.encode("utf-8")) <= max_bytes:
        return encoded

    for cap in (12, 8, 5, 3, 1):
        candidate = _trim_large_lists(payload, cap)
        if isinstance(candidate, dict):
            candidate["truncated"] = True
        encoded = _dump_compact(candidate)
        if len(encoded.encode("utf-8")) <= max_bytes:
            return encoded

    fallback: dict[str, Any] = {
        "ok": bool(payload.get("ok", True)),
        "truncated": True,
    }
    if "tick" in payload:
        fallback["tick"] = payload["tick"]
    if "error" in payload and payload["error"]:
        err = payload["error"]
        fallback["error"] = err
        encoded = _dump_compact(fallback)
        if len(encoded.encode("utf-8")) <= max_bytes:
            return encoded

        if isinstance(err, dict):
            code = str(err.get("code", "ERROR"))[:64]
            message = str(err.get("message", ""))
            hint = str(err.get("hint", "")) if err.get("hint") else ""

            capped_err: dict[str, Any] = {"code": code, "message": message}
            if hint:
                capped_err["hint"] = hint
            if err.get("details"):
                capped_err["details"] = {"truncated": True}
            fallback["error"] = capped_err
            encoded = _dump_compact(fallback)
            if len(encoded.encode("utf-8")) <= max_bytes:
                return encoded

            capped_err.pop("details", None)
            if hint:
                capped_err["hint"] = _truncate_utf8(hint, max(32, max_bytes // 4))
                fallback["error"] = capped_err
                encoded = _dump_compact(fallback)
                if len(encoded.encode("utf-8")) <= max_bytes:
                    return encoded
                capped_err.pop("hint", None)

            skeleton = _dump_compact({**fallback, "error": {"code": code, "message": ""}})
            budget = max(0, max_bytes - len(skeleton.encode("utf-8")))
            while True:
                capped_err["message"] = _truncate_utf8(message, budget)
                fallback["error"] = capped_err
                encoded = _dump_compact(fallback)
                over = len(encoded.encode("utf-8")) - max_bytes
                if over <= 0 or budget == 0:
                    return encoded
                budget = max(0, budget - max(over, 16))
        else:
            skeleton = _dump_compact({**fallback, "error": ""})
            budget = max(0, max_bytes - len(skeleton.encode("utf-8")))
            fallback["error"] = _truncate_utf8(str(err), budget)
            return _dump_compact(fallback)
    return _dump_compact(fallback)


def _compact_agent_state(raw: dict[str, Any]) -> dict[str, Any]:
    """Return a concise agent state snapshot tailored for LLM context budgets."""
    pending = [
        {
            "directive_id": d.get("directive_id"),
            "text": d.get("text"),
            "status": d.get("status"),
        }
        for d in raw.get("pending_directives", [])
        if isinstance(d, dict)
    ]
    inventory = raw.get("inventory") if isinstance(raw.get("inventory"), dict) else {}
    top_inventory = dict(
        sorted(inventory.items(), key=lambda kv: (-int(kv[1]), str(kv[0])))[:20]
    )
    active_task = raw.get("active_task") if isinstance(raw.get("active_task"), dict) else {}
    compact_task = {k: v for k, v in active_task.items() if v is not None}

    result: dict[str, Any] = {
        "ok": True,
        "id": raw.get("id"),
        "role": raw.get("role"),
        "tick": raw.get("tick", 0),
        "position": raw.get("position", {"x": 0.0, "y": 0.0}),
        "health": raw.get("health", 0.0),
        "paused": bool(raw.get("paused", False)),
        "active_task": compact_task,
        "thought_summary": raw.get("thought_summary", ""),
        "inventory": top_inventory,
        "crafting_queue": raw.get("crafting_queue", []),
        "stats": raw.get("stats", {}),
        "pending_directives": pending,
    }
    if raw.get("parent_agent_id"):
        result["parent_agent_id"] = raw["parent_agent_id"]
    return result


def _compact_telemetry_summary(raw: dict[str, Any]) -> dict[str, Any]:
    """Compress TelemetrySnapshot into a compact (<2 KB) factory summary."""
    agents_out = []
    for agent in raw.get("agents", []):
        if not isinstance(agent, dict):
            continue
        task = agent.get("active_task") if isinstance(agent.get("active_task"), dict) else {}
        entry: dict[str, Any] = {
            "id": agent.get("id"),
            "role": agent.get("role", "engineer"),
            "pos": agent.get("position", {}),
            "paused": bool(agent.get("paused", False)),
            "task": task.get("kind", "idle"),
            "stats": agent.get("stats", {}),
            "pending_directives": agent.get("unacknowledged_directives", 0),
        }
        if agent.get("parent_agent_id"):
            entry["parent_agent_id"] = agent["parent_agent_id"]
        agents_out.append(entry)

    prod = raw.get("production") if isinstance(raw.get("production"), dict) else {}
    produced_total = prod.get("items_produced_total", {})
    produced_rate = prod.get("items_produced_per_min", {})
    top_total = dict(
        sorted(produced_total.items(), key=lambda kv: (-int(kv[1]), str(kv[0])))[:10]
    )
    top_rate = dict(
        sorted(produced_rate.items(), key=lambda kv: (-float(kv[1]), str(kv[0])))[:10]
    )

    power = raw.get("power") if isinstance(raw.get("power"), dict) else {}
    research = raw.get("research") if isinstance(raw.get("research"), dict) else {}

    return {
        "ok": True,
        "tick": raw.get("tick", 0),
        "ups": raw.get("ups", 60.0),
        "overlay_enabled": bool(raw.get("overlay_enabled", True)),
        "agent_count": len(agents_out),
        "agents": agents_out,
        "production": {
            "produced_total": top_total,
            "produced_per_min": top_rate,
        },
        "power": {
            "network_count": power.get("network_count", 0),
            "production_watts": power.get("production_watts", 0.0),
            "consumption_watts": power.get("consumption_watts", 0.0),
        },
        "research": research,
    }


def _compact_action_reply(raw: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {
        "ok": bool(raw.get("ok", True)),
        "tick": raw.get("tick", 0),
        "data": raw.get("data"),
    }
    pending = raw.get("pending_directives")
    if isinstance(pending, list) and pending:
        out["pending_directives"] = [
            {
                "directive_id": d.get("directive_id"),
                "text": d.get("text"),
                "status": d.get("status"),
            }
            for d in pending
            if isinstance(d, dict)
        ]
    return out


@dataclass
class McpSessionState:
    """Mutable per-MCP-server session state tracking the auto-bound default `agent_id`."""

    default_agent_id: str | None = None

    def resolve_agent_id(self, explicit: str | None) -> str:
        raw = explicit if explicit is not None else self.default_agent_id
        if raw is None or raw == "":
            raise FactorioApiError(
                status_code=400,
                code="NO_AGENT_BOUND",
                message="No agent_id provided and no session default agent is bound.",
                hint="Call spawn_agent first, pass agent_id explicitly, or set FACTORIO_AGENT_ID.",
            )
        return _validate_identifier(raw, field_name="agent_id")


class _ClientPool:
    """Lazily initializes one keep-alive HTTP client per server and closes it cleanly."""

    def __init__(
        self,
        broker_url: str,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        client_factory: Callable[[], FactorioAgentClient] | None = None,
    ) -> None:
        self._broker_url = broker_url
        self._transport = transport
        self._client_factory = client_factory
        self._client: FactorioAgentClient | None = None

    def get(self) -> FactorioAgentClient:
        if self._client is None:
            if self._client_factory is not None:
                self._client = self._client_factory()
            else:
                self._client = FactorioAgentClient(
                    self._broker_url,
                    transport=self._transport,
                )
        return self._client

    async def aclose(self) -> None:
        if self._client is not None:
            client = self._client
            self._client = None
            await client.aclose()


def _make_action_tool_handler(
    spec: ActionSpec,
    session: McpSessionState,
    pool: _ClientPool,
) -> Callable[..., Any]:
    """Generate a FastMCP tool handler directly from an `ActionSpec` in `ACTION_REGISTRY`."""
    params: list[inspect.Parameter] = []
    annotations: dict[str, Any] = {"return": str}

    for field_name, field_info in spec.params_model.model_fields.items():
        field_type = field_info.annotation
        annotated_type = Annotated[
            (field_type, Field(description=field_info.description or ""), *field_info.metadata)
        ]
        if field_info.is_required():
            param = inspect.Parameter(
                field_name,
                inspect.Parameter.KEYWORD_ONLY,
                annotation=annotated_type,
            )
        else:
            param = inspect.Parameter(
                field_name,
                inspect.Parameter.KEYWORD_ONLY,
                default=field_info.default,
                annotation=annotated_type,
            )
        params.append(param)
        annotations[field_name] = annotated_type

    agent_ann = Annotated[
        str | None,
        Field(description="Target agent_id (defaults to session-bound agent)."),
    ]
    params.append(
        inspect.Parameter(
            "agent_id",
            inspect.Parameter.KEYWORD_ONLY,
            default=None,
            annotation=agent_ann,
        )
    )
    annotations["agent_id"] = agent_ann

    async def _action_tool(**kwargs: Any) -> str:
        explicit_agent_id = kwargs.pop("agent_id", None)
        try:
            target_agent = session.resolve_agent_id(explicit_agent_id)
            cleaned = {
                k: (v.model_dump(mode="json") if isinstance(v, BaseModel) else v)
                for k, v in kwargs.items()
                if v is not None
            }
            raw_thought = cleaned.get("thought")
            if not isinstance(raw_thought, str) or not raw_thought.strip():
                cleaned["thought"] = generate_default_thought(spec.name, cleaned)
            reply = await pool.get().call_action(target_agent, spec.name, cleaned)
            return format_mcp_response(_compact_action_reply(reply))
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    _action_tool.__name__ = spec.name
    _action_tool.__qualname__ = spec.name
    _action_tool.__doc__ = spec.description
    _action_tool.__signature__ = inspect.Signature(params, return_annotation=str)  # type: ignore[attr-defined]
    _action_tool.__annotations__ = annotations
    return _action_tool


def create_mcp_server(
    *,
    broker_url: str | None = None,
    default_agent_id: str | None = None,
    expose_admin_tools: bool = False,
    host: str = "127.0.0.1",
    port: int = 8080,
    transport: httpx.AsyncBaseTransport | None = None,
    client_factory: Callable[[], FactorioAgentClient] | None = None,
) -> FastMCP:
    """Create a FastMCP server exposing gameplay (and optional admin) tools over HTTP."""
    resolved_url = (
        broker_url
        or os.environ.get("FACTORIO_BROKER_URL")
        or DEFAULT_BROKER_URL
    ).strip()
    resolved_agent = default_agent_id if default_agent_id is not None else (
        os.environ.get("FACTORIO_AGENT_ID") or None
    )
    session = McpSessionState(default_agent_id=resolved_agent)
    pool = _ClientPool(resolved_url, transport=transport, client_factory=client_factory)

    @contextlib.asynccontextmanager
    async def _lifespan(_server: FastMCP) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await pool.aclose()

    mcp = FastMCP(
        name="factorio-agent",
        instructions=(
            "Control fair-play Factorio 2.1 engineer agents via the single-writer FastAPI broker. "
            "Read factorio://guide first for coordinates, cardinal directions, and error-recovery rules."
        ),
        host=host,
        port=port,
        lifespan=_lifespan,
    )

    # Expose lifecycle & state handles cleanly for programmatic callers and unit tests.
    mcp._factorio_session = session  # type: ignore[attr-defined]
    mcp._factorio_close = pool.aclose  # type: ignore[attr-defined]

    @mcp.resource(
        FACTORIO_GUIDE_URI,
        name="Factorio 2.1 Gameplay Guide",
        description="Concise Factorio 2.1 coordinate system, fair-play rules, and error-recovery guide.",
        mime_type="text/markdown",
    )
    def factorio_guide() -> str:
        return FACTORIO_GUIDE_MARKDOWN

    # --- Core Gameplay Lifecycle & Observability Tools ---

    @mcp.tool(
        name="spawn_agent",
        description=(
            "Spawn a Factorio engineer character and auto-bind it as the default session agent "
            "if no session agent is bound yet."
        ),
    )
    async def spawn_agent(
        agent_id: Annotated[str, Field(description="Unique agent identifier (letters, digits, _, -).")],
        starter_kit: Annotated[
            Literal["freeplay", "empty"],
            Field(description="Starting inventory kit ('freeplay' or 'empty')."),
        ] = "freeplay",
        parent_agent_id: Annotated[
            str | None,
            Field(description="Optional parent agent_id when spawning a sub-agent."),
        ] = None,
        role: Annotated[
            str,
            Field(description="Short agent role label (<= 24 chars, e.g. 'engineer', 'miner', 'smelter')."),
        ] = "engineer",
        color: Annotated[
            str | None,
            Field(description="Optional #RRGGBB hex overlay color override."),
        ] = None,
        x: Annotated[float | None, Field(description="Optional spawn X coordinate.")] = None,
        y: Annotated[float | None, Field(description="Optional spawn Y coordinate.")] = None,
    ) -> str:
        try:
            _validate_identifier(agent_id, field_name="agent_id")
            if parent_agent_id is not None:
                _validate_identifier(parent_agent_id, field_name="parent_agent_id")
            if (x is None) != (y is None):
                raise FactorioApiError(
                    status_code=400,
                    code="INVALID_PARAMS",
                    message="Both x and y must be provided together when specifying a spawn position.",
                    details={"x": x, "y": y},
                    hint="Provide both x and y, or omit both.",
                )
            position = {"x": x, "y": y} if (x is not None and y is not None) else None
            handle = await pool.get().spawn_agent(
                agent_id,
                parent_agent_id=parent_agent_id,
                role=role,
                color=color,
                starter_kit=starter_kit,
                position=position,
            )
            if session.default_agent_id is None:
                session.default_agent_id = agent_id
            summary = handle.summary or {"id": agent_id}
            reply: dict[str, Any] = {
                "ok": True,
                "agent_id": agent_id,
                "bound_as_default": session.default_agent_id == agent_id,
                "role": summary.get("role", role),
                "color": summary.get("color"),
                "unit_number": summary.get("unit_number"),
                "position": summary.get("position"),
                "inventory": summary.get("inventory", {}),
            }
            if summary.get("parent_agent_id"):
                reply["parent_agent_id"] = summary["parent_agent_id"]
            return format_mcp_response(reply)
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    @mcp.tool(
        name="remove_agent",
        description="Despawn an agent character and clean up its overlay labels.",
    )
    async def remove_agent(
        agent_id: Annotated[
            str | None,
            Field(description="Target agent_id (defaults to session-bound agent)."),
        ] = None,
    ) -> str:
        try:
            target = session.resolve_agent_id(agent_id)
            result = await pool.get().remove_agent(target)
            if session.default_agent_id == target:
                session.default_agent_id = None
            return format_mcp_response({"ok": True, **result})
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    @mcp.tool(
        name="get_agent_state",
        description=(
            "Return the agent's position, health, paused status, active task, top inventory items, "
            "stats, and any pending operator directives."
        ),
    )
    async def get_agent_state(
        agent_id: Annotated[
            str | None,
            Field(description="Target agent_id (defaults to session-bound agent)."),
        ] = None,
    ) -> str:
        try:
            target = session.resolve_agent_id(agent_id)
            raw = await pool.get().get_state(target)
            return format_mcp_response(_compact_agent_state(raw))
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    @mcp.tool(
        name="get_telemetry_summary",
        description=(
            "Return a compact factory telemetry summary: tick, UPS, active agents, top item "
            "production totals/rates, electric network power, and active research."
        ),
    )
    async def get_telemetry_summary(
        fresh: Annotated[
            bool,
            Field(description="Force an immediate live RCON telemetry poll instead of cached snapshot."),
        ] = False,
    ) -> str:
        try:
            raw = await pool.get().get_telemetry(fresh=fresh)
            return format_mcp_response(_compact_telemetry_summary(raw))
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    @mcp.tool(
        name="get_pending_directives",
        description="List queued operator directives waiting for acknowledgement by the agent.",
    )
    async def get_pending_directives(
        agent_id: Annotated[
            str | None,
            Field(description="Target agent_id (defaults to session-bound agent)."),
        ] = None,
    ) -> str:
        try:
            target = session.resolve_agent_id(agent_id)
            raw = await pool.get().get_state(target)
            pending = [
                {
                    "directive_id": d.get("directive_id"),
                    "text": d.get("text"),
                    "status": d.get("status"),
                }
                for d in raw.get("pending_directives", [])
                if isinstance(d, dict)
            ]
            return format_mcp_response(
                {
                    "ok": True,
                    "agent_id": target,
                    "tick": raw.get("tick", 0),
                    "pending_directives": pending,
                }
            )
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    @mcp.tool(
        name="acknowledge_directive",
        description="Acknowledge (or mark failed) a queued operator directive from pending_directives.",
    )
    async def acknowledge_directive(
        directive_id: Annotated[str, Field(description="Directive ID from pending_directives.")],
        status: Annotated[
            Literal["acknowledged", "failed"],
            Field(description="Directive completion status."),
        ] = "acknowledged",
        note: Annotated[
            str | None,
            Field(description="Optional short note explaining how the directive was handled."),
        ] = None,
        agent_id: Annotated[
            str | None,
            Field(description="Target agent_id (defaults to session-bound agent)."),
        ] = None,
    ) -> str:
        try:
            target = session.resolve_agent_id(agent_id)
            validated_directive_id = _validate_identifier(directive_id, field_name="directive_id")
            record = await pool.get().acknowledge_directive(
                target,
                validated_directive_id,
                status=status,
                note=note,
            )
            return format_mcp_response({"ok": True, **record})
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    @mcp.tool(
        name="reserve_zone",
        description=(
            "Claim a spatial build zone and/or task_key for multi-agent coordination (default 120s TTL). "
            "Returns advisory conflict warnings by default, or RESERVATION_CONFLICT when strict=true."
        ),
    )
    async def reserve_zone(
        label: Annotated[str, Field(description="Short human-readable zone/task label (<= 48 chars).")] = "zone",
        left_top_x: Annotated[float | None, Field(description="Zone bounding box left_top X coordinate.")] = None,
        left_top_y: Annotated[float | None, Field(description="Zone bounding box left_top Y coordinate.")] = None,
        right_bottom_x: Annotated[float | None, Field(description="Zone bounding box right_bottom X coordinate.")] = None,
        right_bottom_y: Annotated[float | None, Field(description="Zone bounding box right_bottom Y coordinate.")] = None,
        task_key: Annotated[str | None, Field(description="Optional logical task key to claim (<= 64 chars).")] = None,
        strict: Annotated[
            bool,
            Field(description="Reject overlapping claims with RESERVATION_CONFLICT when true."),
        ] = False,
        ttl_s: Annotated[
            float,
            Field(description="Reservation heartbeat TTL in seconds (10..600, default 120)."),
        ] = 120.0,
        agent_id: Annotated[
            str | None,
            Field(description="Target agent_id (defaults to session-bound agent)."),
        ] = None,
    ) -> str:
        try:
            target = session.resolve_agent_id(agent_id)
            coords = (left_top_x, left_top_y, right_bottom_x, right_bottom_y)
            area: dict[str, Any] | None = None
            if any(c is not None for c in coords):
                if not all(c is not None for c in coords):
                    raise FactorioApiError(
                        status_code=400,
                        code="INVALID_PARAMS",
                        message="All four area coordinates (left_top_x, left_top_y, right_bottom_x, right_bottom_y) must be provided together.",
                        hint="Provide all four area coordinates or omit them and pass task_key.",
                    )
                area = {
                    "left_top": {"x": float(left_top_x), "y": float(left_top_y)},  # type: ignore[arg-type]
                    "right_bottom": {"x": float(right_bottom_x), "y": float(right_bottom_y)},  # type: ignore[arg-type]
                }
            res = await pool.get().create_reservation(
                target,
                label=label,
                area=area,
                task_key=task_key,
                strict=strict,
                ttl_s=ttl_s,
            )
            return format_mcp_response({"ok": True, **res})
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    @mcp.tool(
        name="list_reservations",
        description="List active multi-agent zone and task reservations (optionally filtered by agent_id).",
    )
    async def list_reservations(
        agent_id: Annotated[
            str | None,
            Field(description="Optional agent_id filter; omit to list all active reservations."),
        ] = None,
    ) -> str:
        try:
            validated_agent = (
                _validate_identifier(agent_id, field_name="agent_id")
                if agent_id is not None
                else None
            )
            records = await pool.get().list_reservations(agent_id=validated_agent)
            return format_mcp_response({"ok": True, "reservations": records})
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    @mcp.tool(
        name="release_reservation",
        description="Release an active zone or task reservation by reservation_id.",
    )
    async def release_reservation(
        reservation_id: Annotated[str, Field(description="Reservation ID returned by reserve_zone or list_reservations.")],
    ) -> str:
        try:
            validated_id = _validate_identifier(reservation_id, field_name="reservation_id")
            res = await pool.get().release_reservation(validated_id)
            return format_mcp_response({"ok": True, **res})
        except FactorioApiError as exc:
            return format_mcp_response(exc.to_response_dict())

    # --- Registry-Driven Gameplay Action Tools (all 25 actions from ACTION_REGISTRY) ---

    for spec in ACTION_REGISTRY.values():
        handler = _make_action_tool_handler(spec, session, pool)
        mcp.add_tool(handler, name=spec.name, description=spec.description)

    # --- Optional Operator / Admin Tools (gated by --expose-admin-tools) ---

    if expose_admin_tools:

        @mcp.tool(
            name="pause_agent",
            description="[Admin] Pause an agent in both Lua and the broker, halting its active task.",
        )
        async def pause_agent(
            agent_id: Annotated[
                str | None,
                Field(description="Target agent_id (defaults to session-bound agent)."),
            ] = None,
        ) -> str:
            try:
                target = session.resolve_agent_id(agent_id)
                res = await pool.get().pause_agent(target)
                return format_mcp_response({"ok": True, **res})
            except FactorioApiError as exc:
                return format_mcp_response(exc.to_response_dict())

        @mcp.tool(
            name="resume_agent",
            description="[Admin] Resume a paused agent in both Lua and the broker.",
        )
        async def resume_agent(
            agent_id: Annotated[
                str | None,
                Field(description="Target agent_id (defaults to session-bound agent)."),
            ] = None,
        ) -> str:
            try:
                target = session.resolve_agent_id(agent_id)
                res = await pool.get().resume_agent(target)
                return format_mcp_response({"ok": True, **res})
            except FactorioApiError as exc:
                return format_mcp_response(exc.to_response_dict())

        @mcp.tool(
            name="send_directive",
            description="[Admin] Queue an operator directive into an agent's inbox (optionally pausing it).",
        )
        async def send_directive(
            text: Annotated[str, Field(description="Directive text for the agent (<= 500 chars).")],
            pause: Annotated[
                bool,
                Field(description="Atomically pause the agent before queuing the directive."),
            ] = False,
            agent_id: Annotated[
                str | None,
                Field(description="Target agent_id (defaults to session-bound agent)."),
            ] = None,
        ) -> str:
            try:
                target = session.resolve_agent_id(agent_id)
                res = await pool.get().send_directive(target, text, pause=pause)
                return format_mcp_response({"ok": True, **res})
            except FactorioApiError as exc:
                return format_mcp_response(exc.to_response_dict())

        @mcp.tool(
            name="toggle_overlay",
            description="[Admin] Enable or disable world-space LuaRendering agent labels in Factorio.",
        )
        async def toggle_overlay(
            enabled: Annotated[bool, Field(description="True to show overlays, False to hide them.")],
        ) -> str:
            try:
                res = await pool.get().toggle_overlay(enabled)
                return format_mcp_response({"ok": True, **res})
            except FactorioApiError as exc:
                return format_mcp_response(exc.to_response_dict())

        @mcp.tool(
            name="reset_world",
            description="[Admin] Reset broker directive/pause state and rotate the active JSONL run log.",
        )
        async def reset_world() -> str:
            try:
                res = await pool.get().reset_world()
                return format_mcp_response(res)
            except FactorioApiError as exc:
                return format_mcp_response(exc.to_response_dict())

    return mcp


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="factorio-mcp",
        description="HTTP-only FastMCP server for controlling Factorio 2.1 AI agents.",
    )
    parser.add_argument(
        "--transport",
        choices=("stdio", "streamable-http"),
        default="stdio",
        help="MCP transport protocol (default: stdio).",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Bind host when using --transport streamable-http (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8080,
        help="Bind port when using --transport streamable-http (default: 8080).",
    )
    parser.add_argument(
        "--broker-url",
        default=os.environ.get("FACTORIO_BROKER_URL") or DEFAULT_BROKER_URL,
        help=f"FastAPI broker base URL (default: $FACTORIO_BROKER_URL or {DEFAULT_BROKER_URL}).",
    )
    parser.add_argument(
        "--agent-id",
        default=os.environ.get("FACTORIO_AGENT_ID") or None,
        help="Optional default session agent_id (default: $FACTORIO_AGENT_ID).",
    )
    parser.add_argument(
        "--expose-admin-tools",
        action="store_true",
        default=False,
        help="Register operator/admin tools (pause_agent, resume_agent, send_directive, toggle_overlay, reset_world).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_arg_parser().parse_args(argv)
    server = create_mcp_server(
        broker_url=args.broker_url,
        default_agent_id=args.agent_id,
        expose_admin_tools=args.expose_admin_tools,
        host=args.host,
        port=args.port,
    )
    server.run(transport=args.transport)


if __name__ == "__main__":
    main()
