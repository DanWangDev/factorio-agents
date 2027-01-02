"""HTTP-only async and sync Python SDKs for the Factorio 2.1 FastAPI bridge broker.

This module communicates exclusively over HTTP REST and WebSockets (`WS /ws/events`)
with the single-writer FastAPI broker (see ADR-0001 and ADR-0004). It never opens a
direct RCON socket to Factorio.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any, Literal
from urllib.parse import quote, urlparse, urlunparse

import httpx
import websockets
from websockets.exceptions import WebSocketException

from factorio_bridge.actions import Direction
from factorio_bridge.dag import DagSnapshot
from factorio_bridge.models import (
    Position,
    ReservationArea,
    SwarmPreset,
    SwarmRunnerStateKind,
)

DEFAULT_BROKER_URL = "http://127.0.0.1:8000"
SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
BROKER_UNREACHABLE_HINT = (
    "Start the stack with python scripts/dev.py up and ensure the FastAPI broker is running."
)

TakeInventoryKind = Literal["auto", "output", "fuel", "input", "chest", "ammo"]
InsertInventoryKind = Literal["auto", "fuel", "input", "chest", "ammo"]


class FactorioApiError(Exception):
    """Structured error returned by the Factorio bridge broker or HTTP transport."""

    def __init__(
        self,
        *,
        status_code: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
        hint: str = "",
    ) -> None:
        super().__init__(f"[{code}] {message}")
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details: dict[str, Any] = details if isinstance(details, dict) else {}
        self.hint = hint

    def to_error_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "code": self.code,
            "message": self.message,
        }
        if self.details:
            payload["details"] = self.details
        if self.hint:
            payload["hint"] = self.hint
        return payload

    def to_response_dict(self) -> dict[str, Any]:
        return {"ok": False, "error": self.to_error_dict()}


def _normalize_base_url(base_url: str | None) -> str:
    raw = (base_url or os.environ.get("FACTORIO_BROKER_URL") or DEFAULT_BROKER_URL).strip()
    return raw.rstrip("/")


def _http_to_ws_url(base_url: str, path: str = "/ws/events") -> str:
    parsed = urlparse(base_url)
    scheme = "wss" if parsed.scheme == "https" else "ws"
    base_path = parsed.path.rstrip("/")
    return urlunparse((scheme, parsed.netloc, f"{base_path}{path}", "", "", ""))


def _broker_unreachable_error(base_url: str, exc: Exception) -> FactorioApiError:
    return FactorioApiError(
        status_code=503,
        code="BROKER_UNREACHABLE",
        message=f"Cannot reach Factorio broker at {base_url}: {exc}",
        details={"broker_url": base_url},
        hint=BROKER_UNREACHABLE_HINT,
    )


def _broker_timeout_error(base_url: str, exc: Exception) -> FactorioApiError:
    return FactorioApiError(
        status_code=504,
        code="BROKER_TIMEOUT",
        message=f"Request to Factorio broker at {base_url} timed out: {exc}",
        details={"broker_url": base_url},
        hint="Increase timeout_s or poll get_task_status asynchronously.",
    )


def _parse_error_response(response: httpx.Response) -> FactorioApiError:
    status = response.status_code
    try:
        body = response.json()
    except ValueError:
        text = response.text.strip() or response.reason_phrase or f"HTTP {status}"
        return FactorioApiError(
            status_code=status,
            code=f"HTTP_{status}",
            message=text,
            hint="Inspect FastAPI broker logs for details.",
        )

    if isinstance(body, dict):
        err = body.get("error")
        if isinstance(err, dict) and err.get("code"):
            return FactorioApiError(
                status_code=status,
                code=str(err["code"]),
                message=str(err.get("message") or f"HTTP {status}"),
                details=err.get("details") if isinstance(err.get("details"), dict) else {},
                hint=str(err.get("hint") or ""),
            )
        detail = body.get("detail")
        if isinstance(detail, dict) and detail.get("code"):
            return FactorioApiError(
                status_code=status,
                code=str(detail["code"]),
                message=str(detail.get("message") or f"HTTP {status}"),
                details=detail.get("details") if isinstance(detail.get("details"), dict) else {},
                hint=str(detail.get("hint") or ""),
            )
        if isinstance(detail, list) and detail:
            first = detail[0] if isinstance(detail[0], dict) else {}
            loc = ".".join(str(p) for p in first.get("loc", ()))
            msg = str(first.get("msg") or "Validation error")
            return FactorioApiError(
                status_code=status,
                code="INVALID_PARAMS",
                message=f"{loc}: {msg}" if loc else msg,
                details={"errors": detail},
                hint="Check request parameters against the broker API schema.",
            )
        if isinstance(detail, str):
            return FactorioApiError(
                status_code=status,
                code=f"HTTP_{status}",
                message=detail,
            )

    return FactorioApiError(
        status_code=status,
        code=f"HTTP_{status}",
        message=f"Broker returned HTTP {status}",
    )


def _quote_segment(value: str, *, name: str = "path segment") -> str:
    """Validate and percent-encode a single URL path segment."""
    if not isinstance(value, str) or not value.strip() or value in (".", ".."):
        raise FactorioApiError(
            status_code=400,
            code="INVALID_PARAMS",
            message=f"{name} must be a non-empty path segment.",
            details={"field": name},
            hint=f"Provide a valid {name}.",
        )
    return quote(value, safe="")


def _validate_identifier(value: str, *, name: str = "agent_id") -> str:
    """Validate an identifier against SAFE_IDENTIFIER_RE (`^[A-Za-z0-9_-]{1,64}$`)."""
    if not isinstance(value, str) or not SAFE_IDENTIFIER_RE.fullmatch(value):
        raise FactorioApiError(
            status_code=400,
            code="INVALID_PARAMS",
            message=f"Invalid {name}: must match ^[A-Za-z0-9_-]{{1,64}}$.",
            details={"field": name, "value": str(value)[:80]},
            hint=f"Use 1-64 ASCII letters, digits, underscores, or hyphens for {name}.",
        )
    return value


def _strip_none(mapping: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in mapping.items() if value is not None}


def _compute_action_timeout(default_timeout_s: float, params: dict[str, Any] | None) -> float:
    if not params:
        return default_timeout_s
    if params.get("await_completion", True):
        raw_t = params.get("timeout_s")
        if isinstance(raw_t, (int, float)):
            return max(default_timeout_s, float(raw_t) + 10.0)
    return default_timeout_s


def _build_spawn_payload(
    agent_id: str,
    *,
    parent_agent_id: str | None = None,
    role: str = "engineer",
    color: str | None = None,
    starter_kit: Literal["freeplay", "empty"] = "freeplay",
    position: dict[str, float] | Position | None = None,
    force: str = "player",
    reflex_retreat_on_damage: bool | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "agent_id": agent_id,
        "role": role,
        "starter_kit": starter_kit,
        "force": force,
    }
    if reflex_retreat_on_damage is not None:
        payload["reflex_retreat_on_damage"] = reflex_retreat_on_damage
    if parent_agent_id is not None:
        payload["parent_agent_id"] = parent_agent_id
    if color is not None:
        payload["color"] = color
    if position is not None:
        if isinstance(position, Position):
            payload["position"] = {"x": position.x, "y": position.y}
        else:
            payload["position"] = {"x": float(position["x"]), "y": float(position["y"])}
    return payload


def _build_reservation_payload(
    agent_id: str,
    *,
    label: str = "zone",
    area: dict[str, Any] | ReservationArea | None = None,
    task_key: str | None = None,
    strict: bool = False,
    ttl_s: float = 120.0,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "agent_id": agent_id,
        "label": label,
        "strict": strict,
        "ttl_s": ttl_s,
    }
    if area is not None:
        payload["area"] = area.model_dump() if isinstance(area, ReservationArea) else area
    if task_key is not None:
        payload["task_key"] = task_key
    return payload


class AgentHandle:
    """Async handle bound to a single spawned Factorio agent."""

    def __init__(
        self,
        client: FactorioAgentClient,
        agent_id: str,
        *,
        summary: dict[str, Any] | None = None,
    ) -> None:
        self.client = client
        self.agent_id = agent_id
        self.summary = summary

    async def get_state(self) -> dict[str, Any]:
        return await self.client.get_state(self.agent_id)

    async def remove(self) -> dict[str, Any]:
        return await self.client.remove_agent(self.agent_id)

    async def pause(self) -> dict[str, Any]:
        return await self.client.pause_agent(self.agent_id)

    async def resume(self) -> dict[str, Any]:
        return await self.client.resume_agent(self.agent_id)

    async def send_directive(self, text: str, *, pause: bool = False) -> dict[str, Any]:
        return await self.client.send_directive(self.agent_id, text, pause=pause)

    async def acknowledge_directive(
        self,
        directive_id: str,
        *,
        status: Literal["acknowledged", "failed"] = "acknowledged",
        note: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.acknowledge_directive(
            self.agent_id,
            directive_id,
            status=status,
            note=note,
        )

    async def set_thought(self, thought: str) -> dict[str, Any]:
        return await self.client.set_thought(self.agent_id, thought)

    async def call_action(
        self,
        action: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await self.client.call_action(self.agent_id, action, params)

    async def move_to(
        self,
        x: float,
        y: float,
        *,
        radius: float = 1.0,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.move_to(
            self.agent_id,
            x,
            y,
            radius=radius,
            await_completion=await_completion,
            timeout_s=timeout_s,
            thought=thought,
        )

    async def mine_nearest(
        self,
        *,
        resource: str | None = None,
        name: str | None = None,
        entity_type: Literal["resource", "tree", "simple-entity"] | None = None,
        count: int = 1,
        radius: float = 10.0,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.mine_nearest(
            self.agent_id,
            resource=resource,
            name=name,
            entity_type=entity_type,
            count=count,
            radius=radius,
            await_completion=await_completion,
            timeout_s=timeout_s,
            thought=thought,
        )

    async def craft_item(
        self,
        recipe: str,
        *,
        count: int = 1,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.craft_item(
            self.agent_id,
            recipe,
            count=count,
            await_completion=await_completion,
            timeout_s=timeout_s,
            thought=thought,
        )

    async def place_entity(
        self,
        name: str,
        x: float,
        y: float,
        *,
        direction: Direction = "north",
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.place_entity(
            self.agent_id,
            name,
            x,
            y,
            direction=direction,
            thought=thought,
        )

    async def rotate_entity(
        self,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        direction: Direction | None = None,
        reverse: bool = False,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.rotate_entity(
            self.agent_id,
            unit_number=unit_number,
            x=x,
            y=y,
            direction=direction,
            reverse=reverse,
            thought=thought,
        )

    async def pick_up_entity(
        self,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.pick_up_entity(
            self.agent_id,
            unit_number=unit_number,
            x=x,
            y=y,
            thought=thought,
        )

    async def repair_entity(
        self,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        amount: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.repair_entity(
            self.agent_id,
            unit_number=unit_number,
            x=x,
            y=y,
            amount=amount,
            thought=thought,
        )

    async def insert_items(
        self,
        item: str,
        *,
        count: int = 1,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        inventory: InsertInventoryKind = "auto",
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.insert_items(
            self.agent_id,
            item,
            count=count,
            unit_number=unit_number,
            x=x,
            y=y,
            inventory=inventory,
            thought=thought,
        )

    async def take_items(
        self,
        item: str,
        *,
        count: int = 50,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        inventory: TakeInventoryKind = "auto",
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.take_items(
            self.agent_id,
            item,
            count=count,
            unit_number=unit_number,
            x=x,
            y=y,
            inventory=inventory,
            thought=thought,
        )

    async def set_recipe(
        self,
        *,
        recipe: str | None = None,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.set_recipe(
            self.agent_id,
            recipe=recipe,
            unit_number=unit_number,
            x=x,
            y=y,
            thought=thought,
        )

    async def set_research(
        self,
        technology: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.set_research(self.agent_id, technology, thought=thought)

    async def cancel_task(self, *, thought: str | None = None) -> dict[str, Any]:
        return await self.client.cancel_task(self.agent_id, thought=thought)

    async def get_task_status(
        self,
        *,
        task_id: str | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.get_task_status(
            self.agent_id,
            task_id=task_id,
            thought=thought,
        )

    async def wait_ticks(
        self,
        *,
        ticks: int = 60,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.wait_ticks(
            self.agent_id,
            ticks=ticks,
            await_completion=await_completion,
            timeout_s=timeout_s,
            thought=thought,
        )

    async def scan_resources(
        self,
        *,
        radius: float = 48.0,
        resource: str | None = None,
        limit: int = 10,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.scan_resources(
            self.agent_id,
            radius=radius,
            resource=resource,
            limit=limit,
            x=x,
            y=y,
            thought=thought,
        )

    find_resources = scan_resources

    async def scan_entities(
        self,
        *,
        radius: float = 32.0,
        name: str | None = None,
        type: str | None = None,
        force: str | None = None,
        limit: int = 25,
        offset: int = 0,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.scan_entities(
            self.agent_id,
            radius=radius,
            name=name,
            type=type,
            force=force,
            limit=limit,
            offset=offset,
            x=x,
            y=y,
            thought=thought,
        )

    async def scan_hostiles(
        self,
        *,
        radius: float = 48.0,
        limit: int = 20,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.scan_hostiles(
            self.agent_id,
            radius=radius,
            limit=limit,
            x=x,
            y=y,
            thought=thought,
        )

    async def scan_water_edges(
        self,
        *,
        radius: float = 48.0,
        limit: int = 8,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.scan_water_edges(
            self.agent_id,
            radius=radius,
            limit=limit,
            x=x,
            y=y,
            thought=thought,
        )

    async def scan_buildable_area(
        self,
        *,
        radius: float = 32.0,
        width: int = 8,
        height: int = 8,
        avoid_resources: bool = True,
        max_results: int = 6,
        origin: dict[str, float] | Position | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.scan_buildable_area(
            self.agent_id,
            radius=radius,
            width=width,
            height=height,
            avoid_resources=avoid_resources,
            max_results=max_results,
            origin=origin,
            thought=thought,
        )

    async def inspect_entity(
        self,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.inspect_entity(
            self.agent_id,
            unit_number=unit_number,
            x=x,
            y=y,
            thought=thought,
        )

    async def check_placement(
        self,
        name: str,
        x: float,
        y: float,
        *,
        direction: Direction = "north",
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.check_placement(
            self.agent_id,
            name,
            x,
            y,
            direction=direction,
            thought=thought,
        )

    async def get_recipes(
        self,
        *,
        category: str | None = None,
        craftable_only: bool = False,
        search: str | None = None,
        limit: int = 20,
        offset: int = 0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.get_recipes(
            self.agent_id,
            category=category,
            craftable_only=craftable_only,
            search=search,
            limit=limit,
            offset=offset,
            thought=thought,
        )

    async def get_technologies(
        self,
        *,
        researchable_only: bool = True,
        search: str | None = None,
        limit: int = 20,
        offset: int = 0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.get_technologies(
            self.agent_id,
            researchable_only=researchable_only,
            search=search,
            limit=limit,
            offset=offset,
            thought=thought,
        )

    async def say(
        self,
        message: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.say(self.agent_id, message, thought=thought)

    async def message_agent(
        self,
        to_agent_id: str,
        message: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.message_agent(
            self.agent_id,
            to_agent_id,
            message,
            thought=thought,
        )

    async def add_chart_tag(
        self,
        x: float,
        y: float,
        *,
        text: str = "",
        icon: str | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.add_chart_tag(
            self.agent_id,
            x,
            y,
            text=text,
            icon=icon,
            thought=thought,
        )

    async def reserve_zone(
        self,
        *,
        label: str = "zone",
        area: dict[str, Any] | ReservationArea | None = None,
        task_key: str | None = None,
        strict: bool = False,
        ttl_s: float = 120.0,
    ) -> dict[str, Any]:
        return await self.client.create_reservation(
            self.agent_id,
            label=label,
            area=area,
            task_key=task_key,
            strict=strict,
            ttl_s=ttl_s,
        )

    async def list_reservations(self) -> list[dict[str, Any]]:
        return await self.client.list_reservations(agent_id=self.agent_id)

    async def renew_reservation(
        self,
        reservation_id: str,
        *,
        ttl_s: float = 120.0,
    ) -> dict[str, Any]:
        return await self.client.renew_reservation(reservation_id, ttl_s=ttl_s)

    async def release_reservation(self, reservation_id: str) -> dict[str, Any]:
        return await self.client.release_reservation(reservation_id)


class FactorioAgentClient:
    """Async HTTP-only client for the Factorio FastAPI bridge broker."""

    def __init__(
        self,
        base_url: str | None = None,
        *,
        timeout_s: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = _normalize_base_url(base_url)
        self._timeout_s = timeout_s
        self._owns_client = client is None
        self._client = (
            client
            if client is not None
            else httpx.AsyncClient(
                base_url=self.base_url,
                timeout=timeout_s,
                transport=transport,
            )
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> FactorioAgentClient:
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.aclose()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> Any:
        request_kwargs: dict[str, Any] = {
            "json": json_body,
            "params": params,
        }
        if timeout_s is not None:
            request_kwargs["timeout"] = timeout_s
        try:
            response = await self._client.request(method, path, **request_kwargs)
        except (
            httpx.ConnectError,
            httpx.ConnectTimeout,
            httpx.NetworkError,
            httpx.RemoteProtocolError,
        ) as exc:
            raise _broker_unreachable_error(self.base_url, exc) from exc
        except httpx.TimeoutException as exc:
            raise _broker_timeout_error(self.base_url, exc) from exc
        except httpx.HTTPError as exc:
            raise _broker_unreachable_error(self.base_url, exc) from exc

        if response.status_code >= 400:
            raise _parse_error_response(response)
        return response.json()

    def agent(self, agent_id: str) -> AgentHandle:
        """Return a scoped handle for an existing agent without making an HTTP call."""
        return AgentHandle(self, agent_id)

    async def get_health(self) -> dict[str, Any]:
        return await self._request("GET", "/api/health")

    async def get_telemetry(self, *, fresh: bool = False) -> dict[str, Any]:
        return await self._request("GET", "/api/telemetry", params={"fresh": str(fresh).lower()})

    async def get_dag_snapshot(self) -> dict[str, Any] | None:
        return await self._request("GET", "/api/dag")

    async def publish_dag_snapshot(
        self,
        snapshot: dict[str, Any] | DagSnapshot,
    ) -> dict[str, Any]:
        body = snapshot.model_dump() if isinstance(snapshot, DagSnapshot) else dict(snapshot)
        return await self._request("POST", "/api/dag", json_body=body)

    async def get_swarm_control(self) -> dict[str, Any]:
        return await self._request("GET", "/api/swarm/control")

    async def update_swarm_control(
        self,
        *,
        goal: str | None = None,
        preset: str | None = None,
        mode: str | None = None,
        policy_mode: Literal["gemini", "heuristic"] | None = None,
        effective_policy_mode: str | None = None,
        runner_state: SwarmRunnerStateKind | None = None,
        llm_frozen: bool | None = None,
        auto_expand_phases: bool | None = None,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "goal": goal,
                "preset": preset,
                "mode": mode,
                "policy_mode": policy_mode,
                "effective_policy_mode": effective_policy_mode,
                "runner_state": runner_state,
                "llm_frozen": llm_frozen,
                "auto_expand_phases": auto_expand_phases,
                "budget_cap_usd": budget_cap_usd,
                "max_rpm": max_rpm,
            }
        )
        return await self._request("POST", "/api/swarm/control", json_body=body)

    async def update_goal(
        self,
        goal: str,
        *,
        preset: str | None = None,
        strategy: Literal["append", "replan_tail"] = "replan_tail",
    ) -> dict[str, Any]:
        body = _strip_none({"goal": goal, "preset": preset, "strategy": strategy})
        return await self._request("POST", "/api/dag/goal", json_body=body)

    async def list_swarm_commands(
        self,
        *,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        params = {"status": status} if status is not None else None
        return await self._request("GET", "/api/swarm/commands", params=params)

    async def enqueue_swarm_command(
        self,
        command: Literal[
            "reset_bot",
            "retry_node",
            "force_replan",
            "inject_fault",
            "save_checkpoint",
            "stop_swarm",
        ],
        *,
        agent_id: str | None = None,
        node_id: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "command": command,
                "agent_id": agent_id,
                "node_id": node_id,
                "note": note,
            }
        )
        return await self._request("POST", "/api/swarm/commands", json_body=body)

    async def ack_swarm_command(
        self,
        command_id: str,
        *,
        status: Literal["acknowledged", "failed"] = "acknowledged",
        note: str | None = None,
    ) -> dict[str, Any]:
        cid = _quote_segment(command_id, name="command_id")
        body = _strip_none({"status": status, "note": note})
        return await self._request("POST", f"/api/swarm/commands/{cid}/ack", json_body=body)

    async def record_llm_call(self, record: dict[str, Any]) -> dict[str, Any]:
        return await self._request("POST", "/api/telemetry/llm", json_body=dict(record))

    async def get_llm_summary(self, *, recent_limit: int = 20) -> dict[str, Any]:
        return await self._request(
            "GET",
            "/api/telemetry/llm/summary",
            params={"recent_limit": recent_limit},
        )

    async def save_checkpoint(self, name: str) -> dict[str, Any]:
        return await self._request("POST", "/api/checkpoints", json_body={"name": name})

    async def trigger_drill(
        self,
        kind: Literal["furnace_loss", "power_outage", "defense_drill"],
        *,
        agent_id: str | None = None,
        position: dict[str, float] | Position | None = None,
    ) -> dict[str, Any]:
        kseg = _quote_segment(kind, name="kind")
        body: dict[str, Any] = {}
        if agent_id is not None:
            body["agent_id"] = agent_id
        if position is not None:
            body["position"] = (
                {"x": position.x, "y": position.y}
                if isinstance(position, Position)
                else {"x": float(position["x"]), "y": float(position["y"])}
            )
        return await self._request("POST", f"/api/drills/{kseg}", json_body=body)

    async def get_run_metadata(self, run_id: str) -> dict[str, Any]:
        rid = _quote_segment(run_id, name="run_id")
        return await self._request("GET", f"/api/runs/{rid}/metadata")

    async def upsert_run_metadata(
        self,
        run_id: str,
        *,
        goal: str | None = None,
        mode: str | None = None,
        worker_model: str | None = None,
        coordinator_model: str | None = None,
        checkpoint_name: str | None = None,
        tags: list[str] | None = None,
        notes: str | None = None,
    ) -> dict[str, Any]:
        rid = _quote_segment(run_id, name="run_id")
        body = _strip_none(
            {
                "goal": goal,
                "mode": mode,
                "worker_model": worker_model,
                "coordinator_model": coordinator_model,
                "checkpoint_name": checkpoint_name,
                "tags": tags,
                "notes": notes,
            }
        )
        return await self._request("POST", f"/api/runs/{rid}/metadata", json_body=body)

    async def reset_world(self) -> dict[str, Any]:
        return await self._request("POST", "/api/reset")

    async def reset_factorio_world(
        self,
        *,
        seed: int | None = None,
        peaceful_mode: bool | None = None,
        timeout_s: float = 90.0,
        stop_swarm: bool = True,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "seed": seed,
                "peaceful_mode": peaceful_mode,
                "timeout_s": timeout_s,
                "stop_swarm": stop_swarm,
            }
        )
        return await self._request(
            "POST",
            "/api/world/reset",
            json_body=body,
            timeout_s=max(self._timeout_s, float(timeout_s) + 30.0),
        )

    async def launch_swarm(
        self,
        *,
        mode: Literal["auto", "gemini", "heuristic"] = "auto",
        preset: SwarmPreset = "smelting",
        goal: str | None = None,
        model: str = "gemini-2.5-flash",
        coordinator_model: str = "gemini-2.5-flash",
        duration_s: float = 180.0,
        inject_fault: bool = False,
        skip_cleanup: bool = False,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
        broker_url: str | None = None,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "mode": mode,
                "preset": preset,
                "goal": goal,
                "model": model,
                "coordinator_model": coordinator_model,
                "duration_s": duration_s,
                "inject_fault": inject_fault,
                "skip_cleanup": skip_cleanup,
                "budget_cap_usd": budget_cap_usd,
                "max_rpm": max_rpm,
                "broker_url": broker_url,
            }
        )
        return await self._request("POST", "/api/swarm/launch", json_body=body)

    async def stop_swarm(
        self,
        *,
        timeout_s: float = 10.0,
        cleanup_agents: bool = True,
    ) -> dict[str, Any]:
        body = {"timeout_s": timeout_s, "cleanup_agents": cleanup_agents}
        return await self._request(
            "POST",
            "/api/swarm/stop",
            json_body=body,
            timeout_s=max(self._timeout_s, float(timeout_s) + 15.0),
        )

    async def get_swarm_runner(self) -> dict[str, Any]:
        return await self._request("GET", "/api/swarm/runner")

    async def run_reset_and_start_macro(
        self,
        *,
        seed: int | None = None,
        peaceful_mode: bool | None = None,
        reset_timeout_s: float = 90.0,
        mode: Literal["auto", "gemini", "heuristic"] = "auto",
        preset: SwarmPreset = "smelting",
        goal: str | None = None,
        model: str = "gemini-2.5-flash",
        coordinator_model: str = "gemini-2.5-flash",
        duration_s: float = 180.0,
        inject_fault: bool = False,
        skip_cleanup: bool = False,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
        llm_frozen: bool = False,
        auto_expand_phases: bool = True,
        broker_url: str | None = None,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "seed": seed,
                "peaceful_mode": peaceful_mode,
                "reset_timeout_s": reset_timeout_s,
                "mode": mode,
                "preset": preset,
                "goal": goal,
                "model": model,
                "coordinator_model": coordinator_model,
                "duration_s": duration_s,
                "inject_fault": inject_fault,
                "skip_cleanup": skip_cleanup,
                "budget_cap_usd": budget_cap_usd,
                "max_rpm": max_rpm,
                "llm_frozen": llm_frozen,
                "auto_expand_phases": auto_expand_phases,
                "broker_url": broker_url,
            }
        )
        return await self._request("POST", "/api/macros/reset-and-run", json_body=body)

    async def get_macro_status(self, macro_id: str) -> dict[str, Any]:
        mid = _quote_segment(macro_id, name="macro_id")
        return await self._request("GET", f"/api/macros/{mid}")

    async def toggle_overlay(self, enabled: bool) -> dict[str, Any]:
        return await self._request("POST", "/api/overlay", json_body={"enabled": enabled})

    async def list_reservations(self, *, agent_id: str | None = None) -> list[dict[str, Any]]:
        params = {"agent_id": agent_id} if agent_id is not None else None
        return await self._request("GET", "/api/reservations", params=params)

    async def create_reservation(
        self,
        agent_id: str,
        *,
        label: str = "zone",
        area: dict[str, Any] | ReservationArea | None = None,
        task_key: str | None = None,
        strict: bool = False,
        ttl_s: float = 120.0,
    ) -> dict[str, Any]:
        payload = _build_reservation_payload(
            agent_id,
            label=label,
            area=area,
            task_key=task_key,
            strict=strict,
            ttl_s=ttl_s,
        )
        return await self._request("POST", "/api/reservations", json_body=payload)

    async def renew_reservation(
        self,
        reservation_id: str,
        *,
        ttl_s: float = 120.0,
    ) -> dict[str, Any]:
        rid = _quote_segment(reservation_id, name="reservation_id")
        return await self._request(
            "POST",
            f"/api/reservations/{rid}/renew",
            json_body={"ttl_s": ttl_s},
        )

    async def release_reservation(self, reservation_id: str) -> dict[str, Any]:
        rid = _quote_segment(reservation_id, name="reservation_id")
        return await self._request("DELETE", f"/api/reservations/{rid}")

    async def list_agents(self) -> list[dict[str, Any]]:
        return await self._request("GET", "/api/agents")

    async def spawn_agent(
        self,
        agent_id: str,
        *,
        parent_agent_id: str | None = None,
        role: str = "engineer",
        color: str | None = None,
        starter_kit: Literal["freeplay", "empty"] = "freeplay",
        position: dict[str, float] | Position | None = None,
        force: str = "player",
        reflex_retreat_on_damage: bool | None = None,
    ) -> AgentHandle:
        payload = _build_spawn_payload(
            agent_id,
            parent_agent_id=parent_agent_id,
            role=role,
            color=color,
            starter_kit=starter_kit,
            position=position,
            force=force,
            reflex_retreat_on_damage=reflex_retreat_on_damage,
        )
        summary = await self._request("POST", "/api/agents", json_body=payload)
        return AgentHandle(self, agent_id, summary=summary)

    async def execute_batch(self, ops: Sequence[dict[str, Any]]) -> dict[str, Any]:
        """Execute 1..16 agent ops in a single Factorio tick / RCON RTT."""
        return await self._request("POST", "/api/batch", json_body={"ops": list(ops)})

    async def remove_agent(self, agent_id: str) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return await self._request("DELETE", f"/api/agents/{aid}")

    despawn_agent = remove_agent

    async def get_state(self, agent_id: str) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return await self._request("GET", f"/api/agents/{aid}/state")

    async def pause_agent(self, agent_id: str) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return await self._request("POST", f"/api/agents/{aid}/pause")

    async def resume_agent(self, agent_id: str) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return await self._request("POST", f"/api/agents/{aid}/resume")

    async def send_directive(
        self,
        agent_id: str,
        text: str,
        *,
        pause: bool = False,
    ) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return await self._request(
            "POST",
            f"/api/agents/{aid}/directive",
            json_body={"text": text, "pause": pause},
        )

    async def acknowledge_directive(
        self,
        agent_id: str,
        directive_id: str,
        *,
        status: Literal["acknowledged", "failed"] = "acknowledged",
        note: str | None = None,
    ) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        did = _quote_segment(directive_id, name="directive_id")
        body: dict[str, Any] = {"status": status}
        if note is not None:
            body["note"] = note
        return await self._request(
            "POST",
            f"/api/agents/{aid}/directives/{did}/ack",
            json_body=body,
        )

    async def set_thought(self, agent_id: str, thought: str) -> dict[str, Any]:
        return await self.call_action(agent_id, "set_agent_thought", {"thought": thought})

    async def list_runs(self) -> list[dict[str, Any]]:
        return await self._request("GET", "/api/runs")

    async def get_run_index(self, run_id: str) -> dict[str, Any]:
        rid = _quote_segment(run_id, name="run_id")
        return await self._request("GET", f"/api/runs/{rid}/index")

    async def get_run_events(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
        stride: int = 1,
    ) -> dict[str, Any]:
        rid = _quote_segment(run_id, name="run_id")
        return await self._request(
            "GET",
            f"/api/runs/{rid}/events",
            params={"after_seq": after_seq, "limit": limit, "stride": stride},
        )

    async def call_action(
        self,
        agent_id: str,
        action: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        act = _quote_segment(action, name="action")
        body = params or {}
        req_timeout = _compute_action_timeout(self._timeout_s, body)
        override_timeout = req_timeout if req_timeout > self._timeout_s else None
        return await self._request(
            "POST",
            f"/api/agents/{aid}/actions/{act}",
            json_body=body,
            timeout_s=override_timeout,
        )

    async def stream_events(
        self,
        *,
        after_seq: int | None = None,
        run_id: str | None = None,
        ws_connect: Callable[[str], Any] | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield live `EventEnvelope` dicts from `WS /ws/events` with optional `after_seq` catch-up."""
        last_seq = after_seq if after_seq is not None else -1
        ws_url = _http_to_ws_url(self.base_url, "/ws/events")
        connector = ws_connect if ws_connect is not None else websockets.connect

        try:
            async with connector(ws_url) as ws:
                if after_seq is not None:
                    target_run = run_id
                    if target_run is None:
                        health = await self.get_health()
                        raw_run = health.get("run_id")
                        target_run = str(raw_run) if raw_run else None
                    if target_run:
                        cursor = after_seq
                        while True:
                            page = await self.get_run_events(
                                target_run, after_seq=cursor, limit=500, stride=1
                            )
                            events = page.get("events", [])
                            for item in events:
                                if isinstance(item, dict):
                                    seq = int(item.get("seq", 0))
                                    if seq > last_seq:
                                        last_seq = seq
                                        yield item
                            if not page.get("has_more"):
                                break
                            next_seq = int(page.get("next_seq", cursor))
                            if next_seq <= cursor:
                                break
                            cursor = next_seq

                async for raw_frame in ws:
                    if isinstance(raw_frame, bytes):
                        raw_frame = raw_frame.decode("utf-8")
                    try:
                        event = json.loads(raw_frame)
                    except ValueError:
                        continue
                    if not isinstance(event, dict):
                        continue
                    seq_val = event.get("seq")
                    if isinstance(seq_val, int):
                        if seq_val <= last_seq:
                            continue
                        last_seq = seq_val
                    yield event
        except (OSError, WebSocketException) as exc:
            raise _broker_unreachable_error(ws_url, exc) from exc

    # --- Typed wrappers for all 26 ACTION_REGISTRY actions ---

    async def move_to(
        self,
        agent_id: str,
        x: float,
        y: float,
        *,
        radius: float = 1.0,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "x": x,
                "y": y,
                "radius": radius,
                "await_completion": await_completion,
                "timeout_s": timeout_s,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "move_to", params)

    async def mine_nearest(
        self,
        agent_id: str,
        *,
        resource: str | None = None,
        name: str | None = None,
        entity_type: Literal["resource", "tree", "simple-entity"] | None = None,
        count: int = 1,
        radius: float = 10.0,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "resource": resource,
                "name": name,
                "entity_type": entity_type,
                "count": count,
                "radius": radius,
                "await_completion": await_completion,
                "timeout_s": timeout_s,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "mine_nearest", params)

    async def craft_item(
        self,
        agent_id: str,
        recipe: str,
        *,
        count: int = 1,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "recipe": recipe,
                "count": count,
                "await_completion": await_completion,
                "timeout_s": timeout_s,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "craft_item", params)

    async def place_entity(
        self,
        agent_id: str,
        name: str,
        x: float,
        y: float,
        *,
        direction: Direction = "north",
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "name": name,
                "x": x,
                "y": y,
                "direction": direction,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "place_entity", params)

    async def rotate_entity(
        self,
        agent_id: str,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        direction: Direction | None = None,
        reverse: bool = False,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "direction": direction,
                "reverse": reverse,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "rotate_entity", params)

    async def pick_up_entity(
        self,
        agent_id: str,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {"unit_number": unit_number, "x": x, "y": y, "thought": thought}
        )
        return await self.call_action(agent_id, "pick_up_entity", params)

    async def repair_entity(
        self,
        agent_id: str,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        amount: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "amount": amount,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "repair_entity", params)

    async def insert_items(
        self,
        agent_id: str,
        item: str,
        *,
        count: int = 1,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        inventory: InsertInventoryKind = "auto",
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "item": item,
                "count": count,
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "inventory": inventory,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "insert_items", params)

    async def take_items(
        self,
        agent_id: str,
        item: str,
        *,
        count: int = 50,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        inventory: TakeInventoryKind = "auto",
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "item": item,
                "count": count,
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "inventory": inventory,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "take_items", params)

    async def set_recipe(
        self,
        agent_id: str,
        *,
        recipe: str | None = None,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        params["recipe"] = recipe
        return await self.call_action(agent_id, "set_recipe", params)

    async def set_research(
        self,
        agent_id: str,
        technology: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none({"technology": technology, "thought": thought})
        return await self.call_action(agent_id, "set_research", params)

    async def cancel_task(
        self,
        agent_id: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return await self.call_action(agent_id, "cancel_task", _strip_none({"thought": thought}))

    async def get_task_status(
        self,
        agent_id: str,
        *,
        task_id: str | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none({"task_id": task_id, "thought": thought})
        return await self.call_action(agent_id, "get_task_status", params)

    async def wait_ticks(
        self,
        agent_id: str,
        *,
        ticks: int = 60,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "ticks": ticks,
                "await_completion": await_completion,
                "timeout_s": timeout_s,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "wait_ticks", params)

    async def scan_resources(
        self,
        agent_id: str,
        *,
        radius: float = 48.0,
        resource: str | None = None,
        limit: int = 10,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "radius": radius,
                "resource": resource,
                "limit": limit,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "scan_resources", params)

    find_resources = scan_resources

    async def scan_entities(
        self,
        agent_id: str,
        *,
        radius: float = 32.0,
        name: str | None = None,
        type: str | None = None,
        force: str | None = None,
        limit: int = 25,
        offset: int = 0,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "radius": radius,
                "name": name,
                "type": type,
                "force": force,
                "limit": limit,
                "offset": offset,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "scan_entities", params)

    async def scan_hostiles(
        self,
        agent_id: str,
        *,
        radius: float = 48.0,
        limit: int = 20,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "radius": radius,
                "limit": limit,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "scan_hostiles", params)

    async def scan_water_edges(
        self,
        agent_id: str,
        *,
        radius: float = 48.0,
        limit: int = 8,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "radius": radius,
                "limit": limit,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "scan_water_edges", params)

    async def scan_buildable_area(
        self,
        agent_id: str,
        *,
        radius: float = 32.0,
        width: int = 8,
        height: int = 8,
        avoid_resources: bool = True,
        max_results: int = 6,
        origin: dict[str, float] | Position | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        origin_dict: dict[str, float] | None = None
        if isinstance(origin, Position):
            origin_dict = {"x": origin.x, "y": origin.y}
        elif isinstance(origin, dict):
            origin_dict = {"x": float(origin["x"]), "y": float(origin["y"])}
        params = _strip_none(
            {
                "radius": radius,
                "width": width,
                "height": height,
                "avoid_resources": avoid_resources,
                "max_results": max_results,
                "origin": origin_dict,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "scan_buildable_area", params)

    async def inspect_entity(
        self,
        agent_id: str,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {"unit_number": unit_number, "x": x, "y": y, "thought": thought}
        )
        return await self.call_action(agent_id, "inspect_entity", params)

    async def check_placement(
        self,
        agent_id: str,
        name: str,
        x: float,
        y: float,
        *,
        direction: Direction = "north",
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "name": name,
                "x": x,
                "y": y,
                "direction": direction,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "check_placement", params)

    async def get_recipes(
        self,
        agent_id: str,
        *,
        category: str | None = None,
        craftable_only: bool = False,
        search: str | None = None,
        limit: int = 20,
        offset: int = 0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "category": category,
                "craftable_only": craftable_only,
                "search": search,
                "limit": limit,
                "offset": offset,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "get_recipes", params)

    async def get_technologies(
        self,
        agent_id: str,
        *,
        researchable_only: bool = True,
        search: str | None = None,
        limit: int = 20,
        offset: int = 0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "researchable_only": researchable_only,
                "search": search,
                "limit": limit,
                "offset": offset,
                "thought": thought,
            }
        )
        return await self.call_action(agent_id, "get_technologies", params)

    async def say(
        self,
        agent_id: str,
        message: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none({"message": message, "thought": thought})
        return await self.call_action(agent_id, "say", params)

    async def message_agent(
        self,
        agent_id: str,
        to_agent_id: str,
        message: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        valid_from = _validate_identifier(agent_id, name="agent_id")
        valid_to = _validate_identifier(to_agent_id, name="to_agent_id")
        _quote_segment(valid_from, name="agent_id")
        _quote_segment(valid_to, name="to_agent_id")
        params = _strip_none(
            {
                "to_agent_id": valid_to,
                "message": message,
                "thought": thought,
            }
        )
        return await self.call_action(valid_from, "message_agent", params)

    async def add_chart_tag(
        self,
        agent_id: str,
        x: float,
        y: float,
        *,
        text: str = "",
        icon: str | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none({"x": x, "y": y, "text": text, "icon": icon, "thought": thought})
        return await self.call_action(agent_id, "add_chart_tag", params)


class SyncAgentHandle:
    """Synchronous handle bound to a single spawned Factorio agent."""

    def __init__(
        self,
        client: SyncFactorioAgentClient,
        agent_id: str,
        *,
        summary: dict[str, Any] | None = None,
    ) -> None:
        self.client = client
        self.agent_id = agent_id
        self.summary = summary

    def get_state(self) -> dict[str, Any]:
        return self.client.get_state(self.agent_id)

    def remove(self) -> dict[str, Any]:
        return self.client.remove_agent(self.agent_id)

    def pause(self) -> dict[str, Any]:
        return self.client.pause_agent(self.agent_id)

    def resume(self) -> dict[str, Any]:
        return self.client.resume_agent(self.agent_id)

    def send_directive(self, text: str, *, pause: bool = False) -> dict[str, Any]:
        return self.client.send_directive(self.agent_id, text, pause=pause)

    def acknowledge_directive(
        self,
        directive_id: str,
        *,
        status: Literal["acknowledged", "failed"] = "acknowledged",
        note: str | None = None,
    ) -> dict[str, Any]:
        return self.client.acknowledge_directive(
            self.agent_id,
            directive_id,
            status=status,
            note=note,
        )

    def set_thought(self, thought: str) -> dict[str, Any]:
        return self.client.set_thought(self.agent_id, thought)

    def call_action(
        self,
        action: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return self.client.call_action(self.agent_id, action, params)

    def move_to(
        self,
        x: float,
        y: float,
        *,
        radius: float = 1.0,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.move_to(
            self.agent_id,
            x,
            y,
            radius=radius,
            await_completion=await_completion,
            timeout_s=timeout_s,
            thought=thought,
        )

    def mine_nearest(
        self,
        *,
        resource: str | None = None,
        name: str | None = None,
        entity_type: Literal["resource", "tree", "simple-entity"] | None = None,
        count: int = 1,
        radius: float = 10.0,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.mine_nearest(
            self.agent_id,
            resource=resource,
            name=name,
            entity_type=entity_type,
            count=count,
            radius=radius,
            await_completion=await_completion,
            timeout_s=timeout_s,
            thought=thought,
        )

    def craft_item(
        self,
        recipe: str,
        *,
        count: int = 1,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.craft_item(
            self.agent_id,
            recipe,
            count=count,
            await_completion=await_completion,
            timeout_s=timeout_s,
            thought=thought,
        )

    def place_entity(
        self,
        name: str,
        x: float,
        y: float,
        *,
        direction: Direction = "north",
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.place_entity(
            self.agent_id,
            name,
            x,
            y,
            direction=direction,
            thought=thought,
        )

    def rotate_entity(
        self,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        direction: Direction | None = None,
        reverse: bool = False,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.rotate_entity(
            self.agent_id,
            unit_number=unit_number,
            x=x,
            y=y,
            direction=direction,
            reverse=reverse,
            thought=thought,
        )

    def pick_up_entity(
        self,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.pick_up_entity(
            self.agent_id,
            unit_number=unit_number,
            x=x,
            y=y,
            thought=thought,
        )

    def repair_entity(
        self,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        amount: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.repair_entity(
            self.agent_id,
            unit_number=unit_number,
            x=x,
            y=y,
            amount=amount,
            thought=thought,
        )

    def insert_items(
        self,
        item: str,
        *,
        count: int = 1,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        inventory: InsertInventoryKind = "auto",
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.insert_items(
            self.agent_id,
            item,
            count=count,
            unit_number=unit_number,
            x=x,
            y=y,
            inventory=inventory,
            thought=thought,
        )

    def take_items(
        self,
        item: str,
        *,
        count: int = 50,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        inventory: TakeInventoryKind = "auto",
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.take_items(
            self.agent_id,
            item,
            count=count,
            unit_number=unit_number,
            x=x,
            y=y,
            inventory=inventory,
            thought=thought,
        )

    def set_recipe(
        self,
        *,
        recipe: str | None = None,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.set_recipe(
            self.agent_id,
            recipe=recipe,
            unit_number=unit_number,
            x=x,
            y=y,
            thought=thought,
        )

    def set_research(
        self,
        technology: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.set_research(self.agent_id, technology, thought=thought)

    def cancel_task(self, *, thought: str | None = None) -> dict[str, Any]:
        return self.client.cancel_task(self.agent_id, thought=thought)

    def get_task_status(
        self,
        *,
        task_id: str | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.get_task_status(
            self.agent_id,
            task_id=task_id,
            thought=thought,
        )

    def wait_ticks(
        self,
        *,
        ticks: int = 60,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.wait_ticks(
            self.agent_id,
            ticks=ticks,
            await_completion=await_completion,
            timeout_s=timeout_s,
            thought=thought,
        )

    def scan_resources(
        self,
        *,
        radius: float = 48.0,
        resource: str | None = None,
        limit: int = 10,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.scan_resources(
            self.agent_id,
            radius=radius,
            resource=resource,
            limit=limit,
            x=x,
            y=y,
            thought=thought,
        )

    find_resources = scan_resources

    def scan_entities(
        self,
        *,
        radius: float = 32.0,
        name: str | None = None,
        type: str | None = None,
        force: str | None = None,
        limit: int = 25,
        offset: int = 0,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.scan_entities(
            self.agent_id,
            radius=radius,
            name=name,
            type=type,
            force=force,
            limit=limit,
            offset=offset,
            x=x,
            y=y,
            thought=thought,
        )

    def inspect_entity(
        self,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.inspect_entity(
            self.agent_id,
            unit_number=unit_number,
            x=x,
            y=y,
            thought=thought,
        )

    def scan_hostiles(
        self,
        *,
        radius: float = 48.0,
        limit: int = 20,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.scan_hostiles(
            self.agent_id,
            radius=radius,
            limit=limit,
            x=x,
            y=y,
            thought=thought,
        )

    def scan_water_edges(
        self,
        *,
        radius: float = 48.0,
        limit: int = 8,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.scan_water_edges(
            self.agent_id,
            radius=radius,
            limit=limit,
            x=x,
            y=y,
            thought=thought,
        )

    def scan_buildable_area(
        self,
        *,
        radius: float = 32.0,
        width: int = 8,
        height: int = 8,
        avoid_resources: bool = True,
        max_results: int = 6,
        origin: dict[str, float] | Position | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.scan_buildable_area(
            self.agent_id,
            radius=radius,
            width=width,
            height=height,
            avoid_resources=avoid_resources,
            max_results=max_results,
            origin=origin,
            thought=thought,
        )

    def check_placement(
        self,
        name: str,
        x: float,
        y: float,
        *,
        direction: Direction = "north",
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.check_placement(
            self.agent_id,
            name,
            x,
            y,
            direction=direction,
            thought=thought,
        )

    def get_recipes(
        self,
        *,
        category: str | None = None,
        craftable_only: bool = False,
        search: str | None = None,
        limit: int = 20,
        offset: int = 0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.get_recipes(
            self.agent_id,
            category=category,
            craftable_only=craftable_only,
            search=search,
            limit=limit,
            offset=offset,
            thought=thought,
        )

    def get_technologies(
        self,
        *,
        researchable_only: bool = True,
        search: str | None = None,
        limit: int = 20,
        offset: int = 0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.get_technologies(
            self.agent_id,
            researchable_only=researchable_only,
            search=search,
            limit=limit,
            offset=offset,
            thought=thought,
        )

    def say(
        self,
        message: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.say(self.agent_id, message, thought=thought)

    def message_agent(
        self,
        to_agent_id: str,
        message: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.message_agent(
            self.agent_id,
            to_agent_id,
            message,
            thought=thought,
        )

    def add_chart_tag(
        self,
        x: float,
        y: float,
        *,
        text: str = "",
        icon: str | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.client.add_chart_tag(
            self.agent_id,
            x,
            y,
            text=text,
            icon=icon,
            thought=thought,
        )

    def reserve_zone(
        self,
        *,
        label: str = "zone",
        area: dict[str, Any] | ReservationArea | None = None,
        task_key: str | None = None,
        strict: bool = False,
        ttl_s: float = 120.0,
    ) -> dict[str, Any]:
        return self.client.create_reservation(
            self.agent_id,
            label=label,
            area=area,
            task_key=task_key,
            strict=strict,
            ttl_s=ttl_s,
        )

    def list_reservations(self) -> list[dict[str, Any]]:
        return self.client.list_reservations(agent_id=self.agent_id)

    def renew_reservation(
        self,
        reservation_id: str,
        *,
        ttl_s: float = 120.0,
    ) -> dict[str, Any]:
        return self.client.renew_reservation(reservation_id, ttl_s=ttl_s)

    def release_reservation(self, reservation_id: str) -> dict[str, Any]:
        return self.client.release_reservation(reservation_id)


class SyncFactorioAgentClient:
    """Synchronous HTTP-only client for scripted bots and quick experiments."""

    def __init__(
        self,
        base_url: str | None = None,
        *,
        timeout_s: float = 30.0,
        transport: httpx.BaseTransport | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        self.base_url = _normalize_base_url(base_url)
        self._timeout_s = timeout_s
        self._owns_client = client is None
        self._client = (
            client
            if client is not None
            else httpx.Client(
                base_url=self.base_url,
                timeout=timeout_s,
                transport=transport,
            )
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> SyncFactorioAgentClient:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> Any:
        request_kwargs: dict[str, Any] = {
            "json": json_body,
            "params": params,
        }
        if timeout_s is not None:
            request_kwargs["timeout"] = timeout_s
        try:
            response = self._client.request(method, path, **request_kwargs)
        except (
            httpx.ConnectError,
            httpx.ConnectTimeout,
            httpx.NetworkError,
            httpx.RemoteProtocolError,
        ) as exc:
            raise _broker_unreachable_error(self.base_url, exc) from exc
        except httpx.TimeoutException as exc:
            raise _broker_timeout_error(self.base_url, exc) from exc
        except httpx.HTTPError as exc:
            raise _broker_unreachable_error(self.base_url, exc) from exc

        if response.status_code >= 400:
            raise _parse_error_response(response)
        return response.json()

    def agent(self, agent_id: str) -> SyncAgentHandle:
        """Return a scoped sync handle for an existing agent without making an HTTP call."""
        return SyncAgentHandle(self, agent_id)

    def get_health(self) -> dict[str, Any]:
        return self._request("GET", "/api/health")

    def get_telemetry(self, *, fresh: bool = False) -> dict[str, Any]:
        return self._request("GET", "/api/telemetry", params={"fresh": str(fresh).lower()})

    def get_dag_snapshot(self) -> dict[str, Any] | None:
        return self._request("GET", "/api/dag")

    def publish_dag_snapshot(
        self,
        snapshot: dict[str, Any] | DagSnapshot,
    ) -> dict[str, Any]:
        body = snapshot.model_dump() if isinstance(snapshot, DagSnapshot) else dict(snapshot)
        return self._request("POST", "/api/dag", json_body=body)

    def get_swarm_control(self) -> dict[str, Any]:
        return self._request("GET", "/api/swarm/control")

    def update_swarm_control(
        self,
        *,
        goal: str | None = None,
        preset: str | None = None,
        mode: str | None = None,
        policy_mode: Literal["gemini", "heuristic"] | None = None,
        effective_policy_mode: str | None = None,
        runner_state: SwarmRunnerStateKind | None = None,
        llm_frozen: bool | None = None,
        auto_expand_phases: bool | None = None,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "goal": goal,
                "preset": preset,
                "mode": mode,
                "policy_mode": policy_mode,
                "effective_policy_mode": effective_policy_mode,
                "runner_state": runner_state,
                "llm_frozen": llm_frozen,
                "auto_expand_phases": auto_expand_phases,
                "budget_cap_usd": budget_cap_usd,
                "max_rpm": max_rpm,
            }
        )
        return self._request("POST", "/api/swarm/control", json_body=body)

    def update_goal(
        self,
        goal: str,
        *,
        preset: str | None = None,
        strategy: Literal["append", "replan_tail"] = "replan_tail",
    ) -> dict[str, Any]:
        body = _strip_none({"goal": goal, "preset": preset, "strategy": strategy})
        return self._request("POST", "/api/dag/goal", json_body=body)

    def list_swarm_commands(
        self,
        *,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        params = {"status": status} if status is not None else None
        return self._request("GET", "/api/swarm/commands", params=params)

    def enqueue_swarm_command(
        self,
        command: Literal[
            "reset_bot",
            "retry_node",
            "force_replan",
            "inject_fault",
            "save_checkpoint",
            "stop_swarm",
        ],
        *,
        agent_id: str | None = None,
        node_id: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "command": command,
                "agent_id": agent_id,
                "node_id": node_id,
                "note": note,
            }
        )
        return self._request("POST", "/api/swarm/commands", json_body=body)

    def ack_swarm_command(
        self,
        command_id: str,
        *,
        status: Literal["acknowledged", "failed"] = "acknowledged",
        note: str | None = None,
    ) -> dict[str, Any]:
        cid = _quote_segment(command_id, name="command_id")
        body = _strip_none({"status": status, "note": note})
        return self._request("POST", f"/api/swarm/commands/{cid}/ack", json_body=body)

    def record_llm_call(self, record: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/api/telemetry/llm", json_body=dict(record))

    def get_llm_summary(self, *, recent_limit: int = 20) -> dict[str, Any]:
        return self._request(
            "GET",
            "/api/telemetry/llm/summary",
            params={"recent_limit": recent_limit},
        )

    def save_checkpoint(self, name: str) -> dict[str, Any]:
        return self._request("POST", "/api/checkpoints", json_body={"name": name})

    def trigger_drill(
        self,
        kind: Literal["furnace_loss", "power_outage", "defense_drill"],
        *,
        agent_id: str | None = None,
        position: dict[str, float] | Position | None = None,
    ) -> dict[str, Any]:
        kseg = _quote_segment(kind, name="kind")
        body: dict[str, Any] = {}
        if agent_id is not None:
            body["agent_id"] = agent_id
        if position is not None:
            body["position"] = (
                {"x": position.x, "y": position.y}
                if isinstance(position, Position)
                else {"x": float(position["x"]), "y": float(position["y"])}
            )
        return self._request("POST", f"/api/drills/{kseg}", json_body=body)

    def get_run_metadata(self, run_id: str) -> dict[str, Any]:
        rid = _quote_segment(run_id, name="run_id")
        return self._request("GET", f"/api/runs/{rid}/metadata")

    def upsert_run_metadata(
        self,
        run_id: str,
        *,
        goal: str | None = None,
        mode: str | None = None,
        worker_model: str | None = None,
        coordinator_model: str | None = None,
        checkpoint_name: str | None = None,
        tags: list[str] | None = None,
        notes: str | None = None,
    ) -> dict[str, Any]:
        rid = _quote_segment(run_id, name="run_id")
        body = _strip_none(
            {
                "goal": goal,
                "mode": mode,
                "worker_model": worker_model,
                "coordinator_model": coordinator_model,
                "checkpoint_name": checkpoint_name,
                "tags": tags,
                "notes": notes,
            }
        )
        return self._request("POST", f"/api/runs/{rid}/metadata", json_body=body)

    def reset_world(self) -> dict[str, Any]:
        return self._request("POST", "/api/reset")

    def reset_factorio_world(
        self,
        *,
        seed: int | None = None,
        peaceful_mode: bool | None = None,
        timeout_s: float = 90.0,
        stop_swarm: bool = True,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "seed": seed,
                "peaceful_mode": peaceful_mode,
                "timeout_s": timeout_s,
                "stop_swarm": stop_swarm,
            }
        )
        return self._request(
            "POST",
            "/api/world/reset",
            json_body=body,
            timeout_s=max(self._timeout_s, float(timeout_s) + 30.0),
        )

    def launch_swarm(
        self,
        *,
        mode: Literal["auto", "gemini", "heuristic"] = "auto",
        preset: SwarmPreset = "smelting",
        goal: str | None = None,
        model: str = "gemini-2.5-flash",
        coordinator_model: str = "gemini-2.5-flash",
        duration_s: float = 180.0,
        inject_fault: bool = False,
        skip_cleanup: bool = False,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
        broker_url: str | None = None,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "mode": mode,
                "preset": preset,
                "goal": goal,
                "model": model,
                "coordinator_model": coordinator_model,
                "duration_s": duration_s,
                "inject_fault": inject_fault,
                "skip_cleanup": skip_cleanup,
                "budget_cap_usd": budget_cap_usd,
                "max_rpm": max_rpm,
                "broker_url": broker_url,
            }
        )
        return self._request("POST", "/api/swarm/launch", json_body=body)

    def stop_swarm(
        self,
        *,
        timeout_s: float = 10.0,
        cleanup_agents: bool = True,
    ) -> dict[str, Any]:
        body = {"timeout_s": timeout_s, "cleanup_agents": cleanup_agents}
        return self._request(
            "POST",
            "/api/swarm/stop",
            json_body=body,
            timeout_s=max(self._timeout_s, float(timeout_s) + 15.0),
        )

    def get_swarm_runner(self) -> dict[str, Any]:
        return self._request("GET", "/api/swarm/runner")

    def run_reset_and_start_macro(
        self,
        *,
        seed: int | None = None,
        peaceful_mode: bool | None = None,
        reset_timeout_s: float = 90.0,
        mode: Literal["auto", "gemini", "heuristic"] = "auto",
        preset: SwarmPreset = "smelting",
        goal: str | None = None,
        model: str = "gemini-2.5-flash",
        coordinator_model: str = "gemini-2.5-flash",
        duration_s: float = 180.0,
        inject_fault: bool = False,
        skip_cleanup: bool = False,
        budget_cap_usd: float | None = None,
        max_rpm: int | None = None,
        llm_frozen: bool = False,
        auto_expand_phases: bool = True,
        broker_url: str | None = None,
    ) -> dict[str, Any]:
        body = _strip_none(
            {
                "seed": seed,
                "peaceful_mode": peaceful_mode,
                "reset_timeout_s": reset_timeout_s,
                "mode": mode,
                "preset": preset,
                "goal": goal,
                "model": model,
                "coordinator_model": coordinator_model,
                "duration_s": duration_s,
                "inject_fault": inject_fault,
                "skip_cleanup": skip_cleanup,
                "budget_cap_usd": budget_cap_usd,
                "max_rpm": max_rpm,
                "llm_frozen": llm_frozen,
                "auto_expand_phases": auto_expand_phases,
                "broker_url": broker_url,
            }
        )
        return self._request("POST", "/api/macros/reset-and-run", json_body=body)

    def get_macro_status(self, macro_id: str) -> dict[str, Any]:
        mid = _quote_segment(macro_id, name="macro_id")
        return self._request("GET", f"/api/macros/{mid}")

    def toggle_overlay(self, enabled: bool) -> dict[str, Any]:
        return self._request("POST", "/api/overlay", json_body={"enabled": enabled})

    def list_reservations(self, *, agent_id: str | None = None) -> list[dict[str, Any]]:
        params = {"agent_id": agent_id} if agent_id is not None else None
        return self._request("GET", "/api/reservations", params=params)

    def create_reservation(
        self,
        agent_id: str,
        *,
        label: str = "zone",
        area: dict[str, Any] | ReservationArea | None = None,
        task_key: str | None = None,
        strict: bool = False,
        ttl_s: float = 120.0,
    ) -> dict[str, Any]:
        payload = _build_reservation_payload(
            agent_id,
            label=label,
            area=area,
            task_key=task_key,
            strict=strict,
            ttl_s=ttl_s,
        )
        return self._request("POST", "/api/reservations", json_body=payload)

    def renew_reservation(
        self,
        reservation_id: str,
        *,
        ttl_s: float = 120.0,
    ) -> dict[str, Any]:
        rid = _quote_segment(reservation_id, name="reservation_id")
        return self._request(
            "POST",
            f"/api/reservations/{rid}/renew",
            json_body={"ttl_s": ttl_s},
        )

    def release_reservation(self, reservation_id: str) -> dict[str, Any]:
        rid = _quote_segment(reservation_id, name="reservation_id")
        return self._request("DELETE", f"/api/reservations/{rid}")

    def list_agents(self) -> list[dict[str, Any]]:
        return self._request("GET", "/api/agents")

    def spawn_agent(
        self,
        agent_id: str,
        *,
        parent_agent_id: str | None = None,
        role: str = "engineer",
        color: str | None = None,
        starter_kit: Literal["freeplay", "empty"] = "freeplay",
        position: dict[str, float] | Position | None = None,
        force: str = "player",
        reflex_retreat_on_damage: bool | None = None,
    ) -> SyncAgentHandle:
        payload = _build_spawn_payload(
            agent_id,
            parent_agent_id=parent_agent_id,
            role=role,
            color=color,
            starter_kit=starter_kit,
            position=position,
            force=force,
            reflex_retreat_on_damage=reflex_retreat_on_damage,
        )
        summary = self._request("POST", "/api/agents", json_body=payload)
        return SyncAgentHandle(self, agent_id, summary=summary)

    def execute_batch(self, ops: Sequence[dict[str, Any]]) -> dict[str, Any]:
        """Execute 1..16 agent ops in a single Factorio tick / RCON RTT."""
        return self._request("POST", "/api/batch", json_body={"ops": list(ops)})

    def remove_agent(self, agent_id: str) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return self._request("DELETE", f"/api/agents/{aid}")

    despawn_agent = remove_agent

    def get_state(self, agent_id: str) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return self._request("GET", f"/api/agents/{aid}/state")

    def pause_agent(self, agent_id: str) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return self._request("POST", f"/api/agents/{aid}/pause")

    def resume_agent(self, agent_id: str) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return self._request("POST", f"/api/agents/{aid}/resume")

    def send_directive(
        self,
        agent_id: str,
        text: str,
        *,
        pause: bool = False,
    ) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        return self._request(
            "POST",
            f"/api/agents/{aid}/directive",
            json_body={"text": text, "pause": pause},
        )

    def acknowledge_directive(
        self,
        agent_id: str,
        directive_id: str,
        *,
        status: Literal["acknowledged", "failed"] = "acknowledged",
        note: str | None = None,
    ) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        did = _quote_segment(directive_id, name="directive_id")
        body: dict[str, Any] = {"status": status}
        if note is not None:
            body["note"] = note
        return self._request(
            "POST",
            f"/api/agents/{aid}/directives/{did}/ack",
            json_body=body,
        )

    def set_thought(self, agent_id: str, thought: str) -> dict[str, Any]:
        return self.call_action(agent_id, "set_agent_thought", {"thought": thought})

    def list_runs(self) -> list[dict[str, Any]]:
        return self._request("GET", "/api/runs")

    def get_run_index(self, run_id: str) -> dict[str, Any]:
        rid = _quote_segment(run_id, name="run_id")
        return self._request("GET", f"/api/runs/{rid}/index")

    def get_run_events(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        limit: int = 500,
        stride: int = 1,
    ) -> dict[str, Any]:
        rid = _quote_segment(run_id, name="run_id")
        return self._request(
            "GET",
            f"/api/runs/{rid}/events",
            params={"after_seq": after_seq, "limit": limit, "stride": stride},
        )

    def call_action(
        self,
        agent_id: str,
        action: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        aid = _quote_segment(agent_id, name="agent_id")
        act = _quote_segment(action, name="action")
        body = params or {}
        req_timeout = _compute_action_timeout(self._timeout_s, body)
        override_timeout = req_timeout if req_timeout > self._timeout_s else None
        return self._request(
            "POST",
            f"/api/agents/{aid}/actions/{act}",
            json_body=body,
            timeout_s=override_timeout,
        )

    # --- Typed wrappers for all 26 ACTION_REGISTRY actions ---

    def move_to(
        self,
        agent_id: str,
        x: float,
        y: float,
        *,
        radius: float = 1.0,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "x": x,
                "y": y,
                "radius": radius,
                "await_completion": await_completion,
                "timeout_s": timeout_s,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "move_to", params)

    def mine_nearest(
        self,
        agent_id: str,
        *,
        resource: str | None = None,
        name: str | None = None,
        entity_type: Literal["resource", "tree", "simple-entity"] | None = None,
        count: int = 1,
        radius: float = 10.0,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "resource": resource,
                "name": name,
                "entity_type": entity_type,
                "count": count,
                "radius": radius,
                "await_completion": await_completion,
                "timeout_s": timeout_s,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "mine_nearest", params)

    def craft_item(
        self,
        agent_id: str,
        recipe: str,
        *,
        count: int = 1,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "recipe": recipe,
                "count": count,
                "await_completion": await_completion,
                "timeout_s": timeout_s,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "craft_item", params)

    def place_entity(
        self,
        agent_id: str,
        name: str,
        x: float,
        y: float,
        *,
        direction: Direction = "north",
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "name": name,
                "x": x,
                "y": y,
                "direction": direction,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "place_entity", params)

    def rotate_entity(
        self,
        agent_id: str,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        direction: Direction | None = None,
        reverse: bool = False,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "direction": direction,
                "reverse": reverse,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "rotate_entity", params)

    def pick_up_entity(
        self,
        agent_id: str,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {"unit_number": unit_number, "x": x, "y": y, "thought": thought}
        )
        return self.call_action(agent_id, "pick_up_entity", params)

    def repair_entity(
        self,
        agent_id: str,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        amount: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "amount": amount,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "repair_entity", params)

    def insert_items(
        self,
        agent_id: str,
        item: str,
        *,
        count: int = 1,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        inventory: InsertInventoryKind = "auto",
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "item": item,
                "count": count,
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "inventory": inventory,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "insert_items", params)

    def take_items(
        self,
        agent_id: str,
        item: str,
        *,
        count: int = 50,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        inventory: TakeInventoryKind = "auto",
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "item": item,
                "count": count,
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "inventory": inventory,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "take_items", params)

    def set_recipe(
        self,
        agent_id: str,
        *,
        recipe: str | None = None,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "unit_number": unit_number,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        params["recipe"] = recipe
        return self.call_action(agent_id, "set_recipe", params)

    def set_research(
        self,
        agent_id: str,
        technology: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none({"technology": technology, "thought": thought})
        return self.call_action(agent_id, "set_research", params)

    def cancel_task(
        self,
        agent_id: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        return self.call_action(agent_id, "cancel_task", _strip_none({"thought": thought}))

    def get_task_status(
        self,
        agent_id: str,
        *,
        task_id: str | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none({"task_id": task_id, "thought": thought})
        return self.call_action(agent_id, "get_task_status", params)

    def wait_ticks(
        self,
        agent_id: str,
        *,
        ticks: int = 60,
        await_completion: bool = True,
        timeout_s: float = 20.0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "ticks": ticks,
                "await_completion": await_completion,
                "timeout_s": timeout_s,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "wait_ticks", params)

    def scan_resources(
        self,
        agent_id: str,
        *,
        radius: float = 48.0,
        resource: str | None = None,
        limit: int = 10,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "radius": radius,
                "resource": resource,
                "limit": limit,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "scan_resources", params)

    find_resources = scan_resources

    def scan_entities(
        self,
        agent_id: str,
        *,
        radius: float = 32.0,
        name: str | None = None,
        type: str | None = None,
        force: str | None = None,
        limit: int = 25,
        offset: int = 0,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "radius": radius,
                "name": name,
                "type": type,
                "force": force,
                "limit": limit,
                "offset": offset,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "scan_entities", params)

    def scan_hostiles(
        self,
        agent_id: str,
        *,
        radius: float = 48.0,
        limit: int = 20,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "radius": radius,
                "limit": limit,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "scan_hostiles", params)

    def scan_water_edges(
        self,
        agent_id: str,
        *,
        radius: float = 48.0,
        limit: int = 8,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "radius": radius,
                "limit": limit,
                "x": x,
                "y": y,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "scan_water_edges", params)

    def scan_buildable_area(
        self,
        agent_id: str,
        *,
        radius: float = 32.0,
        width: int = 8,
        height: int = 8,
        avoid_resources: bool = True,
        max_results: int = 6,
        origin: dict[str, float] | Position | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        origin_dict: dict[str, float] | None = None
        if isinstance(origin, Position):
            origin_dict = {"x": origin.x, "y": origin.y}
        elif isinstance(origin, dict):
            origin_dict = {"x": float(origin["x"]), "y": float(origin["y"])}
        params = _strip_none(
            {
                "radius": radius,
                "width": width,
                "height": height,
                "avoid_resources": avoid_resources,
                "max_results": max_results,
                "origin": origin_dict,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "scan_buildable_area", params)

    def inspect_entity(
        self,
        agent_id: str,
        *,
        unit_number: int | None = None,
        x: float | None = None,
        y: float | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {"unit_number": unit_number, "x": x, "y": y, "thought": thought}
        )
        return self.call_action(agent_id, "inspect_entity", params)

    def check_placement(
        self,
        agent_id: str,
        name: str,
        x: float,
        y: float,
        *,
        direction: Direction = "north",
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "name": name,
                "x": x,
                "y": y,
                "direction": direction,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "check_placement", params)

    def get_recipes(
        self,
        agent_id: str,
        *,
        category: str | None = None,
        craftable_only: bool = False,
        search: str | None = None,
        limit: int = 20,
        offset: int = 0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "category": category,
                "craftable_only": craftable_only,
                "search": search,
                "limit": limit,
                "offset": offset,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "get_recipes", params)

    def get_technologies(
        self,
        agent_id: str,
        *,
        researchable_only: bool = True,
        search: str | None = None,
        limit: int = 20,
        offset: int = 0,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none(
            {
                "researchable_only": researchable_only,
                "search": search,
                "limit": limit,
                "offset": offset,
                "thought": thought,
            }
        )
        return self.call_action(agent_id, "get_technologies", params)

    def say(
        self,
        agent_id: str,
        message: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none({"message": message, "thought": thought})
        return self.call_action(agent_id, "say", params)

    def message_agent(
        self,
        agent_id: str,
        to_agent_id: str,
        message: str,
        *,
        thought: str | None = None,
    ) -> dict[str, Any]:
        valid_from = _validate_identifier(agent_id, name="agent_id")
        valid_to = _validate_identifier(to_agent_id, name="to_agent_id")
        _quote_segment(valid_from, name="agent_id")
        _quote_segment(valid_to, name="to_agent_id")
        params = _strip_none(
            {
                "to_agent_id": valid_to,
                "message": message,
                "thought": thought,
            }
        )
        return self.call_action(valid_from, "message_agent", params)

    def add_chart_tag(
        self,
        agent_id: str,
        x: float,
        y: float,
        *,
        text: str = "",
        icon: str | None = None,
        thought: str | None = None,
    ) -> dict[str, Any]:
        params = _strip_none({"x": x, "y": y, "text": text, "icon": icon, "thought": thought})
        return self.call_action(agent_id, "add_chart_tag", params)


AsyncFactorioClient = FactorioAgentClient
FactorioClient = SyncFactorioAgentClient
