"""PR-6 unit tests covering reservations, TTL expiry, strict conflicts, say/add_chart_tag, Lua overlays, SDK, and MCP."""

from __future__ import annotations

import asyncio
import contextlib
import json
import pathlib
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from factorio_bridge import FactorioAgentClient, FactorioApiError, SyncFactorioAgentClient
from factorio_bridge.actions import validate_action_params
from factorio_bridge.app import create_app
from factorio_bridge.broker import FactorioBroker, RunLogger
from factorio_bridge.mcp_server import create_mcp_server
from factorio_bridge.models import (
    Position,
    ReservationArea,
    ReservationRequest,
    RpcResponse,
)
from factorio_bridge.reservations import (
    ReservationConflictError,
    ReservationManager,
    ReservationNotFoundError,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MOD_DIR = REPO_ROOT / "mod" / "agent_bridge"


class _FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _CoordFakeLuaBackend:
    """In-memory Lua backend supporting agents, say, add_chart_tag, sync_zone_overlays, and owned_entities."""

    def __init__(self) -> None:
        self.tick = 200
        self.overlay_enabled = True
        self.agents: dict[str, dict[str, Any]] = {}
        self.synced_zones: list[list[dict[str, Any]]] = []
        self.spoken: list[tuple[str, str]] = []
        self.tags: list[dict[str, Any]] = []
        self.tag_seq = 0
        self.valid_icons = {"iron-plate", "copper-plate", "iron-ore", "coal", "water", "signal-A"}

    def _ok(self, req_id: str, data: Any) -> str:
        return json.dumps({"req_id": req_id, "tick": self.tick, "ok": True, "data": data, "error": None})

    def _err(self, req_id: str, code: str, message: str, details: dict[str, Any] | None = None, hint: str = "") -> str:
        return json.dumps(
            {
                "req_id": req_id,
                "tick": self.tick,
                "ok": False,
                "data": None,
                "error": {"code": code, "message": message, "details": details or {}, "hint": hint},
            }
        )

    def handle_rpc(self, action: str, agent_id: str | None, params: dict[str, Any]) -> RpcResponse:
        self.tick += 2
        req_id = f"r-{self.tick}"
        if action == "spawn_agent":
            color = (params.get("color") or ("#38BDF8" if len(self.agents) == 0 else "#F472B6")).upper()
            rec = {
                "id": agent_id,
                "parent_agent_id": params.get("parent_agent_id"),
                "role": params.get("role", "engineer"),
                "color": color,
                "unit_number": 300 + len(self.agents),
                "position": params.get("position") or {"x": 0.0, "y": 0.0},
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "active_task": {"kind": "idle", "status": "idle"},
                "path_waypoints": {},
                "thought_summary": "",
                "inventory": {},
                "crafting_queue": {},
                "stats": {"mined": 0, "crafted": 0, "placed": 0},
                "owned_entities": 0,
            }
            self.agents[str(agent_id)] = rec
            return RpcResponse.model_validate_json(self._ok(req_id, rec))

        if action == "despawn_agent":
            if agent_id not in self.agents:
                return RpcResponse.model_validate_json(self._err(req_id, "AGENT_NOT_FOUND", "Not found"))
            del self.agents[str(agent_id)]
            return RpcResponse.model_validate_json(self._ok(req_id, {"agent_id": agent_id, "despawned": True}))

        if action == "list_agents":
            ordered = [self.agents[k] for k in sorted(self.agents)]
            return RpcResponse.model_validate_json(
                self._ok(req_id, {"overlay_enabled": self.overlay_enabled, "agents": ordered if ordered else {}})
            )

        if action == "get_telemetry":
            ordered = [self.agents[k] for k in sorted(self.agents)]
            return RpcResponse.model_validate_json(
                self._ok(
                    req_id,
                    {
                        "tick": self.tick,
                        "overlay_enabled": self.overlay_enabled,
                        "agents": ordered if ordered else {},
                        "landmarks": {},
                        "production": {},
                        "power": {"networks": {}},
                        "research": {},
                    },
                )
            )

        if action == "sync_zone_overlays":
            zones = list(params.get("zones") or [])
            self.synced_zones.append(zones)
            return RpcResponse.model_validate_json(
                self._ok(req_id, {"rendered": len(zones), "overlay_enabled": self.overlay_enabled})
            )

        if action == "set_agent_thought":
            if agent_id in self.agents:
                self.agents[agent_id]["thought_summary"] = str(params.get("thought", ""))
            return RpcResponse.model_validate_json(self._ok(req_id, {"agent_id": agent_id}))

        if action == "say":
            if agent_id not in self.agents:
                return RpcResponse.model_validate_json(self._err(req_id, "AGENT_NOT_FOUND", "Not found"))
            msg = str(params.get("message", ""))
            self.spoken.append((str(agent_id), msg))
            return RpcResponse.model_validate_json(self._ok(req_id, {"spoken": True, "message": msg, "tick": self.tick}))

        if action == "add_chart_tag":
            if agent_id not in self.agents:
                return RpcResponse.model_validate_json(self._err(req_id, "AGENT_NOT_FOUND", "Not found"))
            icon = params.get("icon")
            if icon and icon not in self.valid_icons:
                return RpcResponse.model_validate_json(
                    self._err(req_id, "INVALID_ICON", f"Unknown icon {icon!r}", {"icon": icon}, "Use valid icon.")
                )
            self.tag_seq += 1
            tag = {
                "tag_number": self.tag_seq,
                "position": {"x": float(params["x"]), "y": float(params["y"])},
                "text": str(params.get("text", "")),
            }
            if icon:
                tag["icon"] = icon
            self.tags.append(tag)
            return RpcResponse.model_validate_json(self._ok(req_id, tag))

        return RpcResponse.model_validate_json(self._ok(req_id, {"action": action, "params": params}))


class _FakeRcon:
    def __init__(self, backend: _CoordFakeLuaBackend) -> None:
        self._backend = backend
        self.is_connected = False

    async def connect(self) -> None:
        self.is_connected = True

    async def close(self) -> None:
        self.is_connected = False

    async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str, int]:
        return {"base": "2.1.28", "agent_bridge": "0.1.0"}, "2.1.28", self._backend.tick

    async def send_rpc(
        self,
        action: str,
        *,
        agent_id: str | None = None,
        params: dict[str, Any] | None = None,
        priority: int = 1,
    ) -> RpcResponse:
        del priority
        return self._backend.handle_rpc(action, agent_id, params or {})


@contextlib.asynccontextmanager
async def _broker_ctx(
    tmp_path: pathlib.Path,
    *,
    clock: _FakeClock | None = None,
) -> AsyncIterator[tuple[Any, FactorioBroker, _CoordFakeLuaBackend]]:
    backend = _CoordFakeLuaBackend()
    clk = clock or _FakeClock()
    mgr = ReservationManager(clock=clk, wall_clock=clk)
    broker = FactorioBroker(
        _FakeRcon(backend),  # type: ignore[arg-type]
        RunLogger(tmp_path / "runs", run_id="test-pr6"),
        reservations=mgr,
        poll_interval_s=10.0,
    )
    app = create_app(broker, start_poller=False)
    await broker.start(start_poller=False)
    try:
        yield app, broker, backend
    finally:
        await broker.stop()


def _extract_mcp_json(call_result: Any) -> dict[str, Any]:
    content_list = call_result[0] if isinstance(call_result, tuple) else call_result
    return json.loads(content_list[0].text)


@pytest.mark.unit
def test_reservation_area_normalization_and_validation() -> None:
    # Inverted coordinates normalize cleanly
    area_a = ReservationArea(left_top=Position(x=10, y=10), right_bottom=Position(x=0, y=0))
    assert area_a.left_top == Position(x=0, y=0)
    assert area_a.right_bottom == Position(x=10, y=10)

    # Zero-area, oversized (>512), non-finite (NaN/Inf), or missing area+task_key rejected
    with pytest.raises(ValidationError):
        ReservationArea(left_top=Position(x=5, y=0), right_bottom=Position(x=5, y=10))
    with pytest.raises(ValidationError):
        ReservationArea(left_top=Position(x=0, y=0), right_bottom=Position(x=600, y=10))
    with pytest.raises(ValidationError):
        ReservationRequest(agent_id="eng-1", label="empty")


@pytest.mark.unit
@pytest.mark.parametrize(
    ("x1", "y1", "x2", "y2"),
    [
        (float("nan"), 0.0, 10.0, 10.0),
        (0.0, float("nan"), 10.0, 10.0),
        (0.0, 0.0, float("inf"), 10.0),
        (0.0, 0.0, 10.0, float("-inf")),
    ],
)
def test_reservation_area_rejects_non_finite_coordinates(
    x1: float,
    y1: float,
    x2: float,
    y2: float,
) -> None:
    with pytest.raises(ValidationError, match="finite numbers"):
        ReservationArea(left_top=Position(x=x1, y=y1), right_bottom=Position(x=x2, y=y2))


@pytest.mark.unit
def test_reservation_area_adjacency_and_strict_overlap() -> None:
    clock = _FakeClock(start=1000.0)
    mgr = ReservationManager(clock=clock, wall_clock=clock)
    area_a = ReservationArea(left_top=Position(x=0, y=0), right_bottom=Position(x=10, y=10))

    _, c1 = mgr.reserve(
        ReservationRequest(
            agent_id="eng-1",
            label="Iron North",
            area=area_a,
            task_key="smelt-iron",
            strict=False,
            ttl_s=120.0,
        ),
        color="#38BDF8",
    )
    assert c1 == []

    # Edge-touching adjacent zone [10, 20] does NOT overlap [0, 10]
    r_adj, c_adj = mgr.reserve(
        ReservationRequest(
            agent_id="eng-2",
            label="Copper Adjacent",
            area=ReservationArea(left_top=Position(x=10, y=0), right_bottom=Position(x=20, y=10)),
            strict=True,
        ),
        color="#F472B6",
    )
    assert c_adj == []

    # Overlapping strict r_adj [10, 20] with advisory incoming [5, 12] raises ReservationConflictError
    with pytest.raises(ReservationConflictError) as exc_info:
        mgr.reserve(
            ReservationRequest(
                agent_id="eng-3",
                label="Shared Overlap",
                area=ReservationArea(left_top=Position(x=5, y=5), right_bottom=Position(x=12, y=12)),
                strict=False,
            )
        )
    assert any(c.reservation_id == r_adj.reservation_id for c in exc_info.value.conflicts)


@pytest.mark.unit
def test_reservation_manager_strict_and_advisory_directions_and_ttl_expiry() -> None:
    clock = _FakeClock(start=2000.0)
    mgr = ReservationManager(clock=clock, wall_clock=clock)

    # 1. Advisory existing + advisory incoming -> succeeds with conflict warning
    r1, c1 = mgr.reserve(
        ReservationRequest(
            agent_id="eng-1",
            label="Iron Zone",
            area=ReservationArea(left_top=Position(x=0, y=0), right_bottom=Position(x=10, y=10)),
            task_key="iron",
            strict=False,
            ttl_s=120.0,
        ),
        color="#38BDF8",
    )
    assert c1 == []

    r2, c2 = mgr.reserve(
        ReservationRequest(
            agent_id="eng-2",
            label="Iron Overlap Advisory",
            area=ReservationArea(left_top=Position(x=5, y=5), right_bottom=Position(x=15, y=15)),
            task_key="iron",
            strict=False,
            ttl_s=120.0,
        ),
        color="#F472B6",
    )
    assert len(c2) == 1
    assert c2[0].reservation_id == r1.reservation_id
    assert c2[0].reason == "both"

    # 2. Advisory existing + strict incoming -> raises ReservationConflictError
    with pytest.raises(ReservationConflictError) as exc_strict_in:
        mgr.reserve(
            ReservationRequest(
                agent_id="eng-3",
                label="Strict Takeover",
                area=ReservationArea(left_top=Position(x=2, y=2), right_bottom=Position(x=8, y=8)),
                strict=True,
            )
        )
    assert exc_strict_in.value.to_error_detail().code == "RESERVATION_CONFLICT"
    assert len(exc_strict_in.value.conflicts) >= 1

    # 3. Strict existing + advisory incoming -> ALSO raises ReservationConflictError
    r_strict, c_strict = mgr.reserve(
        ReservationRequest(
            agent_id="eng-4",
            label="Copper Strict",
            area=ReservationArea(left_top=Position(x=50, y=50), right_bottom=Position(x=60, y=60)),
            task_key="copper",
            strict=True,
            ttl_s=120.0,
        )
    )
    assert c_strict == []

    with pytest.raises(ReservationConflictError) as exc_adv_in:
        mgr.reserve(
            ReservationRequest(
                agent_id="eng-5",
                label="Advisory Trespass",
                area=ReservationArea(left_top=Position(x=55, y=55), right_bottom=Position(x=65, y=65)),
                strict=False,
            )
        )
    assert exc_adv_in.value.conflicts[0].reservation_id == r_strict.reservation_id
    assert exc_adv_in.value.conflicts[0].strict is True

    # Same agent overlapping itself does NOT conflict
    _, c_self = mgr.reserve(
        ReservationRequest(
            agent_id="eng-4",
            label="Copper Strict Subzone",
            area=ReservationArea(left_top=Position(x=52, y=52), right_bottom=Position(x=58, y=58)),
            strict=True,
            ttl_s=120.0,
        )
    )
    assert c_self == []

    # 4. Renew extends TTL; advancing past 120s auto-expires unrenewed reservations
    clock.advance(100.0)
    renewed = mgr.renew(r_strict.reservation_id, ttl_s=120.0)
    assert renewed.expires_ts_ms > r_strict.expires_ts_ms

    clock.advance(30.0)  # t = 130s: r1, r2 expired (>120s), r_strict still alive (100+120=220s)
    expired = mgr.purge_expired()
    expired_ids = {rec.reservation_id for rec in expired}
    assert r1.reservation_id in expired_ids
    assert r2.reservation_id in expired_ids
    assert r_strict.reservation_id not in expired_ids

    # Manual release + not-found error
    released = mgr.release(r_strict.reservation_id)
    assert released.reservation_id == r_strict.reservation_id
    with pytest.raises(ReservationNotFoundError):
        mgr.release(r_strict.reservation_id)


@pytest.mark.unit
def test_broker_rest_sdk_and_mcp_reservations_say_chart_tag_and_security(tmp_path: pathlib.Path) -> None:
    clock = _FakeClock(start=5000.0)

    async def _run() -> None:
        async with _broker_ctx(tmp_path, clock=clock) as (app, broker, backend):
            transport = httpx.ASGITransport(app=app)
            async with FactorioAgentClient("http://testserver", transport=transport) as client:
                eng1 = await client.spawn_agent("eng-1", role="coordinator")
                eng2 = await client.spawn_agent("eng-2", role="engineer")

                # 1. Create strict zone for eng-1 -> synced to Lua overlay
                r1_resp = await eng1.reserve_zone(
                    label="Iron Smelting",
                    area={"left_top": {"x": 0, "y": 0}, "right_bottom": {"x": 12, "y": 12}},
                    task_key="iron-smelt",
                    strict=True,
                    ttl_s=120.0,
                )
                assert r1_resp["conflicts"] == []
                res1_id = r1_resp["reservation"]["reservation_id"]
                assert backend.synced_zones[-1][0]["agent_id"] == "eng-1"
                assert backend.synced_zones[-1][0]["label"] == "Iron Smelting"

                # 2. Overlapping claim by eng-2 rejected with HTTP 409 RESERVATION_CONFLICT
                with pytest.raises(FactorioApiError) as conflict_exc:
                    await eng2.reserve_zone(
                        label="Bad Overlap",
                        area={"left_top": {"x": 6, "y": 6}, "right_bottom": {"x": 18, "y": 18}},
                        strict=False,
                    )
                assert conflict_exc.value.status_code == 409
                assert conflict_exc.value.code == "RESERVATION_CONFLICT"
                assert len(conflict_exc.value.details["conflicts"]) == 1

                # 3. Non-overlapping strict zone for eng-2 succeeds
                r2_resp = await eng2.reserve_zone(
                    label="Copper Smelting",
                    area={"left_top": {"x": 20, "y": 0}, "right_bottom": {"x": 32, "y": 12}},
                    strict=True,
                )
                assert r2_resp["conflicts"] == []
                assert len(backend.synced_zones[-1]) == 2

                # 4. Telemetry includes active reservations
                tel = await client.get_telemetry(fresh=True)
                assert len(tel["reservations"]) == 2

                # 5. Renew reservation via SDK
                renewed = await eng1.renew_reservation(res1_id, ttl_s=180.0)
                assert renewed["ttl_s"] == 180.0

                # 6. say & add_chart_tag via SDK (valid icon + INVALID_ICON)
                spoken = await eng1.say("Claimed iron zone!")
                assert spoken["data"]["spoken"] is True
                assert backend.spoken[-1] == ("eng-1", "Claimed iron zone!")

                tag_ok = await eng1.add_chart_tag(6.0, 6.0, text="Iron", icon="iron-plate")
                assert tag_ok["data"]["tag_number"] == 1
                assert tag_ok["data"]["icon"] == "iron-plate"

                with pytest.raises(FactorioApiError) as bad_icon_exc:
                    await eng1.add_chart_tag(6.0, 6.0, text="Bad", icon="nonexistent-widget")
                assert bad_icon_exc.value.code == "INVALID_ICON"

                # 7. Auto-release reservations on agent despawn & death (telemetry poll)
                await eng2.remove()
                remaining = await client.list_reservations()
                assert [r["agent_id"] for r in remaining] == ["eng-1"]
                assert len(backend.synced_zones[-1]) == 1

                # Simulate eng-1 dying in Lua without broker despawn -> telemetry poll releases its reservation
                del backend.agents["eng-1"]
                await broker.poll_telemetry_once()
                assert await client.list_reservations() == []
                assert backend.synced_zones[-1] == []

                # 8. Reset clears all reservations
                await client.spawn_agent("eng-3")
                await client.create_reservation("eng-3", label="Temp", task_key="temp-task")
                assert len(await client.list_reservations()) == 1
                await client.reset_world()
                assert await client.list_reservations() == []

                # 9. SDK path-segment injection quoting on reservation_id
                with pytest.raises(FactorioApiError) as bad_seg:
                    await client.release_reservation("..")
                assert bad_seg.value.code == "INVALID_PARAMS"

            # 10. MCP tools: reserve_zone, list_reservations, release_reservation, say, add_chart_tag + injection guard
            srv = create_mcp_server(broker_url="http://testserver", transport=transport)
            try:
                tool_names = {t.name for t in await srv.list_tools()}
                for expected in ("reserve_zone", "list_reservations", "release_reservation", "say", "add_chart_tag"):
                    assert expected in tool_names

                await srv.call_tool("spawn_agent", {"agent_id": "mcp-coord"})
                mcp_res = _extract_mcp_json(
                    await srv.call_tool(
                        "reserve_zone",
                        {
                            "label": "MCP Iron",
                            "left_top_x": 0.0,
                            "left_top_y": 0.0,
                            "right_bottom_x": 10.0,
                            "right_bottom_y": 10.0,
                            "strict": True,
                        },
                    )
                )
                assert mcp_res["ok"] is True
                mcp_rid = mcp_res["reservation"]["reservation_id"]

                listed = _extract_mcp_json(await srv.call_tool("list_reservations", {}))
                assert listed["ok"] is True
                assert len(listed["reservations"]) == 1

                # Path-injection guard on reservation_id and agent_id
                bad_mcp = _extract_mcp_json(
                    await srv.call_tool("release_reservation", {"reservation_id": "../reset?"})
                )
                assert bad_mcp["ok"] is False
                assert bad_mcp["error"]["code"] == "INVALID_PARAMS"

                bad_list = _extract_mcp_json(
                    await srv.call_tool("list_reservations", {"agent_id": "eng-1/pause?"})
                )
                assert bad_list["ok"] is False
                assert bad_list["error"]["code"] == "INVALID_PARAMS"

                # Half-specified area coordinates rejected cleanly
                half_area = _extract_mcp_json(
                    await srv.call_tool("reserve_zone", {"label": "Half", "left_top_x": 1.0})
                )
                assert half_area["ok"] is False
                assert half_area["error"]["code"] == "INVALID_PARAMS"

                rel_ok = _extract_mcp_json(
                    await srv.call_tool("release_reservation", {"reservation_id": mcp_rid})
                )
                assert rel_ok["ok"] is True
                assert rel_ok["released"] is True

                say_ok = _extract_mcp_json(await srv.call_tool("say", {"message": "MCP hello"}))
                assert say_ok["ok"] is True
                tag_mcp = _extract_mcp_json(
                    await srv.call_tool("add_chart_tag", {"x": 2.0, "y": 3.0, "text": "Base", "icon": "coal"})
                )
                assert tag_mcp["ok"] is True
            finally:
                await srv._factorio_close()  # type: ignore[attr-defined]

    asyncio.run(_run())

    # Also verify SyncFactorioAgentClient reservation + say + add_chart_tag wrappers
    backend = _CoordFakeLuaBackend()
    broker = FactorioBroker(
        _FakeRcon(backend),  # type: ignore[arg-type]
        RunLogger(tmp_path / "sync_runs", run_id="sync-pr6"),
        poll_interval_s=10.0,
    )
    app = create_app(broker, start_poller=False)
    with TestClient(app) as tc:
        with SyncFactorioAgentClient("http://testserver", client=tc) as sync_client:
            bot = sync_client.spawn_agent("sync-coord")
            r = bot.reserve_zone(label="Sync Zone", task_key="sync-task", strict=True)
            rid = r["reservation"]["reservation_id"]
            assert len(bot.list_reservations()) == 1
            assert bot.renew_reservation(rid, ttl_s=150.0)["ttl_s"] == 150.0
            assert bot.say("Sync hello")["data"]["spoken"] is True
            assert bot.add_chart_tag(1.0, 2.0, text="Sync", icon="iron-plate")["data"]["text"] == "Sync"
            assert bot.release_reservation(rid)["released"] is True


@pytest.mark.unit
def test_say_and_add_chart_tag_pydantic_validation() -> None:
    _, say_ok = validate_action_params("say", {"message": "Hi team"})
    assert getattr(say_ok, "message") == "Hi team"
    with pytest.raises(ValidationError):
        validate_action_params("say", {"message": ""})
    with pytest.raises(ValidationError):
        validate_action_params("say", {"message": "x" * 201})

    _, tag_ok = validate_action_params("add_chart_tag", {"x": 1.0, "y": -2.0, "text": "Copper", "icon": "copper-ore"})
    assert getattr(tag_ok, "icon") == "copper-ore"
    with pytest.raises(ValidationError):
        validate_action_params("add_chart_tag", {"x": 1.0, "y": 2.0, "text": "   "})
    with pytest.raises(ValidationError):
        validate_action_params("add_chart_tag", {"x": 1.0, "y": 2.0, "text": "t" * 81})


@pytest.mark.unit
def test_lua_coordination_zone_overlays_and_owned_entities_via_lupa() -> None:
    lupa = pytest.importorskip("lupa")
    lua = lupa.LuaRuntime(unpack_returned_tuples=True)
    mod_path_lua = str(MOD_DIR).replace("\\", "/")

    result = lua.execute(
        f"""
        package.path = "{mod_path_lua}/?.lua;" .. package.path
        defines = {{
          inventory = {{ character_main = 1 }},
          flow_precision_index = {{ five_seconds = 1 }},
        }}

        local printed = {{}}
        local created_tags = {{}}
        local render_objs = {{}}
        local destroyed_count = 0

        local function make_render_obj(kind, spec)
          local obj = {{
            kind = kind,
            spec = spec,
            valid = true,
            visible = spec.visible,
          }}
          obj.destroy = function()
            if obj.valid then
              obj.valid = false
              destroyed_count = destroyed_count + 1
            end
          end
          render_objs[#render_objs + 1] = obj
          return obj
        end

        rendering = {{
          draw_rectangle = function(spec) return make_render_obj("rect", spec) end,
          draw_text = function(spec) return make_render_obj("text", spec) end,
          draw_line = function(spec) return make_render_obj("line", spec) end,
          draw_circle = function(spec) return make_render_obj("circle", spec) end,
        }}

        package.loaded["mod-gui"] = {{
          button_style = "mod_gui_button",
          get_button_flow = function() return {{ add = function() end }} end,
        }}

        prototypes = {{
          item = {{ ["iron-plate"] = {{ name = "iron-plate" }} }},
          fluid = {{ ["water"] = {{ name = "water" }} }},
          virtual_signal = {{ ["signal-A"] = {{ name = "signal-A" }} }},
        }}

        local force = {{
          name = "player",
          add_chart_tag = function(_surface, spec)
            local tag = {{
              tag_number = #created_tags + 1,
              position = spec.position,
              text = spec.text,
              icon = spec.icon,
            }}
            created_tags[#created_tags + 1] = tag
            return tag
          end,
          get_item_production_statistics = function()
            return {{ input_counts = {{}}, output_counts = {{}} }}
          end,
        }}

        local surface = {{ index = 1, name = "nauvis" }}

        game = {{
          tick = 777,
          surfaces = {{ nauvis = surface, [1] = surface }},
          forces = {{ player = force }},
          connected_players = {{}},
          print = function(msg, opts)
            printed[#printed + 1] = {{ msg = msg, color = opts and opts.color or nil }}
          end,
        }}

        local char_entity = {{
          valid = true,
          unit_number = 11,
          surface = surface,
          force = force,
          position = {{ x = 3, y = 4 }},
          health = 250,
          max_health = 250,
          get_inventory = function() return {{ valid = true, get_contents = function() return {{}} end }} end,
          crafting_queue = {{}},
        }}

        storage = {{
          overlay_enabled = true,
          agents = {{
            ["eng-1"] = {{
              agent_id = "eng-1",
              color = "#38BDF8",
              entity = char_entity,
              unit_number = 11,
              paused = false,
              active_task = {{ kind = "idle", status = "idle" }},
              path_waypoints = {{}},
              thought_summary = "",
              thought_tick = 0,
              stats = {{ mined = 5, crafted = 1, placed = 3 }},
              render_objects = {{}},
            }},
          }},
          entity_owners = {{ [501] = "eng-1", [502] = "eng-1", [503] = "eng-2" }},
          tracked_poles = {{}},
          landmarks = {{}},
          zone_overlays = {{}},
          active_zones = {{}},
        }}

        local coordination = require("coordination")
        local overlay = require("overlay")
        local telemetry = require("telemetry")

        -- 1. say
        local say_data, say_err = coordination.say(storage.agents["eng-1"], {{ message = "Iron online" }})

        -- 2. add_chart_tag valid item, fluid, virtual_signal, and invalid icon
        local tag_item, err_item = coordination.add_chart_tag(storage.agents["eng-1"], {{
          x = 10, y = -5, text = "Iron Smelt", icon = "iron-plate"
        }})
        local tag_fluid, err_fluid = coordination.add_chart_tag(storage.agents["eng-1"], {{
          x = 12, y = -5, text = "Water", icon = "water"
        }})
        local tag_sig, err_sig = coordination.add_chart_tag(storage.agents["eng-1"], {{
          x = 14, y = -5, text = "Alpha", icon = "signal-A"
        }})
        local tag_bad, err_bad = coordination.add_chart_tag(storage.agents["eng-1"], {{
          x = 10, y = -5, text = "Bad", icon = "not-a-real-icon"
        }})

        -- 3. sync_zone_overlays draws 3 render objects per zone (fill a=0.10, border a=0.85, corner text)
        local z1 = overlay.sync_zone_overlays({{
          {{
            agent_id = "eng-1",
            label = "Iron Smelting",
            color = "#38BDF8",
            area = {{ left_top = {{ x = 0, y = 0 }}, right_bottom = {{ x = 10, y = 10 }} }},
          }},
        }})
        local handles_after_z1 = #storage.zone_overlays
        local fill_alpha = storage.zone_overlays[1].spec.color.a
        local border_alpha = storage.zone_overlays[2].spec.color.a
        local label_text = storage.zone_overlays[3].spec.text

        -- Disabling overlay clears zone render objects cleanly
        storage.overlay_enabled = false
        local z_off = overlay.redraw_zone_overlays()
        local handles_when_off = #storage.zone_overlays

        -- Re-enabling overlay restores zone render objects
        storage.overlay_enabled = true
        local z_on = overlay.redraw_zone_overlays()
        local handles_when_on = #storage.zone_overlays

        -- Syncing empty list clears handles
        overlay.sync_zone_overlays({{}})
        local handles_after_clear = #storage.zone_overlays

        -- 4. telemetry includes exact owned_entities count from storage.entity_owners
        local snap = telemetry.collect()
        local owned_eng1 = snap.agents[1].owned_entities

        return {{
          say_ok = (say_err == nil) and say_data.spoken == true,
          printed_msg = printed[1] and printed[1].msg or "",
          tag_item_ok = (err_item == nil) and tag_item.tag_number == 1,
          tag_fluid_ok = (err_fluid == nil) and tag_fluid.tag_number == 2,
          tag_sig_ok = (err_sig == nil) and tag_sig.tag_number == 3,
          bad_icon_code = err_bad and err_bad.code or "",
          z1_rendered = z1.rendered,
          handles_after_z1 = handles_after_z1,
          fill_alpha = fill_alpha,
          border_alpha = border_alpha,
          label_text = label_text,
          z_off_rendered = z_off.rendered,
          handles_when_off = handles_when_off,
          z_on_rendered = z_on.rendered,
          handles_when_on = handles_when_on,
          handles_after_clear = handles_after_clear,
          destroyed_count = destroyed_count,
          owned_eng1 = owned_eng1,
        }}
        """
    )

    assert result["say_ok"] is True
    assert result["printed_msg"] == "[eng-1] Iron online"
    assert result["tag_item_ok"] is True
    assert result["tag_fluid_ok"] is True
    assert result["tag_sig_ok"] is True
    assert result["bad_icon_code"] == "INVALID_ICON"
    assert result["z1_rendered"] == 1
    assert result["handles_after_z1"] == 3
    assert result["fill_alpha"] == pytest.approx(0.10)
    assert result["border_alpha"] == pytest.approx(0.85)
    assert result["label_text"] == "eng-1: Iron Smelting"
    assert result["z_off_rendered"] == 0
    assert result["handles_when_off"] == 0
    assert result["z_on_rendered"] == 1
    assert result["handles_when_on"] == 3
    assert result["handles_after_clear"] == 0
    assert result["destroyed_count"] == 6
    assert result["owned_eng1"] == 2
