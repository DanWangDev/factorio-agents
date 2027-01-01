"""PR-10 unit tests: inter-agent comms (`message_agent`), speech bubbles, 3s comm lines, batch allowlist, and `allow_inf_nan` guards."""

from __future__ import annotations

import asyncio
import json
import math
import pathlib
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from factorio_bridge import (
    AsyncFactorioClient,
    FactorioApiError,
    FactorioClient,
    SqliteEventStore,
)
from factorio_bridge.actions import ACTION_REGISTRY
from factorio_bridge.app import create_app
from factorio_bridge.broker import FactorioBroker, RunLogger
from factorio_bridge.mcp_server import create_mcp_server, generate_default_thought
from factorio_bridge.models import (
    LlmCallRecord,
    RpcResponse,
    SwarmControlState,
    SwarmControlUpdateRequest,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MOD_DIR = REPO_ROOT / "mod" / "agent_bridge"


def _create_pr10_lupa_harness() -> Any:
    """Load real mod/agent_bridge/control.lua in a Factorio 2.1 lupa sandbox tracking LuaRendering calls."""
    lupa = pytest.importorskip("lupa")
    lua = lupa.LuaRuntime(unpack_returned_tuples=True)
    mod_path = str(MOD_DIR).replace("\\", "/")
    lua.execute(
        f"""
        package.path = "{mod_path}/?.lua;" .. package.path
        package.preload["mod-gui"] = function()
          return {{ get_button_flow = function(_player) return {{}} end }}
        end
        storage = {{}}
        _G._registered_commands = {{}}
        _G._registered_events = {{}}
        _G._rcon_outputs = {{}}
        _G._printed_messages = {{}}
        _G._draw_texts = {{}}
        _G._draw_lines = {{}}
        _G._next_unit_number = 200
        _G._entities = {{}}

        defines = {{
          direction = {{ north = 0, east = 4, south = 8, west = 12 }},
          command = {{ attack_area = 2 }},
          inventory = {{
            character_main = 1,
            fuel = 1,
            crafter_input = 2,
            crafter_output = 3,
            chest = 1,
            lab_input = 2,
            turret_ammo = 1,
          }},
          build_check_type = {{ manual = 1 }},
          entity_status = {{ working = 1, no_power = 2 }},
          flow_precision_index = {{ five_seconds = 1 }},
          controllers = {{ remote = 1, character = 2 }},
          events = {{
            on_built_entity = 1,
            on_robot_built_entity = 2,
            script_raised_built = 3,
            on_entity_died = 4,
            on_player_mined_entity = 5,
            on_robot_mined_entity = 6,
            script_raised_destroy = 7,
            on_player_joined_game = 8,
            on_gui_click = 9,
            on_script_path_request_finished = 10,
            on_tick = 11,
            on_entity_damaged = 12,
            on_research_finished = 13,
          }},
        }}

        helpers = {{}}
        rcon = {{
          print = function(msg)
            _G._rcon_outputs[#_G._rcon_outputs + 1] = msg
          end,
        }}
        commands = {{
          add_command = function(name, _help, fn)
            _G._registered_commands[name] = fn
          end,
        }}
        script = {{
          active_mods = {{ base = "2.1.28", agent_bridge = "0.1.0" }},
          on_init = function(fn) _G._on_init = fn end,
          on_configuration_changed = function(fn) _G._on_config_changed = fn end,
          on_event = function(ev, fn) _G._registered_events[ev] = fn end,
        }}
        rendering = {{
          draw_text = function(spec)
            local obj = {{
              valid = true,
              text = spec.text,
              target = spec.target,
              color = spec.color,
              visible = spec.visible,
              destroyed = false,
            }}
            function obj.destroy()
              obj.valid = false
              obj.destroyed = true
            end
            _G._draw_texts[#_G._draw_texts + 1] = obj
            return obj
          end,
          draw_rectangle = function(spec)
            local obj = {{ valid = true, visible = spec.visible }}
            function obj.destroy() obj.valid = false end
            return obj
          end,
          draw_line = function(spec)
            local obj = {{
              valid = true,
              from = spec.from,
              to = spec.to,
              color = spec.color,
              visible = spec.visible,
              destroyed = false,
            }}
            function obj.destroy()
              obj.valid = false
              obj.destroyed = true
            end
            _G._draw_lines[#_G._draw_lines + 1] = obj
            return obj
          end,
          draw_circle = function(spec)
            local obj = {{ valid = true, visible = spec.visible }}
            function obj.destroy() obj.valid = false end
            return obj
          end,
        }}

        prototypes = {{
          entity = {{}},
          item = {{
            ["iron-plate"] = {{ name = "iron-plate" }},
            ["wood"] = {{ name = "wood" }},
            ["pistol"] = {{ name = "pistol" }},
            ["firearm-magazine"] = {{ name = "firearm-magazine" }},
            ["burner-mining-drill"] = {{ name = "burner-mining-drill" }},
            ["stone-furnace"] = {{ name = "stone-furnace" }},
          }},
          recipe = {{}},
        }}

        local function make_inventory()
          local counts = {{}}
          local inv = {{ valid = true }}
          function inv.insert(spec)
            counts[spec.name] = (counts[spec.name] or 0) + (spec.count or 1)
            return spec.count or 1
          end
          function inv.remove(spec)
            local have = counts[spec.name] or 0
            local take = math.min(have, spec.count or 1)
            counts[spec.name] = have - take
            if counts[spec.name] <= 0 then counts[spec.name] = nil end
            return take
          end
          function inv.get_item_count(name) return counts[name] or 0 end
          function inv.get_contents()
            local out = {{}}
            for k, v in pairs(counts) do
              if v > 0 then out[#out + 1] = {{ name = k, count = v }} end
            end
            return out
          end
          return inv
        end

        local player_force = {{
          name = "player",
          recipes = {{}},
          technologies = {{}},
          current_research = nil,
          research_progress = 0,
          chart = function() end,
          get_item_production_statistics = function()
            return {{ input_counts = {{}}, output_counts = {{}}, on_flow = function() end }}
          end,
        }}

        local surface = {{
          index = 1,
          name = "nauvis",
          find_non_colliding_position = function(_name, pos, _radius, _precision)
            return {{ x = pos.x, y = pos.y }}
          end,
          find_entities_filtered = function(_filter) return {{}} end,
          create_entity = function(spec)
            _G._next_unit_number = _G._next_unit_number + 1
            local inv = make_inventory()
            local ent = {{
              valid = true,
              name = spec.name,
              type = spec.name == "character" and "character" or "entity",
              unit_number = _G._next_unit_number,
              position = {{ x = spec.position.x, y = spec.position.y }},
              direction = spec.direction or 0,
              force = player_force,
              health = 250,
              max_health = 250,
              reach_distance = 10,
              build_distance = 10,
              resource_reach_distance = 2.7,
              character_running_speed = 0.15,
              crafting_queue = {{}},
              _main_inv = inv,
            }}
            ent.surface = game.surfaces["nauvis"]
            function ent.get_main_inventory() return ent._main_inv end
            function ent.get_inventory(_id) return ent._main_inv end
            function ent.insert(item) return ent._main_inv.insert(item) end
            function ent.destroy() ent.valid = false end
            _G._entities[#_G._entities + 1] = ent
            return ent
          end,
        }}

        game = {{
          tick = 1000,
          surfaces = {{ nauvis = surface, [1] = surface }},
          forces = {{ player = player_force }},
          connected_players = {{}},
          print = function(msg, opts)
            _G._printed_messages[#_G._printed_messages + 1] = {{ msg = msg, opts = opts }}
          end,
        }}
        """
    )

    def _json_to_table(raw: str) -> Any:
        try:
            obj = json.loads(raw)
        except Exception:
            return None

        def _convert(v: Any) -> Any:
            if isinstance(v, dict):
                return lua.table_from({k: _convert(val) for k, val in v.items()})
            if isinstance(v, list):
                return lua.table_from([_convert(item) for item in v])
            return v

        return _convert(obj)

    def _table_to_json(tbl: Any) -> str:
        def _py(v: Any) -> Any:
            if lupa.lua_type(v) == "table":
                keys = list(v.keys())
                if keys and all(isinstance(k, int) for k in keys):
                    keys_sorted = sorted(keys)
                    if keys_sorted == list(range(1, len(keys_sorted) + 1)):
                        return [_py(v[k]) for k in keys_sorted]
                return {str(k): _py(v[k]) for k in keys}
            return v

        return json.dumps(_py(tbl))

    lua.globals().helpers.json_to_table = _json_to_table
    lua.globals().helpers.table_to_json = _table_to_json
    lua.execute('dofile("' + mod_path + '/control.lua")')
    lua.execute("_G._on_init()")

    def call_rpc(req: dict[str, Any]) -> dict[str, Any]:
        payload = json.dumps(req)
        lua.globals()._G._registered_commands["agent_rpc"](
            lua.table_from({"player_index": None, "parameter": payload})
        )
        outputs = lua.globals()._G._rcon_outputs
        return json.loads(outputs[len(outputs)])

    def run_tick(tick_val: int) -> None:
        lua.globals().game.tick = tick_val
        lua.globals()._G._registered_events[11](lua.table_from({"tick": tick_val}))

    return lua, call_rpc, run_tick


@pytest.mark.unit
def test_lua_message_agent_say_speech_bubbles_comm_lines_and_ttl_cleanup() -> None:
    lua, call_rpc, run_tick = _create_pr10_lupa_harness()

    # Spawn two agents at distinct coordinates
    r1 = call_rpc(
        {
            "req_id": "s1",
            "agent_id": "coord-1",
            "action": "spawn_agent",
            "params": {"position": {"x": 2, "y": 4}, "color": "#38BDF8"},
        }
    )
    r2 = call_rpc(
        {
            "req_id": "s2",
            "agent_id": "power-1",
            "action": "spawn_agent",
            "params": {"position": {"x": 14, "y": -6}, "color": "#FACC15"},
        }
    )
    assert r1["ok"] is True and r2["ok"] is True

    # Validation failures: missing recipient, self-message, blank, >160 chars
    miss = call_rpc(
        {
            "req_id": "m_miss",
            "agent_id": "coord-1",
            "action": "message_agent",
            "params": {"to_agent_id": "ghost-9", "message": "Hello"},
        }
    )
    assert miss["ok"] is False and miss["error"]["code"] == "AGENT_NOT_FOUND"

    self_msg = call_rpc(
        {
            "req_id": "m_self",
            "agent_id": "coord-1",
            "action": "message_agent",
            "params": {"to_agent_id": "coord-1", "message": "Talking to myself"},
        }
    )
    assert self_msg["ok"] is False and self_msg["error"]["code"] == "INVALID_PARAMS"

    empty_msg = call_rpc(
        {
            "req_id": "m_empty",
            "agent_id": "coord-1",
            "action": "message_agent",
            "params": {"to_agent_id": "power-1", "message": "   "},
        }
    )
    assert empty_msg["ok"] is False and empty_msg["error"]["code"] == "INVALID_PARAMS"

    too_long = call_rpc(
        {
            "req_id": "m_long",
            "agent_id": "coord-1",
            "action": "message_agent",
            "params": {"to_agent_id": "power-1", "message": "x" * 161},
        }
    )
    assert too_long["ok"] is False and too_long["error"]["code"] == "INVALID_PARAMS"

    # Valid message_agent at tick 1000
    sent = call_rpc(
        {
            "req_id": "m_ok",
            "agent_id": "coord-1",
            "action": "message_agent",
            "params": {"to_agent_id": "power-1", "message": "40 iron-plate at Depot"},
        }
    )
    assert sent["ok"] is True
    data = sent["data"]
    assert data["sent"] is True
    assert data["from_agent_id"] == "coord-1"
    assert data["to_agent_id"] == "power-1"
    assert data["message"] == "40 iron-plate at Depot"
    assert data["from_position"] == {"x": 2, "y": 4}
    assert data["to_position"] == {"x": 14, "y": -6}
    assert data["tick"] == 1000

    ov = call_rpc({"req_id": "ov1", "action": "check_overlays"})["data"]
    assert ov["active_speech_bubbles"] == 1
    assert ov["active_comm_lines"] == 1

    # Sending a `say` from the same sender replaces its active speech bubble cleanly (no stacking)
    long_say = "Mining iron ore rapidly " + ("z" * 60)
    said = call_rpc(
        {
            "req_id": "say1",
            "agent_id": "coord-1",
            "action": "say",
            "params": {"message": long_say},
        }
    )
    assert said["ok"] is True
    bubble_text = str(lua.eval('storage.speech_bubbles["coord-1"].text'))
    assert len(bubble_text) <= 56
    assert bubble_text.endswith("...")
    ov_after_replace = call_rpc({"req_id": "ov2", "action": "check_overlays"})["data"]
    assert ov_after_replace["active_speech_bubbles"] == 1

    # Comm line expires at tick 1000 + 180 = 1180 while speech bubble (TTL 330) stays alive
    run_tick(1179)
    assert call_rpc({"req_id": "ov3", "action": "check_overlays"})["data"]["active_comm_lines"] == 1
    run_tick(1180)
    ov_1180 = call_rpc({"req_id": "ov4", "action": "check_overlays"})["data"]
    assert ov_1180["active_comm_lines"] == 0
    assert ov_1180["active_speech_bubbles"] == 1

    # Speech bubble expires at tick 1000 + 330 = 1330
    run_tick(1330)
    ov_1330 = call_rpc({"req_id": "ov5", "action": "check_overlays"})["data"]
    assert ov_1330["active_speech_bubbles"] == 0

    # Toggling overlay_enabled = false destroys active bubbles & comm lines immediately
    lua.globals().game.tick = 1400
    assert (
        call_rpc(
            {
                "req_id": "m2",
                "agent_id": "coord-1",
                "action": "message_agent",
                "params": {"to_agent_id": "power-1", "message": "Check boiler coal"},
            }
        )["ok"]
        is True
    )
    assert call_rpc({"req_id": "ov6", "action": "check_overlays"})["data"]["active_comm_lines"] == 1
    assert call_rpc({"req_id": "ov_off", "action": "set_overlay_enabled", "params": {"enabled": False}})["ok"] is True
    ov_off = call_rpc({"req_id": "ov7", "action": "check_overlays"})["data"]
    assert ov_off["active_speech_bubbles"] == 0
    assert ov_off["active_comm_lines"] == 0

    # Re-enable overlay, emit comm, then despawn recipient -> cleans up both comm line & recipient bubble
    assert call_rpc({"req_id": "ov_on", "action": "set_overlay_enabled", "params": {"enabled": True}})["ok"] is True
    assert (
        call_rpc(
            {
                "req_id": "m3",
                "agent_id": "coord-1",
                "action": "message_agent",
                "params": {"to_agent_id": "power-1", "message": "Before despawn"},
            }
        )["ok"]
        is True
    )
    assert call_rpc({"req_id": "ov8", "action": "check_overlays"})["data"]["active_comm_lines"] == 1
    assert call_rpc({"req_id": "desp", "agent_id": "power-1", "action": "despawn_agent"})["ok"] is True
    ov_desp = call_rpc({"req_id": "ov9", "action": "check_overlays"})["data"]
    assert ov_desp["active_comm_lines"] == 0


@pytest.mark.unit
def test_lua_handle_batch_enforces_gameplay_allowlist() -> None:
    _, call_rpc, _ = _create_pr10_lupa_harness()
    assert call_rpc({"req_id": "s1", "agent_id": "eng-1", "action": "spawn_agent"})["ok"] is True
    assert call_rpc({"req_id": "s2", "agent_id": "eng-2", "action": "spawn_agent"})["ok"] is True

    # Gameplay actions including message_agent & say succeed inside batch
    ok_batch = call_rpc(
        {
            "req_id": "b_ok",
            "action": "batch",
            "params": {
                "ops": [
                    {"agent_id": "eng-1", "action": "say", "params": {"message": "Batch hi"}},
                    {
                        "agent_id": "eng-1",
                        "action": "message_agent",
                        "params": {"to_agent_id": "eng-2", "message": "Batch direct"},
                    },
                ]
            },
        }
    )
    assert ok_batch["ok"] is True
    assert len(ok_batch["data"]["results"]) == 2
    assert all(r["ok"] is True for r in ok_batch["data"]["results"])

    # Every control/admin RPC is blocked inside batch
    forbidden_rpcs = (
        "spawn_agent",
        "despawn_agent",
        "set_agent_paused",
        "set_overlay_enabled",
        "sync_zone_overlays",
        "save_checkpoint",
        "trigger_drill",
        "batch",
        "ping",
        "list_agents",
        "get_telemetry",
    )
    for rpc_name in forbidden_rpcs:
        denied = call_rpc(
            {
                "req_id": f"b_deny_{rpc_name}",
                "action": "batch",
                "params": {"ops": [{"agent_id": "eng-1", "action": rpc_name, "params": {}}]},
            }
        )
        assert denied["ok"] is False, f"{rpc_name} must be blocked in Lua handle_batch"
        assert denied["error"]["code"] == "INVALID_PARAMS"


class _FakeCommsRcon:
    def __init__(self) -> None:
        self.is_connected = False
        self.tick = 500
        self.agents: dict[str, dict[str, Any]] = {}

    async def connect(self) -> None:
        self.is_connected = True

    async def close(self) -> None:
        self.is_connected = False

    async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str, int]:
        return {"base": "2.1.28", "agent_bridge": "0.1.0"}, "2.1.28", self.tick

    async def send_rpc(
        self,
        action: str,
        *,
        agent_id: str | None = None,
        params: dict[str, Any] | None = None,
        priority: int = 1,
    ) -> RpcResponse:
        del priority
        self.tick += 5
        p = params or {}
        if action == "list_agents":
            return RpcResponse(
                req_id="r",
                tick=self.tick,
                ok=True,
                data={"overlay_enabled": True, "agents": list(self.agents.values())},
            )
        if action == "spawn_agent":
            pos = p.get("position") or {"x": 0.0, "y": 0.0}
            rec = {
                "id": agent_id,
                "parent_agent_id": p.get("parent_agent_id"),
                "role": p.get("role", "engineer"),
                "color": p.get("color") or "#38BDF8",
                "unit_number": 300 + len(self.agents),
                "position": pos,
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "active_task": {"kind": "idle", "status": "idle"},
                "path_waypoints": {},
                "thought_summary": "",
                "inventory": {},
                "crafting_queue": {},
                "stats": {"mined": 0, "crafted": 0, "placed": 0},
            }
            self.agents[str(agent_id)] = rec
            return RpcResponse(req_id="r", tick=self.tick, ok=True, data=rec)
        if action == "say":
            pos = self.agents[str(agent_id)]["position"]
            return RpcResponse(
                req_id="r",
                tick=self.tick,
                ok=True,
                data={"spoken": True, "message": p["message"], "position": pos, "tick": self.tick},
            )
        if action == "message_agent":
            to_id = str(p["to_agent_id"])
            if to_id not in self.agents:
                return RpcResponse(
                    req_id="r",
                    tick=self.tick,
                    ok=False,
                    error={"code": "AGENT_NOT_FOUND", "message": "Missing recipient", "details": {}, "hint": ""},
                )
            return RpcResponse(
                req_id="r",
                tick=self.tick,
                ok=True,
                data={
                    "sent": True,
                    "from_agent_id": str(agent_id),
                    "to_agent_id": to_id,
                    "message": str(p["message"]),
                    "from_position": self.agents[str(agent_id)]["position"],
                    "to_position": self.agents[to_id]["position"],
                    "tick": self.tick,
                },
            )
        if action == "cancel_task":
            return RpcResponse(
                req_id="r",
                tick=self.tick,
                ok=True,
                data={"cancelled": True, "task_id": None, "previous_kind": "walking"},
            )
        if action == "set_agent_thought":
            return RpcResponse(
                req_id="r",
                tick=self.tick,
                ok=True,
                data={"agent_id": agent_id, "thought_summary": p.get("thought", "")},
            )
        return RpcResponse(req_id="r", tick=self.tick, ok=True, data={})


@pytest.mark.unit
def test_broker_sdk_mcp_comms_events_sqlite_cancel_and_safe_identifier(tmp_path: pathlib.Path) -> None:
    rcon = _FakeCommsRcon()
    run_logger = RunLogger(tmp_path / "runs", run_id="pr10-comms")
    store = SqliteEventStore(tmp_path / "events.sqlite3", run_id_provider=lambda: run_logger.run_id)
    broker = FactorioBroker(rcon, run_logger, event_sinks=[store])  # type: ignore[arg-type]
    app = create_app(broker, start_poller=False)

    assert "message_agent" in ACTION_REGISTRY

    try:
        with TestClient(app) as tc:
            with FactorioClient("http://testserver", client=tc) as client:
                c1 = client.spawn_agent("coord-1", position={"x": 0.0, "y": 0.0})
                p1 = client.spawn_agent("power-1", position={"x": 10.0, "y": -4.0})
                assert p1.agent_id == "power-1"

                # say emits comms (broadcast)
                say_res = c1.say("All bots report in")
                assert say_res["ok"] is True

                # message_agent emits comms (direct) with positions
                msg_res = c1.message_agent("power-1", "40 iron-plate at Depot")
                assert msg_res["ok"] is True
                assert msg_res["data"]["sent"] is True
                assert msg_res["data"]["to_agent_id"] == "power-1"
                assert msg_res["data"]["from_position"] == {"x": 0.0, "y": 0.0}
                assert msg_res["data"]["to_position"] == {"x": 10.0, "y": -4.0}

                # SAFE_IDENTIFIER_RE validation on both agent_id and to_agent_id
                for bad_id in ("../evil", "bad id", "a/b", "", "x" * 65):
                    with pytest.raises(FactorioApiError) as bad_to:
                        client.message_agent("coord-1", bad_id, "hi")
                    assert bad_to.value.code == "INVALID_PARAMS"
                    with pytest.raises(FactorioApiError) as bad_from:
                        client.message_agent(bad_id, "power-1", "hi")
                    assert bad_from.value.code == "INVALID_PARAMS"

                # POST /api/agents/{id}/cancel convenience endpoint
                cancel_resp = tc.post("/api/agents/coord-1/cancel")
                assert cancel_resp.status_code == 200
                assert cancel_resp.json()["data"]["cancelled"] is True

                # Verify JSONL RunLogger & RunIndex contain comms events
                page = client.get_run_events("pr10-comms", after_seq=0, limit=100)
                comms_events = [e for e in page["events"] if e["kind"] == "comms"]
                assert len(comms_events) == 2
                assert comms_events[0]["payload"]["comm_kind"] == "broadcast"
                assert comms_events[0]["payload"]["message"] == "All bots report in"
                assert comms_events[1]["payload"]["comm_kind"] == "direct"
                assert comms_events[1]["payload"]["from_agent_id"] == "coord-1"
                assert comms_events[1]["payload"]["to_agent_id"] == "power-1"
                assert comms_events[1]["payload"]["to_position"] == {"x": 10.0, "y": -4.0}

                idx = client.get_run_index("pr10-comms")
                assert any(m["kind"] == "comms" and "power-1" in m["summary"] for m in idx["markers"])

        # Verify SQLite sink persisted comms events
        rows = store.query_events(run_id="pr10-comms", kind="comms")
        assert len(rows) == 2

        # Verify AsyncFactorioClient & MCP registration
        async def _check_async_and_mcp() -> None:
            transport = httpx.ASGITransport(app=app)
            async with AsyncFactorioClient("http://testserver", transport=transport) as aclient:
                await broker.start(start_poller=False)
                try:
                    res = await aclient.message_agent("coord-1", "power-1", "Async ping")
                    assert res["data"]["sent"] is True
                finally:
                    await broker.stop()

            srv = create_mcp_server(broker_url="http://127.0.0.1:1")
            try:
                tools = await srv.list_tools()
                names = {t.name for t in tools}
                assert "message_agent" in names
                assert generate_default_thought("message_agent", {"to_agent_id": "power-1", "message": "Coal low"}) == "To power-1: Coal low"
            finally:
                await srv._factorio_close()  # type: ignore[attr-defined]

        asyncio.run(_check_async_and_mcp())
    finally:
        store.close()


@pytest.mark.unit
@pytest.mark.parametrize("bad_float", [math.nan, math.inf, -math.inf])
def test_models_reject_nan_and_infinity_on_cost_budget_and_latency(bad_float: float) -> None:
    with pytest.raises(ValidationError):
        SwarmControlState(budget_cap_usd=bad_float)
    with pytest.raises(ValidationError):
        SwarmControlUpdateRequest(budget_cap_usd=bad_float)
    with pytest.raises(ValidationError):
        LlmCallRecord(agent_id="coord-1", latency_ms=bad_float)
    with pytest.raises(ValidationError):
        LlmCallRecord(agent_id="coord-1", est_cost_usd=bad_float)
