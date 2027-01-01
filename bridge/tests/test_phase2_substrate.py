"""PR-7 unit tests: world events, 60 Hz reflexes, repair/scan_hostiles, batch RPC, AlertCoalescer, SqliteEventStore, and sync-client-mod."""

from __future__ import annotations

import asyncio
import json
import pathlib
import sys
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from factorio_bridge import (
    AlertCoalescer,
    FactorioAgentClient,
    FactorioApiError,
    SqliteEventStore,
    SyncFactorioAgentClient,
)
from factorio_bridge.actions import ACTION_REGISTRY
from factorio_bridge.app import create_app
from factorio_bridge.broker import FactorioBroker, RunLogger
from factorio_bridge.mcp_server import create_mcp_server
from factorio_bridge.models import EventEnvelope, InspectEntityResult, RpcResponse

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MOD_DIR = REPO_ROOT / "mod" / "agent_bridge"
SCRIPTS_DIR = REPO_ROOT / "scripts"


def _create_full_mod_lupa_harness() -> Any:
    """Load the real mod/agent_bridge/control.lua inside a Factorio 2.1 lupa sandbox."""
    lupa = pytest.importorskip("lupa")
    lua = lupa.LuaRuntime(unpack_returned_tuples=True)
    mod_path = str(MOD_DIR).replace("\\", "/")
    lua.execute(
        f"""
        package.path = "{mod_path}/?.lua;" .. package.path
        package.preload["mod-gui"] = function()
          return {{
            get_button_flow = function(_player) return {{}} end,
          }}
        end
        storage = {{}}
        _G._registered_commands = {{}}
        _G._registered_events = {{}}
        _G._rcon_outputs = {{}}
        _G._path_requests_made = {{}}
        _G._next_path_req_id = 1
        _G._next_unit_number = 100

        defines = {{
          direction = {{ north = 0, east = 4, south = 8, west = 12 }},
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
          }},
        }}

        -- Minimal pure-Lua JSON serializer/deserializer bridge hooks set from Python below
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
          draw_text = function(_spec) return {{ valid = true, destroy = function(self) self.valid = false end }} end,
          draw_rectangle = function(_spec) return {{ valid = true, destroy = function(self) self.valid = false end }} end,
          draw_line = function(_spec) return {{ valid = true, destroy = function(self) self.valid = false end }} end,
          draw_circle = function(_spec) return {{ valid = true, destroy = function(self) self.valid = false end }} end,
        }}

        prototypes = {{
          entity = {{
            ["stone-furnace"] = {{
              items_to_place_this = {{ {{ name = "stone-furnace", count = 1 }} }},
              collision_box = {{ left_top = {{ x = -1, y = -1 }}, right_bottom = {{ x = 1, y = 1 }} }},
            }},
            ["small-electric-pole"] = {{
              items_to_place_this = {{ {{ name = "small-electric-pole", count = 1 }} }},
              collision_box = {{ left_top = {{ x = -0.5, y = -0.5 }}, right_bottom = {{ x = 0.5, y = 0.5 }} }},
            }},
          }},
          item = {{
            ["repair-pack"] = {{ name = "repair-pack" }},
            ["stone-furnace"] = {{ name = "stone-furnace" }},
            ["small-electric-pole"] = {{ name = "small-electric-pole" }},
            ["iron-plate"] = {{ name = "iron-plate" }},
            ["wood"] = {{ name = "wood" }},
            ["pistol"] = {{ name = "pistol" }},
            ["firearm-magazine"] = {{ name = "firearm-magazine" }},
            ["burner-mining-drill"] = {{ name = "burner-mining-drill" }},
          }},
          recipe = {{}},
        }}

        function _G._make_inventory()
          local slots = {{}}
          local inv = {{ valid = true, _slots = slots }}
          local mt = {{
            __len = function(self) return #self._slots end,
            __index = function(self, k)
              if type(k) == "number" then
                return self._slots[k]
              end
              return rawget(self, k)
            end,
          }}
          function inv.insert(spec)
            local name = spec.name
            local count = spec.count or 1
            for _, s in ipairs(slots) do
              if s.valid_for_read and s.name == name then
                s.count = s.count + count
                return count
              end
            end
            local slot = {{
              valid_for_read = true,
              name = name,
              count = count,
              durability = (name == "repair-pack") and 300 or nil,
              prototype = (name == "repair-pack") and {{
                get_durability = function(_quality) return 300 end,
              }} or {{}},
            }}
            if name == "repair-pack" then
              -- Matches real Factorio 2.0/2.1 LuaItemStack::drain_durability: mutates in-place and returns nil.
              function slot.drain_durability(amount)
                if not slot.valid_for_read or (slot.count or 0) <= 0 then
                  return
                end
                local total = ((slot.count - 1) * 300) + (slot.durability or 300)
                local drained = math.min(amount, total)
                local rem = total - drained
                if rem <= 0 then
                  slot.valid_for_read = false
                  slot.count = 0
                  slot.durability = 0
                else
                  slot.count = math.ceil(rem / 300)
                  local top = rem % 300
                  slot.durability = (top == 0) and 300 or top
                end
              end
            end
            slots[#slots + 1] = slot
            return count
          end
          function inv.remove(spec)
            local name = spec.name
            local want = spec.count or 1
            local removed = 0
            for _, s in ipairs(slots) do
              if s.valid_for_read and s.name == name and removed < want then
                local take = math.min(s.count, want - removed)
                s.count = s.count - take
                removed = removed + take
                if s.count <= 0 then
                  s.valid_for_read = false
                  if s.durability ~= nil then
                    s.durability = 0
                  end
                end
              end
            end
            return removed
          end
          function inv.get_item_count(name)
            local total = 0
            for _, s in ipairs(slots) do
              if s.valid_for_read and s.name == name then
                total = total + s.count
              end
            end
            return total
          end
          function inv.get_contents()
            local out = {{}}
            for _, s in ipairs(slots) do
              if s.valid_for_read and s.count > 0 then
                out[#out + 1] = {{ name = s.name, count = s.count }}
              end
            end
            return out
          end
          setmetatable(inv, mt)
          return inv
        end

        _G._entities = {{}}
        _G._blocked_tiles = {{}}

        local player_force = {{
          name = "player",
          recipes = {{}},
          technologies = {{}},
          chart = function() end,
          get_item_production_statistics = function()
            return {{ input_counts = {{}}, output_counts = {{}}, on_flow = function() end }}
          end,
        }}
        local enemy_force = {{ name = "enemy" }}

        local surface = {{
          name = "nauvis",
          get_tile = function(tx, ty)
            local key = tostring(tx) .. ":" .. tostring(ty)
            return {{
              valid = true,
              collides_with = function(layer)
                return layer == "player" and _G._blocked_tiles[key] == true
              end,
            }}
          end,
          find_non_colliding_position = function(_name, pos, _radius, _precision)
            local key = tostring(math.floor(pos.x)) .. ":" .. tostring(math.floor(pos.y))
            if _G._blocked_tiles[key] then
              return nil
            end
            return {{ x = pos.x, y = pos.y }}
          end,
          can_place_entity = function(_spec) return true end,
          request_path = function(spec)
            local id = _G._next_path_req_id
            _G._next_path_req_id = id + 1
            _G._path_requests_made[#_G._path_requests_made + 1] = {{ id = id, spec = spec }}
            return id
          end,
          create_entity = function(spec)
            _G._next_unit_number = _G._next_unit_number + 1
            local inv = _G._make_inventory()
            local ent = {{
              valid = true,
              name = spec.name,
              type = spec.type or (spec.name == "character" and "character" or (spec.name == "small-electric-pole" and "electric-pole" or "furnace")),
              unit_number = _G._next_unit_number,
              position = {{ x = spec.position.x, y = spec.position.y }},
              direction = spec.direction or 0,
              force = spec.force or player_force,
              surface = nil,
              health = spec.health or (spec.name == "character" and 250 or 200),
              max_health = spec.max_health or (spec.name == "character" and 250 or 200),
              reach_distance = 10,
              build_distance = 10,
              resource_reach_distance = 2.7,
              character_running_speed = 0.15,
              electric_network_id = spec.electric_network_id or (spec.name == "small-electric-pole" and 7 or nil),
              electric_network_statistics = {{ input_counts = {{}}, output_counts = {{}} }},
              prototype = {{
                collision_box = {{ left_top = {{ x = -0.2, y = -0.2 }}, right_bottom = {{ x = 0.2, y = 0.2 }} }},
                collision_mask = {{ layers = {{ player = true }} }},
                has_flag = function(flag)
                  return spec.flags ~= nil and spec.flags[flag] == true
                end,
              }},
              crafting_queue = {{}},
              _main_inv = inv,
            }}
            ent.surface = game.surfaces["nauvis"]
            function ent.get_main_inventory() return ent._main_inv end
            function ent.get_inventory(_id) return ent._main_inv end
            function ent.insert(item) return ent._main_inv.insert(item) end
            function ent.can_reach_entity(other)
              local dx = ent.position.x - other.position.x
              local dy = ent.position.y - other.position.y
              return math.sqrt(dx * dx + dy * dy) <= (ent.reach_distance or 10)
            end
            function ent.teleport(p)
              ent.position = {{ x = p.x, y = p.y }}
              return true
            end
            function ent.destroy()
              ent.valid = false
            end
            _G._entities[#_G._entities + 1] = ent
            return ent
          end,
          find_entities_filtered = function(filter)
            local out = {{}}
            local fpos = filter.position
            local frad = filter.radius
            for _, ent in ipairs(_G._entities) do
              if ent.valid then
                local ok = true
                if filter.type and ent.type ~= filter.type then ok = false end
                if filter.name and ent.name ~= filter.name then ok = false end
                if filter.force then
                  local fname = type(filter.force) == "table" and filter.force.name or filter.force
                  if not ent.force or ent.force.name ~= fname then ok = false end
                end
                if ok and fpos and frad then
                  local dx = ent.position.x - fpos.x
                  local dy = ent.position.y - fpos.y
                  if math.sqrt(dx * dx + dy * dy) > frad then ok = false end
                end
                if ok then
                  out[#out + 1] = ent
                end
              end
            end
            return out
          end,
        }}

        game = {{
          tick = 100,
          surfaces = {{ nauvis = surface, [1] = surface }},
          forces = {{ player = player_force, enemy = enemy_force }},
          players = {{}},
          connected_players = {{}},
          get_player = function() return nil end,
          print = function() end,
        }}
        """
    )

    def _py_to_lua(obj: Any) -> Any:
        if isinstance(obj, dict):
            tbl = lua.table()
            for k, v in obj.items():
                tbl[k] = _py_to_lua(v)
            return tbl
        if isinstance(obj, list):
            tbl = lua.table()
            for idx, v in enumerate(obj, start=1):
                tbl[idx] = _py_to_lua(v)
            return tbl
        return obj

    def _lua_to_py(obj: Any) -> Any:
        if hasattr(obj, "items"):
            keys = list(obj.keys())
            if keys and all(isinstance(k, int) for k in keys):
                max_k = max(keys)
                if sorted(keys) == list(range(1, max_k + 1)):
                    return [_lua_to_py(obj[i]) for i in range(1, max_k + 1)]
            return {str(k): _lua_to_py(v) for k, v in obj.items()}
        return obj

    def _json_to_table(raw: str) -> Any:
        try:
            parsed = json.loads(raw)
        except ValueError:
            return None
        return _py_to_lua(parsed)

    def _table_to_json(tbl: Any) -> str:
        return json.dumps(_lua_to_py(tbl))

    lua.globals().helpers.json_to_table = _json_to_table
    lua.globals().helpers.table_to_json = _table_to_json

    lua.execute('require("control"); _G._on_init()')

    def call_rpc(payload: dict[str, Any], *, player_index: int | None = None) -> dict[str, Any]:
        outputs = lua.globals()._rcon_outputs
        before = len(outputs)
        cmd = lua.table(parameter=json.dumps(payload), player_index=player_index)
        lua.globals()._registered_commands["agent_rpc"](cmd)
        if len(outputs) == before:
            return {}
        return json.loads(outputs[len(outputs)])

    return lua, call_rpc


# ---------------------------------------------------------------------------
# 1. Lua Mod (lupa Factorio 2.1 runtime) Tests
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_lua_world_events_ring_buffer_throttle_and_entity_died() -> None:
    lua, call_rpc = _create_full_mod_lupa_harness()

    spawn = call_rpc({"req_id": "s1", "agent_id": "eng-1", "action": "spawn_agent", "params": {"starter_kit": "freeplay"}})
    assert spawn["ok"] is True

    # Place a stone furnace owned by eng-1
    placed = call_rpc(
        {
            "req_id": "p1",
            "agent_id": "eng-1",
            "action": "place_entity",
            "params": {"name": "stone-furnace", "x": 2.0, "y": 0.0, "direction": "north"},
        }
    )
    assert placed["ok"] is True
    furnace_unit = placed["data"]["unit_number"]

    # Fire 3 damage events within 60 ticks -> only 1 emitted due to per-entity damage throttle
    lua.execute(
        f"""
        local furnace = nil
        for _, e in ipairs(_G._entities) do
          if e.unit_number == {furnace_unit} then furnace = e end
        end
        local biter = {{ valid = true, name = "small-biter", force = game.forces["enemy"], position = {{ x = 5, y = 0 }} }}
        local on_dmg = _G._registered_events[defines.events.on_entity_damaged]
        game.tick = 110
        furnace.health = 180
        on_dmg({{ entity = furnace, cause = biter, force = game.forces["enemy"], final_damage_amount = 20, final_health = 180 }})
        game.tick = 120
        furnace.health = 160
        on_dmg({{ entity = furnace, cause = biter, force = game.forces["enemy"], final_damage_amount = 20, final_health = 160 }})
        game.tick = 169
        furnace.health = 140
        on_dmg({{ entity = furnace, cause = biter, force = game.forces["enemy"], final_damage_amount = 20, final_health = 140 }})
        -- After 60 ticks (tick 170 >= 110 + 60), throttle allows a second event
        game.tick = 170
        furnace.health = 120
        on_dmg({{ entity = furnace, cause = biter, force = game.forces["enemy"], final_damage_amount = 20, final_health = 120 }})
        """
    )

    tel1 = call_rpc({"req_id": "t1", "action": "get_telemetry", "params": {"after_world_event_id": 0}})
    assert tel1["ok"] is True
    events1 = tel1["data"]["world_events"]
    assert len(events1) == 2
    assert events1[0]["subtype"] == "entity_damaged"
    assert events1[0]["owner_agent_id"] == "eng-1"
    assert events1[0]["unit_number"] == furnace_unit
    assert events1[0]["cause_force"] == "enemy"
    last_id = tel1["data"]["last_world_event_id"]
    assert last_id == events1[-1]["id"]

    # Subsequent poll with after_world_event_id returns 0 events
    tel2 = call_rpc({"req_id": "t2", "action": "get_telemetry", "params": {"after_world_event_id": last_id}})
    assert tel2["data"]["world_events"] == {} or tel2["data"]["world_events"] == []

    # Trigger on_entity_died on the furnace -> captures owner_agent_id BEFORE pruning storage.entity_owners
    lua.execute(
        f"""
        local furnace = nil
        for _, e in ipairs(_G._entities) do
          if e.unit_number == {furnace_unit} then furnace = e end
        end
        local biter = {{ valid = true, name = "small-biter", force = game.forces["enemy"], position = {{ x = 5, y = 0 }} }}
        game.tick = 200
        _G._registered_events[defines.events.on_entity_died]({{ entity = furnace, cause = biter, force = game.forces["enemy"] }})
        assert(storage.entity_owners[{furnace_unit}] == nil, "entity_owners should be pruned after emitting")
        """
    )
    polled = call_rpc({"req_id": "pw1", "action": "poll_world_events", "params": {"after_world_event_id": last_id}})
    assert polled["ok"] is True
    died_events = polled["data"]["world_events"]
    assert len(died_events) == 1
    assert died_events[0]["subtype"] == "entity_died"
    assert died_events[0]["owner_agent_id"] == "eng-1"
    assert died_events[0]["is_agent"] is False

    # Ring buffer cap at 200 entries + collect_after does not clamp up to cursor after fresh save reset
    lua.execute(
        """
        local we = require("world_events")
        for i = 1, 250 do
          we.push("task_failed", { agent_id = "eng-1", code = "PATH_BLOCKED", idx = i })
        end
        assert(#storage.world_events == 200, "ring buffer must be capped at 200")
        assert(storage.world_events[1].idx == 51, "oldest entries must be evicted FIFO")

        -- Simulate fresh save reset where next_world_event_id restarts at 1
        storage.world_events = {}
        storage.next_world_event_id = 1
        local after_reset = we.collect_after(50)
        assert(after_reset.last_world_event_id == 0, "collect_after must report 0 on fresh save, not clamp to cursor 50")
        we.push("task_failed", { agent_id = "eng-1", code = "PATH_BLOCKED" })
        local after_one = we.collect_after(50)
        assert(after_one.last_world_event_id == 1, "collect_after must report highest_issued=1, not cursor 50")
        """
    )


@pytest.mark.unit
def test_lua_spawn_agent_validates_reflex_before_create_entity() -> None:
    lua, call_rpc = _create_full_mod_lupa_harness()
    before_count = int(lua.eval("#_G._entities"))
    bad = call_rpc(
        {
            "req_id": "s-bad",
            "agent_id": "eng-bad",
            "action": "spawn_agent",
            "params": {"reflex_retreat_on_damage": "yes"},
        }
    )
    assert bad["ok"] is False
    assert bad["error"]["code"] == "INVALID_PARAMS"
    assert int(lua.eval("#_G._entities")) == before_count
    assert lua.eval('storage.agents["eng-bad"]') is None


@pytest.mark.unit
def test_lua_60hz_reflex_retreat_on_damage_and_toggle() -> None:
    lua, call_rpc = _create_full_mod_lupa_harness()

    spawn = call_rpc({"req_id": "s1", "agent_id": "eng-1", "action": "spawn_agent", "params": {"position": {"x": 0, "y": 0}}})
    assert spawn["ok"] is True
    assert spawn["data"]["reflex_retreat_on_damage"] is True

    # Start a wait task so we can confirm reflex cancels it
    wait_res = call_rpc({"req_id": "w1", "agent_id": "eng-1", "action": "wait_ticks", "params": {"ticks": 600}})
    assert wait_res["ok"] is True

    # Simulate hostile biter hitting eng-1 from the east (+3, 0) -> should retreat west (-6, 0)
    lua.execute(
        """
        local agent = storage.agents["eng-1"]
        local biter = { valid = true, name = "small-biter", force = game.forces["enemy"], position = { x = 3, y = 0 } }
        game.tick = 200
        agent.entity.health = 220
        _G._registered_events[defines.events.on_entity_damaged]({
          entity = agent.entity,
          cause = biter,
          force = game.forces["enemy"],
          final_damage_amount = 30,
          final_health = 220,
        })
        assert(agent.active_task.kind == "walking", "reflex should start retreat walking task")
        assert(agent.active_task.is_reflex_retreat == true)
        assert(agent.active_task.target.x < 0, "retreat target should move west away from eastern biter")
        """
    )

    polled = call_rpc({"req_id": "pw", "action": "poll_world_events", "params": {"after_world_event_id": 0}})
    subtypes = [ev["subtype"] for ev in polled["data"]["world_events"]]
    assert "entity_damaged" in subtypes
    assert "reflex_retreat" in subtypes
    retreat_ev = next(ev for ev in polled["data"]["world_events"] if ev["subtype"] == "reflex_retreat")
    assert retreat_ev["agent_id"] == "eng-1"
    assert retreat_ev["retreat_target"]["x"] < 0
    last_id = polled["data"]["last_world_event_id"]

    # Disable reflex via set_agent_reflex and confirm no retreat triggers on next hostile hit
    tog = call_rpc(
        {
            "req_id": "r1",
            "agent_id": "eng-1",
            "action": "set_agent_reflex",
            "params": {"reflex_retreat_on_damage": False},
        }
    )
    assert tog["ok"] is True and tog["data"]["reflex_retreat_on_damage"] is False
    call_rpc({"req_id": "w2", "agent_id": "eng-1", "action": "wait_ticks", "params": {"ticks": 300}})

    lua.execute(
        """
        local agent = storage.agents["eng-1"]
        local biter = { valid = true, name = "small-biter", force = game.forces["enemy"], position = { x = 3, y = 0 } }
        game.tick = 400
        agent.entity.health = 200
        _G._registered_events[defines.events.on_entity_damaged]({
          entity = agent.entity,
          cause = biter,
          force = game.forces["enemy"],
          final_damage_amount = 20,
          final_health = 200,
        })
        assert(agent.active_task.kind == "waiting", "disabled reflex must not cancel active task")
        """
    )
    polled2 = call_rpc({"req_id": "pw2", "action": "poll_world_events", "params": {"after_world_event_id": last_id}})
    subtypes2 = [ev["subtype"] for ev in polled2["data"]["world_events"]]
    assert "reflex_retreat" not in subtypes2

    # Re-enable reflex; verify boxed-in agent keeps active task AND lethal hit does NOT fire reflex_retreat
    call_rpc(
        {
            "req_id": "r2",
            "agent_id": "eng-1",
            "action": "set_agent_reflex",
            "params": {"reflex_retreat_on_damage": True},
        }
    )
    call_rpc({"req_id": "w3", "agent_id": "eng-1", "action": "wait_ticks", "params": {"ticks": 300}})
    lua.execute(
        """
        local agent = storage.agents["eng-1"]
        agent.entity.position = { x = 0, y = 0 }
        -- Block all candidate retreat positions (-6, 0), (-3, 0), (-1.5, 0)
        _G._blocked_tiles["-6:0"] = true
        _G._blocked_tiles["-3:0"] = true
        _G._blocked_tiles["-2:0"] = true
        local biter = { valid = true, name = "small-biter", force = game.forces["enemy"], position = { x = 3, y = 0 } }
        game.tick = 500
        agent.entity.health = 180
        _G._registered_events[defines.events.on_entity_damaged]({
          entity = agent.entity,
          cause = biter,
          force = game.forces["enemy"],
          final_damage_amount = 20,
          final_health = 180,
        })
        assert(agent.active_task.kind == "waiting", "boxed-in agent with no retreat target must not lose its active task")
        _G._blocked_tiles = {}

        -- Lethal hit (health == 0) must not trigger reflex_retreat
        game.tick = 600
        agent.entity.health = 0
        _G._registered_events[defines.events.on_entity_damaged]({
          entity = agent.entity,
          cause = biter,
          force = game.forces["enemy"],
          final_damage_amount = 180,
          final_health = 0,
        })
        assert(agent.active_task.kind == "waiting", "lethal hit must not start reflex retreat")
        """
    )
    polled3 = call_rpc({"req_id": "pw3", "action": "poll_world_events", "params": {"after_world_event_id": polled2["data"]["last_world_event_id"]}})
    subtypes3 = [ev["subtype"] for ev in polled3["data"]["world_events"]]
    assert "reflex_retreat" not in subtypes3


@pytest.mark.unit
def test_lua_repair_entity_scan_hostiles_inspect_electric_and_batch() -> None:
    lua, call_rpc = _create_full_mod_lupa_harness()

    assert call_rpc({"req_id": "s1", "agent_id": "eng-1", "action": "spawn_agent", "params": {"position": {"x": 0, "y": 0}}})["ok"]
    assert call_rpc({"req_id": "s2", "agent_id": "eng-2", "action": "spawn_agent", "params": {"position": {"x": 2, "y": 0}}})["ok"]

    # Place a stone-furnace and an electric pole
    furnace = call_rpc(
        {
            "req_id": "p1",
            "agent_id": "eng-1",
            "action": "place_entity",
            "params": {"name": "stone-furnace", "x": 3.0, "y": 0.0, "direction": "north"},
        }
    )
    assert furnace["ok"] is True
    furnace_unit = furnace["data"]["unit_number"]

    # Give eng-1 a small-electric-pole and place it; inspect electric_network_id
    lua.execute('storage.agents["eng-1"].entity.insert({ name = "small-electric-pole", count = 1 })')
    pole = call_rpc(
        {
            "req_id": "p2",
            "agent_id": "eng-1",
            "action": "place_entity",
            "params": {"name": "small-electric-pole", "x": 4.0, "y": 0.0},
        }
    )
    assert pole["ok"] is True
    pole_unit = pole["data"]["unit_number"]

    insp_pole = call_rpc({"req_id": "i1", "agent_id": "eng-1", "action": "inspect_entity", "params": {"unit_number": pole_unit}})
    assert insp_pole["ok"] is True
    parsed_pole = InspectEntityResult.model_validate(insp_pole["data"])
    assert parsed_pole.electric_network_id == 7

    insp_fur = call_rpc({"req_id": "i2", "agent_id": "eng-1", "action": "inspect_entity", "params": {"unit_number": furnace_unit}})
    assert insp_fur["ok"] is True
    assert insp_fur["data"].get("electric_network_id") is None

    # Damage furnace and test repair_entity error paths: OUT_OF_REACH, INSUFFICIENT_ITEMS, then success
    lua.execute(
        f"""
        for _, e in ipairs(_G._entities) do
          if e.unit_number == {furnace_unit} then
            e.health = 120
            e.position = {{ x = 30, y = 0 }}
          end
        end
        """
    )
    oor = call_rpc({"req_id": "rp1", "agent_id": "eng-1", "action": "repair_entity", "params": {"unit_number": furnace_unit}})
    assert oor["ok"] is False and oor["error"]["code"] == "OUT_OF_REACH"

    # Bring furnace back into reach, still missing repair-pack
    lua.execute(
        f"""
        for _, e in ipairs(_G._entities) do
          if e.unit_number == {furnace_unit} then e.position = {{ x = 3, y = 0 }} end
        end
        """
    )
    no_pack = call_rpc({"req_id": "rp2", "agent_id": "eng-1", "action": "repair_entity", "params": {"unit_number": furnace_unit}})
    assert no_pack["ok"] is False and no_pack["error"]["code"] == "INSUFFICIENT_ITEMS"

    # Give 1 repair-pack and test BOTH:
    # (a) partial repair (60 HP) preserves pack count=1 & remaining durability=240 (drain_durability returns nil!)
    lua.execute(
        f"""
        for _, e in ipairs(_G._entities) do
          if e.unit_number == {furnace_unit} then e.health = 140 end
        end
        storage.agents["eng-1"].entity.insert({{ name = "repair-pack", count = 1 }})
        """
    )
    repaired = call_rpc({"req_id": "rp3", "agent_id": "eng-1", "action": "repair_entity", "params": {"unit_number": furnace_unit}})
    assert repaired["ok"] is True
    assert repaired["data"]["repaired"] is True
    assert repaired["data"]["health_before"] == 140
    assert repaired["data"]["health_after"] == 200
    assert repaired["data"]["max_health"] == 200
    lua.execute(
        """
        local inv = storage.agents["eng-1"].entity.get_main_inventory()
        assert(inv.get_item_count("repair-pack") == 1, "partial repair (60 HP) must preserve pack count=1")
        local found_dur = nil
        for i = 1, #inv do
          if inv[i].valid_for_read and inv[i].name == "repair-pack" then
            found_dur = inv[i].durability
          end
        end
        assert(found_dur == 240, "expected remaining durability 240, got " .. tostring(found_dur))
        """
    )

    # (b) >= 300 HP repair exhausting the last fresh pack succeeds cleanly (healed == 300) instead of INSUFFICIENT_ITEMS
    big_unit = int(
        lua.eval(
            """
            (function()
              local inv = storage.agents["eng-1"].entity.get_main_inventory()
              inv.remove({ name = "repair-pack", count = 10 })
              inv.insert({ name = "repair-pack", count = 1 })
              local e = game.surfaces["nauvis"].create_entity({
                name = "stone-wall",
                type = "wall",
                position = { x = 3, y = 1 },
                force = game.forces["player"],
                health = 100,
                max_health = 500,
              })
              return e.unit_number
            end)()
            """
        )
    )
    repaired_exhaust = call_rpc({"req_id": "rp4", "agent_id": "eng-1", "action": "repair_entity", "params": {"unit_number": big_unit}})
    assert repaired_exhaust["ok"] is True
    assert repaired_exhaust["data"]["repaired"] is True
    assert repaired_exhaust["data"]["health_before"] == 100
    assert repaired_exhaust["data"]["health_after"] == 400
    assert repaired_exhaust["data"]["max_health"] == 500
    assert int(lua.eval('storage.agents["eng-1"].entity.get_main_inventory().get_item_count("repair-pack")')) == 0

    # (c) Reject non-repairable entities: character and prototype flag 'not-repairable'
    eng2_unit = int(lua.eval('storage.agents["eng-2"].entity.unit_number'))
    lua.execute(
        """
        storage.agents["eng-1"].entity.insert({ name = "repair-pack", count = 1 })
        storage.agents["eng-2"].entity.health = 150
        """
    )
    rep_char = call_rpc({"req_id": "rp5", "agent_id": "eng-1", "action": "repair_entity", "params": {"unit_number": eng2_unit}})
    assert rep_char["ok"] is False and rep_char["error"]["code"] == "NOT_REPAIRABLE"

    nr_unit = int(
        lua.eval(
            """
            (function()
              local e = game.surfaces["nauvis"].create_entity({
                name = "land-mine",
                type = "land-mine",
                position = { x = 3, y = -1 },
                force = game.forces["player"],
                health = 5,
                max_health = 15,
                flags = { ["not-repairable"] = true },
              })
              return e.unit_number
            end)()
            """
        )
    )
    rep_flag = call_rpc({"req_id": "rp6", "agent_id": "eng-1", "action": "repair_entity", "params": {"unit_number": nr_unit}})
    assert rep_flag["ok"] is False and rep_flag["error"]["code"] == "NOT_REPAIRABLE"

    # Spawn enemy hostiles at varying distances and test scan_hostiles sorting + limit cap
    lua.execute(
        """
        local s = game.surfaces["nauvis"]
        local ef = game.forces["enemy"]
        s.create_entity({ name = "small-biter", type = "unit", position = { x = 25, y = 0 }, force = ef, health = 15, max_health = 15 })
        s.create_entity({ name = "biter-spawner", type = "unit-spawner", position = { x = 10, y = 0 }, force = ef, health = 350, max_health = 350 })
        s.create_entity({ name = "small-worm-turret", type = "turret", position = { x = 18, y = 0 }, force = ef, health = 200, max_health = 200 })
        s.create_entity({ name = "small-biter", type = "unit", position = { x = 90, y = 0 }, force = ef, health = 15, max_health = 15 })
        """
    )
    hostiles = call_rpc({"req_id": "sh1", "agent_id": "eng-1", "action": "scan_hostiles", "params": {"radius": 100, "limit": 2}})
    assert hostiles["ok"] is True
    assert hostiles["data"]["radius"] == 64  # capped at 64
    assert hostiles["data"]["total"] == 3  # excludes 90-tile biter
    assert len(hostiles["data"]["hostiles"]) == 2  # capped at limit=2
    assert hostiles["data"]["hostiles"][0]["name"] == "biter-spawner"
    assert hostiles["data"]["hostiles"][1]["name"] == "small-worm-turret"

    # Batch RPC: valid multi-agent ops in same tick + rejecting nested batch
    batch_ok = call_rpc(
        {
            "req_id": "b1",
            "action": "batch",
            "params": {
                "ops": [
                    {"agent_id": "eng-1", "action": "scan_hostiles", "params": {"radius": 32}},
                    {"agent_id": "eng-2", "action": "inspect_entity", "params": {"unit_number": pole_unit}},
                ]
            },
        }
    )
    assert batch_ok["ok"] is True
    assert len(batch_ok["data"]["results"]) == 2
    assert batch_ok["data"]["results"][0]["ok"] is True
    assert batch_ok["data"]["results"][1]["ok"] is True
    assert batch_ok["data"]["results"][1]["data"]["electric_network_id"] == 7

    nested = call_rpc(
        {
            "req_id": "b2",
            "action": "batch",
            "params": {
                "ops": [
                    {"agent_id": "eng-1", "action": "batch", "params": {"ops": []}},
                ]
            },
        }
    )
    assert nested["ok"] is False and nested["error"]["code"] == "INVALID_PARAMS"

    # Guard check: non-RCON player command produces no response
    ignored = call_rpc({"req_id": "g1", "action": "ping", "params": {}}, player_index=1)
    assert ignored == {}


# ---------------------------------------------------------------------------
# 2. AlertCoalescer Tests
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_alert_coalescer_burst_chunks_expiry_and_subtypes() -> None:
    now = [100.0]
    coalescer = AlertCoalescer(window_s=2.0, chunk_size=32, clock=lambda: now[0])

    # 7 hostile hits in same chunk (0, 0) within 2.0s -> exactly 1 SECTOR_ATTACKED incident
    emitted = []
    for i in range(7):
        now[0] = 100.0 + i * 0.25
        alert = coalescer.ingest(
            {
                "id": i + 1,
                "tick": 1000 + i * 15,
                "subtype": "entity_damaged",
                "entity_name": "stone-furnace",
                "unit_number": 500 + (i % 2),
                "position": {"x": 4.0 + i * 0.5, "y": 2.0},
                "damage_amount": 12.0,
                "cause_name": "small-biter",
                "cause_force": "enemy",
                "owner_agent_id": "eng-1",
            }
        )
        if alert is not None:
            emitted.append(alert)
    assert len(emitted) == 1
    assert emitted[0]["incident_type"] == "SECTOR_ATTACKED"
    assert emitted[0]["chunk"] == {"x": 0, "y": 0}

    # Hit in a separate chunk (2, 0) during same window -> emits separate incident
    now[0] = 101.0
    other_chunk = coalescer.ingest(
        {
            "id": 8,
            "tick": 1060,
            "subtype": "entity_damaged",
            "entity_name": "burner-mining-drill",
            "unit_number": 601,
            "position": {"x": 70.0, "y": 5.0},
            "damage_amount": 10.0,
            "cause_force": "enemy",
        }
    )
    assert other_chunk is not None
    assert other_chunk["incident_type"] == "SECTOR_ATTACKED"
    assert other_chunk["chunk"] == {"x": 2, "y": 0}

    # After window expiry (>= 102.0), chunk (0, 0) emits a fresh incident
    now[0] = 102.1
    after_expiry = coalescer.ingest(
        {
            "id": 9,
            "tick": 1200,
            "subtype": "entity_damaged",
            "entity_name": "stone-furnace",
            "unit_number": 500,
            "position": {"x": 4.0, "y": 2.0},
            "damage_amount": 15.0,
            "cause_force": "enemy",
        }
    )
    assert after_expiry is not None
    assert after_expiry["incident_type"] == "SECTOR_ATTACKED"

    # entity_died -> ENTITY_LOST (building error vs agent critical, never conflated)
    bldg_lost = coalescer.ingest(
        {
            "id": 10,
            "tick": 1210,
            "subtype": "entity_died",
            "entity_name": "stone-furnace",
            "unit_number": 500,
            "position": {"x": 4.0, "y": 2.0},
            "is_agent": False,
            "owner_agent_id": "eng-1",
        }
    )
    agent_lost = coalescer.ingest(
        {
            "id": 11,
            "tick": 1212,
            "subtype": "entity_died",
            "entity_name": "character",
            "unit_number": 101,
            "position": {"x": 5.0, "y": 2.0},
            "is_agent": True,
            "agent_id": "eng-1",
        }
    )
    assert bldg_lost is not None and bldg_lost["incident_type"] == "ENTITY_LOST" and bldg_lost["severity"] == "error"
    assert agent_lost is not None and agent_lost["incident_type"] == "ENTITY_LOST" and agent_lost["severity"] == "critical"

    # reflex_retreat & task_failed
    retreat = coalescer.ingest(
        {
            "id": 12,
            "tick": 1220,
            "subtype": "reflex_retreat",
            "agent_id": "eng-2",
            "from": {"x": 10.0, "y": 0.0},
            "retreat_target": {"x": 4.0, "y": 0.0},
        }
    )
    assert retreat is not None and retreat["incident_type"] == "REFLEX_RETREAT"

    task_fail = coalescer.ingest(
        {
            "id": 13,
            "tick": 1230,
            "subtype": "task_failed",
            "agent_id": "eng-2",
            "task_id": "eng-2-t1",
            "kind": "walking",
            "code": "PATH_BLOCKED",
            "message": "Blocked",
        }
    )
    assert task_fail is not None and task_fail["incident_type"] == "TASK_FAILED"


# ---------------------------------------------------------------------------
# 3. SqliteEventStore, EventSink Isolation, Telemetry World Events & Batch API
# ---------------------------------------------------------------------------


class _FakeBatchRconClient:
    def __init__(self) -> None:
        self.is_connected = False
        self.tick = 100
        self.agents: dict[str, dict[str, Any]] = {}
        self.world_events: list[dict[str, Any]] = []
        self.batch_calls: list[list[dict[str, Any]]] = []
        self.telemetry_after_ids: list[int] = []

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
        params = params or {}
        self.tick += 2

        if action == "list_agents":
            return RpcResponse(tick=self.tick, ok=True, data={"overlay_enabled": True, "agents": list(self.agents.values())})

        if action == "spawn_agent":
            assert agent_id is not None
            rec = {
                "id": agent_id,
                "parent_agent_id": params.get("parent_agent_id"),
                "role": params.get("role", "engineer"),
                "color": "#38BDF8",
                "unit_number": 300 + len(self.agents),
                "position": {"x": 0.0, "y": 0.0},
                "health": 250.0,
                "max_health": 250.0,
                "paused": False,
                "reflex_retreat_on_damage": params.get("reflex_retreat_on_damage", True),
                "active_task": {"kind": "idle", "status": "idle"},
                "path_waypoints": {},
                "thought_summary": "",
                "inventory": {},
                "crafting_queue": {},
                "stats": {"mined": 0, "crafted": 0, "placed": 0},
            }
            self.agents[agent_id] = rec
            return RpcResponse(tick=self.tick, ok=True, data=rec)

        if action == "set_agent_paused":
            assert agent_id is not None
            self.agents[agent_id]["paused"] = bool(params["paused"])
            return RpcResponse(tick=self.tick, ok=True, data={"agent_id": agent_id, "paused": self.agents[agent_id]["paused"]})

        if action == "get_telemetry":
            after_id = int(params.get("after_world_event_id") or 0)
            self.telemetry_after_ids.append(after_id)
            new_events = [ev for ev in self.world_events if ev["id"] > after_id]
            last_id = max((ev["id"] for ev in self.world_events), default=0)
            return RpcResponse(
                tick=self.tick,
                ok=True,
                data={
                    "tick": self.tick,
                    "overlay_enabled": True,
                    "agents": list(self.agents.values()),
                    "landmarks": {},
                    "production": {},
                    "power": {"networks": {}},
                    "research": {},
                    "world_events": new_events if new_events else {},
                    "last_world_event_id": last_id,
                },
            )

        if action == "batch":
            ops = params.get("ops", [])
            self.batch_calls.append(ops)
            results = []
            for idx, op in enumerate(ops, start=1):
                sub_act = op["action"]
                if sub_act == "scan_hostiles":
                    results.append(
                        {
                            "index": idx,
                            "agent_id": op["agent_id"],
                            "action": sub_act,
                            "ok": True,
                            "data": {"center": {"x": 0.0, "y": 0.0}, "radius": 48.0, "total": 0, "hostiles": {}},
                        }
                    )
                elif sub_act == "repair_entity":
                    results.append(
                        {
                            "index": idx,
                            "agent_id": op["agent_id"],
                            "action": sub_act,
                            "ok": True,
                            "data": {
                                "repaired": True,
                                "unit_number": op["params"].get("unit_number", 1),
                                "name": "stone-furnace",
                                "health_before": 150.0,
                                "health_after": 200.0,
                                "max_health": 200.0,
                            },
                        }
                    )
                else:
                    results.append(
                        {
                            "index": idx,
                            "agent_id": op["agent_id"],
                            "action": sub_act,
                            "ok": True,
                            "data": {"echo": sub_act, "params": op.get("params", {})},
                        }
                    )
            return RpcResponse(tick=self.tick, ok=True, data={"tick": self.tick, "results": results})

        if action == "scan_hostiles":
            return RpcResponse(
                tick=self.tick,
                ok=True,
                data={"center": {"x": 0.0, "y": 0.0}, "radius": 48.0, "total": 0, "hostiles": {}},
            )

        if action == "repair_entity":
            return RpcResponse(
                tick=self.tick,
                ok=True,
                data={
                    "repaired": True,
                    "unit_number": params.get("unit_number", 1),
                    "name": "stone-furnace",
                    "health_before": 120.0,
                    "health_after": 200.0,
                    "max_health": 200.0,
                },
            )

        return RpcResponse(tick=self.tick, ok=True, data={"action": action})


@pytest.mark.unit
def test_sqlite_event_store_wal_sink_isolation_and_world_event_pipeline(tmp_path: pathlib.Path) -> None:
    async def _run() -> None:
        rcon = _FakeBatchRconClient()
        run_logger = RunLogger(tmp_path / "runs", run_id="pr7-sqlite-run")
        store = SqliteEventStore(
            tmp_path / "events.sqlite3",
            run_id_provider=lambda: run_logger.run_id,
        )
        assert store.journal_mode() == "wal"

        class _BrokenSink:
            def __init__(self) -> None:
                self.calls = 0

            async def on_event(self, envelope: EventEnvelope) -> None:
                self.calls += 1
                raise RuntimeError("simulated sink outage")

        broken = _BrokenSink()
        now = [10.0]
        broker = FactorioBroker(
            rcon,  # type: ignore[arg-type]
            run_logger,
            alert_coalescer=AlertCoalescer(window_s=2.0, chunk_size=32, clock=lambda: now[0]),
            poll_interval_s=10.0,
        )
        broker.add_event_sink(broken)
        broker.add_event_sink(store)

        await broker.start(start_poller=False)
        try:
            await broker.spawn_agent("eng-1")
            # Inject 3 hostile damage hits in the same chunk -> 3 world_events, 1 coalesced alert
            rcon.world_events.extend(
                [
                    {
                        "id": 1,
                        "tick": 120,
                        "subtype": "entity_damaged",
                        "entity_name": "stone-furnace",
                        "unit_number": 901,
                        "owner_agent_id": "eng-1",
                        "position": {"x": 2.0, "y": 3.0},
                        "health": 180.0,
                        "max_health": 200.0,
                        "damage_amount": 20.0,
                        "cause_name": "small-biter",
                        "cause_force": "enemy",
                    },
                    {
                        "id": 2,
                        "tick": 125,
                        "subtype": "entity_damaged",
                        "entity_name": "stone-furnace",
                        "unit_number": 901,
                        "owner_agent_id": "eng-1",
                        "position": {"x": 2.0, "y": 3.0},
                        "health": 160.0,
                        "max_health": 200.0,
                        "damage_amount": 20.0,
                        "cause_name": "small-biter",
                        "cause_force": "enemy",
                    },
                    {
                        "id": 3,
                        "tick": 130,
                        "subtype": "entity_died",
                        "entity_name": "stone-furnace",
                        "unit_number": 901,
                        "owner_agent_id": "eng-1",
                        "position": {"x": 2.0, "y": 3.0},
                        "cause_name": "small-biter",
                        "cause_force": "enemy",
                        "is_agent": False,
                    },
                ]
            )
            snap1 = await broker.poll_telemetry_once()
            assert snap1 is not None
            assert rcon.telemetry_after_ids == [0]

            # Second poll passes after_world_event_id=3 so events are not re-emitted
            snap2 = await broker.poll_telemetry_once()
            assert snap2 is not None
            assert rcon.telemetry_after_ids == [0, 3]

            # Broken sink was called, never crashed _emit, and healthy SqliteEventStore received all rows
            assert broken.calls > 0
            we_rows = store.query_events("pr7-sqlite-run", kind="world_event")
            alert_rows = store.query_events("pr7-sqlite-run", kind="alert")
            assert len(we_rows) == 3
            assert len(alert_rows) == 2  # 1 SECTOR_ATTACKED + 1 ENTITY_LOST
            assert {a["payload"]["incident_type"] for a in alert_rows} == {"SECTOR_ATTACKED", "ENTITY_LOST"}

            eng_rows = store.query_events("pr7-sqlite-run", agent_id="eng-1", since_seq=0, limit=50)
            assert len(eng_rows) >= 5

            summary = store.summarize_run("pr7-sqlite-run")
            assert summary["world_event_count"] == 3
            assert summary["alert_count"] == 2
            assert "eng-1" in summary["agents"]

            broker.remove_event_sink(broken)
        finally:
            await broker.stop()
            store.close()

    asyncio.run(_run())


@pytest.mark.unit
def test_batch_endpoint_sdk_validation_and_paused_agent_handling(tmp_path: pathlib.Path) -> None:
    rcon = _FakeBatchRconClient()
    broker = FactorioBroker(
        rcon,  # type: ignore[arg-type]
        RunLogger(tmp_path / "runs", run_id="batch-run"),
        poll_interval_s=10.0,
    )
    app = create_app(broker, start_poller=False)

    with TestClient(app) as tc:
        with SyncFactorioAgentClient("http://testserver", client=tc) as client:
            e1 = client.spawn_agent("eng-1")
            e2 = client.spawn_agent("eng-2")

            # Pause eng-2 and send a mixed batch -> eng-1 runs in Lua, eng-2 rejected per-op cleanly
            e2.pause()
            batch = client.execute_batch(
                [
                    {"agent_id": "eng-1", "action": "scan_hostiles", "params": {"radius": 32}},
                    {"agent_id": "eng-2", "action": "repair_entity", "params": {"unit_number": 42}},
                    {"agent_id": "eng-1", "action": "repair_entity", "params": {"unit_number": 42}},
                ]
            )
            assert len(rcon.batch_calls) == 1
            assert len(rcon.batch_calls[0]) == 2  # only eng-1's 2 ops went to Lua
            assert len(batch["results"]) == 3
            assert batch["results"][0]["ok"] is True
            assert batch["results"][0]["data"]["hostiles"] == []  # EmptyDictAsList coerced
            assert batch["results"][1]["ok"] is False
            assert batch["results"][1]["error"]["code"] == "AGENT_PAUSED"
            assert batch["results"][2]["ok"] is True
            assert batch["results"][2]["data"]["repaired"] is True

            # Direct SDK wrappers for repair_entity & scan_hostiles
            assert e1.scan_hostiles(radius=32)["data"]["hostiles"] == []
            assert e1.repair_entity(unit_number=42)["data"]["repaired"] is True

            # Nested batch rejected cleanly with 422 INVALID_PARAMS
            with pytest.raises(FactorioApiError) as nested_exc:
                client.execute_batch([{"agent_id": "eng-1", "action": "batch", "params": {}}])
            assert nested_exc.value.status_code == 422
            assert nested_exc.value.code == "INVALID_PARAMS"

            # Unknown action rejected cleanly with 400 UNKNOWN_ACTION
            with pytest.raises(FactorioApiError) as unk_exc:
                client.execute_batch([{"agent_id": "eng-1", "action": "no_such_op", "params": {}}])
            assert unk_exc.value.status_code == 400
            assert unk_exc.value.code == "UNKNOWN_ACTION"

            # Admin / internal RPCs rejected cleanly with 400 UNKNOWN_ACTION
            for forbidden_rpc in (
                "spawn_agent",
                "set_agent_paused",
                "set_overlay_enabled",
                "set_agent_reflex",
            ):
                with pytest.raises(FactorioApiError) as admin_exc:
                    client.execute_batch(
                        [{"agent_id": "eng-1", "action": forbidden_rpc, "params": {}}]
                    )
                assert admin_exc.value.status_code == 400
                assert admin_exc.value.code == "UNKNOWN_ACTION"

    # Async SDK execute_batch + MCP auto-registration check
    async def _run_async() -> None:
        transport = httpx.ASGITransport(app=app)
        async with FactorioAgentClient("http://testserver", transport=transport) as aclient:
            res = await aclient.execute_batch(
                [{"agent_id": "eng-1", "action": "scan_hostiles", "params": {"radius": 16}}]
            )
            assert res["results"][0]["ok"] is True

        srv = create_mcp_server(broker_url="http://testserver", transport=transport)
        try:
            tools = await srv.list_tools()
            tool_names = {t.name for t in tools}
            assert "repair_entity" in tool_names
            assert "scan_hostiles" in tool_names
            for action_name in ACTION_REGISTRY:
                assert action_name in tool_names
        finally:
            await srv._factorio_close()  # type: ignore[attr-defined]

    asyncio.run(_run_async())


@pytest.mark.unit
def test_broker_concurrent_world_events_no_duplicates_and_server_reset_recovery(
    tmp_path: pathlib.Path,
) -> None:
    async def _run() -> None:
        class _SlowTelemetryRcon(_FakeBatchRconClient):
            async def send_rpc(
                self,
                action: str,
                *,
                agent_id: str | None = None,
                params: dict[str, Any] | None = None,
                priority: int = 1,
            ) -> RpcResponse:
                resp = await super().send_rpc(
                    action,
                    agent_id=agent_id,
                    params=params,
                    priority=priority,
                )
                if action == "get_telemetry":
                    await asyncio.sleep(0.01)
                return resp

        rcon = _SlowTelemetryRcon()
        run_logger = RunLogger(tmp_path / "runs", run_id="concurrency-reset-run")
        store = SqliteEventStore(
            tmp_path / "concurrency.sqlite3",
            run_id_provider=lambda: run_logger.run_id,
        )
        broker = FactorioBroker(
            rcon,  # type: ignore[arg-type]
            run_logger,
            poll_interval_s=10.0,
        )
        broker.add_event_sink(store)

        await broker.start(start_poller=False)
        try:
            await broker.spawn_agent("eng-1")
            rcon.world_events.extend(
                [
                    {
                        "id": 1,
                        "tick": 120,
                        "subtype": "task_failed",
                        "agent_id": "eng-1",
                        "task_id": "eng-1-t1",
                        "kind": "walking",
                        "code": "PATH_BLOCKED",
                        "message": "Blocked 1",
                    },
                    {
                        "id": 2,
                        "tick": 125,
                        "subtype": "task_failed",
                        "agent_id": "eng-1",
                        "task_id": "eng-1-t2",
                        "kind": "walking",
                        "code": "PATH_BLOCKED",
                        "message": "Blocked 2",
                    },
                ]
            )

            # Overlap poll_telemetry_once and get_telemetry(fresh=True) -> zero duplicate world_event emissions
            await asyncio.gather(
                broker.poll_telemetry_once(),
                broker.get_telemetry(fresh=True),
            )
            we_rows = store.query_events("concurrency-reset-run", kind="world_event")
            assert [r["payload"]["id"] for r in we_rows] == [1, 2]

            # Advance cursor to 5, then simulate out-of-band Factorio restart on fresh save with new events 1..2
            rcon.world_events.append(
                {
                    "id": 5,
                    "tick": 140,
                    "subtype": "task_failed",
                    "agent_id": "eng-1",
                    "task_id": "eng-1-t5",
                    "kind": "walking",
                    "code": "PATH_BLOCKED",
                    "message": "Before restart",
                }
            )
            await broker.poll_telemetry_once()
            assert broker._last_world_event_id == 5

            # Factorio restarts out-of-band: world_events reset to IDs 1 and 2
            rcon.world_events = [
                {
                    "id": 1,
                    "tick": 30,
                    "subtype": "task_failed",
                    "agent_id": "eng-1",
                    "task_id": "eng-1-fresh-1",
                    "kind": "walking",
                    "code": "PATH_BLOCKED",
                    "message": "After restart 1",
                },
                {
                    "id": 2,
                    "tick": 40,
                    "subtype": "task_failed",
                    "agent_id": "eng-1",
                    "task_id": "eng-1-fresh-2",
                    "kind": "walking",
                    "code": "PATH_BLOCKED",
                    "message": "After restart 2",
                },
            ]
            # First poll detects regression (last_world_event_id=2 < cursor=5) and resets cursor to 0
            await broker.poll_telemetry_once()
            assert broker._last_world_event_id == 0

            # Next poll queries after_world_event_id=0 and receives fresh events 1 and 2
            await broker.poll_telemetry_once()
            assert broker._last_world_event_id == 2
            all_we = store.query_events("concurrency-reset-run", kind="world_event")
            fresh_ids = [
                r["payload"]["task_id"]
                for r in all_we
                if str(r["payload"].get("task_id", "")).startswith("eng-1-fresh-")
            ]
            assert fresh_ids == ["eng-1-fresh-1", "eng-1-fresh-2"]
        finally:
            await broker.stop()
            store.close()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 4. Combat Map Settings & sync-client-mod CLI Tests
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_combat_map_gen_settings_and_sync_client_mod(tmp_path: pathlib.Path) -> None:
    combat_cfg = json.loads(
        (REPO_ROOT / "server" / "config" / "map-gen-settings-combat.json").read_text(encoding="utf-8")
    )
    peaceful_cfg = json.loads(
        (REPO_ROOT / "server" / "config" / "map-gen-settings.json").read_text(encoding="utf-8")
    )
    assert peaceful_cfg["peaceful_mode"] is True
    assert combat_cfg["peaceful_mode"] is False
    assert combat_cfg["seed"] == peaceful_cfg["seed"]
    assert combat_cfg["autoplace_controls"]["enemy-base"]["frequency"] >= 1

    if str(SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPTS_DIR))
    import dev as dev_cli  # noqa: PLC0415

    mods_dir = tmp_path / "Factorio" / "mods"
    rc = dev_cli.main(["sync-client-mod", "--mods-dir", str(mods_dir)])
    assert rc == 0
    assert (mods_dir / "agent_bridge" / "info.json").is_file()
    assert (mods_dir / "agent_bridge" / "world_events.lua").is_file()

    mod_list = json.loads((mods_dir / "mod-list.json").read_text(encoding="utf-8"))
    by_name = {m["name"]: m["enabled"] for m in mod_list["mods"]}
    assert by_name["agent_bridge"] is True

    # Re-running with agent_bridge disabled re-enables it cleanly and overwrites stale files
    (mods_dir / "agent_bridge" / "stale.lua").write_text("-- stale\n", encoding="utf-8")
    mod_list["mods"] = [{"name": "base", "enabled": True}, {"name": "agent_bridge", "enabled": False}]
    (mods_dir / "mod-list.json").write_text(json.dumps(mod_list), encoding="utf-8")

    rc2 = dev_cli.main(["sync-client-mod", "--mods-dir", str(mods_dir)])
    assert rc2 == 0
    assert not (mods_dir / "agent_bridge" / "stale.lua").exists()
    mod_list2 = json.loads((mods_dir / "mod-list.json").read_text(encoding="utf-8"))
    by_name2 = {m["name"]: m["enabled"] for m in mod_list2["mods"]}
    assert by_name2["agent_bridge"] is True
