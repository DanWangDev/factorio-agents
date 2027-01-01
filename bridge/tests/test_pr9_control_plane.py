"""PR-9 unit tests: live spectating bug fixes, Factorio 2.1 long-horizon Lua primitives, control plane REST/SDK/SQLite, and swarm helpers."""

from __future__ import annotations

import importlib.util
import json
import pathlib
import sys
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from factorio_bridge import (
    AlertCoalescer,
    DagPatch,
    DagPatchError,
    DagPatchOp,
    DoneRule,
    FactorioAgentClient,
    FactorioApiError,
    MilestoneDagReconciler,
    MilestoneNode,
    SqliteEventStore,
    SyncFactorioAgentClient,
)
from factorio_bridge.actions import ACTION_REGISTRY
from factorio_bridge.app import create_app
from factorio_bridge.broker import FactorioBroker, RunLogger
from factorio_bridge.mcp_server import create_mcp_server
from factorio_bridge.models import (
    AgentSummary,
    Position,
    ProductionStats,
    ResearchStats,
    RpcResponse,
    TelemetrySnapshot,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MOD_DIR = REPO_ROOT / "mod" / "agent_bridge"


def _load_gemini_swarm_module() -> Any:
    path = REPO_ROOT / "examples" / "gemini_swarm.py"
    spec = importlib.util.spec_from_file_location("gemini_swarm_pr9", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class _ManualClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.t = float(start)

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += float(seconds)


def _create_pr9_lupa_harness() -> Any:
    """Load real mod/agent_bridge/control.lua in a Factorio 2.1 lupa sandbox with water, trees, research, and human players."""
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
        _G._saved_checkpoints = {{}}
        _G._biter_commands = {{}}
        _G._next_unit_number = 100
        _G._water_tiles = {{}}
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
            ["boiler"] = {{
              items_to_place_this = {{ {{ name = "boiler", count = 1 }} }},
              collision_box = {{ left_top = {{ x = -1.5, y = -1 }}, right_bottom = {{ x = 1.5, y = 1 }} }},
            }},
            ["offshore-pump"] = {{
              items_to_place_this = {{ {{ name = "offshore-pump", count = 1 }} }},
              collision_box = {{ left_top = {{ x = -0.5, y = -0.5 }}, right_bottom = {{ x = 0.5, y = 0.5 }} }},
            }},
          }},
          item = {{
            ["iron-plate"] = {{ name = "iron-plate" }},
            ["coal"] = {{ name = "coal" }},
            ["wood"] = {{ name = "wood" }},
            ["stone"] = {{ name = "stone" }},
            ["stone-furnace"] = {{ name = "stone-furnace" }},
            ["small-electric-pole"] = {{ name = "small-electric-pole" }},
            ["burner-mining-drill"] = {{ name = "burner-mining-drill" }},
            ["pistol"] = {{ name = "pistol" }},
            ["firearm-magazine"] = {{ name = "firearm-magazine" }},
          }},
          recipe = {{
            ["iron-gear-wheel"] = {{
              name = "iron-gear-wheel",
              categories = {{ "crafting" }},
              energy = 0.5,
              ingredients = {{ {{ name = "iron-plate", amount = 2 }} }},
              products = {{ {{ name = "iron-gear-wheel", amount = 1 }} }},
            }},
          }},
        }}

        function _G._make_inventory()
          local counts = {{}}
          local inv = {{ valid = true, _counts = counts }}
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
          function inv.get_item_count(name)
            return counts[name] or 0
          end
          function inv.get_contents()
            local out = {{}}
            for k, v in pairs(counts) do
              if v > 0 then
                out[#out + 1] = {{ name = k, count = v }}
              end
            end
            return out
          end
          function inv.clear()
            for k in pairs(counts) do counts[k] = nil end
          end
          return inv
        end

        local player_force = {{
          name = "player",
          recipes = {{
            ["iron-gear-wheel"] = {{ name = "iron-gear-wheel", enabled = true }},
          }},
          technologies = {{
            ["automation"] = {{ name = "automation", researched = true }},
            ["logistics"] = {{ name = "logistics", researched = false }},
          }},
          current_research = {{ name = "logistics" }},
          research_progress = 0.25,
          chart = function() end,
          get_item_production_statistics = function()
            return {{ input_counts = {{}}, output_counts = {{}}, on_flow = function() end }}
          end,
        }}
        local enemy_force = {{ name = "enemy" }}
        local neutral_force = {{ name = "neutral" }}

        local surface = {{
          name = "nauvis",
          find_tiles_filtered = function(filter)
            local out = {{}}
            for _, t in ipairs(_G._water_tiles) do
              out[#out + 1] = t
            end
            return out
          end,
          can_place_entity = function(spec)
            if spec.name == "offshore-pump" then
              -- Valid iff placed on a land tile immediately south of a water tile (facing south) or north (facing north)
              local wset = {{}}
              for _, t in ipairs(_G._water_tiles) do
                wset[tostring(math.floor(t.position.x)) .. ":" .. tostring(math.floor(t.position.y))] = true
              end
              local tx = math.floor(spec.position.x)
              local ty = math.floor(spec.position.y)
              if wset[tostring(tx) .. ":" .. tostring(ty)] then
                return false
              end
              -- Factorio 2.1: offshore-pump sits on a land tile with direction pointing toward the adjacent water tile.
              if spec.direction == defines.direction.north and wset[tostring(tx) .. ":" .. tostring(ty - 1)] then
                return true
              end
              if spec.direction == defines.direction.south and wset[tostring(tx) .. ":" .. tostring(ty + 1)] then
                return true
              end
              if spec.direction == defines.direction.east and wset[tostring(tx + 1) .. ":" .. tostring(ty)] then
                return true
              end
              if spec.direction == defines.direction.west and wset[tostring(tx - 1) .. ":" .. tostring(ty)] then
                return true
              end
              return false
            end
            return true
          end,
          find_non_colliding_position = function(_name, pos, _radius, _precision)
            return {{ x = pos.x, y = pos.y }}
          end,
          request_path = function(_spec) return 1 end,
          create_entity = function(spec)
            _G._next_unit_number = _G._next_unit_number + 1
            local inv = _G._make_inventory()
            local fuel_inv = _G._make_inventory()
            local ent_type = spec.type
            if not ent_type then
              if spec.name == "character" then ent_type = "character"
              elseif spec.name == "small-electric-pole" then ent_type = "electric-pole"
              elseif spec.name == "boiler" then ent_type = "boiler"
              elseif spec.name == "small-biter" then ent_type = "unit"
              elseif spec.name == "assembling-machine-1" then ent_type = "assembling-machine"
              else ent_type = "furnace"
              end
            end
            local f = spec.force
            if type(f) == "string" then
              f = game.forces[f] or player_force
            end
            local ent = {{
              valid = true,
              name = spec.name,
              type = ent_type,
              unit_number = _G._next_unit_number,
              position = {{ x = spec.position.x, y = spec.position.y }},
              direction = spec.direction or 0,
              force = f or player_force,
              surface = nil,
              minable = true,
              supports_direction = true,
              health = spec.health or 200,
              max_health = spec.max_health or 200,
              reach_distance = 10,
              build_distance = 10,
              resource_reach_distance = 2.7,
              character_running_speed = 0.15,
              crafting_queue = {{}},
              _main_inv = inv,
              _fuel_inv = fuel_inv,
              _recipe = nil,
              prototype = {{
                mineable_properties = {{ mining_time = 0.5 }},
                crafting_categories = {{ crafting = true }},
              }},
            }}
            ent.surface = game.surfaces["nauvis"]
            function ent.get_main_inventory() return ent._main_inv end
            function ent.get_inventory(_id) return ent._main_inv end
            function ent.get_fuel_inventory() return ent._fuel_inv end
            function ent.get_output_inventory() return ent._main_inv end
            function ent.insert(item) return ent._main_inv.insert(item) end
            function ent.can_reach_entity(other)
              local dx = ent.position.x - other.position.x
              local dy = ent.position.y - other.position.y
              return math.sqrt(dx * dx + dy * dy) <= (ent.reach_distance or 10)
            end
            function ent.mine_entity(target, _force)
              if target.type == "tree" then
                ent._main_inv.insert({{ name = "wood", count = 4 }})
              elseif target.type == "simple-entity" then
                ent._main_inv.insert({{ name = "stone", count = 10 }})
              else
                ent._main_inv.insert({{ name = target.name, count = 1 }})
              end
              target.valid = false
              return true
            end
            function ent.set_recipe(rec)
              ent._recipe = rec and {{ name = rec }} or nil
              return {{}}
            end
            function ent.get_recipe()
              return ent._recipe
            end
            function ent.rotate(_opts)
              ent.direction = (ent.direction + 4) % 16
              return true
            end
            function ent.die(cause_force)
              ent.valid = false
              local on_died = _G._registered_events[defines.events.on_entity_died]
              if on_died then
                on_died({{ entity = ent, force = {{ name = cause_force or "enemy" }} }})
              end
              return true
            end
            function ent.destroy()
              ent.valid = false
            end
            if ent_type == "unit" then
              ent.commandable = {{
                set_command = function(cmd)
                  _G._biter_commands[#_G._biter_commands + 1] = {{ unit_number = ent.unit_number, cmd = cmd }}
                end,
              }}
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
                if ok then out[#out + 1] = ent end
              end
            end
            return out
          end,
        }}

        game = {{
          tick = 500,
          surfaces = {{ nauvis = surface, [1] = surface }},
          forces = {{ player = player_force, enemy = enemy_force, neutral = neutral_force }},
          players = {{ [1] = {{ valid = true, name = "danwa" }} }},
          connected_players = {{}},
          get_player = function(idx) return game.players[idx] end,
          print = function() end,
          server_save = function(name)
            _G._saved_checkpoints[#_G._saved_checkpoints + 1] = name
          end,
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

    lua.globals().helpers.json_to_table = lambda raw: _py_to_lua(json.loads(raw))
    lua.globals().helpers.table_to_json = lambda tbl: json.dumps(_lua_to_py(tbl))
    lua.execute('require("control"); _G._on_init()')

    def call_rpc(payload: dict[str, Any]) -> dict[str, Any]:
        outputs = lua.globals()._rcon_outputs
        before = len(outputs)
        cmd = lua.table(parameter=json.dumps(payload), player_index=None)
        lua.globals()._registered_commands["agent_rpc"](cmd)
        if len(outputs) == before:
            return {}
        return json.loads(outputs[len(outputs)])

    return lua, call_rpc


# ---------------------------------------------------------------------------
# 1. Lua Runtime Tests (lupa)
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_lua_bug_a_zero_damage_and_crash_site_filtered() -> None:
    lua, call_rpc = _create_pr9_lupa_harness()
    assert call_rpc({"req_id": "s1", "agent_id": "eng-1", "action": "spawn_agent", "params": {}})["ok"] is True

    # 1. Zero-damage hit on crash-site-spaceship AND positive-damage hit on unowned crash-site-spaceship -> 0 events!
    # 2. Zero-damage hit on normal stone-furnace -> 0 events!
    # 3. Positive-damage hit on real agent-owned stone-furnace -> 1 event!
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

    lua.execute(
        f"""
        local on_dmg = _G._registered_events[defines.events.on_entity_damaged]
        local ship = {{
          valid = true, name = "crash-site-spaceship", type = "container",
          unit_number = 9001, force = game.forces["player"],
          position = {{ x = -5, y = -5 }}, health = 600, max_health = 600,
        }}
        local fire = {{ valid = true, name = "fire-flame", force = game.forces["neutral"], position = {{ x = -5, y = -5 }} }}
        game.tick = 510
        on_dmg({{ entity = ship, cause = fire, force = game.forces["neutral"], final_damage_amount = 0, original_damage_amount = 1, final_health = 600 }})
        game.tick = 520
        on_dmg({{ entity = ship, cause = fire, force = game.forces["enemy"], final_damage_amount = 5, final_health = 595 }})

        local furnace = nil
        for _, e in ipairs(_G._entities) do
          if e.unit_number == {furnace_unit} then furnace = e end
        end
        game.tick = 530
        on_dmg({{ entity = furnace, cause = fire, force = game.forces["enemy"], final_damage_amount = 0, final_health = 200 }})
        game.tick = 540
        furnace.health = 185
        on_dmg({{ entity = furnace, cause = fire, force = game.forces["enemy"], final_damage_amount = 15, final_health = 185 }})
        """
    )

    polled = call_rpc({"req_id": "we1", "action": "poll_world_events", "params": {"after_world_event_id": 0}})
    assert polled["ok"] is True
    events = polled["data"]["world_events"]
    assert len(events) == 1
    assert events[0]["subtype"] == "entity_damaged"
    assert events[0]["entity_name"] == "stone-furnace"
    assert events[0]["damage_amount"] == 15


@pytest.mark.unit
def test_lua_scan_water_edges_and_mine_nearest_entity_type() -> None:
    lua, call_rpc = _create_pr9_lupa_harness()
    assert call_rpc({"req_id": "s1", "agent_id": "scout-1", "action": "spawn_agent", "params": {"position": {"x": 0, "y": 0}}})["ok"] is True

    # Seed water tiles at y=6..8, x=0..4 plus a tree & rock near origin
    lua.execute(
        """
        for x = 0, 4 do
          for y = 6, 8 do
            _G._water_tiles[#_G._water_tiles + 1] = { valid = true, name = "water", position = { x = x, y = y } }
          end
        end
        game.surfaces["nauvis"].create_entity({ name = "tree-04", type = "tree", position = { x = 2.0, y = 0.0 }, force = "neutral" })
        game.surfaces["nauvis"].create_entity({ name = "rock-big", type = "simple-entity", position = { x = -3.0, y = 0.0 }, force = "neutral" })
        """
    )

    water = call_rpc(
        {
            "req_id": "w1",
            "agent_id": "scout-1",
            "action": "scan_water_edges",
            "params": {"radius": 32, "limit": 4},
        }
    )
    assert water["ok"] is True
    placements = water["data"]["placements"]
    assert len(placements) == 4
    # Sorted by ascending distance; each has position, direction, distance, output_position
    dists = [p["distance"] for p in placements]
    assert dists == sorted(dists)
    assert placements[0]["direction"] in ("north", "east", "south", "west")
    assert "output_position" in placements[0]
    # output_position must be on the land side (not inside water tiles y=6..8, x=0..4)
    out_p = placements[0]["output_position"]
    assert not (0 <= int(out_p["x"] // 1) <= 4 and 6 <= int(out_p["y"] // 1) <= 8), (
        f"Expected land-side output_position, got water tile: {placements[0]}"
    )

    # Mine nearest tree using entity_type="tree" without knowing exact "tree-04" prototype name!
    mine_tree = call_rpc(
        {
            "req_id": "mt1",
            "agent_id": "scout-1",
            "action": "mine_nearest",
            "params": {"entity_type": "tree", "count": 1, "radius": 10},
        }
    )
    assert mine_tree["ok"] is True
    assert mine_tree["data"]["target"] == "tree-04"
    # Step ticks to finish tree harvest -> receives wood
    lua.execute(
        """
        local on_tick = _G._registered_events[defines.events.on_tick]
        for t = 501, 580 do
          game.tick = t
          on_tick({ tick = t })
        end
        """
    )
    st = call_rpc({"req_id": "st1", "agent_id": "scout-1", "action": "get_state"})["data"]
    assert st["inventory"].get("wood", 0) >= 4

    # Mine nearest rock using entity_type="simple-entity"
    mine_rock = call_rpc(
        {
            "req_id": "mr1",
            "agent_id": "scout-1",
            "action": "mine_nearest",
            "params": {"entity_type": "simple-entity", "count": 1, "radius": 10},
        }
    )
    assert mine_rock["ok"] is True
    assert mine_rock["data"]["target"] == "rock-big"


@pytest.mark.unit
def test_lua_completed_technologies_on_research_finished_human_protection_checkpoint_and_drills() -> None:
    lua, call_rpc = _create_pr9_lupa_harness()
    assert call_rpc({"req_id": "s1", "agent_id": "eng-1", "action": "spawn_agent", "params": {}})["ok"] is True

    # 1. completed_technologies + on_research_finished world event
    lua.execute(
        """
        local on_res = _G._registered_events[defines.events.on_research_finished]
        on_res({ research = { name = "automation" } })
        """
    )
    tel = call_rpc({"req_id": "t1", "action": "get_telemetry", "params": {"after_world_event_id": 0}})["data"]
    assert tel["research"]["completed_technologies"] == ["automation"]
    res_events = [e for e in tel["world_events"] if e["subtype"] == "research_finished"]
    assert len(res_events) == 1
    assert res_events[0]["details"]["technology"] == "automation"

    # 2. HUMAN_OWNED_ENTITY protection on pick_up_entity, rotate_entity, set_recipe, take_items
    lua.execute(
        """
        local asm = game.surfaces["nauvis"].create_entity({
          name = "assembling-machine-1", type = "assembling-machine",
          position = { x = 2.0, y = 1.0 }, force = "player",
        })
        asm.insert({ name = "iron-plate", count = 5 })
        _G._human_asm_unit = asm.unit_number
        local on_built = _G._registered_events[defines.events.on_built_entity]
        on_built({ entity = asm, player_index = 1 })
        """
    )
    human_unit = int(lua.globals()._human_asm_unit)
    for action_name, extra in (
        ("pick_up_entity", {}),
        ("rotate_entity", {"direction": "east"}),
        ("set_recipe", {"recipe": "iron-gear-wheel"}),
        ("take_items", {"item": "iron-plate", "count": 2}),
    ):
        res = call_rpc(
            {
                "req_id": f"h-{action_name}",
                "agent_id": "eng-1",
                "action": action_name,
                "params": {"unit_number": human_unit, **extra},
            }
        )
        assert res["ok"] is False
        assert res["error"]["code"] == "HUMAN_OWNED_ENTITY"

    # Cleanup on on_player_mined_entity removes human_entities entry
    lua.execute(
        f"""
        local target = nil
        for _, e in ipairs(_G._entities) do
          if e.unit_number == {human_unit} then target = e end
        end
        _G._registered_events[defines.events.on_player_mined_entity]({{ entity = target }})
        """
    )
    assert lua.eval(f"storage.human_entities[{human_unit}] == nil") is True

    # 3. save_checkpoint validation & invocation
    bad_ckpt = call_rpc({"req_id": "c0", "action": "save_checkpoint", "params": {"name": "../escape"}})
    assert bad_ckpt["ok"] is False
    assert bad_ckpt["error"]["code"] == "INVALID_PARAMS"

    good_ckpt = call_rpc({"req_id": "c1", "action": "save_checkpoint", "params": {"name": "pr9_checkpoint_1"}})
    assert good_ckpt["ok"] is True
    assert good_ckpt["data"]["saved"] is True
    assert good_ckpt["data"]["name"] == "pr9_checkpoint_1"
    assert lua.eval("_G._saved_checkpoints[1]") == "pr9_checkpoint_1"

    # 4. trigger_drill RPCs (furnace_loss, power_outage, defense_drill) — never in ACTION_REGISTRY!
    assert "trigger_drill" not in ACTION_REGISTRY
    assert "save_checkpoint" not in ACTION_REGISTRY
    placed_f = call_rpc(
        {
            "req_id": "pf",
            "agent_id": "eng-1",
            "action": "place_entity",
            "params": {"name": "stone-furnace", "x": 3.0, "y": 0.0, "direction": "north"},
        }
    )
    assert placed_f["ok"] is True
    drill_f = call_rpc({"req_id": "df", "action": "trigger_drill", "params": {"kind": "furnace_loss", "agent_id": "eng-1"}})
    assert drill_f["ok"] is True
    assert drill_f["data"]["triggered"] is True
    assert drill_f["data"]["unit_number"] == placed_f["data"]["unit_number"]

    # power_outage falls back to boiler fuel drain if no pole exists
    lua.execute(
        """
        local b = game.surfaces["nauvis"].create_entity({ name = "boiler", type = "boiler", position = { x = 4, y = 0 }, force = "player" })
        b.get_fuel_inventory().insert({ name = "coal", count = 8 })
        storage.entity_owners[b.unit_number] = "eng-1"
        """
    )
    drill_p = call_rpc({"req_id": "dp", "action": "trigger_drill", "params": {"kind": "power_outage"}})
    assert drill_p["ok"] is True
    assert drill_p["data"]["mode"] == "boiler_fuel_drained"
    assert drill_p["data"]["drained_fuel"] == 8

    # defense_drill spawns 2 small-biters and commands attack_area
    drill_d = call_rpc(
        {"req_id": "dd", "action": "trigger_drill", "params": {"kind": "defense_drill", "position": {"x": 0, "y": 0}}}
    )
    assert drill_d["ok"] is True
    assert drill_d["data"]["spawned_count"] == 2
    assert lua.eval("#_G._biter_commands") == 2


# ---------------------------------------------------------------------------
# 2. AlertCoalescer & MilestoneDagReconciler Tests (Bugs A & B + PR-9 DAG ops)
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_alert_coalescer_drops_zero_damage_and_unowned_crash_site() -> None:
    clock = _ManualClock(100.0)
    coalescer = AlertCoalescer(window_s=2.0, clock=clock)

    # Zero-damage hit dropped
    assert (
        coalescer.ingest(
            {
                "id": 1,
                "subtype": "entity_damaged",
                "entity_name": "stone-furnace",
                "damage_amount": 0.0,
                "cause_force": "enemy",
                "position": {"x": 0, "y": 0},
            }
        )
        is None
    )
    # Unowned crash-site-* dropped even with positive damage
    assert (
        coalescer.ingest(
            {
                "id": 2,
                "subtype": "entity_damaged",
                "entity_name": "crash-site-spaceship-wreck-big-1",
                "owner_agent_id": None,
                "damage_amount": 10.0,
                "cause_force": "enemy",
                "position": {"x": -10, "y": -5},
            }
        )
        is None
    )
    # Owned or real building with >0 damage still emits SECTOR_ATTACKED
    alert = coalescer.ingest(
        {
            "id": 3,
            "subtype": "entity_damaged",
            "entity_name": "stone-furnace",
            "owner_agent_id": "iron-1",
            "damage_amount": 12.5,
            "cause_force": "enemy",
            "position": {"x": 12, "y": 0},
        }
    )
    assert alert is not None
    assert alert["incident_type"] == "SECTOR_ATTACKED"


@pytest.mark.unit
def test_dag_production_baseline_delta_lifetime_reset_remove_and_alert_ttl() -> None:
    clock = _ManualClock(500.0)
    reconciler = MilestoneDagReconciler(
        [
            MilestoneNode(
                id="M1_iron",
                zone="iron-patch",
                zone_center=Position(x=10.0, y=0.0),
                zone_radius=15.0,
                done_rule=DoneRule(
                    kind="item_produced_total",
                    item="iron-plate",
                    min_value=10,
                    baseline_mode="delta",
                ),
            ),
            MilestoneNode(
                id="M2_lifetime",
                done_rule=DoneRule(
                    kind="item_produced_total",
                    item="iron-plate",
                    min_value=50,
                    baseline_mode="lifetime",
                ),
            ),
            MilestoneNode(
                id="M3_tech",
                depends_on=["M1_iron"],
                done_rule=DoneRule(kind="research_complete", technology="automation"),
            ),
            MilestoneNode(
                id="M4_optional",
                depends_on=["M1_iron"],
                done_rule=DoneRule(kind="manual"),
            ),
        ],
        goal="Initial goal",
        dag_version=1,
        alert_ttl_s=15.0,
        clock=clock,
    )

    # Existing save already has 100 lifetime iron-plate -> capture baseline!
    existing_tel = TelemetrySnapshot(
        tick=5000,
        agents=[AgentSummary(id="iron-1", role="smelter")],
        production=ProductionStats(items_produced_total={"iron-plate": 100}),
        research=ResearchStats(completed_technologies=[]),
    )
    baseline = reconciler.capture_production_baseline(existing_tel)
    assert baseline == {"iron-plate": 100}

    # Reconcile at 100 plates: delta = 0 (<10 -> READY, NOT DONE!), lifetime = 100 (>=50 -> DONE!)
    reconciler.reconcile(existing_tel)
    assert reconciler.get_node("M1_iron").status == "READY"
    assert reconciler.get_node("M2_lifetime").status == "DONE"

    # World reset drops total to 4 (< baseline 100) -> clamped at 0, still not DONE!
    reset_tel = TelemetrySnapshot(
        tick=100,
        production=ProductionStats(items_produced_total={"iron-plate": 4}),
    )
    reconciler.reconcile(reset_tel)
    assert reconciler.get_node("M1_iron").status == "READY"

    # Producing 10 new plates (110 total) + completing "automation" satisfies M1_iron & M3_tech!
    prog_tel = TelemetrySnapshot(
        tick=6000,
        production=ProductionStats(items_produced_total={"iron-plate": 110}),
        research=ResearchStats(completed_technologies=["automation"]),
    )
    reconciler.reconcile(prog_tel)
    assert reconciler.get_node("M1_iron").status == "DONE"
    assert reconciler.get_node("M3_tech").status == "DONE"

    # remove_pending_node: rejects DONE node and node with dependents; accepts leaf PENDING/READY node!
    with pytest.raises(DagPatchError) as exc_done:
        reconciler.apply_patch(
            DagPatch(
                base_dag_version=1,
                scope="s",
                critical_override=True,
                ops=[DagPatchOp(op="remove_pending_node", node_id="M2_lifetime")],
            )
        )
    assert exc_done.value.code == "PROTECTED_NODE_STATE"

    # Add M5 depending on M4_optional -> removing M4_optional must fail with NODE_HAS_DEPENDENTS
    reconciler.apply_patch(
        DagPatch(
            base_dag_version=1,
            scope="s",
            critical_override=True,
            ops=[DagPatchOp(op="add_node", node=MilestoneNode(id="M5_child", depends_on=["M4_optional"]))],
        )
    )
    with pytest.raises(DagPatchError) as exc_dep:
        reconciler.apply_patch(
            DagPatch(
                base_dag_version=2,
                scope="s",
                critical_override=True,
                ops=[DagPatchOp(op="remove_pending_node", node_id="M4_optional")],
            )
        )
    assert exc_dep.value.code == "NODE_HAS_DEPENDENTS"

    # Removing leaf M5_child succeeds!
    reconciler.apply_patch(
        DagPatch(
            base_dag_version=2,
            scope="s",
            critical_override=True,
            ops=[DagPatchOp(op="remove_pending_node", node_id="M5_child")],
        )
    )
    assert reconciler.get_node("M5_child") is None

    # reset_node resets DEGRADED -> READY and clears assignment & breach timer
    m4 = reconciler.get_node("M4_optional")
    assert m4 is not None
    m4.status = "DEGRADED"
    m4.assigned_agent_id = "iron-1"
    m4.degraded_reason = "fault"
    reconciler._breach_started_at["M4_optional"] = 500.0
    reset_m4 = reconciler.reset_node("M4_optional")
    assert reset_m4.status == "READY"
    assert reset_m4.assigned_agent_id is None
    assert "M4_optional" not in reconciler._breach_started_at

    # set_goal + goal_changed & operator_replan escalation packets
    reconciler.set_goal("Build red science")
    assert reconciler.goal == "Build red science"
    pkt_goal = reconciler.build_escalation_if_needed(
        existing_tel,
        goal_changed=True,
        operator_note="Switch to red science",
    )
    assert pkt_goal is not None
    assert pkt_goal.trigger == "goal_changed"
    assert pkt_goal.operator_note == "Switch to red science"

    pkt_op = reconciler.build_escalation_if_needed(
        existing_tel,
        operator_replan=True,
        operator_note="Force replan tail",
    )
    assert pkt_op is not None
    assert pkt_op.trigger == "operator_replan"

    # Alert relevance + 15s TTL filter:
    # Irrelevant far-away unowned alert -> NO escalation!
    irrelevant = [
        {
            "seq": 10,
            "incident_type": "SECTOR_ATTACKED",
            "entity_name": "crash-site-spaceship",
            "position": {"x": 500.0, "y": 500.0},
            "received_at": clock(),
        }
    ]
    assert reconciler.build_escalation_if_needed(existing_tel, active_alerts=irrelevant) is None

    # Relevant alert matching active zone fires escalation while fresh, then expires after 16s!
    relevant = [
        {
            "seq": 11,
            "incident_type": "SECTOR_ATTACKED",
            "zone": "iron-patch",
            "entity_name": "stone-furnace",
            "received_at": clock(),
        },
        {
            "seq": 11,  # duplicate seq deduped
            "incident_type": "SECTOR_ATTACKED",
            "zone": "iron-patch",
            "entity_name": "stone-furnace",
            "received_at": clock(),
        },
    ]
    pkt_alert = reconciler.build_escalation_if_needed(existing_tel, active_alerts=relevant)
    assert pkt_alert is not None
    assert pkt_alert.trigger == "hostile_alert"
    assert len(pkt_alert.active_alerts) == 1

    clock.advance(16.0)
    assert reconciler.build_escalation_if_needed(existing_tel, active_alerts=relevant) is None


# ---------------------------------------------------------------------------
# 3. Broker REST + Async/Sync SDK + SQLite `runs` Metadata Tests
# ---------------------------------------------------------------------------


class _ControlPlaneFakeRcon:
    def __init__(self) -> None:
        self.is_connected = True
        self.rpc_calls: list[tuple[str, dict[str, Any]]] = []

    async def connect(self) -> None:
        self.is_connected = True

    async def close(self) -> None:
        self.is_connected = False

    async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str, int]:
        return {"base": "2.1.28", "agent_bridge": "0.1.0"}, "2.1.28", 250

    async def send_rpc(
        self,
        action: str,
        *,
        agent_id: str | None = None,
        params: dict[str, Any] | None = None,
        priority: int = 1,
    ) -> RpcResponse:
        del agent_id, priority
        self.rpc_calls.append((action, dict(params or {})))
        if action == "list_agents":
            return RpcResponse(ok=True, tick=250, data={"agents": []})
        if action == "save_checkpoint":
            return RpcResponse(ok=True, tick=260, data={"saved": True, "name": (params or {}).get("name"), "tick": 260})
        if action == "trigger_drill":
            return RpcResponse(
                ok=True,
                tick=265,
                data={"triggered": True, "kind": (params or {}).get("kind"), "tick": 265},
            )
        return RpcResponse(ok=True, tick=250, data={})


@pytest.mark.unit
@pytest.mark.asyncio
async def test_broker_control_plane_rest_sdk_and_sqlite_runs_metadata(tmp_path: pathlib.Path) -> None:
    run_logger = RunLogger(tmp_path / "runs", run_id="pr9-run-01")
    store = SqliteEventStore(tmp_path / "events.db", run_id_provider=lambda: run_logger.run_id)
    rcon = _ControlPlaneFakeRcon()
    broker = FactorioBroker(rcon, run_logger, event_sinks=[store])  # type: ignore[arg-type]
    app = create_app(broker, start_poller=False)

    try:
        transport = httpx.ASGITransport(app=app)
        async with FactorioAgentClient("http://testserver", transport=transport) as client:
            # 1. Swarm control GET/POST + goal update
            ctrl0 = await client.get_swarm_control()
            assert ctrl0["llm_frozen"] is False
            ctrl1 = await client.update_swarm_control(
                policy_mode="gemini",
                llm_frozen=True,
                budget_cap_usd=2.5,
                max_rpm=15,
            )
            assert ctrl1["llm_frozen"] is True
            assert ctrl1["budget_cap_usd"] == 2.5

            goal_res = await client.update_goal("Build steam power", preset="steam_power", strategy="replan_tail")
            assert goal_res["ok"] is True
            assert goal_res["goal"] == "Build steam power"
            assert goal_res["goal_version"] >= 2

            # 2. Swarm commands queue + ack
            cmd = await client.enqueue_swarm_command("retry_node", node_id="M1_iron_smelt", note="Retry iron")
            assert cmd["status"] == "pending"
            pending = await client.list_swarm_commands(status="pending")
            assert len(pending) == 1 and pending[0]["command_id"] == cmd["command_id"]

            acked = await client.ack_swarm_command(cmd["command_id"], status="acknowledged", note="Reset done")
            assert acked["status"] == "acknowledged"
            assert await client.list_swarm_commands(status="pending") == []

            # 3. LLM telemetry record + summary + SQLite persistence
            await client.record_llm_call(
                {
                    "agent_id": "coord-1",
                    "role": "coordinator",
                    "model": "gemini-2.5-flash",
                    "purpose": "patch:hostile_alert",
                    "latency_ms": 420.5,
                    "input_tokens": 800,
                    "output_tokens": 120,
                    "cached_tokens": 200,
                    "est_cost_usd": 0.0002,
                    "status": "ok",
                    "decision": "add M2a_rebuild_iron",
                }
            )
            await client.record_llm_call(
                {
                    "agent_id": "iron-1",
                    "role": "smelter",
                    "model": "gemini-2.5-flash",
                    "purpose": "worker:M1_iron_smelt",
                    "latency_ms": 180.0,
                    "status": "rate_limited",
                    "error_code": "RATE_LIMITED",
                }
            )
            summary = await client.get_llm_summary()
            assert summary["total_calls"] == 2
            assert summary["rate_limited_calls"] == 1
            assert summary["total_input_tokens"] == 800
            assert summary["by_agent"] == {"coord-1": 1, "iron-1": 1}

            # 4. Checkpoints & Drills
            ckpt = await client.save_checkpoint("pr9_smoke_ckpt")
            assert ckpt["saved"] is True and ckpt["name"] == "pr9_smoke_ckpt"
            drill = await client.trigger_drill("furnace_loss", agent_id="iron-1")
            assert drill["triggered"] is True and drill["kind"] == "furnace_loss"

            # 5. Run metadata GET/POST backed by SQLite runs table
            meta = await client.upsert_run_metadata(
                "pr9-run-01",
                goal="Build steam power",
                mode="heuristic",
                worker_model="gemini-2.5-flash",
                coordinator_model="gemini-2.5-pro",
                tags=["steam_power", "pr9"],
                notes="Verification run",
            )
            assert meta["checkpoint_name"] == "pr9_smoke_ckpt"
            assert meta["tags"] == ["steam_power", "pr9"]
            fetched = await client.get_run_metadata("pr9-run-01")
            assert fetched["notes"] == "Verification run"

            # Verify SQLite runs table + llm_call events
            assert store.get_run_metadata("pr9-run-01") is not None
            assert len(store.list_runs_metadata()) == 1
            llm_rows = store.query_events("pr9-run-01", kind="llm_call")
            assert len(llm_rows) == 2

            # Reject path traversal on run_id
            with pytest.raises(FactorioApiError) as exc_bad:
                await client.get_run_metadata("../escape")
            assert exc_bad.value.code == "INVALID_RUN_ID"

        # 6. Verify SyncFactorioAgentClient methods & MCP excludes drills/checkpoints
        with TestClient(app) as tc:
            sync_cli = SyncFactorioAgentClient("http://testserver", client=tc)  # type: ignore[arg-type]
            assert sync_cli.get_swarm_control()["llm_frozen"] is True
            assert sync_cli.get_llm_summary()["total_calls"] == 2
            assert sync_cli.get_run_metadata("pr9-run-01")["mode"] == "heuristic"

        mcp = create_mcp_server(broker_url="http://testserver", transport=transport)
        try:
            tool_names = {t.name for t in await mcp.list_tools()}
            assert "scan_water_edges" in tool_names
            assert "trigger_drill" not in tool_names
            assert "save_checkpoint" not in tool_names
        finally:
            await mcp._factorio_close()  # type: ignore[attr-defined]
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 4. Swarm Helpers: craft_tree, _StuckBotWatchdog, llm_frozen & 429 Circuit Breaker
# ---------------------------------------------------------------------------


@pytest.mark.unit
@pytest.mark.asyncio
async def test_craft_tree_bottom_up_multi_yield_and_missing_raw() -> None:
    mod = _load_gemini_swarm_module()

    class _FakeCraftHandle:
        def __init__(self, inv: dict[str, int]) -> None:
            self.inv = dict(inv)
            self.crafted: list[tuple[str, int]] = []

        async def get_state(self) -> dict[str, Any]:
            return {"inventory": dict(self.inv)}

        async def get_recipes(self, **_kw: Any) -> dict[str, Any]:
            return {"data": {"recipes": []}}

        async def craft_item(self, recipe: str, *, count: int = 1, **_kw: Any) -> dict[str, Any]:
            out_amt, ings = mod._BUILTIN_RECIPES[recipe]
            for iname, iamt in ings:
                need = iamt * count
                assert self.inv.get(iname, 0) >= need, f"Missing {iname} ({self.inv.get(iname, 0)} < {need})"
                self.inv[iname] -= need
            self.inv[recipe] = self.inv.get(recipe, 0) + (out_amt * count)
            self.crafted.append((recipe, count))
            return {"ok": True}

    # Craft 1 offshore-pump from raw plates (Factorio 2.1 recipe: 2 iron-gear-wheel + 3 pipe = 7 iron-plate)
    pump_handle = _FakeCraftHandle({"iron-plate": 7})
    pump_totals = await mod.craft_tree(pump_handle, "offshore-pump", 1)
    assert pump_handle.inv["offshore-pump"] == 1
    assert pump_totals["offshore-pump"] == 1
    pump_order = [rec for rec, _ in pump_handle.crafted]
    assert pump_order.index("iron-gear-wheel") < pump_order.index("offshore-pump")
    assert pump_order.index("pipe") < pump_order.index("offshore-pump")

    # Craft 1 lab from raw plates (verifies multi-yield copper-cable -> electronic-circuit -> lab)
    handle = _FakeCraftHandle({"iron-plate": 36, "copper-plate": 15})
    totals = await mod.craft_tree(handle, "lab", 1)
    assert handle.inv["lab"] == 1
    assert totals["lab"] == 1
    order = [rec for rec, _ in handle.crafted]
    assert order.index("copper-cable") < order.index("electronic-circuit") < order.index("lab")

    # Missing raw inputs raises clear RuntimeError before crafting anything
    poor_handle = _FakeCraftHandle({"iron-plate": 1})
    with pytest.raises(RuntimeError, match="missing raw inputs"):
        await mod.craft_tree(poor_handle, "steam-engine", 1)
    assert poor_handle.crafted == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stuck_bot_watchdog_and_llm_circuit_breaker() -> None:
    mod = _load_gemini_swarm_module()
    clock = _ManualClock(200.0)
    watchdog = mod._StuckBotWatchdog(stuck_timeout_s=25.0, clock=clock)

    agents = [
        {
            "id": "iron-1",
            "paused": False,
            "position": {"x": 10.0, "y": 5.0},
            "inventory": {"coal": 2},
            "active_task": {"task_id": "t1", "kind": "walking", "status": "running", "progress": 0.2},
            "stats": {"mined": 1, "crafted": 0, "placed": 0},
        },
        {
            "id": "copper-1",
            "paused": True,
            "position": {"x": -10.0, "y": 5.0},
            "inventory": {},
            "active_task": {"kind": "idle", "status": "idle"},
            "stats": {"mined": 0, "crafted": 0, "placed": 0},
        },
    ]

    assert watchdog.check_agents(agents, {"iron-1", "copper-1"}) == []
    clock.advance(20.0)
    assert watchdog.check_agents(agents, {"iron-1", "copper-1"}) == []
    clock.advance(6.0)
    stuck = watchdog.check_agents(agents, {"iron-1", "copper-1"})
    assert stuck == ["iron-1"]  # paused copper-1 ignored!

    # Test recovery cancels task, releases reservation, and nudges 2 tiles
    class _WatchdogClient:
        def __init__(self) -> None:
            self.cancelled: list[str] = []
            self.released: list[str] = []
            self.moved: list[tuple[str, float, float]] = []

        async def cancel_task(self, aid: str, **_kw: Any) -> dict[str, Any]:
            self.cancelled.append(aid)
            return {"ok": True}

        async def release_reservation(self, rid: str) -> dict[str, Any]:
            self.released.append(rid)
            return {"ok": True}

        async def get_state(self, _aid: str) -> dict[str, Any]:
            return {"position": {"x": 10.0, "y": 5.0}}

        async def move_to(self, aid: str, x: float, y: float, **_kw: Any) -> dict[str, Any]:
            self.moved.append((aid, x, y))
            return {"ok": True}

    wclient = _WatchdogClient()
    res_map = {"iron-1": "res-stuck-1"}
    rec = await watchdog.recover_bot(wclient, "iron-1", reservations=res_map)
    assert rec["recovered"] is True and rec["nudged"] is True
    assert wclient.cancelled == ["iron-1"]
    assert wclient.released == ["res-stuck-1"]
    assert wclient.moved == [("iron-1", 12.0, 5.0)]

    # Test 3 consecutive 429 errors trip circuit breaker on Coordinator & Worker + llm_frozen bypasses LLM
    recorded_telemetry: list[dict[str, Any]] = []

    class _TelemetryStub:
        async def get_state(self, _aid: str) -> dict[str, Any]:
            return {"position": {"x": 0, "y": 0}, "inventory": {}, "paused": False}

        async def record_llm_call(self, rec: dict[str, Any]) -> dict[str, Any]:
            recorded_telemetry.append(rec)
            return rec

    tclient = _TelemetryStub()
    calls = {"coord": 0, "worker": 0}

    async def _raise_429(*_args: Any) -> Any:
        calls["coord"] += 1
        raise RuntimeError("429 RESOURCE_EXHAUSTED: quota exceeded")

    coord = mod.GeminiCoordinatorPolicy(generate_fn=_raise_429, telemetry_client=tclient)
    reconciler = MilestoneDagReconciler(
        [MilestoneNode(id="M1_iron_smelt", status="DEGRADED", zone="iron-patch")],
        dag_version=1,
    )
    pkt = reconciler.build_escalation_if_needed(
        TelemetrySnapshot(tick=100),
        active_alerts=[{"incident_type": "ENTITY_LOST", "zone": "iron-patch"}],
    )
    assert pkt is not None

    for _ in range(3):
        patch = await coord.propose_patch(pkt, reconciler)
        assert patch is not None  # seamless heuristic fallback!
    assert coord.circuit_open is True
    assert calls["coord"] == 3

    # 4th call bypasses LLM completely (circuit_open=True) and still returns heuristic patch!
    patch4 = await coord.propose_patch(pkt, reconciler)
    assert patch4 is not None
    assert calls["coord"] == 3

    # Verify all 4 presets build valid DAGs and red_science/automation plate budgets cover power+science
    for preset_name in ("smelting", "steam_power", "red_science", "automation"):
        nodes = mod.build_initial_swarm_nodes("test", preset=preset_name)
        r = MilestoneDagReconciler(nodes, goal="test")
        assert len(r.nodes) >= 4
        if preset_name in ("red_science", "automation"):
            assert r.get_node("M1_iron_smelt").done_rule.min_value >= 110
            assert r.get_node("M2_copper_smelt").done_rule.min_value >= 35
        if preset_name == "automation":
            assert "M5_research_automation" in r.nodes
            assert r.get_node("M5_research_automation").done_rule.kind == "research_complete"


@pytest.mark.unit
def test_lua_drill_ownership_strictness_robot_protection_and_batch_admin_block() -> None:
    lua, call_rpc = _create_pr9_lupa_harness()
    assert call_rpc({"req_id": "s1", "agent_id": "iron-1", "action": "spawn_agent", "params": {}})["ok"] is True
    assert call_rpc({"req_id": "s2", "agent_id": "copper-1", "action": "spawn_agent", "params": {}})["ok"] is True

    # 1. Human-placed stone-furnace -> refused by trigger_drill (ENTITY_NOT_FOUND)
    lua.execute(
        """
        local hf = game.surfaces["nauvis"].create_entity({
          name = "stone-furnace", type = "furnace", position = { x = 1, y = 1 }, force = "player",
        })
        _G._registered_events[defines.events.on_built_entity]({ entity = hf, player_index = 1 })

        -- 2. Human construction-robot-built stone-furnace (no player_index, no pending_build_agent_id) -> protected!
        local rf = game.surfaces["nauvis"].create_entity({
          name = "stone-furnace", type = "furnace", position = { x = 2, y = 1 }, force = "player",
        })
        _G._robot_furnace_unit = rf.unit_number
        _G._registered_events[defines.events.on_robot_built_entity]({ entity = rf })

        -- 3. Unowned player-force stone-furnace -> refused (no best_any fallback!)
        game.surfaces["nauvis"].create_entity({
          name = "stone-furnace", type = "furnace", position = { x = 3, y = 1 }, force = "player",
        })
        """
    )
    robot_unit = int(lua.globals()._robot_furnace_unit)
    assert lua.eval(f"storage.human_entities[{robot_unit}] == true") is True

    # Robot-built human structure is also protected against bot pick_up_entity
    pickup_robot = call_rpc(
        {
            "req_id": "pr1",
            "agent_id": "iron-1",
            "action": "pick_up_entity",
            "params": {"unit_number": robot_unit},
        }
    )
    assert pickup_robot["ok"] is False
    assert pickup_robot["error"]["code"] == "HUMAN_OWNED_ENTITY"

    # trigger_drill with no eligible agent-owned furnace returns ENTITY_NOT_FOUND
    drill_none = call_rpc({"req_id": "d0", "action": "trigger_drill", "params": {"kind": "furnace_loss"}})
    assert drill_none["ok"] is False
    assert drill_none["error"]["code"] == "ENTITY_NOT_FOUND"

    # 4. Place a stone-furnace owned by iron-1 -> trigger_drill for copper-1 must return ENTITY_NOT_FOUND!
    placed_iron = call_rpc(
        {
            "req_id": "pi1",
            "agent_id": "iron-1",
            "action": "place_entity",
            "params": {"name": "stone-furnace", "x": 4.0, "y": 0.0, "direction": "north"},
        }
    )
    assert placed_iron["ok"] is True

    drill_wrong = call_rpc(
        {
            "req_id": "dw1",
            "action": "trigger_drill",
            "params": {"kind": "furnace_loss", "agent_id": "copper-1"},
        }
    )
    assert drill_wrong["ok"] is False
    assert drill_wrong["error"]["code"] == "ENTITY_NOT_FOUND"

    # trigger_drill for iron-1 destroys iron-1's furnace cleanly
    drill_right = call_rpc(
        {
            "req_id": "dr1",
            "action": "trigger_drill",
            "params": {"kind": "furnace_loss", "agent_id": "iron-1"},
        }
    )
    assert drill_right["ok"] is True
    assert drill_right["data"]["unit_number"] == placed_iron["data"]["unit_number"]

    # 5. Lua handle_batch rejects admin RPCs (save_checkpoint, trigger_drill, batch)
    for forbidden in ("save_checkpoint", "trigger_drill", "batch"):
        batch_res = call_rpc(
            {
                "req_id": f"b-{forbidden}",
                "action": "batch",
                "params": {"ops": [{"agent_id": "iron-1", "action": forbidden, "params": {}}]},
            }
        )
        assert batch_res["ok"] is False
        assert batch_res["error"]["code"] == "INVALID_PARAMS"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_agent_429_circuit_breaker_llm_frozen_and_budget_rpm_guards() -> None:
    mod = _load_gemini_swarm_module()
    clock = _ManualClock(1000.0)
    telemetry_log: list[dict[str, Any]] = []
    llm_summary_state = {"total_est_cost_usd": 0.0, "calls_last_minute": 0}

    class _WorkerStubClient:
        async def get_state(self, _aid: str) -> dict[str, Any]:
            return {"position": {"x": 0.0, "y": 0.0}, "inventory": {}, "paused": False}

        async def record_llm_call(self, rec: dict[str, Any]) -> dict[str, Any]:
            telemetry_log.append(rec)
            return rec

        async def get_llm_summary(self) -> dict[str, Any]:
            return dict(llm_summary_state)

        async def set_thought(self, _aid: str, _thought: str) -> dict[str, Any]:
            return {"ok": True}

    node = MilestoneNode(id="M1_iron_smelt", title="Smelt iron", zone="iron-patch")
    stub = _WorkerStubClient()

    # 1. llm_frozen bypasses step_fn completely
    calls = {"n": 0}

    async def _ok_step(_sys: str, _win: list[dict[str, Any]]) -> dict[str, Any]:
        calls["n"] += 1
        return {"tool": None, "thought": "thinking"}

    worker = mod.GeminiWorkerAgent(
        "iron-1",
        "smelter",
        stub,
        step_fn=_ok_step,
        error_backoff_s=0.0,
        clock=clock,
    )
    frozen_res = await worker.execute_turn(node, llm_frozen=True)
    assert frozen_res["ok"] is True
    assert frozen_res["fallback"] is True
    assert frozen_res["reason"] == "llm_frozen"
    assert calls["n"] == 0

    # 2. budget_cap_usd enforcement skips LLM when summary cost >= cap
    llm_summary_state["total_est_cost_usd"] = 5.0
    budget_res = await worker.execute_turn(node, budget_cap_usd=5.0, max_rpm=30)
    assert budget_res["fallback"] is True
    assert "budget_cap_exceeded" in budget_res["reason"]
    assert calls["n"] == 0

    # 3. max_rpm enforcement skips LLM when calls_last_minute >= max_rpm
    llm_summary_state["total_est_cost_usd"] = 0.0
    llm_summary_state["calls_last_minute"] = 5
    rpm_res = await worker.execute_turn(node, budget_cap_usd=5.0, max_rpm=5)
    assert rpm_res["fallback"] is True
    assert "max_rpm_exceeded" in rpm_res["reason"]
    assert calls["n"] == 0

    # Also verify local rolling 60s RPM counter triggers without broker summary
    llm_summary_state["calls_last_minute"] = 0
    r1 = await worker.execute_turn(node, budget_cap_usd=5.0, max_rpm=2)
    r2 = await worker.execute_turn(node, budget_cap_usd=5.0, max_rpm=2)
    r3 = await worker.execute_turn(node, budget_cap_usd=5.0, max_rpm=2)
    assert r1["ok"] is True and not r1.get("fallback")
    assert r2["ok"] is True and not r2.get("fallback")
    assert r3["fallback"] is True and "max_rpm_exceeded" in r3["reason"]
    assert calls["n"] == 2

    # 4. 3 consecutive 429 errors trip GeminiWorkerAgent.circuit_open
    rate_calls = {"n": 0}

    async def _step_429(_sys: str, _win: list[dict[str, Any]]) -> dict[str, Any]:
        rate_calls["n"] += 1
        raise RuntimeError("429 RESOURCE_EXHAUSTED: quota exceeded")

    worker_429 = mod.GeminiWorkerAgent(
        "copper-1",
        "smelter",
        stub,
        step_fn=_step_429,
        error_backoff_s=0.0,
        clock=clock,
    )
    for _ in range(3):
        err_res = await worker_429.execute_turn(node)
        assert err_res["ok"] is False
        assert err_res["code"] == "RATE_LIMITED"
    assert worker_429.circuit_open is True
    assert rate_calls["n"] == 3

    # 4th call bypasses LLM completely
    bypass_res = await worker_429.execute_turn(node)
    assert bypass_res["ok"] is True
    assert bypass_res["fallback"] is True
    assert bypass_res["reason"] == "rate_limit_circuit_open"
    assert rate_calls["n"] == 3


@pytest.mark.unit
@pytest.mark.asyncio
async def test_concurrent_upsert_run_metadata_preserves_disjoint_fields(tmp_path: pathlib.Path) -> None:
    import asyncio
    from factorio_bridge.models import RunMetadataRequest

    run_logger = RunLogger(tmp_path / "runs", run_id="concurrent-run")
    store = SqliteEventStore(tmp_path / "events.db", run_id_provider=lambda: run_logger.run_id)
    rcon = _ControlPlaneFakeRcon()
    broker = FactorioBroker(rcon, run_logger, event_sinks=[store])  # type: ignore[arg-type]
    try:
        await asyncio.gather(
            broker.upsert_run_metadata("concurrent-run", RunMetadataRequest(checkpoint_name="ckpt_alpha")),
            broker.upsert_run_metadata("concurrent-run", RunMetadataRequest(notes="operator note", tags=["tag-a", "tag-b"])),
            broker.upsert_run_metadata("concurrent-run", RunMetadataRequest(goal="Reach automation", mode="heuristic")),
        )
        final_meta = await broker.get_run_metadata_async("concurrent-run")
        assert final_meta.checkpoint_name == "ckpt_alpha"
        assert final_meta.notes == "operator note"
        assert final_meta.tags == ["tag-a", "tag-b"]
        assert final_meta.goal == "Reach automation"
        assert final_meta.mode == "heuristic"
    finally:
        store.close()


@pytest.mark.unit
def test_dag_reset_node_respects_unmet_dependencies_and_tags_validation() -> None:
    from pydantic import ValidationError
    from factorio_bridge.models import RunMetadataRequest

    # 1. dag.reset_node keeps node in PENDING when upstream dependency is not DONE
    reconciler = MilestoneDagReconciler(
        [
            MilestoneNode(id="M0", status="RUNNING"),
            MilestoneNode(id="M1", depends_on=["M0"], status="DEGRADED", assigned_agent_id="iron-1"),
        ],
        goal="test",
    )
    res_pending = reconciler.reset_node("M1")
    assert res_pending.status == "PENDING"
    assert res_pending.assigned_agent_id is None

    # Once M0 is DONE, resetting M1 transitions it to READY
    reconciler.nodes["M0"].status = "DONE"
    reconciler.nodes["M1"].status = "DEGRADED"
    res_ready = reconciler.reset_node("M1")
    assert res_ready.status == "READY"

    # 2. RunMetadataRequest.tags bounds validation
    ok_req = RunMetadataRequest(tags=["  pr9 ", "steam_power"])
    assert ok_req.tags == ["pr9", "steam_power"]

    with pytest.raises(ValidationError):
        RunMetadataRequest(tags=[f"t{i}" for i in range(21)])

    with pytest.raises(ValidationError):
        RunMetadataRequest(tags=["   "])

    with pytest.raises(ValidationError):
        RunMetadataRequest(tags=["x" * 65])


@pytest.mark.unit
def test_lua_overlapping_character_pathing_and_scan_water_edges_perimeter() -> None:
    lua, call_rpc = _create_pr9_lupa_harness()
    assert call_rpc({"req_id": "s1", "agent_id": "iron-1", "action": "spawn_agent", "params": {"position": {"x": 2.1, "y": -33.1}}})["ok"] is True
    assert call_rpc({"req_id": "s2", "agent_id": "scout-1", "action": "spawn_agent", "params": {"position": {"x": 2.1, "y": -33.1}}})["ok"] is True

    # Instrument request_path & find_non_colliding_position to verify overlapping characters nudge start_pos
    lua.execute(
        """
        _G._last_path_req = nil
        local surf = game.surfaces["nauvis"]
        surf.find_non_colliding_position = function(_name, pos, _radius, _precision)
          return { x = pos.x + 0.5, y = pos.y }
        end
        surf.request_path = function(spec)
          _G._last_path_req = spec
          return 42
        end
        """
    )
    mv = call_rpc(
        {
            "req_id": "m1",
            "agent_id": "iron-1",
            "action": "move_to",
            "params": {"x": 25.5, "y": -47.5, "radius": 3.5},
        }
    )
    assert mv["ok"] is True
    # Because scout-1 overlaps iron-1 at (2.1, -33.1), request_path must use the non-overlapping start (2.6, -33.1)
    assert round(float(lua.eval("_G._last_path_req.start.x")), 2) == 2.6
    assert round(float(lua.eval("_G._last_path_req.start.y")), 2) == -33.1

    # Perimeter water check: tile at y=5 is land (can_place facing south), y=6 is water in water_set,
    # and y=4 is water OUTSIDE find_tiles_filtered result but returned by surface.get_tile!
    lua.execute(
        """
        _G._water_tiles = {
          { valid = true, name = "water", position = { x = 0, y = 6 } },
        }
        local surf = game.surfaces["nauvis"]
        surf.get_tile = function(tx, ty)
          if tx == 0 and (ty == 6 or ty == 4) then
            return { valid = true, name = "water" }
          end
          return { valid = true, name = "grass-1" }
        end
        surf.can_place_entity = function(spec)
          if spec.name == "offshore-pump" and math.floor(spec.position.x) == 0 and math.floor(spec.position.y) == 5 then
            return spec.direction == defines.direction.south
          end
          return false
        end
        """
    )
    res = call_rpc(
        {
            "req_id": "wp1",
            "agent_id": "scout-1",
            "action": "scan_water_edges",
            "params": {"radius": 10, "x": 0, "y": 5, "limit": 4},
        }
    )
    assert res["ok"] is True
    # Facing south (dy=+1 is water y=6), minus side (y=4) is ALSO water via get_tile, so it must NOT crash
    # and if minus is land it outputs north; let's verify get_tile was consulted without error
    assert len(res["data"]["placements"]) == 1


@pytest.mark.unit
def test_stuck_bot_watchdog_catches_rapid_retry_loops_and_consecutive_failures() -> None:
    mod = _load_gemini_swarm_module()
    clock = _ManualClock(500.0)
    watchdog = mod._StuckBotWatchdog(stuck_timeout_s=20.0, max_consecutive_failures=4, clock=clock)

    # Rapid fail-retry loop: task_id churns every second at progress=0.0 with zero movement/inventory change!
    for idx in range(5):
        agent_snap = [
            {
                "id": "iron-1",
                "paused": False,
                "position": {"x": 2.1, "y": -33.1},
                "inventory": {"stone": 10},
                "active_task": {"task_id": f"iron-1-t{idx}", "kind": "walking", "status": "running", "progress": 0.0},
                "stats": {"mined": 10, "crafted": 0, "placed": 0},
            }
        ]
        stuck = watchdog.check_agents(agent_snap, {"iron-1"})
        if idx < 4:
            assert stuck == []
            clock.advance(5.5)
        else:
            assert stuck == ["iron-1"]

    # Also triggers immediately when record_failure reaches max_consecutive_failures
    for _ in range(4):
        watchdog.record_failure("iron-1")
    stuck_fail = watchdog.check_agents(
        [
            {
                "id": "iron-1",
                "paused": False,
                "position": {"x": 2.1, "y": -33.1},
                "inventory": {"stone": 10},
                "active_task": {"kind": "idle", "status": "idle"},
                "stats": {"mined": 10, "crafted": 0, "placed": 0},
            }
        ],
        {"iron-1"},
    )
    assert stuck_fail == ["iron-1"]
