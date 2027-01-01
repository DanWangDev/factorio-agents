"""PR-11 unit tests: LuaGui mission overlay, script-craft trigger techs, scan_buildable_area, perimeter tiles, and map_seed."""

from __future__ import annotations

import json
import pathlib
from typing import Any

import pytest

from factorio_bridge.broker import FactorioBroker, RunLogger
from factorio_bridge.dag import DagSnapshot, DoneRule, MilestoneNode, RuntimeBlocker
from factorio_bridge.models import RpcResponse

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MOD_DIR = REPO_ROOT / "mod" / "agent_bridge"


def _create_pr11_lupa_harness() -> Any:
    """Load real mod/agent_bridge/control.lua with mock LuaGui, trigger technologies, and tile/entity maps."""
    lupa = pytest.importorskip("lupa")
    lua = lupa.LuaRuntime(unpack_returned_tuples=True)
    mod_path = str(MOD_DIR).replace("\\", "/")
    lua.execute(
        f"""
        package.path = "{mod_path}/?.lua;" .. package.path

        local function make_gui_node(spec)
          local node = {{
            valid = true,
            type = spec.type or "flow",
            name = spec.name or "",
            caption = spec.caption or "",
            tooltip = spec.tooltip or "",
            style = {{}},
            tags = spec.tags or {{}},
            _children = {{}},
            _parent = nil,
          }}
          function node.add(child_spec)
            local child = make_gui_node(child_spec)
            child._parent = node
            if child.name ~= "" then
              node[child.name] = child
            end
            node._children[#node._children + 1] = child
            return child
          end
          function node.destroy()
            node.valid = false
            if node._parent and node.name ~= "" then
              node._parent[node.name] = nil
            end
          end
          return node
        end

        _G._button_flows = {{}}
        package.preload["mod-gui"] = function()
          return {{
            button_style = "mod_gui_button",
            get_button_flow = function(player)
              local idx = player.index
              if not _G._button_flows[idx] then
                _G._button_flows[idx] = make_gui_node({{ type = "flow", name = "mod_gui_button_flow" }})
              end
              return _G._button_flows[idx]
            end,
          }}
        end

        storage = {{}}
        _G._registered_commands = {{}}
        _G._registered_events = {{}}
        _G._rcon_outputs = {{}}
        _G._entities = {{}}
        _G._water_tiles = {{}}
        _G._next_unit_number = 300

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
            local obj = {{ valid = true, text = spec.text, visible = spec.visible }}
            function obj.destroy() obj.valid = false end
            return obj
          end,
          draw_line = function(spec)
            local obj = {{ valid = true, visible = spec.visible }}
            function obj.destroy() obj.valid = false end
            return obj
          end,
          draw_rectangle = function(spec)
            local obj = {{ valid = true, visible = spec.visible }}
            function obj.destroy() obj.valid = false end
            return obj
          end,
        }}

        prototypes = {{
          recipe = {{
            ["lab"] = {{
              name = "lab",
              categories = {{ "crafting" }},
              energy = 0.05,
              ingredients = {{ {{ name = "iron-plate", amount = 2 }} }},
              products = {{ {{ name = "lab", amount = 1 }} }},
            }},
          }},
          entity = {{}},
          item = {{ ["iron-plate"] = {{ name = "iron-plate" }}, ["lab"] = {{ name = "lab" }} }},
          fluid = {{}},
          virtual_signal = {{}},
        }}

        local function make_inventory(initial)
          local contents = {{}}
          for k, v in pairs(initial or {{}}) do contents[k] = v end
          return {{
            valid = true,
            get_contents = function()
              local arr = {{}}
              for name, count in pairs(contents) do
                if count > 0 then arr[#arr + 1] = {{ name = name, count = count }} end
              end
              return arr
            end,
            get_item_count = function(name)
              if name == nil then
                local total = 0
                for _, c in pairs(contents) do total = total + c end
                return total
              end
              return contents[name] or 0
            end,
            insert = function(stack)
              contents[stack.name] = (contents[stack.name] or 0) + (stack.count or 1)
              return stack.count or 1
            end,
            remove = function(stack)
              local have = contents[stack.name] or 0
              local take = math.min(have, stack.count or 1)
              contents[stack.name] = have - take
              if contents[stack.name] <= 0 then contents[stack.name] = nil end
              return take
            end,
          }}
        end

        local tech_steam = {{ name = "steam-power", enabled = true, researched = false, prerequisites = {{}}, prototype = {{}} }}
        local tech_elec = {{ name = "electronics", enabled = true, researched = false, prerequisites = {{}}, prototype = {{}} }}
        local tech_red = {{
          name = "automation-science-pack",
          enabled = true,
          researched = false,
          prerequisites = {{ ["steam-power"] = tech_steam, ["electronics"] = tech_elec }},
          prototype = {{
            research_trigger = {{ type = "craft-item", item = {{ name = "lab" }}, count = 1 }},
          }},
        }}

        local prod_flow = {{ on_flow = function() end, input_counts = {{}}, get_flow_count = function() return 0 end }}

        local player_force = {{
          name = "player",
          recipes = {{
            ["lab"] = {{
              name = "lab",
              enabled = true,
              categories = {{ "crafting" }},
              energy = 0.05,
              ingredients = {{ {{ name = "iron-plate", amount = 2 }} }},
              products = {{ {{ name = "lab", amount = 1 }} }},
            }},
          }},
          technologies = {{
            ["steam-power"] = tech_steam,
            ["electronics"] = tech_elec,
            ["automation-science-pack"] = tech_red,
          }},
          current_research = nil,
          research_progress = 0,
          chart = function() end,
          get_item_production_statistics = function() return prod_flow end,
        }}

        -- Mock water strip at x = -11 (so x = -10.5 facing west has water at -11 and land east)
        for ty = -5, 5 do
          _G._water_tiles["-11:" .. tostring(ty)] = "water"
        end
        -- Mock ore patch [10..14, 10..14] and one tree at (2, 2) and one cliff at (-2, -2)
        for rx = 10, 14 do
          for ry = 10, 14 do
            _G._entities[#_G._entities + 1] = {{
              valid = true,
              name = "iron-ore",
              type = "resource",
              amount = 500,
              force = {{ name = "neutral" }},
              position = {{ x = rx + 0.5, y = ry + 0.5 }},
              bounding_box = {{ left_top = {{ x = rx, y = ry }}, right_bottom = {{ x = rx + 1, y = ry + 1 }} }},
            }}
          end
        end
        _G._entities[#_G._entities + 1] = {{
          valid = true,
          name = "tree-01",
          type = "tree",
          force = {{ name = "neutral" }},
          position = {{ x = 2.5, y = 2.5 }},
          bounding_box = {{ left_top = {{ x = 2, y = 2 }}, right_bottom = {{ x = 3, y = 3 }} }},
        }}
        _G._entities[#_G._entities + 1] = {{
          valid = true,
          name = "cliff",
          type = "cliff",
          force = {{ name = "neutral" }},
          position = {{ x = -2.5, y = -2.5 }},
          bounding_box = {{ left_top = {{ x = -3, y = -3 }}, right_bottom = {{ x = -2, y = -2 }} }},
        }}
        _G._entities[#_G._entities + 1] = {{
          valid = true,
          name = "big-rock",
          type = "simple-entity",
          force = {{ name = "neutral" }},
          position = {{ x = 6.5, y = -6.5 }},
          prototype = {{
            collision_box = {{ left_top = {{ x = -1.0, y = -1.0 }}, right_bottom = {{ x = 1.0, y = 1.0 }} }},
          }},
          bounding_box = {{ left_top = {{ x = 5.5, y = -7.5 }}, right_bottom = {{ x = 7.5, y = -5.5 }} }},
        }}

        local function is_water(tx, ty)
          return _G._water_tiles[tostring(tx) .. ":" .. tostring(ty)] ~= nil
        end

        local surface
        surface = {{
          name = "nauvis",
          map_gen_settings = {{ seed = 424242 }},
          find_non_colliding_position = function(_name, pos) return {{ x = pos.x, y = pos.y }} end,
          create_entity = function(spec)
            _G._next_unit_number = _G._next_unit_number + 1
            local inv = make_inventory({{ ["iron-plate"] = 10 }})
            local ent = {{
              valid = true,
              unit_number = _G._next_unit_number,
              name = spec.name,
              type = spec.name == "character" and "character" or "entity",
              position = {{ x = spec.position.x, y = spec.position.y }},
              force = player_force,
              surface = nil,
              prototype = {{ crafting_categories = {{ crafting = true }} }},
              health = 250,
              max_health = 250,
              crafting_queue_size = 0,
              crafting_queue = {{}},
              walking_state = {{ walking = false }},
              mining_state = {{ mining = false }},
              begin_crafting = function() return 0 end, -- forces script craft fallback!
              get_main_inventory = function() return inv end,
              get_inventory = function() return inv end,
              destroy = function(self) self.valid = false end,
            }}
            ent.surface = surface
            _G._entities[#_G._entities + 1] = ent
            return ent
          end,
          get_tile = function(tx, ty)
            local key = tostring(math.floor(tx)) .. ":" .. tostring(math.floor(ty))
            return {{ valid = true, name = _G._water_tiles[key] or "grass-1", position = {{ x = math.floor(tx), y = math.floor(ty) }} }}
          end,
          find_tiles_filtered = function(filter)
            local out = {{}}
            local a = filter.area
            local x1, y1 = math.floor(a[1][1]), math.floor(a[1][2])
            local x2, y2 = math.floor(a[2][1]), math.floor(a[2][2])
            local wanted = {{}}
            for _, n in ipairs(filter.name or {{}}) do wanted[n] = true end
            for tx = x1, x2 do
              for ty = y1, y2 do
                local tname = _G._water_tiles[tostring(tx) .. ":" .. tostring(ty)]
                if tname and wanted[tname] then
                  out[#out + 1] = {{ valid = true, name = tname, position = {{ x = tx, y = ty }} }}
                end
              end
            end
            return out
          end,
          find_entities_filtered = function(filter)
            local out = {{}}
            local area = filter.area
            local pos = filter.position
            local rad = filter.radius
            local type_set = nil
            if type(filter.type) == "string" then
              type_set = {{ [filter.type] = true }}
            elseif type(filter.type) == "table" then
              type_set = {{}}
              for _, t in ipairs(filter.type) do type_set[t] = true end
            end
            for _, e in ipairs(_G._entities) do
              if e.valid then
                local ok = true
                if type_set and not type_set[e.type] then ok = false end
                if filter.name and e.name ~= filter.name then ok = false end
                if ok and area then
                  if e.position.x < area[1][1] or e.position.x > area[2][1] or e.position.y < area[1][2] or e.position.y > area[2][2] then
                    ok = false
                  end
                end
                if ok and pos and rad then
                  local dx, dy = e.position.x - pos.x, e.position.y - pos.y
                  if (dx * dx + dy * dy) > (rad * rad) then ok = false end
                end
                if ok then out[#out + 1] = e end
              end
            end
            return out
          end,
          can_place_entity = function(spec)
            local tx = math.floor(spec.position.x)
            local ty = math.floor(spec.position.y)
            if spec.name == "offshore-pump" then
              -- Valid on land tile x = -10 facing west (water at -11)
              return (tx == -10 and ty >= -4 and ty <= 4 and spec.direction == defines.direction.west)
            end
            if is_water(tx, ty) then return false end
            for _, e in ipairs(_G._entities) do
              if e.valid and (e.type == "cliff" or e.type == "resource") then
                if math.abs(e.position.x - spec.position.x) < 1.0 and math.abs(e.position.y - spec.position.y) < 1.0 then
                  return false
                end
              end
            end
            return true
          end,
        }}

        local spectator_player = {{
          index = 1,
          valid = true,
          connected = true,
          force = player_force,
          surface = surface,
          gui = {{ left = make_gui_node({{ type = "flow", name = "left" }}) }},
        }}

        game = {{
          tick = 100,
          surfaces = {{ nauvis = surface }},
          forces = {{ player = player_force }},
          players = {{ [1] = spectator_player }},
          get_player = function(idx) return spectator_player.index == idx and spectator_player or nil end,
          connected_players = {{ spectator_player }},
          print = function() end,
          speed = 1.0,
        }}

        _G._set_prereqs_researched = function(val)
          tech_steam.researched = val
          tech_elec.researched = val
        end
        _G._is_red_science_researched = function()
          return tech_red.researched == true
        end
        _G._spectator_player = spectator_player

        require("control")
        _G._on_init()
        """
    )

    def _py_json_encode(obj: Any) -> str:
        return json.dumps(obj)

    def _py_json_decode(raw: str) -> Any:
        val = json.loads(raw)

        def to_lua(item: Any) -> Any:
            if isinstance(item, dict):
                return lua.table_from({k: to_lua(v) for k, v in item.items()})
            if isinstance(item, list):
                return lua.table_from([to_lua(v) for v in item])
            return item

        return to_lua(val)

    lua.globals().helpers.table_to_json = lambda tbl: _py_json_encode(_lua_to_py(tbl))
    lua.globals().helpers.json_to_table = _py_json_decode
    return lua


def _lua_to_py(val: Any) -> Any:
    if hasattr(val, "items"):
        items = list(val.items())
        if not items:
            return {}
        keys = [k for k, _ in items]
        if all(isinstance(k, int) for k in keys) and keys == list(range(1, len(keys) + 1)):
            return [_lua_to_py(v) for _, v in items]
        return {str(k): _lua_to_py(v) for k, v in items}
    return val


def _call_rpc(lua: Any, action: str, agent_id: str | None = None, params: dict[str, Any] | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {"request_id": f"r-{action}", "action": action, "params": params or {}}
    if agent_id is not None:
        payload["agent_id"] = agent_id
    before = len(lua.globals()._rcon_outputs)
    lua.globals()._registered_commands["agent_rpc"](lua.table_from({"parameter": json.dumps(payload)}))
    outputs = lua.globals()._rcon_outputs
    assert len(outputs) > before
    return json.loads(outputs[len(outputs)])


@pytest.mark.unit
def test_lua_mission_overlay_gui_toggle_chip_and_batch_rejection() -> None:
    lua = _create_pr11_lupa_harness()
    # Spawn one agent so roster & toggle chip count = 1
    assert _call_rpc(lua, "spawn_agent", "iron-1", {"starter_kit": "empty"})["ok"] is True

    # Trigger player join so toggle chip is created
    join_fn = lua.globals()._registered_events[lua.globals().defines.events.on_player_joined_game]
    join_fn(lua.table_from({"player_index": 1}))

    # Sync mission overlay with a DEGRADED node & active blocker
    sync_resp = _call_rpc(
        lua,
        "sync_mission_overlay",
        params={
            "goal": "Automate Red and Green Science",
            "preset": "green_science",
            "mode": "gemini",
            "llm_frozen": False,
            "runner_state": "running",
            "dag_version": 3,
            "done_count": 2,
            "total_count": 6,
            "degraded_count": 1,
            "blocked_count": 0,
            "active_blocker": "M1_iron_smelt: stone-furnace destroyed",
            "nodes": [
                {"id": "M0_recon", "title": "Recon", "status": "DONE"},
                {"id": "M1_iron_smelt", "title": "Iron Smelt", "status": "DEGRADED", "agent_id": "iron-1"},
            ],
        },
    )
    assert sync_resp["ok"] is True
    assert sync_resp["data"]["has_mission_overlay"] is True
    assert sync_resp["data"]["mission_node_count"] == 2

    # Check toggle chip displays degraded warning
    btn = lua.globals()._button_flows[1]["agent_bridge_toggle_btn"]
    assert "! 1 DEGRADED" in btn.caption
    assert "Automate Red and Green Science" in btn.tooltip

    # Click toggle chip to open spectator sidebar and inspect mission card + blocker banner
    click_fn = lua.globals()._registered_events[lua.globals().defines.events.on_gui_click]
    click_fn(lua.table_from({"player_index": 1, "element": btn}))
    sidebar = lua.globals()._spectator_player.gui.left["agent_bridge_sidebar"]
    assert sidebar is not None and sidebar.valid is True
    card = sidebar["agent_bridge_mission_card"]
    assert card is not None
    assert "GREEN_SCIENCE" in card["agent_bridge_mission_header"].caption
    assert "DAG v3 (2/6)" in card["agent_bridge_mission_header"].caption
    assert "Automate Red and Green Science" in card["agent_bridge_mission_goal"].caption
    assert "DEGRADED" in card["agent_bridge_blocker_banner"].caption
    assert "stone-furnace destroyed" in card["agent_bridge_blocker_banner"].caption
    assert card["agent_bridge_mission_nodes"]["agent_bridge_mission_node_1"].style.maximal_width == 288

    # check_overlays reports mission overlay metadata
    ov = _call_rpc(lua, "check_overlays")["data"]
    assert ov["has_mission_overlay"] is True
    assert ov["mission_node_count"] == 2

    # sync_mission_overlay MUST be rejected inside handle_batch (gameplay allowlist)
    batch_resp = _call_rpc(
        lua,
        "batch",
        params={"ops": [{"agent_id": "iron-1", "action": "sync_mission_overlay", "params": {"goal": "hack"}}]},
    )
    assert batch_resp["ok"] is False
    assert batch_resp["error"]["code"] == "INVALID_PARAMS"


@pytest.mark.unit
def test_lua_script_craft_unlocks_craft_item_research_trigger_respecting_prereqs() -> None:
    lua = _create_pr11_lupa_harness()
    assert _call_rpc(lua, "spawn_agent", "sci-1", {"starter_kit": "empty"})["ok"] is True

    # Prereqs NOT researched yet -> crafting lab must NOT unlock automation-science-pack
    lua.globals()._set_prereqs_researched(False)
    r1 = _call_rpc(lua, "craft_item", "sci-1", {"recipe": "lab", "count": 1})
    assert r1["ok"] is True
    on_tick = lua.globals()._registered_events[lua.globals().defines.events.on_tick]
    for t in range(101, 130):
        lua.globals().game.tick = t
        on_tick(lua.table_from({"tick": t}))
    assert lua.globals()._is_red_science_researched() is False

    # Now prereqs steam-power + electronics ARE researched -> crafting lab MUST unlock automation-science-pack!
    lua.globals()._set_prereqs_researched(True)
    r2 = _call_rpc(lua, "craft_item", "sci-1", {"recipe": "lab", "count": 1})
    assert r2["ok"] is True
    for t in range(131, 165):
        lua.globals().game.tick = t
        on_tick(lua.table_from({"tick": t}))
    assert lua.globals()._is_red_science_researched() is True
    assert lua.eval('storage.script_craft_triggers["player"]["automation-science-pack"]') is None


@pytest.mark.unit
def test_lua_scan_buildable_area_perimeter_tiles_water_inland_and_map_seed() -> None:
    lua = _create_pr11_lupa_harness()
    assert _call_rpc(lua, "spawn_agent", "scout-1", {"starter_kit": "empty"})["ok"] is True

    # map_seed exposed in both get_telemetry and ping
    tel = _call_rpc(lua, "get_telemetry")["data"]
    assert tel["map_seed"] == 424242
    ping = _call_rpc(lua, "ping")["data"]
    assert ping["map_seed"] == 424242

    # scan_resources returns off-ore perimeter_clear_tiles
    res = _call_rpc(lua, "scan_resources", "scout-1", {"radius": 32, "resource": "iron-ore"})["data"]
    assert len(res["patches"]) == 1
    patch = res["patches"][0]
    assert len(patch["perimeter_clear_tiles"]) > 0
    for pt in patch["perimeter_clear_tiles"]:
        # Must sit strictly outside the [10..14, 10..14] ore patch
        assert not (10.0 <= pt["x"] <= 15.0 and 10.0 <= pt["y"] <= 15.0)

    # scan_water_edges returns inland_dir="east" & inland_clear_depth > 0
    we = _call_rpc(lua, "scan_water_edges", "scout-1", {"radius": 24, "limit": 4})["data"]
    assert len(we["placements"]) > 0
    first = we["placements"][0]
    assert first["direction"] == "west"
    assert first["inland_dir"] == "east"
    assert first["inland_clear_depth"] >= 1

    # scan_buildable_area avoids water (-11), cliff (-2.5,-2.5), and iron-ore ([10..14,10..14]), and counts trees
    ba = _call_rpc(
        lua,
        "scan_buildable_area",
        "scout-1",
        {"radius": 24, "width": 6, "height": 6, "avoid_resources": True, "max_results": 6},
    )["data"]
    assert ba["width"] == 6
    assert ba["height"] == 6
    assert len(ba["candidates"]) > 0
    for parcel in ba["candidates"]:
        lt = parcel["area"]["left_top"]
        rb = parcel["area"]["right_bottom"]
        # Cannot cover water column x = -11
        assert rb["x"] <= -11 or lt["x"] >= -10
        # Cannot cover cliff at (-2.5, -2.5)
        assert rb["x"] <= -3 or lt["x"] >= -2 or rb["y"] <= -3 or lt["y"] >= -2
        # Cannot cover neutral boulder (big-rock) spanning [5..8, -8..-5]
        assert rb["x"] <= 5 or lt["x"] >= 8 or rb["y"] <= -8 or lt["y"] >= -5
        # Cannot overlap iron-ore [10..15, 10..15]
        assert rb["x"] <= 10 or lt["x"] >= 15 or rb["y"] <= 10 or lt["y"] >= 15
        assert isinstance(parcel["tree_count"], int)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_broker_dag_degraded_pushes_mission_overlay_and_reset_clears(tmp_path: pathlib.Path) -> None:
    recorded_rpcs: list[tuple[str, dict[str, Any]]] = []

    class _FakeRcon:
        is_connected = True
        last_map_seed = 424242

        async def connect(self) -> None:
            pass

        async def close(self) -> None:
            pass

        async def verify_mod_and_dlc(self) -> tuple[dict[str, str], str, int]:
            return ({"base": "2.1.28", "agent_bridge": "0.1.0"}, "2.1.28", 10)

        async def send_rpc(
            self,
            action: str,
            *,
            agent_id: str | None = None,
            params: dict[str, Any] | None = None,
            priority: int = 1,
        ) -> RpcResponse:
            del agent_id, priority
            recorded_rpcs.append((action, dict(params or {})))
            if action == "list_agents":
                return RpcResponse(ok=True, request_id="r", tick=10, data={"agents": []})
            return RpcResponse(ok=True, request_id="r", tick=10, data={"ok": True})

    broker = FactorioBroker(_FakeRcon(), RunLogger(tmp_path / "runs"))  # type: ignore[arg-type]
    await broker.start(start_poller=False)

    snap = DagSnapshot(
        goal="Red + Green Science",
        preset="green_science",
        mode="gemini",
        dag_version=2,
        tick=250,
        nodes=[
            MilestoneNode(
                id="M1_iron",
                title="Iron Smelt",
                status="DEGRADED",
                assigned_agent_id="iron-1",
                degraded_reason="Furnace lost",
                blocker=RuntimeBlocker(code="ENTITY_LOST", message="Furnace lost at (20,20)", agent_id="iron-1"),
                done_rule=DoneRule(kind="owned_entities", entity_names=["stone-furnace"], min_value=2),
            )
        ],
        status_counts={"DEGRADED": 1},
    )
    await broker.publish_dag_snapshot(snap)
    mission_pushes = [p for act, p in recorded_rpcs if act == "sync_mission_overlay"]
    assert len(mission_pushes) == 1
    assert mission_pushes[0]["degraded_count"] == 1
    assert "Furnace lost at (20,20)" in mission_pushes[0]["active_blocker"]

    # Broker reset clears the mission overlay
    await broker.reset()
    mission_pushes_after = [p for act, p in recorded_rpcs if act == "sync_mission_overlay"]
    assert mission_pushes_after[-1] == {"clear": True}

    await broker.stop()
