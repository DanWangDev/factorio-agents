"""Unit tests for mod/agent_bridge/pathing.lua via Lupa."""

from __future__ import annotations

import pathlib
from typing import Any

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MOD_DIR = REPO_ROOT / "mod" / "agent_bridge"


def _create_pathing_lupa_harness() -> Any:
    """Load real mod/agent_bridge/pathing.lua with deterministic mocked surface, tile, and pathfinder state."""
    lupa = pytest.importorskip("lupa")
    lua = lupa.LuaRuntime(unpack_returned_tuples=True)
    mod_path = str(MOD_DIR).replace("\\", "/")
    lua.execute(
        f"""
        package.path = "{mod_path}/?.lua;" .. package.path

        _G._world_events = {{}}
        _G._overlay_calls = {{}}
        package.preload["overlay"] = function()
          return {{
            clear_agent_path = function(agent)
              _G._overlay_calls[#_G._overlay_calls + 1] = {{ op = "clear", agent_id = agent.agent_id }}
            end,
            update_agent_path = function(agent)
              _G._overlay_calls[#_G._overlay_calls + 1] = {{ op = "update", agent_id = agent.agent_id }}
            end,
          }}
        end
        package.preload["world_events"] = function()
          return {{
            push = function(kind, payload)
              _G._world_events[#_G._world_events + 1] = {{ kind = kind, payload = payload }}
            end,
          }}
        end

        defines = {{
          direction = {{ north = 0, east = 4, south = 8, west = 12 }},
        }}

        storage = {{
          agents = {{}},
          path_requests = {{}},
          path_retries = {{}},
          next_task_seq = 0,
        }}

        game = {{ tick = 100 }}

        _G._next_req_id = 0
        _G._path_requests_log = {{}}
        _G._water_tiles = {{}}
        _G._invalid_tiles = {{}}
        _G._error_tiles = {{}}
        _G._blocking_entities = {{}}
        _G._clear_pos_override = nil
        _G._teleports = {{}}

        local function tile_key(tx, ty)
          return tostring(tx) .. ":" .. tostring(ty)
        end

        local surface = {{
          get_tile = function(tx, ty)
            local key = tile_key(tx, ty)
            if _G._error_tiles[key] then
              error("simulated get_tile failure at " .. key)
            end
            if _G._invalid_tiles[key] then
              return {{ valid = false, collides_with = function() return false end }}
            end
            local is_water = _G._water_tiles[key] == true
            return {{
              valid = true,
              name = is_water and "water" or "grass-1",
              collides_with = function(layer)
                return is_water and layer == "player"
              end,
            }}
          end,
          find_entities_filtered = function(filter)
            local out = {{}}
            if filter.type == "character" then
              return out
            end
            local area = filter.area
            for _, ent in ipairs(_G._blocking_entities) do
              if ent.valid and area then
                local ex, ey = ent.position.x, ent.position.y
                local half = ent.half_size or 0.5
                if
                  (ex + half) >= area[1][1]
                  and (ex - half) <= area[2][1]
                  and (ey + half) >= area[1][2]
                  and (ey - half) <= area[2][2]
                then
                  out[#out + 1] = ent
                end
              end
            end
            return out
          end,
          find_non_colliding_position = function(_name, pos, _radius, _precision)
            if _G._clear_pos_override then
              return {{ x = _G._clear_pos_override.x, y = _G._clear_pos_override.y }}
            end
            return {{ x = pos.x, y = pos.y }}
          end,
          request_path = function(spec)
            _G._next_req_id = _G._next_req_id + 1
            local id = _G._next_req_id
            _G._path_requests_log[#_G._path_requests_log + 1] = {{
              id = id,
              start = {{ x = spec.start.x, y = spec.start.y }},
              goal = {{ x = spec.goal.x, y = spec.goal.y }},
              cache = spec.pathfind_flags.cache,
            }}
            return id
          end,
        }}

        _G._make_agent = function(agent_id, x, y)
          local char = {{
            valid = true,
            position = {{ x = x, y = y }},
            direction = defines.direction.east,
            character_running_speed = 0.15,
            surface = surface,
            force = {{ name = "player" }},
            prototype = {{
              collision_box = {{ left_top = {{ x = -0.2, y = -0.2 }}, right_bottom = {{ x = 0.2, y = 0.2 }} }},
              collision_mask = {{ layers = {{ player = true }} }},
            }},
          }}
          function char.teleport(pos)
            char.position = {{ x = pos.x, y = pos.y }}
            _G._teleports[#_G._teleports + 1] = {{ x = pos.x, y = pos.y }}
            return true
          end
          local agent = {{
            agent_id = agent_id,
            paused = false,
            entity = char,
            path_waypoints = {{}},
            active_task = {{ kind = "idle", status = "idle" }},
          }}
          storage.agents[agent_id] = agent
          return agent
        end

        _G._add_blocker = function(x, y, half_size)
          _G._blocking_entities[#_G._blocking_entities + 1] = {{
            valid = true,
            type = "furnace",
            position = {{ x = x, y = y }},
            half_size = half_size or 0.5,
            prototype = {{
              collision_mask = {{ layers = {{ player = true }} }},
            }},
          }}
        end

        _G.pathing = require("pathing")
        """
    )
    return lua


@pytest.mark.unit
def test_pathing_lua_escape_ticks_bounded_by_max_escape_ticks() -> None:
    lua = _create_pathing_lupa_harness()
    # Character starts corner-grazing a furnace spanning [-0.5..0.5, -0.5..0.5];
    # escape waypoint at (1.5, 0.0) is clear, while intermediate steps 0.15, 0.30, 0.45, 0.60 still overlap blocker.
    lua.execute(
        """
        _G._add_blocker(0.0, 0.0, 0.5)
        local agent = _G._make_agent("iron-1", 0.0, 0.0)
        agent.path_waypoints = {
          { x = 1.5, y = 0.0, is_escape = true },
          { x = 10.0, y = 0.0 },
        }
        agent.active_task = {
          task_id = "iron-1-t1",
          kind = "walking",
          status = "running",
          path_state = "walking",
          target = { x = 10.0, y = 0.0 },
          radius = 1.0,
          started_tick = 100,
          eta_tick = 200,
          initial_distance = 10.0,
          progress = 0.0,
          waypoint_index = 1,
          repaths = 0,
          escape_ticks_used = 0,
          last_repath_tick = 0,
          last_overlay_tick = 100,
        }
        """
    )

    # First 3 ticks (MAX_ESCAPE_TICKS = 3) are allowed to escape toward clear_start
    for idx in range(1, 4):
        tick = 100 + idx
        lua.globals().game.tick = tick
        lua.globals().pathing.on_tick(tick)
        assert lua.eval('storage.agents["iron-1"].active_task.escape_ticks_used') == idx
        assert lua.eval('storage.agents["iron-1"].active_task.path_state') == "walking"
    assert len(lua.globals()._teleports) == 3
    assert pytest.approx(lua.eval('storage.agents["iron-1"].entity.position.x'), abs=1e-6) == 0.45

    # 4th tick exceeds MAX_ESCAPE_TICKS -> escape DENIED, no 4th teleport, repath triggered!
    lua.globals().game.tick = 104
    lua.globals().pathing.on_tick(104)
    assert len(lua.globals()._teleports) == 3
    assert lua.eval('storage.agents["iron-1"].active_task.escape_ticks_used') == 3
    assert lua.eval('storage.agents["iron-1"].active_task.path_state') == "requesting"
    assert lua.eval('storage.agents["iron-1"].active_task.repaths') == 1


@pytest.mark.unit
def test_pathing_lua_fail_closed_water_invalid_tile_and_get_tile_error() -> None:
    for mode, tile_table in (
        ("water", "_water_tiles"),
        ("invalid", "_invalid_tiles"),
        ("error", "_error_tiles"),
    ):
        lua = _create_pathing_lupa_harness()
        # Agent starts grazing a furnace at (0.0, 0.0) on passable land tile (0, 0),
        # while the next step at x=1.05 lands in tile (1, 0) which is water / invalid / get_tile error!
        lua.execute(
            f"""
            _G._add_blocker(0.95, 0.0, 0.25)
            _G.{tile_table}["1:0"] = true
            local agent = _G._make_agent("scout-1", 0.95, 0.0)
            -- Direct check: is_step_blocked must fail CLOSED on tile (1, 0)
            _G._direct_blocked = _G.pathing.is_step_blocked(agent.entity, {{ x = 1.1, y = 0.0 }})

            agent.path_waypoints = {{
              {{ x = 2.5, y = 0.0, is_escape = true }},
              {{ x = 10.0, y = 0.0 }},
            }}
            agent.active_task = {{
              task_id = "scout-1-t1",
              kind = "walking",
              status = "running",
              path_state = "walking",
              target = {{ x = 10.0, y = 0.0 }},
              radius = 1.0,
              started_tick = 100,
              eta_tick = 200,
              initial_distance = 10.0,
              progress = 0.0,
              waypoint_index = 1,
              repaths = 0,
              escape_ticks_used = 0,
              last_repath_tick = 0,
              last_overlay_tick = 100,
            }}
            """
        )
        assert lua.globals()._direct_blocked is True, f"is_step_blocked did not fail closed for {mode}"

        lua.globals().game.tick = 101
        lua.globals().pathing.on_tick(101)
        assert len(lua.globals()._teleports) == 0, f"Agent teleported onto {mode} tile!"
        assert lua.eval('storage.agents["scout-1"].active_task.escape_ticks_used') == 0
        assert lua.eval('storage.agents["scout-1"].active_task.path_state') == "requesting"
        assert lua.eval('storage.agents["scout-1"].active_task.repaths') == 1


@pytest.mark.unit
def test_pathing_lua_on_path_finished_one_shot_tried_clear_start_retry() -> None:
    # 1. First failure retries ONCE from find_non_colliding_position; second failure fails closed with PATH_NOT_FOUND
    lua = _create_pathing_lupa_harness()
    lua.execute(
        """
        _G._clear_pos_override = { x = 0.5, y = 0.5 }
        local agent = _G._make_agent("builder-1", 0.0, 0.0)
        _G._start_res = _G.pathing.start_move_to(agent, { x = 20.0, y = 0.0 }, 1.0)
        """
    )
    req1_id = lua.eval('storage.agents["builder-1"].active_task.request_id')
    assert req1_id == 1
    assert lua.eval('storage.path_requests[1].tried_clear_start') is False
    assert lua.eval('_G._path_requests_log[1].cache') is True

    # First pathfinder failure -> must submit ONE retry from clear_start (0.5, 0.5)
    lua.globals().pathing.on_path_finished(lua.table_from({"id": req1_id, "path": None, "try_again_later": False}))
    assert len(lua.globals()._path_requests_log) == 2
    assert lua.eval('storage.agents["builder-1"].active_task.kind') == "walking"
    req2_id = lua.eval('storage.agents["builder-1"].active_task.request_id')
    assert req2_id == 2
    assert lua.eval('storage.path_requests[2].tried_clear_start') is True
    assert lua.eval('storage.path_requests[2].used_clear_start') is True
    assert lua.eval('_G._path_requests_log[2].start.x') == 0.5
    assert lua.eval('_G._path_requests_log[2].start.y') == 0.5
    assert lua.eval('_G._path_requests_log[2].cache') is False

    # Second pathfinder failure -> tried_clear_start is ALREADY true -> NO 3rd request, fails with PATH_NOT_FOUND!
    lua.globals().pathing.on_path_finished(lua.table_from({"id": req2_id, "path": None, "try_again_later": False}))
    assert len(lua.globals()._path_requests_log) == 2
    assert lua.eval('storage.agents["builder-1"].active_task.kind') == "idle"
    assert len(lua.globals()._world_events) == 1
    assert lua.eval('_G._world_events[1].kind') == "task_failed"
    assert lua.eval('_G._world_events[1].payload.code') == "PATH_NOT_FOUND"

    # 2. When the one-shot clear_start retry DOES return a path, waypoint #1 is clear_start with is_escape = true
    lua2 = _create_pathing_lupa_harness()
    lua2.execute(
        """
        _G._clear_pos_override = { x = 0.5, y = 0.5 }
        local agent = _G._make_agent("power-1", 0.0, 0.0)
        _G.pathing.start_move_to(agent, { x = 20.0, y = 0.0 }, 1.0)
        _G.pathing.on_path_finished({ id = 1, path = nil, try_again_later = false })
        _G.pathing.on_path_finished({
          id = 2,
          path = { { position = { x = 5.0, y = 0.5 } }, { position = { x = 20.0, y = 0.0 } } },
          try_again_later = false,
        })
        """
    )
    assert lua2.eval('storage.agents["power-1"].active_task.path_state') == "walking"
    assert lua2.eval('#storage.agents["power-1"].path_waypoints') == 3
    assert lua2.eval('storage.agents["power-1"].path_waypoints[1].x') == 0.5
    assert lua2.eval('storage.agents["power-1"].path_waypoints[1].y') == 0.5
    assert lua2.eval('storage.agents["power-1"].path_waypoints[1].is_escape') is True
    assert lua2.eval('storage.agents["power-1"].path_waypoints[2].is_escape') is None
