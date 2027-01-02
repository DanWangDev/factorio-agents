-- Asynchronous request_path movement, retry scheduler, and waypoint walker.
-- All mutable state lives in `storage`; zero mutable file-local caches.

local overlay = require("overlay")
local world_events = require("world_events")

local M = {}

local MAX_PATH_RETRIES = 3
local RETRY_BACKOFF_TICKS = 15
local MAX_STUCK_REPATHS = 3
local MAX_ESCAPE_TICKS = 3
local REPATH_COOLDOWN_TICKS = 15
local OVERLAY_REDRAW_INTERVAL = 12
local DEFAULT_RUNNING_SPEED = 0.15

local function round2(value)
  return math.floor((value * 100) + 0.5) / 100
end

local function distance_2d(a, b)
  local dx = a.x - b.x
  local dy = a.y - b.y
  return math.sqrt(dx * dx + dy * dy)
end

local function get_running_speed(char)
  local ok, speed = pcall(function()
    return char.character_running_speed
  end)
  if ok and type(speed) == "number" and speed > 0.01 then
    return speed
  end
  return DEFAULT_RUNNING_SPEED
end

local function direction_from_delta(dx, dy)
  if math.abs(dx) >= math.abs(dy) then
    if dx >= 0 then
      return defines.direction.east
    end
    return defines.direction.west
  else
    if dy >= 0 then
      return defines.direction.south
    end
    return defines.direction.north
  end
end

local function sorted_agent_ids()
  local ids = {}
  for agent_id, _ in pairs(storage.agents or {}) do
    ids[#ids + 1] = agent_id
  end
  table.sort(ids)
  return ids
end

local function next_task_id(agent_id)
  storage.next_task_seq = (storage.next_task_seq or 0) + 1
  return agent_id .. "-t" .. tostring(storage.next_task_seq)
end

function M.record_completed_task(agent, record)
  agent.completed_tasks = agent.completed_tasks or {}
  agent.completed_task_order = agent.completed_task_order or {}
  local tid = record.task_id
  if not tid then
    return
  end
  agent.completed_tasks[tid] = record
  agent.completed_task_order[#agent.completed_task_order + 1] = tid
  while #agent.completed_task_order > 12 do
    local oldest = table.remove(agent.completed_task_order, 1)
    if oldest ~= tid then
      agent.completed_tasks[oldest] = nil
    end
  end
end

function M.clear_agent_requests(agent_id, task_id)
  if storage.path_requests then
    for req_id, req in pairs(storage.path_requests) do
      if req.agent_id == agent_id and (task_id == nil or req.task_id == task_id) then
        storage.path_requests[req_id] = nil
      end
    end
  end
  if storage.path_retries then
    local kept = {}
    for _, retry in ipairs(storage.path_retries) do
      if not (retry.agent_id == agent_id and (task_id == nil or retry.task_id == task_id)) then
        kept[#kept + 1] = retry
      end
    end
    storage.path_retries = kept
  end
end

local function finish_walk_task(agent, status, result, err_obj)
  local task = agent.active_task
  local tid = task and task.task_id or nil
  local pos = (agent.entity and agent.entity.valid) and {
    x = round2(agent.entity.position.x),
    y = round2(agent.entity.position.y),
  } or { x = 0, y = 0 }

  M.clear_agent_requests(agent.agent_id, tid)
  agent.path_waypoints = {}
  overlay.clear_agent_path(agent)

  if tid then
    M.record_completed_task(agent, {
      task_id = tid,
      kind = "walking",
      status = status,
      progress = status == "completed" and 1.0 or (task and task.progress or 0.0),
      position = pos,
      completed_tick = game.tick,
      result = result,
      error = err_obj,
    })
  end

  if status == "failed" then
    world_events.push("task_failed", {
      agent_id = agent.agent_id,
      task_id = tid,
      kind = "walking",
      code = (err_obj and err_obj.code) or "PATH_BLOCKED",
      message = (err_obj and err_obj.message) or "Walking task failed",
      position = pos,
      details = (err_obj and err_obj.details) or {},
    })
  end

  agent.active_task = {
    task_id = nil,
    kind = "idle",
    status = "idle",
    target = nil,
    started_tick = game.tick,
    eta_tick = nil,
  }
end

local function has_overlapping_character(surface, char, pos)
  local ok, chars = pcall(function()
    return surface.find_entities_filtered({
      position = pos,
      radius = 0.9,
      type = "character",
    })
  end)
  if not ok or type(chars) ~= "table" then
    return false
  end
  for _, other in ipairs(chars) do
    if other and other.valid and other ~= char then
      return true
    end
  end
  return false
end

local function resolve_non_overlapping_pos(surface, char, pos, force)
  if not force and not has_overlapping_character(surface, char, pos) then
    return pos, false
  end
  local ok, clear_pos = pcall(function()
    return surface.find_non_colliding_position("character", pos, 4, 0.25)
  end)
  if ok and clear_pos and distance_2d(pos, clear_pos) > 1e-3 then
    return { x = clear_pos.x, y = clear_pos.y }, true
  end
  return pos, false
end

local function submit_path_request(agent, task_id, goal, radius, retries, force_clear_start, require_clear_start)
  local char = agent.entity
  if not char or not char.valid then
    return nil
  end
  local surface = char.surface
  local start_pos = char.position
  local used_clear_start = false
  if force_clear_start or has_overlapping_character(surface, char, start_pos) then
    start_pos, used_clear_start = resolve_non_overlapping_pos(surface, char, start_pos, force_clear_start)
  end
  if require_clear_start and not used_clear_start then
    return nil
  end
  local goal_pos = goal
  local used_clear_goal = false
  if has_overlapping_character(surface, char, goal_pos) then
    goal_pos, used_clear_goal = resolve_non_overlapping_pos(surface, char, goal_pos, false)
  end

  local req_id = surface.request_path({
    bounding_box = char.prototype.collision_box,
    collision_mask = char.prototype.collision_mask,
    start = start_pos,
    goal = goal_pos,
    force = char.force,
    radius = radius,
    pathfind_flags = {
      allow_destroy_friendly_entities = false,
      cache = not (used_clear_start or used_clear_goal),
      no_break = false,
    },
    can_open_gates = true,
    entity_to_ignore = char,
  })
  if req_id then
    storage.path_requests = storage.path_requests or {}
    storage.path_requests[req_id] = {
      agent_id = agent.agent_id,
      task_id = task_id,
      goal = { x = goal.x, y = goal.y },
      radius = radius,
      retries = retries or 0,
      used_clear_start = used_clear_start,
      tried_clear_start = used_clear_start or (force_clear_start == true),
      clear_start = used_clear_start and { x = start_pos.x, y = start_pos.y } or nil,
    }
  end
  return req_id
end

function M.is_step_blocked(char, next_pos)
  local surface = char.surface
  local ok_tile, tile_blocked = pcall(function()
    local tile = surface.get_tile(math.floor(next_pos.x), math.floor(next_pos.y))
    if not (tile and tile.valid) or tile.collides_with("player") then
      return true
    end
    return false
  end)
  if not ok_tile or tile_blocked then
    return true
  end

  local entities = surface.find_entities_filtered({
    area = {
      { next_pos.x - 0.18, next_pos.y - 0.18 },
      { next_pos.x + 0.18, next_pos.y + 0.18 },
    },
  })
  for _, ent in ipairs(entities) do
    if ent and ent.valid and ent ~= char then
      local etype = ent.type
      if
        etype ~= "character"
        and etype ~= "resource"
        and etype ~= "item-entity"
        and etype ~= "corpse"
        and etype ~= "transport-belt"
        and etype ~= "underground-belt"
        and etype ~= "splitter"
      then
        local ok_mask, blocks_player = pcall(function()
          local mask = ent.prototype.collision_mask
          return mask ~= nil and mask.layers ~= nil and mask.layers["player"] == true
        end)
        if ok_mask and blocks_player then
          return true
        end
      end
    end
  end
  return false
end

function M.start_move_to(agent, goal, radius)
  local char = agent.entity
  local pos = char.position
  local initial_dist = distance_2d(pos, goal)
  local speed = get_running_speed(char)
  local tid = next_task_id(agent.agent_id)

  M.clear_agent_requests(agent.agent_id, nil)
  agent.path_waypoints = {}
  overlay.clear_agent_path(agent)

  -- Already within destination radius: complete immediately.
  if initial_dist <= radius then
    local snapped = { x = round2(pos.x), y = round2(pos.y) }
    M.record_completed_task(agent, {
      task_id = tid,
      kind = "walking",
      status = "completed",
      progress = 1.0,
      position = snapped,
      completed_tick = game.tick,
      result = {
        arrived = true,
        position = snapped,
        distance_remaining = round2(initial_dist),
      },
      error = nil,
    })
    agent.active_task = {
      task_id = nil,
      kind = "idle",
      status = "idle",
      target = nil,
      started_tick = game.tick,
      eta_tick = nil,
    }
    return {
      task_id = tid,
      kind = "walking",
      status = "completed",
      eta_ticks = 0,
      position = snapped,
      arrived = true,
      distance_remaining = round2(initial_dist),
    }
  end

  local est_ticks = math.max(1, math.ceil(initial_dist / speed))
  agent.active_task = {
    task_id = tid,
    kind = "walking",
    status = "running",
    path_state = "requesting",
    target = { x = round2(goal.x), y = round2(goal.y) },
    radius = radius,
    started_tick = game.tick,
    eta_tick = game.tick + est_ticks,
    initial_distance = initial_dist,
    progress = 0.0,
    waypoint_index = 1,
    repaths = 0,
    escape_ticks_used = 0,
    last_repath_tick = 0,
    last_overlay_tick = 0,
  }

  local req_id = submit_path_request(agent, tid, goal, radius, 0)
  agent.active_task.request_id = req_id

  return {
    task_id = tid,
    kind = "walking",
    status = "running",
    path_state = "requesting",
    eta_ticks = est_ticks,
    target = { x = round2(goal.x), y = round2(goal.y) },
    radius = radius,
  }
end

function M.on_path_finished(event)
  storage.path_requests = storage.path_requests or {}
  local req = storage.path_requests[event.id]
  if not req then
    return
  end
  storage.path_requests[event.id] = nil

  local agent = storage.agents and storage.agents[req.agent_id]
  if not agent or not agent.entity or not agent.entity.valid then
    return
  end
  if agent.paused then
    return
  end
  local task = agent.active_task
  if not task or task.kind ~= "walking" or task.task_id ~= req.task_id then
    return
  end

  if event.try_again_later then
    if (req.retries or 0) < MAX_PATH_RETRIES then
      storage.path_retries = storage.path_retries or {}
      storage.path_retries[#storage.path_retries + 1] = {
        agent_id = req.agent_id,
        task_id = req.task_id,
        goal = req.goal,
        radius = req.radius,
        retries = (req.retries or 0) + 1,
        retry_at_tick = game.tick + RETRY_BACKOFF_TICKS,
      }
      return
    end
    finish_walk_task(agent, "failed", nil, {
      code = "PATH_NOT_FOUND",
      message = "Factorio pathfinder busy after " .. tostring(MAX_PATH_RETRIES) .. " retries",
      details = { goal = req.goal, radius = req.radius, retries = req.retries },
      hint = "Wait a few ticks or choose a closer waypoint.",
    })
    return
  end

  if event.path and #event.path > 0 then
    local waypoints = {}
    local total_len = 0
    local prev = agent.entity.position
    if req.clear_start then
      local cs = { x = req.clear_start.x, y = req.clear_start.y, is_escape = true }
      total_len = total_len + distance_2d(prev, cs)
      waypoints[#waypoints + 1] = cs
      prev = cs
    end
    for _, node in ipairs(event.path) do
      if node and node.position then
        local wp = { x = node.position.x, y = node.position.y }
        total_len = total_len + distance_2d(prev, wp)
        waypoints[#waypoints + 1] = wp
        prev = wp
      end
    end

    if #waypoints == 0 then
      finish_walk_task(agent, "completed", {
        arrived = true,
        position = {
          x = round2(agent.entity.position.x),
          y = round2(agent.entity.position.y),
        },
        distance_remaining = round2(distance_2d(agent.entity.position, req.goal)),
      }, nil)
      return
    end

    local speed = get_running_speed(agent.entity)
    agent.path_waypoints = waypoints
    task.waypoint_index = 1
    task.path_state = "walking"
    task.request_id = nil
    task.eta_tick = game.tick + math.max(1, math.ceil(total_len / speed))
    task.last_overlay_tick = game.tick
    overlay.update_agent_path(agent)
    return
  end

  -- No path returned: if the character is grazing a building/tree edge, retry once from nearest non-colliding tile.
  local dist_now = distance_2d(agent.entity.position, req.goal)
  if dist_now <= math.max(req.radius or 1.0, 0.5) then
    finish_walk_task(agent, "completed", {
      arrived = true,
      position = {
        x = round2(agent.entity.position.x),
        y = round2(agent.entity.position.y),
      },
      distance_remaining = round2(dist_now),
    }, nil)
    return
  end

  if not req.tried_clear_start then
    local retry_req = submit_path_request(agent, req.task_id, req.goal, req.radius, req.retries or 0, true, true)
    if retry_req then
      task.request_id = retry_req
      return
    end
  end

  finish_walk_task(agent, "failed", nil, {
    code = "PATH_NOT_FOUND",
    message = "No unobstructed path to (" .. tostring(req.goal.x) .. ", " .. tostring(req.goal.y) .. ")",
    details = { goal = req.goal, radius = req.radius, distance = round2(dist_now) },
    hint = "Target may be blocked by water, cliffs, or buildings; retry with a larger radius or nearby open coordinates.",
  })
end

function M.on_tick(tick)
  -- 1. Process scheduled try_again_later retries
  if storage.path_retries and #storage.path_retries > 0 then
    local remaining = {}
    for _, retry in ipairs(storage.path_retries) do
      local agent = storage.agents and storage.agents[retry.agent_id]
      local task = agent and agent.active_task
      local valid_task = agent
        and agent.entity
        and agent.entity.valid
        and task
        and task.kind == "walking"
        and task.task_id == retry.task_id

      if not valid_task then
        -- Discard stale retry
      elseif agent.paused then
        retry.retry_at_tick = tick + RETRY_BACKOFF_TICKS
        remaining[#remaining + 1] = retry
      elseif tick >= retry.retry_at_tick then
        local req_id = submit_path_request(agent, retry.task_id, retry.goal, retry.radius, retry.retries)
        task.request_id = req_id
      else
        remaining[#remaining + 1] = retry
      end
    end
    storage.path_retries = remaining
  end

  -- 2. Advance walking agents in deterministic sorted agent_id order
  for _, agent_id in ipairs(sorted_agent_ids()) do
    local agent = storage.agents[agent_id]
    if agent and not agent.paused and agent.entity and agent.entity.valid then
      local task = agent.active_task
      if task and task.kind == "walking" then
        -- If a callback was discarded while paused, re-request once resumed.
        if task.path_state == "requesting" then
          local has_inflight = task.request_id ~= nil
            and storage.path_requests ~= nil
            and storage.path_requests[task.request_id] ~= nil
          local has_retry = false
          for _, r in ipairs(storage.path_retries or {}) do
            if r.agent_id == agent_id and r.task_id == task.task_id then
              has_retry = true
              break
            end
          end
          if not has_inflight and not has_retry then
            task.request_id = submit_path_request(agent, task.task_id, task.target, task.radius or 1.0, 0)
          end
        elseif task.path_state == "walking" then
          local char = agent.entity
          local pos = char.position
          local goal = task.target
          local radius = task.radius or 1.0
          local dist_goal = distance_2d(pos, goal)

          if dist_goal <= radius then
            finish_walk_task(agent, "completed", {
              arrived = true,
              position = { x = round2(pos.x), y = round2(pos.y) },
              distance_remaining = round2(dist_goal),
            }, nil)
          else
            local waypoints = agent.path_waypoints or {}
            local idx = task.waypoint_index or 1
            while idx <= #waypoints and distance_2d(pos, waypoints[idx]) < 0.2 do
              idx = idx + 1
            end
            task.waypoint_index = idx

            if idx > #waypoints then
              if dist_goal <= math.max(radius, 1.5) then
                finish_walk_task(agent, "completed", {
                  arrived = true,
                  position = { x = round2(pos.x), y = round2(pos.y) },
                  distance_remaining = round2(dist_goal),
                }, nil)
              elseif (task.repaths or 0) < MAX_STUCK_REPATHS then
                task.repaths = (task.repaths or 0) + 1
                task.path_state = "requesting"
                task.request_id = submit_path_request(agent, task.task_id, goal, radius, 0)
              else
                finish_walk_task(agent, "failed", nil, {
                  code = "PATH_BLOCKED",
                  message = "Stopped short of destination at distance " .. tostring(round2(dist_goal)),
                  details = { goal = goal, position = { x = round2(pos.x), y = round2(pos.y) }, distance = round2(dist_goal) },
                  hint = "Destination may be occupied; scan_entities and move_to an open neighbor.",
                })
              end
            else
              local wp = waypoints[idx]
              local dx = wp.x - pos.x
              local dy = wp.y - pos.y
              local seg_dist = math.sqrt(dx * dx + dy * dy)
              local speed = get_running_speed(char)
              local step = math.min(speed, seg_dist)
              local next_pos = {
                x = pos.x + (dx / seg_dist) * step,
                y = pos.y + (dy / seg_dist) * step,
              }

              -- Allow a strictly bounded escape (max MAX_ESCAPE_TICKS ticks) ONLY when stepping
              -- out of a corner-graze toward a verified clear_start escape tile, failing CLOSED
              -- on tile lookup errors or impassable/water tiles.
              local step_blocked = M.is_step_blocked(char, next_pos)
              if
                step_blocked
                and wp.is_escape == true
                and (task.escape_ticks_used or 0) < MAX_ESCAPE_TICKS
                and M.is_step_blocked(char, pos)
                and not M.is_step_blocked(char, wp)
              then
                local ok_wt, hits_water = pcall(function()
                  local tile = char.surface.get_tile(math.floor(next_pos.x), math.floor(next_pos.y))
                  return not (tile and tile.valid) or tile.collides_with("player")
                end)
                if ok_wt and not hits_water then
                  task.escape_ticks_used = (task.escape_ticks_used or 0) + 1
                  step_blocked = false
                end
              end
              if step_blocked then
                if (tick - (task.last_repath_tick or 0)) >= REPATH_COOLDOWN_TICKS then
                  if (task.repaths or 0) < MAX_STUCK_REPATHS then
                    task.repaths = (task.repaths or 0) + 1
                    task.last_repath_tick = tick
                    task.path_state = "requesting"
                    agent.path_waypoints = {}
                    overlay.clear_agent_path(agent)
                    task.request_id = submit_path_request(agent, task.task_id, goal, radius, 0, true)
                  else
                    finish_walk_task(agent, "failed", nil, {
                      code = "PATH_BLOCKED",
                      message = "Path became obstructed after " .. tostring(MAX_STUCK_REPATHS) .. " repaths",
                      details = {
                        goal = goal,
                        position = { x = round2(pos.x), y = round2(pos.y) },
                      },
                      hint = "Inspect nearby entities and move_to a nearby unobstructed tile.",
                    })
                  end
                end
              else
                char.direction = direction_from_delta(dx, dy)
                char.teleport(next_pos)
                local new_dist = distance_2d(next_pos, goal)
                local init_d = task.initial_distance or 1.0
                if init_d > 0 then
                  task.progress = math.max(0.0, math.min(0.99, round2(1.0 - (new_dist / init_d))))
                end
                task.eta_tick = tick + math.max(1, math.ceil(new_dist / speed))

                if new_dist <= radius then
                  finish_walk_task(agent, "completed", {
                    arrived = true,
                    position = { x = round2(next_pos.x), y = round2(next_pos.y) },
                    distance_remaining = round2(new_dist),
                  }, nil)
                elseif (tick - (task.last_overlay_tick or 0)) >= OVERLAY_REDRAW_INTERVAL then
                  task.last_overlay_tick = tick
                  overlay.update_agent_path(agent)
                end
              end
            end
          end
        end
      end
    end
  end
end

return M
