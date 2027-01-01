-- Native Factorio 2.1 world-space LuaRendering and LuaGui spectator overlay.
-- All mutable state lives in `storage`; zero mutable file-local caches.

local mod_gui = require("mod-gui")

local M = {}

local BACKING_COLOR = { r = 0.06, g = 0.07, b = 0.09, a = 0.80 }
local TEXT_COLOR = { r = 0.94, g = 0.96, b = 0.98, a = 1.0 }
local MUTED_COLOR = { r = 0.72, g = 0.76, b = 0.82, a = 1.0 }
local THOUGHT_TTL_TICKS = 900
local THOUGHT_MAX_CHARS = 48
local SPEECH_BUBBLE_TTL_TICKS = 330
local SPEECH_BUBBLE_MAX_CHARS = 56
local COMM_LINE_TTL_TICKS = 180
local COMM_LINE_MAX_ACTIVE = 64
local STAGGER_RADIUS_SQ = 16.0
local STAGGER_STEP_Y = 1.15
local ZOOM_LEVELS = { 0.25, 0.5, 1.0 }

function M.hex_to_color(hex)
  local cleaned = tostring(hex or "#38BDF8"):gsub("^#", "")
  if #cleaned ~= 6 then
    return { r = 0.22, g = 0.74, b = 0.97, a = 1.0 }
  end
  local r = tonumber(cleaned:sub(1, 2), 16) or 56
  local g = tonumber(cleaned:sub(3, 4), 16) or 189
  local b = tonumber(cleaned:sub(5, 6), 16) or 248
  return { r = r / 255.0, g = g / 255.0, b = b / 255.0, a = 1.0 }
end

function M.sanitize_thought(text)
  if text == nil then
    return ""
  end
  local single = tostring(text):gsub("[\r\n\t]+", " "):gsub("^%s+", ""):gsub("%s+$", "")
  if #single > THOUGHT_MAX_CHARS then
    return single:sub(1, THOUGHT_MAX_CHARS - 3) .. "..."
  end
  return single
end

function M.sanitize_speech(text)
  if text == nil then
    return ""
  end
  local single = tostring(text):gsub("[\r\n\t]+", " "):gsub("^%s+", ""):gsub("%s+$", "")
  if #single > SPEECH_BUBBLE_MAX_CHARS then
    return single:sub(1, SPEECH_BUBBLE_MAX_CHARS - 3) .. "..."
  end
  return single
end

local function sorted_agent_ids()
  local ids = {}
  for agent_id, _ in pairs(storage.agents or {}) do
    ids[#ids + 1] = agent_id
  end
  table.sort(ids)
  return ids
end

local function count_valid_agents()
  local count = 0
  for _, agent in pairs(storage.agents or {}) do
    if agent.entity and agent.entity.valid then
      count = count + 1
    end
  end
  return count
end

local function destroy_render_obj(obj)
  if obj and obj.valid then
    obj.destroy()
  end
end

function M.clear_agent_path(agent)
  if not agent or not agent.render_objects then
    return
  end
  local objs = agent.render_objects
  if type(objs.path_lines) == "table" then
    for _, line in ipairs(objs.path_lines) do
      destroy_render_obj(line)
    end
  end
  objs.path_lines = nil
  destroy_render_obj(objs.path_target)
  objs.path_target = nil
end

function M.update_agent_path(agent)
  if not agent then
    return
  end
  M.clear_agent_path(agent)
  local entity = agent.entity
  if not entity or not entity.valid then
    return
  end
  local task = agent.active_task
  if not task or task.kind ~= "walking" then
    return
  end
  local waypoints = agent.path_waypoints
  if type(waypoints) ~= "table" or #waypoints == 0 then
    return
  end

  local surface = entity.surface
  local visible = storage.overlay_enabled == true
  local accent_color = M.hex_to_color(agent.color)
  agent.render_objects = agent.render_objects or {}
  local objs = agent.render_objects

  local start_idx = task.waypoint_index or 1
  if start_idx < 1 then
    start_idx = 1
  end
  local remaining = #waypoints - start_idx + 1
  if remaining <= 0 then
    return
  end

  -- Subsample long paths to cap rendered segments at 40 for 60 UPS headroom.
  local step = math.max(1, math.ceil(remaining / 40))
  local lines = {}
  local prev = { x = entity.position.x, y = entity.position.y }
  local idx = start_idx
  while idx <= #waypoints do
    local wp = waypoints[idx]
    if wp and wp.x ~= nil and wp.y ~= nil then
      lines[#lines + 1] = rendering.draw_line({
        color = accent_color,
        width = 2,
        gap_length = 0.35,
        dash_length = 0.5,
        from = prev,
        to = { x = wp.x, y = wp.y },
        surface = surface,
        visible = visible,
      })
      prev = { x = wp.x, y = wp.y }
    end
    if idx == #waypoints then
      break
    end
    idx = math.min(#waypoints, idx + step)
  end
  objs.path_lines = lines

  local goal = task.target or waypoints[#waypoints]
  if goal and goal.x ~= nil and goal.y ~= nil then
    objs.path_target = rendering.draw_circle({
      color = accent_color,
      radius = 0.45,
      width = 2,
      filled = false,
      target = { x = goal.x, y = goal.y },
      surface = surface,
      visible = visible,
    })
  end
end

function M.destroy_agent_overlay(agent)
  if not agent or not agent.render_objects then
    return
  end
  local objs = agent.render_objects
  destroy_render_obj(objs.backing)
  destroy_render_obj(objs.accent)
  destroy_render_obj(objs.label)
  destroy_render_obj(objs.thought)
  M.clear_agent_path(agent)
  agent.render_objects = {}
end

function M.clear_agent_comms(agent_id)
  if not agent_id then
    return
  end
  if type(storage.speech_bubbles) == "table" then
    local bubble = storage.speech_bubbles[agent_id]
    if bubble then
      destroy_render_obj(bubble.render_obj)
      storage.speech_bubbles[agent_id] = nil
    end
  end
  if type(storage.comm_lines) == "table" then
    for i = #storage.comm_lines, 1, -1 do
      local entry = storage.comm_lines[i]
      if not entry or entry.from_agent_id == agent_id or entry.to_agent_id == agent_id then
        if entry then
          destroy_render_obj(entry.render_obj)
        end
        table.remove(storage.comm_lines, i)
      end
    end
  end
end

function M.clear_comms_overlays()
  if type(storage.speech_bubbles) == "table" then
    local bubble_ids = {}
    for agent_id, _ in pairs(storage.speech_bubbles) do
      bubble_ids[#bubble_ids + 1] = agent_id
    end
    table.sort(bubble_ids)
    for _, agent_id in ipairs(bubble_ids) do
      local bubble = storage.speech_bubbles[agent_id]
      if bubble then
        destroy_render_obj(bubble.render_obj)
      end
    end
  end
  storage.speech_bubbles = {}

  if type(storage.comm_lines) == "table" then
    for _, entry in ipairs(storage.comm_lines) do
      if entry then
        destroy_render_obj(entry.render_obj)
      end
    end
  end
  storage.comm_lines = {}
end

function M.show_speech_bubble(agent, text, kind)
  if not agent or not agent.entity or not agent.entity.valid then
    return nil
  end
  storage.speech_bubbles = storage.speech_bubbles or {}
  local prev = storage.speech_bubbles[agent.agent_id]
  if prev then
    destroy_render_obj(prev.render_obj)
    storage.speech_bubbles[agent.agent_id] = nil
  end

  if storage.overlay_enabled ~= true then
    return nil
  end

  local sanitized = M.sanitize_speech(text)
  if sanitized == "" then
    return nil
  end

  local entity = agent.entity
  local obj = rendering.draw_text({
    text = sanitized,
    surface = entity.surface,
    target = { entity = entity, offset = { 0, -2.95 } },
    color = M.hex_to_color(agent.color),
    scale = 0.85,
    alignment = "center",
    scale_with_zoom = false,
    visible = true,
  })
  storage.speech_bubbles[agent.agent_id] = {
    render_obj = obj,
    expires_tick = game.tick + SPEECH_BUBBLE_TTL_TICKS,
    text = sanitized,
    kind = kind or "broadcast",
  }
  return obj
end

function M.show_comm_line(from_agent, to_agent)
  if not from_agent or not to_agent then
    return nil
  end
  local from_ent = from_agent.entity
  local to_ent = to_agent.entity
  if not from_ent or not from_ent.valid or not to_ent or not to_ent.valid then
    return nil
  end
  if from_ent.surface ~= to_ent.surface then
    return nil
  end
  if storage.overlay_enabled ~= true then
    return nil
  end

  storage.comm_lines = storage.comm_lines or {}
  while #storage.comm_lines >= COMM_LINE_MAX_ACTIVE do
    local oldest = table.remove(storage.comm_lines, 1)
    if oldest then
      destroy_render_obj(oldest.render_obj)
    end
  end

  local line_obj = rendering.draw_line({
    color = M.hex_to_color(from_agent.color),
    width = 2.5,
    from = { entity = from_ent, offset = { 0, -0.5 } },
    to = { entity = to_ent, offset = { 0, -0.5 } },
    surface = from_ent.surface,
    visible = true,
  })
  storage.comm_lines[#storage.comm_lines + 1] = {
    render_obj = line_obj,
    from_agent_id = from_agent.agent_id,
    to_agent_id = to_agent.agent_id,
    expires_tick = game.tick + COMM_LINE_TTL_TICKS,
  }
  return line_obj
end

function M.cleanup_expired_comms(tick)
  if storage.overlay_enabled ~= true then
    if
      (type(storage.speech_bubbles) == "table" and next(storage.speech_bubbles) ~= nil)
      or (type(storage.comm_lines) == "table" and #storage.comm_lines > 0)
    then
      M.clear_comms_overlays()
    end
    return
  end

  local current_tick = tick or game.tick
  if type(storage.speech_bubbles) == "table" then
    local expired_ids = {}
    for agent_id, bubble in pairs(storage.speech_bubbles) do
      local agent = storage.agents and storage.agents[agent_id]
      local agent_ok = agent ~= nil and agent.entity ~= nil and agent.entity.valid == true
      local obj_ok = bubble ~= nil and bubble.render_obj ~= nil and bubble.render_obj.valid == true
      if (not agent_ok) or (not obj_ok) or current_tick >= (bubble.expires_tick or 0) then
        expired_ids[#expired_ids + 1] = agent_id
      end
    end
    table.sort(expired_ids)
    for _, agent_id in ipairs(expired_ids) do
      local bubble = storage.speech_bubbles[agent_id]
      if bubble then
        destroy_render_obj(bubble.render_obj)
      end
      storage.speech_bubbles[agent_id] = nil
    end
  end

  if type(storage.comm_lines) == "table" then
    for i = #storage.comm_lines, 1, -1 do
      local entry = storage.comm_lines[i]
      local from_agent = entry and storage.agents and storage.agents[entry.from_agent_id]
      local to_agent = entry and storage.agents and storage.agents[entry.to_agent_id]
      local from_ok = from_agent ~= nil and from_agent.entity ~= nil and from_agent.entity.valid == true
      local to_ok = to_agent ~= nil and to_agent.entity ~= nil and to_agent.entity.valid == true
      local obj_ok = entry ~= nil and entry.render_obj ~= nil and entry.render_obj.valid == true
      if (not from_ok) or (not to_ok) or (not obj_ok) or current_tick >= (entry.expires_tick or 0) then
        if entry then
          destroy_render_obj(entry.render_obj)
        end
        table.remove(storage.comm_lines, i)
      end
    end
  end
end

local function compute_stagger_slots()
  local slots = {}
  local placed = {}
  for _, agent_id in ipairs(sorted_agent_ids()) do
    local agent = storage.agents[agent_id]
    if agent and agent.entity and agent.entity.valid then
      local pos = agent.entity.position
      local surface_index = agent.entity.surface.index
      local overlap = 0
      for _, prev in ipairs(placed) do
        if prev.surface_index == surface_index then
          local dx = pos.x - prev.x
          local dy = pos.y - prev.y
          if (dx * dx + dy * dy) <= STAGGER_RADIUS_SQ then
            overlap = overlap + 1
          end
        end
      end
      slots[agent_id] = overlap
      placed[#placed + 1] = {
        surface_index = surface_index,
        x = pos.x,
        y = pos.y,
      }
    end
  end
  return slots
end

local function label_text_for(agent)
  local status = (agent.active_task and agent.active_task.kind) or "idle"
  if agent.paused then
    status = "PAUSED"
  end
  if agent.parent_agent_id and agent.parent_agent_id ~= "" then
    return "[" .. agent.agent_id .. " <- " .. agent.parent_agent_id .. " · " .. string.upper(status) .. "]"
  end
  return "[" .. agent.agent_id .. "] " .. status
end

local function ordered_roster_entries()
  local ids = sorted_agent_ids()
  local valid_agents = {}
  for _, agent_id in ipairs(ids) do
    local agent = storage.agents[agent_id]
    if agent and agent.entity and agent.entity.valid then
      valid_agents[agent_id] = agent
    end
  end

  local children_by_parent = {}
  local roots = {}
  for _, agent_id in ipairs(ids) do
    local agent = valid_agents[agent_id]
    if agent then
      local parent_id = agent.parent_agent_id
      if parent_id and parent_id ~= "" and parent_id ~= agent_id and valid_agents[parent_id] then
        children_by_parent[parent_id] = children_by_parent[parent_id] or {}
        local kids = children_by_parent[parent_id]
        kids[#kids + 1] = agent_id
      else
        roots[#roots + 1] = agent_id
      end
    end
  end

  local ordered = {}
  local visited = {}
  local function visit(agent_id, depth)
    if visited[agent_id] then
      return
    end
    visited[agent_id] = true
    ordered[#ordered + 1] = {
      agent_id = agent_id,
      agent = valid_agents[agent_id],
      depth = depth,
    }
    local kids = children_by_parent[agent_id]
    if kids then
      for _, child_id in ipairs(kids) do
        visit(child_id, depth + 1)
      end
    end
  end

  for _, root_id in ipairs(roots) do
    visit(root_id, 0)
  end
  for _, agent_id in ipairs(ids) do
    if valid_agents[agent_id] and not visited[agent_id] then
      visit(agent_id, 0)
    end
  end

  return ordered
end

local function visible_thought_for(agent)
  local thought = agent.thought_summary or ""
  if thought == "" then
    return ""
  end
  local age = game.tick - (agent.thought_tick or 0)
  if age > THOUGHT_TTL_TICKS then
    return ""
  end
  return thought
end

function M.sync_agent_overlay(agent, stagger_slot)
  if not agent or not agent.entity or not agent.entity.valid then
    M.destroy_agent_overlay(agent)
    return
  end

  local entity = agent.entity
  local surface = entity.surface
  local visible = storage.overlay_enabled == true
  local accent_color = M.hex_to_color(agent.color)
  local thought = visible_thought_for(agent)
  local has_thought = thought ~= ""
  local slot = stagger_slot or 0

  local base_y = -1.75 - (slot * STAGGER_STEP_Y)
  local box_height = has_thought and 0.92 or 0.48
  local y_top = base_y - box_height
  local y_bottom = base_y
  local x_left = -2.35
  local x_accent_right = -2.23
  local x_right = 2.35

  agent.render_objects = agent.render_objects or {}
  local objs = agent.render_objects

  if not objs.backing or not objs.backing.valid then
    objs.backing = rendering.draw_rectangle({
      color = BACKING_COLOR,
      filled = true,
      left_top = { entity = entity, offset = { x_accent_right, y_top } },
      right_bottom = { entity = entity, offset = { x_right, y_bottom } },
      surface = surface,
      visible = visible,
    })
  else
    objs.backing.left_top = { entity = entity, offset = { x_accent_right, y_top } }
    objs.backing.right_bottom = { entity = entity, offset = { x_right, y_bottom } }
    objs.backing.visible = visible
  end

  if not objs.accent or not objs.accent.valid then
    objs.accent = rendering.draw_rectangle({
      color = accent_color,
      filled = true,
      left_top = { entity = entity, offset = { x_left, y_top } },
      right_bottom = { entity = entity, offset = { x_accent_right, y_bottom } },
      surface = surface,
      visible = visible,
    })
  else
    objs.accent.color = accent_color
    objs.accent.left_top = { entity = entity, offset = { x_left, y_top } }
    objs.accent.right_bottom = { entity = entity, offset = { x_accent_right, y_bottom } }
    objs.accent.visible = visible
  end

  local label_text = label_text_for(agent)
  local label_offset = { x_accent_right + 0.12, y_top + 0.06 }
  if not objs.label or not objs.label.valid then
    objs.label = rendering.draw_text({
      text = label_text,
      surface = surface,
      target = { entity = entity, offset = label_offset },
      color = TEXT_COLOR,
      scale = 0.85,
      alignment = "left",
      scale_with_zoom = false,
      visible = visible,
    })
  else
    objs.label.text = label_text
    objs.label.target = { entity = entity, offset = label_offset }
    objs.label.visible = visible
  end

  local thought_offset = { x_accent_right + 0.12, y_top + 0.46 }
  if not objs.thought or not objs.thought.valid then
    objs.thought = rendering.draw_text({
      text = thought,
      surface = surface,
      target = { entity = entity, offset = thought_offset },
      color = MUTED_COLOR,
      scale = 0.72,
      alignment = "left",
      scale_with_zoom = false,
      visible = visible and has_thought,
    })
  else
    objs.thought.text = thought
    objs.thought.target = { entity = entity, offset = thought_offset }
    objs.thought.visible = visible and has_thought
  end

  if type(objs.path_lines) == "table" then
    for _, line in ipairs(objs.path_lines) do
      if line and line.valid then
        line.visible = visible
      end
    end
  end
  if objs.path_target and objs.path_target.valid then
    objs.path_target.visible = visible
  end
end

function M.clear_zone_overlays()
  local objs = storage.zone_overlays
  if type(objs) == "table" then
    for _, obj in ipairs(objs) do
      destroy_render_obj(obj)
    end
  end
  storage.zone_overlays = {}
end

function M.redraw_zone_overlays()
  M.clear_zone_overlays()
  if storage.overlay_enabled ~= true then
    return {
      rendered = 0,
      overlay_enabled = false,
    }
  end

  local zones = storage.active_zones
  if type(zones) ~= "table" or #zones == 0 then
    return {
      rendered = 0,
      overlay_enabled = true,
    }
  end

  local surface = game.surfaces["nauvis"] or game.surfaces[1]
  if not surface then
    return {
      rendered = 0,
      overlay_enabled = true,
    }
  end

  local handles = {}
  local rendered = 0
  for _, zone in ipairs(zones) do
    if type(zone) == "table" and type(zone.area) == "table" then
      local lt = zone.area.left_top
      local rb = zone.area.right_bottom
      if type(lt) == "table" and type(rb) == "table" then
        local lx = tonumber(lt.x)
        local ly = tonumber(lt.y)
        local rx = tonumber(rb.x)
        local ry = tonumber(rb.y)
        if lx and ly and rx and ry then
          if lx > rx then
            lx, rx = rx, lx
          end
          if ly > ry then
            ly, ry = ry, ly
          end
          local agent_id = tostring(zone.agent_id or "agent")
          local label = tostring(zone.label or "zone")
          local hex = zone.color
          if (type(hex) ~= "string" or hex == "") and storage.agents and storage.agents[agent_id] then
            hex = storage.agents[agent_id].color
          end
          local base = M.hex_to_color(hex)
          local fill_color = { r = base.r, g = base.g, b = base.b, a = 0.10 }
          local border_color = { r = base.r, g = base.g, b = base.b, a = 0.85 }

          handles[#handles + 1] = rendering.draw_rectangle({
            filled = true,
            color = fill_color,
            left_top = { x = lx, y = ly },
            right_bottom = { x = rx, y = ry },
            surface = surface,
            visible = true,
          })
          handles[#handles + 1] = rendering.draw_rectangle({
            filled = false,
            width = 2,
            color = border_color,
            left_top = { x = lx, y = ly },
            right_bottom = { x = rx, y = ry },
            surface = surface,
            visible = true,
          })
          handles[#handles + 1] = rendering.draw_text({
            text = agent_id .. ": " .. label,
            surface = surface,
            target = { x = lx + 0.25, y = ly + 0.25 },
            color = border_color,
            scale = 0.9,
            alignment = "left",
            scale_with_zoom = false,
            visible = true,
          })
          rendered = rendered + 1
        end
      end
    end
  end

  storage.zone_overlays = handles
  return {
    rendered = rendered,
    overlay_enabled = true,
  }
end

function M.sync_zone_overlays(zones)
  local stored = {}
  if type(zones) == "table" then
    for _, zone in ipairs(zones) do
      if type(zone) == "table" and type(zone.area) == "table" then
        local lt = zone.area.left_top
        local rb = zone.area.right_bottom
        if type(lt) == "table" and type(rb) == "table" then
          stored[#stored + 1] = {
            reservation_id = zone.reservation_id,
            agent_id = tostring(zone.agent_id or "agent"),
            label = tostring(zone.label or "zone"),
            color = zone.color,
            strict = zone.strict == true,
            area = {
              left_top = { x = tonumber(lt.x) or 0, y = tonumber(lt.y) or 0 },
              right_bottom = { x = tonumber(rb.x) or 0, y = tonumber(rb.y) or 0 },
            },
          }
        end
      end
    end
  end
  storage.active_zones = stored
  return M.redraw_zone_overlays()
end

function M.sync_all_overlays()
  local slots = compute_stagger_slots()
  for _, agent_id in ipairs(sorted_agent_ids()) do
    local agent = storage.agents[agent_id]
    if agent then
      M.sync_agent_overlay(agent, slots[agent_id] or 0)
    end
  end
end

local MISSION_GOAL_MAX_CHARS = 160
local MISSION_BLOCKER_MAX_CHARS = 160
local MISSION_MAX_NODES = 12
local MISSION_VISIBLE_NODES = 6

local function sanitize_text_bounded(text, max_chars)
  if text == nil then
    return ""
  end
  local single = tostring(text):gsub("[\r\n\t]+", " "):gsub("^%s+", ""):gsub("%s+$", "")
  if #single > max_chars then
    return single:sub(1, math.max(1, max_chars - 3)) .. "..."
  end
  return single
end

function M.sync_mission_overlay(params)
  if type(params) ~= "table" or params.clear == true then
    storage.mission_overlay = nil
    M.refresh_all_guis()
    return {
      cleared = true,
      has_mission_overlay = false,
      mission_node_count = 0,
    }
  end

  local goal = sanitize_text_bounded(params.goal or "", MISSION_GOAL_MAX_CHARS)
  local preset = sanitize_text_bounded(params.preset or "", 32)
  local mode = sanitize_text_bounded(params.mode or "", 24)
  local runner_state = sanitize_text_bounded(params.runner_state or "", 24)
  local active_blocker = sanitize_text_bounded(params.active_blocker or "", MISSION_BLOCKER_MAX_CHARS)
  local dag_version = math.max(0, math.floor(tonumber(params.dag_version) or 0))
  local done_count = math.max(0, math.floor(tonumber(params.done_count) or 0))
  local total_count = math.max(0, math.floor(tonumber(params.total_count) or 0))
  local degraded_count = math.max(0, math.floor(tonumber(params.degraded_count) or 0))
  local blocked_count = math.max(0, math.floor(tonumber(params.blocked_count) or 0))

  local stored_nodes = {}
  if type(params.nodes) == "table" then
    for _, raw in ipairs(params.nodes) do
      if #stored_nodes >= MISSION_MAX_NODES then
        break
      end
      if type(raw) == "table" then
        local nid = sanitize_text_bounded(raw.id or "", 32)
        if nid ~= "" then
          local status_str = string.upper(sanitize_text_bounded(raw.status or "PENDING", 16))
          local title_str = sanitize_text_bounded(raw.title or nid, 48)
          local aid = raw.agent_id ~= nil and sanitize_text_bounded(raw.agent_id, 24) or nil
          if aid == "" then
            aid = nil
          end
          local reason = raw.reason ~= nil and sanitize_text_bounded(raw.reason, 96) or nil
          if reason == "" then
            reason = nil
          end
          stored_nodes[#stored_nodes + 1] = {
            id = nid,
            title = title_str,
            status = status_str,
            agent_id = aid,
            reason = reason,
          }
        end
      end
    end
  end

  if goal == "" and #stored_nodes == 0 and dag_version == 0 and active_blocker == "" and runner_state == "" then
    storage.mission_overlay = nil
    M.refresh_all_guis()
    return {
      cleared = true,
      has_mission_overlay = false,
      mission_node_count = 0,
    }
  end

  storage.mission_overlay = {
    goal = goal,
    preset = preset,
    mode = mode,
    llm_frozen = params.llm_frozen == true,
    runner_state = runner_state,
    dag_version = dag_version,
    done_count = done_count,
    total_count = total_count,
    degraded_count = degraded_count,
    blocked_count = blocked_count,
    active_blocker = active_blocker,
    nodes = stored_nodes,
  }
  M.refresh_all_guis()
  return {
    synced = true,
    has_mission_overlay = true,
    mission_node_count = #stored_nodes,
    dag_version = dag_version,
  }
end

function M.check_all_overlays()
  local report = {}
  local all_valid = true
  for _, agent_id in ipairs(sorted_agent_ids()) do
    local agent = storage.agents[agent_id]
    local objs = (agent and agent.render_objects) or {}
    local backing_ok = objs.backing ~= nil and objs.backing.valid == true
    local accent_ok = objs.accent ~= nil and objs.accent.valid == true
    local label_ok = objs.label ~= nil and objs.label.valid == true
    local thought_ok = objs.thought ~= nil and objs.thought.valid == true
    local valid = backing_ok and accent_ok and label_ok and thought_ok
    if not valid then
      all_valid = false
    end
    report[#report + 1] = {
      agent_id = agent_id,
      valid = valid,
      visible = label_ok and (objs.label.visible == true) or false,
      objects = {
        backing = backing_ok,
        accent = accent_ok,
        label = label_ok,
        thought = thought_ok,
      },
    }
  end
  local bubble_count = 0
  for _, bubble in pairs(storage.speech_bubbles or {}) do
    if bubble and bubble.render_obj and bubble.render_obj.valid then
      bubble_count = bubble_count + 1
    end
  end
  local comm_line_count = 0
  for _, line in ipairs(storage.comm_lines or {}) do
    if line and line.render_obj and line.render_obj.valid then
      comm_line_count = comm_line_count + 1
    end
  end
  local mission = storage.mission_overlay
  local has_mission = type(mission) == "table"
  local mission_nodes = has_mission and type(mission.nodes) == "table" and #mission.nodes or 0
  return {
    overlay_enabled = storage.overlay_enabled == true,
    all_valid = all_valid,
    agent_count = #report,
    zone_overlay_count = #(storage.zone_overlays or {}),
    active_speech_bubbles = bubble_count,
    active_comm_lines = comm_line_count,
    has_mission_overlay = has_mission,
    mission_node_count = mission_nodes,
    agents = report,
  }
end

function M.ensure_spectator(player_index)
  storage.spectators = storage.spectators or {}
  local spec = storage.spectators[player_index]
  if not spec then
    spec = {
      sidebar_open = false,
      pip_agent_id = nil,
      pip_zoom = 0.5,
      follow_agent_id = nil,
      prev_controller_type = nil,
      prev_character = nil,
      notice = nil,
    }
    storage.spectators[player_index] = spec
  end
  return spec
end

local STATUS_COLORS = {
  DONE = { r = 0.29, g = 0.87, b = 0.50, a = 1.0 },
  RUNNING = { r = 0.22, g = 0.74, b = 0.97, a = 1.0 },
  READY = { r = 0.94, g = 0.96, b = 0.98, a = 1.0 },
  PENDING = { r = 0.65, g = 0.70, b = 0.78, a = 1.0 },
  DEGRADED = { r = 0.98, g = 0.75, b = 0.14, a = 1.0 },
  BLOCKED = { r = 0.97, g = 0.35, b = 0.35, a = 1.0 },
}

local STATUS_SORT_RANK = {
  BLOCKED = 1,
  DEGRADED = 2,
  RUNNING = 3,
  READY = 4,
  PENDING = 5,
  DONE = 6,
}

local function ensure_toggle_chip(player)
  local flow = mod_gui.get_button_flow(player)
  local caption = "Agents: " .. tostring(count_valid_agents())
  local tooltip = "Toggle Agent Bridge spectator sidebar"
  local mission = storage.mission_overlay
  if type(mission) == "table" then
    local blocked = tonumber(mission.blocked_count) or 0
    local degraded = tonumber(mission.degraded_count) or 0
    local done_c = tonumber(mission.done_count) or 0
    local total_c = tonumber(mission.total_count) or 0
    if blocked > 0 then
      caption = caption .. " | ! " .. tostring(blocked) .. " BLOCKED"
    elseif degraded > 0 then
      caption = caption .. " | ! " .. tostring(degraded) .. " DEGRADED"
    elseif total_c > 0 then
      caption = caption .. " | " .. tostring(done_c) .. "/" .. tostring(total_c)
    end

    local parts = {}
    if mission.goal and mission.goal ~= "" then
      parts[#parts + 1] = "Goal: " .. mission.goal
    end
    if mission.active_blocker and mission.active_blocker ~= "" then
      parts[#parts + 1] = "Blocker: " .. mission.active_blocker
    end
    if #parts > 0 then
      tooltip = table.concat(parts, "\n")
    end
  end

  local btn = flow["agent_bridge_toggle_btn"]
  if btn and btn.valid then
    btn.caption = caption
    btn.tooltip = tooltip
  else
    flow.add({
      type = "button",
      name = "agent_bridge_toggle_btn",
      caption = caption,
      style = mod_gui.button_style,
      tooltip = tooltip,
    })
  end
end

local function render_mission_card(frame)
  local m = storage.mission_overlay
  if type(m) ~= "table" then
    return
  end

  local card = frame.add({
    type = "frame",
    name = "agent_bridge_mission_card",
    direction = "vertical",
  })
  card.style.maximal_width = 304

  local tag_parts = {}
  if m.preset and m.preset ~= "" then
    tag_parts[#tag_parts + 1] = string.upper(m.preset)
  end
  if m.mode and m.mode ~= "" then
    tag_parts[#tag_parts + 1] = string.upper(m.mode)
  end
  local header = ""
  if #tag_parts > 0 then
    header = "[" .. table.concat(tag_parts, " · ") .. "] "
  end
  header = header .. "DAG v" .. tostring(m.dag_version or 0) .. " (" .. tostring(m.done_count or 0) .. "/" .. tostring(m.total_count or 0) .. ")"
  if m.llm_frozen then
    header = header .. " [FROZEN]"
  end
  if m.runner_state and m.runner_state ~= "" and m.runner_state ~= "idle" then
    header = header .. " · " .. string.upper(m.runner_state)
  end

  local hdr_lbl = card.add({
    type = "label",
    name = "agent_bridge_mission_header",
    caption = header,
  })
  hdr_lbl.style.font_color = { r = 0.22, g = 0.74, b = 0.97, a = 1.0 }

  if m.goal and m.goal ~= "" then
    local goal_lbl = card.add({
      type = "label",
      name = "agent_bridge_mission_goal",
      caption = m.goal,
    })
    goal_lbl.style.single_line = false
    goal_lbl.style.maximal_width = 288
  end

  local blocked = tonumber(m.blocked_count) or 0
  local degraded = tonumber(m.degraded_count) or 0
  local has_blocker = blocked > 0 or degraded > 0 or (m.active_blocker and m.active_blocker ~= "")
  if has_blocker then
    local b_prefix = blocked > 0 and "! BLOCKED: " or "! DEGRADED: "
    local b_text = (m.active_blocker and m.active_blocker ~= "") and m.active_blocker or (
      blocked > 0 and (tostring(blocked) .. " milestone(s) blocked") or (tostring(degraded) .. " milestone(s) degraded")
    )
    local b_lbl = card.add({
      type = "label",
      name = "agent_bridge_blocker_banner",
      caption = b_prefix .. b_text,
    })
    b_lbl.style.single_line = false
    b_lbl.style.maximal_width = 288
    b_lbl.style.font_color = blocked > 0 and STATUS_COLORS.BLOCKED or STATUS_COLORS.DEGRADED
  end

  local nodes = m.nodes
  if type(nodes) == "table" and #nodes > 0 then
    local ranked = {}
    for idx, node in ipairs(nodes) do
      ranked[#ranked + 1] = { idx = idx, node = node, rank = STATUS_SORT_RANK[node.status] or 5 }
    end
    table.sort(ranked, function(a, b)
      if a.rank ~= b.rank then
        return a.rank < b.rank
      end
      return a.idx < b.idx
    end)

    local list_flow = card.add({
      type = "flow",
      name = "agent_bridge_mission_nodes",
      direction = "vertical",
    })
    for i = 1, math.min(#ranked, MISSION_VISIBLE_NODES) do
      local n = ranked[i].node
      local line = "[" .. tostring(n.status) .. "] " .. tostring(n.title or n.id)
      if n.agent_id and n.agent_id ~= "" then
        line = line .. " (" .. tostring(n.agent_id) .. ")"
      end
      local n_lbl = list_flow.add({
        type = "label",
        name = "agent_bridge_mission_node_" .. tostring(i),
        caption = line,
      })
      n_lbl.style.font_color = STATUS_COLORS[n.status] or MUTED_COLOR
      n_lbl.style.maximal_width = 288
    end
  end
end

function M.render_player_gui(player)
  if not player or not player.valid then
    return
  end
  local spec = M.ensure_spectator(player.index)
  ensure_toggle_chip(player)

  local existing = player.gui.left["agent_bridge_sidebar"]
  if not spec.sidebar_open then
    if existing and existing.valid then
      existing.destroy()
    end
    return
  end

  if existing and existing.valid then
    existing.destroy()
  end

  local frame = player.gui.left.add({
    type = "frame",
    name = "agent_bridge_sidebar",
    direction = "vertical",
    caption = "Agent Bridge",
  })
  frame.style.maximal_width = 320
  frame.style.maximal_height = 680

  local top_row = frame.add({ type = "flow", direction = "horizontal" })
  top_row.add({
    type = "button",
    name = "agent_bridge_overlay_toggle",
    caption = (storage.overlay_enabled and "Overlay: ON" or "Overlay: OFF"),
  })

  if spec.follow_agent_id then
    local follow_bar = frame.add({ type = "flow", direction = "horizontal" })
    follow_bar.add({
      type = "label",
      caption = "Following: " .. tostring(spec.follow_agent_id),
    })
    follow_bar.add({
      type = "button",
      name = "agent_bridge_exit_follow",
      caption = "Exit Follow",
    })
  end

  if spec.notice and spec.notice ~= "" then
    frame.add({
      type = "label",
      name = "agent_bridge_notice",
      caption = spec.notice,
    })
  end

  render_mission_card(frame)

  local scroll = frame.add({
    type = "scroll-pane",
    name = "agent_bridge_roster_scroll",
    direction = "vertical",
  })
  scroll.style.maximal_height = (storage.mission_overlay ~= nil) and 210 or 300
  scroll.style.minimal_width = 296

  local entries = ordered_roster_entries()
  if #entries == 0 then
    scroll.add({
      type = "label",
      caption = "No active agents.",
    })
  else
    for _, entry in ipairs(entries) do
      local agent_id = entry.agent_id
      local agent = entry.agent
      local row = scroll.add({ type = "flow", direction = "horizontal" })
      if entry.depth > 0 then
        row.style.left_padding = entry.depth * 12
      end
      local state_text = agent.paused and "PAUSED" or ((agent.active_task and agent.active_task.kind) or "idle")
      local prefix = entry.depth > 0 and "|- " or ""
      local role_tag = (agent.role and agent.role ~= "" and agent.role ~= "engineer") and (" [" .. agent.role .. "]") or ""
      local orphan_tag = (entry.depth == 0 and agent.parent_agent_id and agent.parent_agent_id ~= "") and (" <- " .. agent.parent_agent_id) or ""
      local lbl = row.add({
        type = "label",
        caption = prefix .. agent_id .. orphan_tag .. role_tag .. " (" .. state_text .. ")",
      })
      lbl.style.font_color = M.hex_to_color(agent.color)

      row.add({
        type = "button",
        name = "agent_bridge_pip_" .. agent_id,
        caption = "PiP",
        tags = { action = "pip", agent_id = agent_id },
      })
      row.add({
        type = "button",
        name = "agent_bridge_follow_" .. agent_id,
        caption = "Follow",
        tags = { action = "follow", agent_id = agent_id },
      })
    end
  end

  if spec.pip_agent_id then
    local pip_header = frame.add({ type = "flow", direction = "horizontal" })
    pip_header.add({
      type = "label",
      caption = "PiP: " .. tostring(spec.pip_agent_id),
    })
    for _, zoom in ipairs(ZOOM_LEVELS) do
      pip_header.add({
        type = "button",
        name = "agent_bridge_zoom_" .. tostring(zoom):gsub("%.", "_"),
        caption = tostring(zoom) .. "x",
        tags = { action = "pip_zoom", zoom = zoom },
      })
    end
    pip_header.add({
      type = "button",
      name = "agent_bridge_pip_close",
      caption = "X",
      tags = { action = "pip_close" },
    })

    local pip_agent = storage.agents[spec.pip_agent_id]
    if pip_agent and pip_agent.entity and pip_agent.entity.valid then
      local cam = frame.add({
        type = "camera",
        name = "agent_bridge_pip_camera",
        position = pip_agent.entity.position,
        surface_index = pip_agent.entity.surface.index,
        zoom = spec.pip_zoom or 0.5,
      })
      cam.entity = pip_agent.entity
      cam.style.minimal_width = 256
      cam.style.minimal_height = 192
      cam.style.maximal_width = 256
      cam.style.maximal_height = 192
    else
      local placeholder = frame.add({
        type = "frame",
        name = "agent_bridge_pip_offline",
        direction = "vertical",
      })
      placeholder.style.minimal_width = 256
      placeholder.style.minimal_height = 192
      placeholder.add({
        type = "label",
        caption = "Target offline",
      })
    end
  end
end

function M.refresh_all_guis()
  for _, player in pairs(game.connected_players) do
    if player and player.valid then
      M.render_player_gui(player)
    end
  end
end

function M.update_pip_cameras()
  for _, player in pairs(game.connected_players) do
    if player and player.valid then
      local spec = storage.spectators and storage.spectators[player.index]
      if spec and spec.sidebar_open and spec.pip_agent_id then
        local sidebar = player.gui.left["agent_bridge_sidebar"]
        if sidebar and sidebar.valid then
          local cam = sidebar["agent_bridge_pip_camera"]
          local agent = storage.agents[spec.pip_agent_id]
          if agent and agent.entity and agent.entity.valid then
            if cam and cam.valid then
              cam.position = agent.entity.position
              cam.surface_index = agent.entity.surface.index
              cam.zoom = spec.pip_zoom or 0.5
              cam.entity = agent.entity
            else
              M.render_player_gui(player)
            end
          elseif cam and cam.valid then
            M.render_player_gui(player)
          end
        end
      end
    end
  end
end

local function exit_follow(player, spec)
  pcall(function()
    player.centered_on = nil
  end)
  pcall(function()
    player.exit_remote_view()
  end)
  if spec.prev_character and spec.prev_character.valid and player.controller_type == defines.controllers.remote then
    pcall(function()
      player.set_controller({
        type = defines.controllers.character,
        character = spec.prev_character,
      })
    end)
  end
  spec.follow_agent_id = nil
  spec.prev_controller_type = nil
  spec.prev_character = nil
end

function M.on_agent_removed(agent_id, reason, skip_gui_refresh)
  local agent = storage.agents and storage.agents[agent_id]
  if agent then
    M.destroy_agent_overlay(agent)
  end
  M.clear_agent_comms(agent_id)

  local label_reason = tostring(reason or "offline")
  for _, player in pairs(game.connected_players) do
    if player and player.valid then
      local spec = M.ensure_spectator(player.index)
      local changed = false
      if spec.follow_agent_id == agent_id then
        exit_follow(player, spec)
        spec.notice = agent_id .. " went offline (" .. label_reason .. ")"
        changed = true
      end
      if spec.pip_agent_id == agent_id then
        spec.notice = agent_id .. " went offline (" .. label_reason .. ")"
        changed = true
      end
      if not skip_gui_refresh then
        if changed or spec.sidebar_open then
          M.render_player_gui(player)
        else
          ensure_toggle_chip(player)
        end
      end
    end
  end
end

function M.handle_gui_click(event)
  local element = event.element
  if not element or not element.valid then
    return
  end
  local player = game.get_player(event.player_index)
  if not player or not player.valid then
    return
  end
  local spec = M.ensure_spectator(player.index)
  local name = element.name or ""
  local tags = element.tags or {}

  if name == "agent_bridge_toggle_btn" then
    spec.sidebar_open = not spec.sidebar_open
    spec.notice = nil
    M.render_player_gui(player)
    return
  end

  if name == "agent_bridge_overlay_toggle" then
    storage.overlay_enabled = not (storage.overlay_enabled == true)
    if not storage.overlay_enabled then
      M.clear_comms_overlays()
    end
    M.sync_all_overlays()
    M.redraw_zone_overlays()
    M.refresh_all_guis()
    return
  end

  if name == "agent_bridge_exit_follow" then
    exit_follow(player, spec)
    spec.notice = nil
    M.render_player_gui(player)
    return
  end

  if tags.action == "pip" and tags.agent_id then
    spec.pip_agent_id = tostring(tags.agent_id)
    spec.notice = nil
    M.render_player_gui(player)
    return
  end

  if tags.action == "pip_zoom" and type(tags.zoom) == "number" then
    spec.pip_zoom = tags.zoom
    M.render_player_gui(player)
    return
  end

  if tags.action == "pip_close" then
    spec.pip_agent_id = nil
    M.render_player_gui(player)
    return
  end

  if tags.action == "follow" and tags.agent_id then
    local target_id = tostring(tags.agent_id)
    local agent = storage.agents[target_id]
    if agent and agent.entity and agent.entity.valid then
      if not spec.follow_agent_id then
        spec.prev_controller_type = player.controller_type
        spec.prev_character = player.character
      end
      local ok = pcall(function()
        player.set_controller({
          type = defines.controllers.remote,
          surface = agent.entity.surface,
          position = agent.entity.position,
        })
        player.centered_on = agent.entity
      end)
      if ok then
        spec.follow_agent_id = target_id
        spec.notice = nil
      end
    else
      spec.notice = target_id .. " is offline"
    end
    M.render_player_gui(player)
  end
end

return M
