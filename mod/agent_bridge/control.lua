-- Agent Bridge companion mod entrypoint for Factorio 2.1 base game.
-- All mutable state lives in `storage`; zero mutable file-local caches.

local overlay = require("overlay")
local telemetry = require("telemetry")
local pathing = require("pathing")
local actions = require("actions")
local scan = require("scan")
local coordination = require("coordination")
local world_events = require("world_events")

local PALETTE = {
  "#38BDF8",
  "#F472B6",
  "#FACC15",
  "#A78BFA",
  "#FB923C",
  "#2DD4BF",
}

local FREEPLAY_KIT = {
  { name = "iron-plate", count = 8 },
  { name = "wood", count = 1 },
  { name = "pistol", count = 1 },
  { name = "firearm-magazine", count = 10 },
  { name = "burner-mining-drill", count = 1 },
  { name = "stone-furnace", count = 1 },
}

local MAX_LANDMARKS = 500
local ROLE_MAX_CHARS = 24
local MAX_BATCH_OPS = 16
local REFLEX_COOLDOWN_TICKS = 30
local REFLEX_RETREAT_TILES = 6.0
local B64_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

local function round2(value)
  return math.floor((value * 100) + 0.5) / 100
end

local function sanitize_role(raw_role)
  if raw_role == nil then
    return "engineer"
  end
  local cleaned = tostring(raw_role):gsub("[\r\n\t]+", " "):gsub("^%s+", ""):gsub("%s+$", "")
  if cleaned == "" then
    return "engineer"
  end
  if #cleaned > ROLE_MAX_CHARS then
    return cleaned:sub(1, ROLE_MAX_CHARS)
  end
  return cleaned
end

local function base64_decode(data)
  local cleaned = tostring(data):gsub("[^" .. B64_CHARS .. "=]", "")
  return (cleaned:gsub(".", function(x)
    if x == "=" then
      return ""
    end
    local idx = B64_CHARS:find(x, 1, true)
    if not idx then
      return ""
    end
    local r = ""
    local f = idx - 1
    for i = 6, 1, -1 do
      r = r .. (f % 2 ^ i - f % 2 ^ (i - 1) > 0 and "1" or "0")
    end
    return r
  end):gsub("%d%d%d?%d?%d?%d?%d?%d?", function(x)
    if #x ~= 8 then
      return ""
    end
    local c = 0
    for i = 1, 8 do
      c = c + (x:sub(i, i) == "1" and 2 ^ (8 - i) or 0)
    end
    return string.char(c)
  end))
end

local function seed_existing_poles()
  local surface = game.surfaces["nauvis"] or game.surfaces[1]
  if not surface then
    return
  end
  local poles = surface.find_entities_filtered({ type = "electric-pole" })
  for _, pole in ipairs(poles) do
    if pole and pole.valid and pole.unit_number then
      storage.tracked_poles[pole.unit_number] = pole
    end
  end
end

local function ensure_storage()
  storage.agents = storage.agents or {}
  storage.spectators = storage.spectators or {}
  storage.entity_owners = storage.entity_owners or {}
  storage.human_entities = storage.human_entities or {}
  storage.tracked_poles = storage.tracked_poles or {}
  storage.landmarks = storage.landmarks or {}
  storage.path_requests = storage.path_requests or {}
  storage.path_retries = storage.path_retries or {}
  storage.zone_overlays = storage.zone_overlays or {}
  storage.active_zones = storage.active_zones or {}
  storage.speech_bubbles = storage.speech_bubbles or {}
  storage.comm_lines = storage.comm_lines or {}
  storage.script_craft_triggers = storage.script_craft_triggers or {}
  world_events.ensure_storage()
  if storage.next_task_seq == nil then
    storage.next_task_seq = 0
  end
  if storage.overlay_enabled == nil then
    storage.overlay_enabled = true
  end
  if storage.next_color_index == nil then
    storage.next_color_index = 1
  end

  for _, agent in pairs(storage.agents) do
    agent.stats = agent.stats or { mined = 0, crafted = 0, placed = 0 }
    agent.path_waypoints = agent.path_waypoints or {}
    agent.render_objects = agent.render_objects or {}
    agent.active_task = agent.active_task or { kind = "idle", status = "idle" }
    agent.completed_tasks = agent.completed_tasks or {}
    agent.completed_task_order = agent.completed_task_order or {}
    if agent.paused == nil then
      agent.paused = false
    end
    if agent.reflex_retreat_on_damage == nil then
      agent.reflex_retreat_on_damage = true
    end
    if agent.thought_summary == nil then
      agent.thought_summary = ""
    end
    if agent.thought_tick == nil then
      agent.thought_tick = 0
    end
    if agent.role == nil or agent.role == "" then
      agent.role = "engineer"
    end
  end

  if not storage.poles_seeded then
    seed_existing_poles()
    storage.poles_seeded = true
  end
end

local function make_ok(req_id, data)
  return {
    req_id = req_id or "",
    tick = game.tick,
    ok = true,
    data = data,
    error = nil,
  }
end

local function make_err(req_id, code, message, details, hint)
  return {
    req_id = req_id or "",
    tick = game.tick,
    ok = false,
    data = nil,
    error = {
      code = code,
      message = message,
      details = details or {},
      hint = hint or "",
    },
  }
end

local function pick_agent_color()
  local used = {}
  for _, agent in pairs(storage.agents) do
    if agent.color then
      used[agent.color] = true
    end
  end
  for _, color in ipairs(PALETTE) do
    if not used[color] then
      return color
    end
  end
  local idx = ((storage.next_color_index - 1) % #PALETTE) + 1
  storage.next_color_index = idx + 1
  return PALETTE[idx]
end

local function record_landmark(kind, name, pos, agent_id)
  if not pos then
    return
  end
  local landmarks = storage.landmarks
  landmarks[#landmarks + 1] = {
    kind = kind,
    name = name,
    x = math.floor((pos.x * 100) + 0.5) / 100,
    y = math.floor((pos.y * 100) + 0.5) / 100,
    agent_id = agent_id,
    tick = game.tick,
  }
  while #landmarks > MAX_LANDMARKS do
    table.remove(landmarks, 1)
  end
end

local function remove_agent_record(agent_id, reason, destroy_entity)
  local agent = storage.agents[agent_id]
  if not agent then
    return false
  end
  pathing.clear_agent_requests(agent_id, nil)
  overlay.on_agent_removed(agent_id, reason, true)
  if destroy_entity and agent.entity and agent.entity.valid then
    agent.entity.destroy()
  end
  storage.agents[agent_id] = nil
  overlay.sync_all_overlays()
  overlay.refresh_all_guis()
  return true
end

local function require_agent(req_id, agent_id)
  if not agent_id or agent_id == "" then
    return nil, make_err(req_id, "INVALID_PARAMS", "Missing agent_id", {}, "Provide agent_id in the RPC request.")
  end
  local agent = storage.agents[agent_id]
  if not agent or not agent.entity or not agent.entity.valid then
    if agent then
      remove_agent_record(agent_id, "invalid_entity", false)
    end
    return nil, make_err(
      req_id,
      "AGENT_NOT_FOUND",
      "Agent '" .. tostring(agent_id) .. "' does not exist",
      { agent_id = agent_id },
      "Spawn the agent via spawn_agent first."
    )
  end
  return agent, nil
end

local function handle_ping(req)
  local surface = game.surfaces["nauvis"] or game.surfaces[1]
  local map_seed = nil
  if surface then
    local ok_seed, seed_val = pcall(function()
      return surface.map_gen_settings and surface.map_gen_settings.seed
    end)
    if ok_seed and type(seed_val) == "number" then
      map_seed = math.floor(seed_val)
    end
  end
  return make_ok(req.req_id, {
    pong = true,
    mod = "agent_bridge",
    version = script.active_mods["agent_bridge"] or "0.1.0",
    factorio_version = script.active_mods["base"] or "",
    active_mods = script.active_mods,
    tick = game.tick,
    map_seed = map_seed,
  })
end

local function handle_spawn_agent(req)
  local params = req.params or {}
  local agent_id = req.agent_id or params.agent_id
  if type(agent_id) ~= "string" or agent_id == "" then
    return make_err(req.req_id, "INVALID_PARAMS", "agent_id must be a non-empty string", {}, "Pass agent_id in request or params.")
  end

  local existing = storage.agents[agent_id]
  if existing and existing.entity and existing.entity.valid then
    return make_err(
      req.req_id,
      "AGENT_ALREADY_EXISTS",
      "Agent '" .. agent_id .. "' already exists",
      { agent_id = agent_id, unit_number = existing.entity.unit_number },
      "Despawn the existing agent or choose a new agent_id."
    )
  elseif existing then
    remove_agent_record(agent_id, "replaced", false)
  end

  local starter_kit = params.starter_kit or "freeplay"
  if starter_kit ~= "freeplay" and starter_kit ~= "empty" then
    return make_err(
      req.req_id,
      "INVALID_PARAMS",
      "starter_kit must be 'freeplay' or 'empty'",
      { starter_kit = starter_kit },
      "Set starter_kit to 'freeplay' or 'empty'."
    )
  end

  local parent_agent_id = nil
  if params.parent_agent_id ~= nil then
    if type(params.parent_agent_id) ~= "string" then
      return make_err(
        req.req_id,
        "INVALID_PARAMS",
        "parent_agent_id must be a string or null",
        {},
        "Pass parent_agent_id as a string or omit it."
      )
    end
    local trimmed_parent = params.parent_agent_id:gsub("^%s+", ""):gsub("%s+$", "")
    if trimmed_parent ~= "" then
      parent_agent_id = trimmed_parent
    end
  end

  if params.role ~= nil and type(params.role) ~= "string" then
    return make_err(
      req.req_id,
      "INVALID_PARAMS",
      "role must be a string",
      {},
      "Pass role as a string up to 24 characters."
    )
  end
  local role = sanitize_role(params.role)

  local reflex_retreat_on_damage = true
  if params.reflex_retreat_on_damage ~= nil then
    if type(params.reflex_retreat_on_damage) ~= "boolean" then
      return make_err(
        req.req_id,
        "INVALID_PARAMS",
        "reflex_retreat_on_damage must be a boolean",
        {},
        "Pass reflex_retreat_on_damage as true or false."
      )
    end
    reflex_retreat_on_damage = params.reflex_retreat_on_damage
  end

  local surface = game.surfaces["nauvis"] or game.surfaces[1]
  local force_name = params.force or "player"
  local force = game.forces[force_name] or game.forces["player"]
  local target_pos = params.position or { x = 0, y = 0 }
  local spawn_pos = surface.find_non_colliding_position("character", target_pos, 32, 0.5) or target_pos

  local entity = surface.create_entity({
    name = "character",
    position = spawn_pos,
    force = force,
  })
  if not entity or not entity.valid then
    return make_err(
      req.req_id,
      "SPAWN_FAILED",
      "Failed to create character entity for agent '" .. agent_id .. "'",
      { position = spawn_pos },
      "Provide a clear spawn position away from water or cliffs."
    )
  end

  local color = nil
  if type(params.color) == "string" and params.color:match("^#%x%x%x%x%x%x$") then
    color = params.color:upper()
  else
    color = pick_agent_color()
  end
  entity.color = overlay.hex_to_color(color)

  if starter_kit == "freeplay" then
    for _, item in ipairs(FREEPLAY_KIT) do
      entity.insert(item)
    end
  end

  local agent = {
    agent_id = agent_id,
    parent_agent_id = parent_agent_id,
    role = role,
    color = color,
    entity = entity,
    unit_number = entity.unit_number,
    force_name = force.name,
    paused = false,
    reflex_retreat_on_damage = reflex_retreat_on_damage,
    last_reflex_tick = -REFLEX_COOLDOWN_TICKS,
    active_task = {
      task_id = nil,
      kind = "idle",
      status = "idle",
      target = nil,
      started_tick = game.tick,
      eta_tick = nil,
    },
    completed_tasks = {},
    completed_task_order = {},
    path_waypoints = {},
    thought_summary = "",
    thought_tick = 0,
    stats = { mined = 0, crafted = 0, placed = 0 },
    render_objects = {},
  }
  storage.agents[agent_id] = agent

  overlay.sync_all_overlays()
  overlay.refresh_all_guis()

  return make_ok(req.req_id, telemetry.serialize_agent(agent, true))
end

local function handle_despawn_agent(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local _, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  remove_agent_record(agent_id, "despawned", true)
  return make_ok(req.req_id, { agent_id = agent_id, despawned = true })
end

local function handle_list_agents(req)
  local ids = {}
  for agent_id, _ in pairs(storage.agents) do
    ids[#ids + 1] = agent_id
  end
  table.sort(ids)

  local list = {}
  for _, agent_id in ipairs(ids) do
    local agent = storage.agents[agent_id]
    if agent and agent.entity and agent.entity.valid then
      list[#list + 1] = telemetry.serialize_agent(agent, true)
    elseif agent then
      remove_agent_record(agent_id, "invalid_entity", false)
    end
  end

  return make_ok(req.req_id, {
    overlay_enabled = storage.overlay_enabled == true,
    agents = list,
  })
end

local function handle_get_state(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, telemetry.serialize_agent(agent, true))
end

local function handle_set_agent_thought(req)
  local params = req.params or {}
  local agent_id = req.agent_id or params.agent_id
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  local sanitized = overlay.sanitize_thought(params.thought or "")
  agent.thought_summary = sanitized
  agent.thought_tick = game.tick
  overlay.sync_all_overlays()
  return make_ok(req.req_id, {
    agent_id = agent_id,
    thought_summary = sanitized,
    thought_tick = agent.thought_tick,
  })
end

local function handle_set_agent_paused(req)
  local params = req.params or {}
  local agent_id = req.agent_id or params.agent_id
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  if type(params.paused) ~= "boolean" then
    return make_err(req.req_id, "INVALID_PARAMS", "paused must be a boolean", {}, "Pass { paused: true | false }.")
  end
  agent.paused = params.paused
  overlay.sync_all_overlays()
  overlay.refresh_all_guis()
  return make_ok(req.req_id, {
    agent_id = agent_id,
    paused = agent.paused,
  })
end

local function handle_set_overlay_enabled(req)
  local params = req.params or {}
  if type(params.enabled) ~= "boolean" then
    return make_err(req.req_id, "INVALID_PARAMS", "enabled must be a boolean", {}, "Pass { enabled: true | false }.")
  end
  storage.overlay_enabled = params.enabled
  if not storage.overlay_enabled then
    overlay.clear_comms_overlays()
  end
  overlay.sync_all_overlays()
  overlay.redraw_zone_overlays()
  overlay.refresh_all_guis()
  return make_ok(req.req_id, {
    enabled = storage.overlay_enabled,
  })
end

local function handle_get_telemetry(req)
  return make_ok(req.req_id, telemetry.collect(req.params or {}))
end

local function handle_poll_world_events(req)
  local params = req.params or {}
  return make_ok(req.req_id, world_events.collect_after(params.after_world_event_id or 0))
end

local function handle_set_agent_reflex(req)
  local params = req.params or {}
  local agent_id = req.agent_id or params.agent_id
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  if type(params.reflex_retreat_on_damage) ~= "boolean" then
    return make_err(
      req.req_id,
      "INVALID_PARAMS",
      "reflex_retreat_on_damage must be a boolean",
      {},
      "Pass { reflex_retreat_on_damage: true | false }."
    )
  end
  agent.reflex_retreat_on_damage = params.reflex_retreat_on_damage
  return make_ok(req.req_id, {
    agent_id = agent_id,
    reflex_retreat_on_damage = agent.reflex_retreat_on_damage,
  })
end

local function handle_check_overlays(req)
  return make_ok(req.req_id, overlay.check_all_overlays())
end

local function require_unpaused_agent(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return nil, err
  end
  if agent.paused then
    return nil, make_err(
      req.req_id,
      "AGENT_PAUSED",
      "Agent '" .. agent.agent_id .. "' is currently paused",
      { agent_id = agent.agent_id, action = req.action },
      "Resume the agent via POST /api/agents/{id}/resume before dispatching actions."
    )
  end
  return agent, nil
end

local function wrap_action_result(req_id, data, err_obj)
  if err_obj then
    return make_err(req_id, err_obj.code or "ACTION_FAILED", err_obj.message or "Action failed", err_obj.details, err_obj.hint)
  end
  return make_ok(req_id, data)
end

local function handle_move_to(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local params = req.params or {}
  local x = tonumber(params.x)
  local y = tonumber(params.y)
  if x == nil or y == nil then
    return make_err(req.req_id, "INVALID_PARAMS", "move_to requires numeric x and y", params, "Pass numeric { x, y } coordinates.")
  end
  local radius = tonumber(params.radius) or 1.0
  if radius < 0.2 then
    radius = 0.2
  elseif radius > 16.0 then
    radius = 16.0
  end
  actions.cancel_active_task(agent, true)
  local data = pathing.start_move_to(agent, { x = x, y = y }, radius)
  overlay.sync_all_overlays()
  return make_ok(req.req_id, data)
end

local function handle_mine_nearest(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.mine_nearest(agent, req.params or {})
  if not act_err then
    overlay.sync_all_overlays()
  end
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_craft_item(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.craft_item(agent, req.params or {})
  if not act_err then
    overlay.sync_all_overlays()
  end
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_place_entity(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.place_entity(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_rotate_entity(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.rotate_entity(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_pick_up_entity(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.pick_up_entity(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_repair_entity(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.repair_entity(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_insert_items(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.insert_items(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_take_items(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.take_items(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_set_recipe(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.set_recipe(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_set_research(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.set_research(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_cancel_task(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  local data = actions.cancel_active_task(agent, true)
  overlay.sync_all_overlays()
  return make_ok(req.req_id, data)
end

local function handle_get_task_status(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, actions.get_task_status(agent, req.params or {}))
end

local function handle_wait_ticks(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = actions.wait_ticks(agent, req.params or {})
  if not act_err then
    overlay.sync_all_overlays()
  end
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_scan_resources(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, scan.scan_resources(agent, req.params or {}))
end

local function handle_scan_entities(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, scan.scan_entities(agent, req.params or {}))
end

local function handle_scan_hostiles(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, scan.scan_hostiles(agent, req.params or {}))
end

local function handle_scan_water_edges(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, scan.scan_water_edges(agent, req.params or {}))
end

local function handle_scan_buildable_area(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, scan.scan_buildable_area(agent, req.params or {}))
end

local function handle_save_checkpoint(req)
  local params = req.params or {}
  local name = params.name
  if type(name) ~= "string" or #name < 1 or #name > 48 or not name:match("^[A-Za-z0-9_-]+$") then
    return make_err(
      req.req_id,
      "INVALID_PARAMS",
      "Checkpoint name must match ^[A-Za-z0-9_-]{1,48}$",
      { name = name },
      "Provide a safe checkpoint name using letters, digits, underscores, or hyphens (1..48 chars)."
    )
  end
  local ok_save, save_err = pcall(function()
    game.server_save(name)
  end)
  if not ok_save then
    return make_err(
      req.req_id,
      "CHECKPOINT_FAILED",
      "game.server_save failed: " .. tostring(save_err),
      { name = name },
      "Ensure Factorio is running as a multiplayer server with a writable saves directory."
    )
  end
  return make_ok(req.req_id, {
    saved = true,
    name = name,
    tick = game.tick,
  })
end

local function is_human_owned_entity(entity)
  local unit_num = entity and entity.unit_number
  return unit_num ~= nil and storage.human_entities ~= nil and storage.human_entities[unit_num] == true
end

local function find_drill_target_entity(surface, entity_name, preferred_agent_id, origin_pos)
  local candidates = surface.find_entities_filtered({ name = entity_name, force = "player" })
  local best_pref = nil
  local best_owned = nil
  local best_pref_d = math.huge
  local best_owned_d = math.huge

  for _, ent in ipairs(candidates) do
    if ent and ent.valid and not is_human_owned_entity(ent) then
      local owner = ent.unit_number and storage.entity_owners and storage.entity_owners[ent.unit_number] or nil
      local is_human_label = type(owner) == "string" and owner:sub(1, 6) == "human:"
      if owner ~= nil and not is_human_label then
        local dx = ent.position.x - origin_pos.x
        local dy = ent.position.y - origin_pos.y
        local d = math.sqrt(dx * dx + dy * dy)
        if preferred_agent_id ~= nil then
          if owner == preferred_agent_id and d < best_pref_d then
            best_pref_d = d
            best_pref = ent
          end
        elseif d < best_owned_d then
          best_owned_d = d
          best_owned = ent
        end
      end
    end
  end
  if preferred_agent_id ~= nil then
    return best_pref
  end
  return best_owned
end

local function handle_trigger_drill(req)
  local params = req.params or {}
  local kind = params.kind
  if kind ~= "furnace_loss" and kind ~= "power_outage" and kind ~= "defense_drill" then
    return make_err(
      req.req_id,
      "INVALID_PARAMS",
      "Unknown drill kind: " .. tostring(kind),
      { kind = kind },
      "Use kind in {'furnace_loss', 'power_outage', 'defense_drill'}."
    )
  end

  local surface = game.surfaces["nauvis"] or game.surfaces[1]
  if not surface then
    return make_err(req.req_id, "SURFACE_NOT_FOUND", "No active surface available", {}, "Verify world is loaded.")
  end

  local preferred_agent_id = type(params.agent_id) == "string" and params.agent_id ~= "" and params.agent_id or nil
  local origin = { x = 0, y = 0 }
  if type(params.position) == "table" and tonumber(params.position.x) and tonumber(params.position.y) then
    origin = { x = tonumber(params.position.x), y = tonumber(params.position.y) }
  elseif preferred_agent_id and storage.agents[preferred_agent_id] and storage.agents[preferred_agent_id].entity and storage.agents[preferred_agent_id].entity.valid then
    local apos = storage.agents[preferred_agent_id].entity.position
    origin = { x = apos.x, y = apos.y }
  end

  if kind == "furnace_loss" then
    local target = find_drill_target_entity(surface, "stone-furnace", preferred_agent_id, origin)
    if not target then
      return make_err(
        req.req_id,
        "ENTITY_NOT_FOUND",
        "No eligible non-human stone-furnace found for furnace_loss drill",
        { kind = kind, agent_id = preferred_agent_id },
        "Build an agent-owned stone-furnace before triggering furnace_loss."
      )
    end
    local unit_num = target.unit_number
    local owner = unit_num and storage.entity_owners and storage.entity_owners[unit_num] or nil
    local pos = { x = round2(target.position.x), y = round2(target.position.y) }
    local ok_die = pcall(function()
      target.die("enemy")
    end)
    if (not ok_die) or target.valid then
      pcall(function()
        target.destroy({ raise_destroy = true })
      end)
    end
    return make_ok(req.req_id, {
      triggered = true,
      kind = "furnace_loss",
      entity_name = "stone-furnace",
      unit_number = unit_num,
      owner_agent_id = owner,
      position = pos,
      tick = game.tick,
    })
  end

  if kind == "power_outage" then
    local pole = find_drill_target_entity(surface, "small-electric-pole", preferred_agent_id, origin)
    if pole then
      local unit_num = pole.unit_number
      local owner = unit_num and storage.entity_owners and storage.entity_owners[unit_num] or nil
      local pos = { x = round2(pole.position.x), y = round2(pole.position.y) }
      local ok_die = pcall(function()
        pole.die("enemy")
      end)
      if (not ok_die) or pole.valid then
        pcall(function()
          pole.destroy({ raise_destroy = true })
        end)
      end
      return make_ok(req.req_id, {
        triggered = true,
        kind = "power_outage",
        mode = "pole_destroyed",
        entity_name = "small-electric-pole",
        unit_number = unit_num,
        owner_agent_id = owner,
        position = pos,
        tick = game.tick,
      })
    end

    local boiler = find_drill_target_entity(surface, "boiler", preferred_agent_id, origin)
    if boiler then
      local fuel_inv = scan.get_fuel_inventory_safe(boiler)
      local drained = 0
      if fuel_inv and fuel_inv.valid then
        local contents = fuel_inv.get_contents()
        if type(contents) == "table" then
          for k, v in pairs(contents) do
            if type(v) == "table" and type(v.name) == "string" then
              drained = drained + (v.count or 0)
            elseif type(k) == "string" and type(v) == "number" then
              drained = drained + v
            end
          end
        end
        pcall(function()
          fuel_inv.clear()
        end)
      end
      return make_ok(req.req_id, {
        triggered = true,
        kind = "power_outage",
        mode = "boiler_fuel_drained",
        entity_name = "boiler",
        unit_number = boiler.unit_number,
        owner_agent_id = boiler.unit_number and storage.entity_owners and storage.entity_owners[boiler.unit_number] or nil,
        position = { x = round2(boiler.position.x), y = round2(boiler.position.y) },
        drained_fuel = drained,
        tick = game.tick,
      })
    end

    return make_err(
      req.req_id,
      "ENTITY_NOT_FOUND",
      "No eligible non-human small-electric-pole or boiler found for power_outage drill",
      { kind = kind, agent_id = preferred_agent_id },
      "Build an agent-owned power pole or boiler before triggering power_outage."
    )
  end

  -- defense_drill: spawn 2 small-biter units ~22 tiles from origin and command attack_area
  local offsets = {
    { x = 22, y = 0 },
    { x = 22, y = 3 },
  }
  local spawned = {}
  for _, off in ipairs(offsets) do
    local cand = { x = origin.x + off.x, y = origin.y + off.y }
    local spawn_pos = surface.find_non_colliding_position("small-biter", cand, 16, 0.5) or cand
    local ok_ent, ent = pcall(function()
      return surface.create_entity({
        name = "small-biter",
        position = spawn_pos,
        force = "enemy",
      })
    end)
    if ok_ent and ent and ent.valid then
      pcall(function()
        local cmd_type = (defines and defines.command and defines.command.attack_area) or 2
        local cmd = {
          type = cmd_type,
          destination = { x = origin.x, y = origin.y },
          radius = 12,
        }
        if ent.commandable then
          ent.commandable.set_command(cmd)
        elseif ent.set_command then
          ent.set_command(cmd)
        end
      end)
      spawned[#spawned + 1] = {
        unit_number = ent.unit_number,
        name = ent.name,
        position = { x = round2(ent.position.x), y = round2(ent.position.y) },
      }
    end
  end

  return make_ok(req.req_id, {
    triggered = true,
    kind = "defense_drill",
    spawned_count = #spawned,
    units = spawned,
    destination = { x = round2(origin.x), y = round2(origin.y) },
    tick = game.tick,
  })
end

local function handle_inspect_entity(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  local data, err_code, err_msg = scan.inspect_entity(agent, req.params or {})
  if err_code then
    return make_err(req.req_id, err_code, err_msg, req.params or {}, "Call scan_entities to locate a valid unit_number or position.")
  end
  return make_ok(req.req_id, data)
end

local function handle_check_placement(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  local data, err_code, err_msg = scan.check_placement(agent, req.params or {})
  if err_code then
    return make_err(req.req_id, err_code, err_msg, req.params or {}, "Provide a valid entity name, numeric coordinates, and cardinal string direction.")
  end
  return make_ok(req.req_id, data)
end

local function handle_get_recipes(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, scan.get_recipes(agent, req.params or {}))
end

local function handle_get_technologies(req)
  local agent_id = req.agent_id or (req.params and req.params.agent_id)
  local agent, err = require_agent(req.req_id, agent_id)
  if err then
    return err
  end
  return make_ok(req.req_id, scan.get_technologies(agent, req.params or {}))
end

local function handle_say(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = coordination.say(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_message_agent(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = coordination.message_agent(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_add_chart_tag(req)
  local agent, err = require_unpaused_agent(req)
  if err then
    return err
  end
  local data, act_err = coordination.add_chart_tag(agent, req.params or {})
  return wrap_action_result(req.req_id, data, act_err)
end

local function handle_sync_zone_overlays(req)
  local params = req.params or {}
  local zones = type(params.zones) == "table" and params.zones or {}
  return make_ok(req.req_id, overlay.sync_zone_overlays(zones))
end

local function handle_sync_mission_overlay(req)
  local params = req.params or {}
  return make_ok(req.req_id, overlay.sync_mission_overlay(params))
end

local ACTION_HANDLERS

local BATCH_ALLOWED_ACTIONS = {
  move_to = true,
  mine_nearest = true,
  craft_item = true,
  place_entity = true,
  rotate_entity = true,
  pick_up_entity = true,
  repair_entity = true,
  insert_items = true,
  take_items = true,
  set_recipe = true,
  set_research = true,
  cancel_task = true,
  get_task_status = true,
  wait_ticks = true,
  scan_resources = true,
  scan_entities = true,
  scan_hostiles = true,
  scan_water_edges = true,
  scan_buildable_area = true,
  inspect_entity = true,
  check_placement = true,
  get_recipes = true,
  get_technologies = true,
  say = true,
  message_agent = true,
  add_chart_tag = true,
}

local function handle_batch(req)
  local params = req.params or {}
  local ops = params.ops
  if type(ops) ~= "table" or #ops < 1 or #ops > MAX_BATCH_OPS then
    return make_err(
      req.req_id,
      "INVALID_PARAMS",
      "batch requires an ops list of 1 to " .. tostring(MAX_BATCH_OPS) .. " entries",
      { count = type(ops) == "table" and #ops or 0, max_ops = MAX_BATCH_OPS },
      "Pass { ops: [{ agent_id, action, params }, ...] } with 1..16 operations."
    )
  end

  for i = 1, #ops do
    local op = ops[i]
    if type(op) ~= "table" or type(op.action) ~= "string" or op.action == "" then
      return make_err(
        req.req_id,
        "INVALID_PARAMS",
        "Each batch op must be a table with a non-empty action string",
        { index = i },
        "Provide { agent_id, action, params } for every batch entry."
      )
    end
    if not BATCH_ALLOWED_ACTIONS[op.action] then
      return make_err(
        req.req_id,
        "INVALID_PARAMS",
        "Action '" .. op.action .. "' is not allowed inside 'batch'",
        { index = i, action = op.action },
        "Only gameplay actions may be dispatched via batch (no control/admin RPCs or recursive batch)."
      )
    end
  end

  local results = {}
  for i = 1, #ops do
    local op = ops[i]
    local handler = ACTION_HANDLERS[op.action]
    if not handler then
      results[#results + 1] = {
        index = i,
        agent_id = op.agent_id,
        action = op.action,
        ok = false,
        error = {
          code = "UNKNOWN_ACTION",
          message = "Unknown RPC action: " .. tostring(op.action),
          details = { action = op.action },
          hint = "Check supported agent_bridge RPC actions.",
        },
      }
    else
      local sub_req = {
        req_id = tostring(req.req_id or "") .. ":" .. tostring(i),
        agent_id = op.agent_id,
        action = op.action,
        params = type(op.params) == "table" and op.params or {},
      }
      local ok_call, sub_resp = pcall(handler, sub_req)
      if not ok_call then
        results[#results + 1] = {
          index = i,
          agent_id = op.agent_id,
          action = op.action,
          ok = false,
          error = {
            code = "LUA_RUNTIME_ERROR",
            message = tostring(sub_resp),
            details = {},
            hint = "Inspect Factorio server logs for stack details.",
          },
        }
      else
        results[#results + 1] = {
          index = i,
          agent_id = op.agent_id,
          action = op.action,
          ok = sub_resp.ok == true,
          data = sub_resp.data,
          error = sub_resp.error,
        }
      end
    end
  end

  return make_ok(req.req_id, {
    tick = game.tick,
    results = results,
  })
end

ACTION_HANDLERS = {
  ping = handle_ping,
  spawn_agent = handle_spawn_agent,
  despawn_agent = handle_despawn_agent,
  list_agents = handle_list_agents,
  get_state = handle_get_state,
  set_agent_thought = handle_set_agent_thought,
  set_agent_paused = handle_set_agent_paused,
  set_agent_reflex = handle_set_agent_reflex,
  set_overlay_enabled = handle_set_overlay_enabled,
  get_telemetry = handle_get_telemetry,
  poll_world_events = handle_poll_world_events,
  check_overlays = handle_check_overlays,
  -- PR-3 hybrid fair-play character actions & bounded inspection
  move_to = handle_move_to,
  mine_nearest = handle_mine_nearest,
  craft_item = handle_craft_item,
  place_entity = handle_place_entity,
  rotate_entity = handle_rotate_entity,
  pick_up_entity = handle_pick_up_entity,
  repair_entity = handle_repair_entity,
  insert_items = handle_insert_items,
  take_items = handle_take_items,
  set_recipe = handle_set_recipe,
  set_research = handle_set_research,
  cancel_task = handle_cancel_task,
  get_task_status = handle_get_task_status,
  wait_ticks = handle_wait_ticks,
  scan_resources = handle_scan_resources,
  scan_entities = handle_scan_entities,
  scan_hostiles = handle_scan_hostiles,
  scan_water_edges = handle_scan_water_edges,
  scan_buildable_area = handle_scan_buildable_area,
  inspect_entity = handle_inspect_entity,
  check_placement = handle_check_placement,
  get_recipes = handle_get_recipes,
  get_technologies = handle_get_technologies,
  -- PR-6 / PR-10 multi-agent coordination, inter-bot comms & zone reservation overlays
  say = handle_say,
  message_agent = handle_message_agent,
  add_chart_tag = handle_add_chart_tag,
  sync_zone_overlays = handle_sync_zone_overlays,
  -- PR-11 control-plane mission HUD overlay (excluded from BATCH_ALLOWED_ACTIONS and ACTION_REGISTRY)
  sync_mission_overlay = handle_sync_mission_overlay,
  -- PR-7 single-tick batched RPC
  batch = handle_batch,
  -- PR-9 admin checkpoint & crisis drills (never exposed in default gameplay MCP tools)
  save_checkpoint = handle_save_checkpoint,
  trigger_drill = handle_trigger_drill,
}

local function dispatch_rpc(raw_param)
  ensure_storage()

  local payload_str = tostring(raw_param or ""):gsub("^%s+", ""):gsub("%s+$", "")
  if payload_str:sub(1, 4) == "b64:" then
    payload_str = base64_decode(payload_str:sub(5))
  end

  local req = helpers.json_to_table(payload_str)
  if type(req) ~= "table" then
    return make_err("", "INVALID_JSON", "Failed to decode /agent_rpc JSON payload", {}, "Send single-line JSON or b64:<base64> JSON.")
  end

  local action = req.action
  if type(action) ~= "string" or action == "" then
    return make_err(req.req_id, "INVALID_PARAMS", "Missing RPC action", {}, "Include a valid action field.")
  end

  local handler = ACTION_HANDLERS[action]
  if not handler then
    return make_err(
      req.req_id,
      "UNKNOWN_ACTION",
      "Unknown RPC action: " .. action,
      { action = action },
      "Check supported agent_bridge RPC actions."
    )
  end

  return handler(req)
end

commands.add_command("agent_rpc", "Internal JSON RPC entrypoint for Agent Bridge (RCON only)", function(cmd)
  if cmd.player_index ~= nil or not rcon then
    return
  end
  local ok, resp = pcall(dispatch_rpc, cmd.parameter)
  if not ok then
    resp = make_err("", "LUA_RUNTIME_ERROR", tostring(resp), {}, "Inspect Factorio server logs for stack details.")
  end
  rcon.print(helpers.table_to_json(resp))
end)

script.on_init(function()
  storage.poles_seeded = true
  ensure_storage()
  seed_existing_poles()
  overlay.clear_comms_overlays()
  overlay.sync_all_overlays()
  overlay.redraw_zone_overlays()
  overlay.refresh_all_guis()
end)

script.on_configuration_changed(function()
  storage.poles_seeded = true
  ensure_storage()
  seed_existing_poles()
  overlay.clear_comms_overlays()
  overlay.sync_all_overlays()
  overlay.redraw_zone_overlays()
  overlay.refresh_all_guis()
end)

local function handle_entity_built(event)
  ensure_storage()
  local entity = event.entity or event.created_entity
  if not entity or not entity.valid then
    return
  end
  if entity.unit_number then
    if storage.pending_build_agent_id then
      storage.entity_owners[entity.unit_number] = storage.pending_build_agent_id
    elseif event.player_index ~= nil then
      local player = game.get_player(event.player_index)
      local pname = (player and player.valid and player.name) or tostring(event.player_index)
      storage.entity_owners[entity.unit_number] = "human:" .. pname
      storage.human_entities[entity.unit_number] = true
    elseif entity.force and entity.force.name == "player" then
      storage.entity_owners[entity.unit_number] = "human:robot"
      storage.human_entities[entity.unit_number] = true
    end
  end
  if entity.type == "electric-pole" and entity.unit_number then
    storage.tracked_poles[entity.unit_number] = entity
  end
  local owner = entity.unit_number and storage.entity_owners[entity.unit_number] or nil
  record_landmark("entity_placed", entity.name, entity.position, owner)
end

local function find_agent_for_entity(entity, unit_num)
  local ids = {}
  for agent_id, _ in pairs(storage.agents or {}) do
    ids[#ids + 1] = agent_id
  end
  table.sort(ids)
  for _, agent_id in ipairs(ids) do
    local agent = storage.agents[agent_id]
    if agent and (agent.entity == entity or (unit_num ~= nil and agent.unit_number == unit_num)) then
      return agent_id, agent
    end
  end
  return nil, nil
end

local function compute_safe_retreat_target(char, cause)
  local surface = char.surface
  local pos = char.position
  local ux, uy = 1.0, 0.0
  if cause and cause.valid and cause.position then
    local dx = pos.x - cause.position.x
    local dy = pos.y - cause.position.y
    local dist = math.sqrt(dx * dx + dy * dy)
    if dist > 0.01 then
      ux = dx / dist
      uy = dy / dist
    end
  end

  local distances = { REFLEX_RETREAT_TILES, 3.0, 1.5 }
  for _, d in ipairs(distances) do
    local candidate = { x = pos.x + ux * d, y = pos.y + uy * d }
    local found = surface.find_non_colliding_position("character", candidate, 6, 0.5)
    if found and not pathing.is_step_blocked(char, found) then
      return { x = round2(found.x), y = round2(found.y) }
    end
  end
  return nil
end

local function handle_entity_damaged(event)
  ensure_storage()
  local entity = event.entity
  if not entity or not entity.valid then
    return
  end
  if not entity.force or entity.force.name ~= "player" then
    return
  end

  local raw_final_dmg = event.final_damage_amount
  if raw_final_dmg == nil then
    raw_final_dmg = event.original_damage_amount or 0
  end
  if raw_final_dmg <= 0 then
    return
  end

  local unit_num = entity.unit_number
  local owner_agent_id = unit_num and storage.entity_owners[unit_num] or nil
  if type(entity.name) == "string" and entity.name:find("^crash%-site%-") and owner_agent_id == nil then
    return
  end

  local damaged_agent_id, damaged_agent = find_agent_for_entity(entity, unit_num)

  local cause = event.cause
  local cause_name = (cause and cause.valid) and cause.name or nil
  local cause_force = nil
  if event.force and event.force.name then
    cause_force = event.force.name
  elseif cause and cause.valid and cause.force and cause.force.name then
    cause_force = cause.force.name
  end

  local pos = { x = round2(entity.position.x), y = round2(entity.position.y) }
  local health = round2(event.final_health or entity.health or 0)
  local max_health = round2(entity.max_health or 0)
  local damage_amount = round2(event.final_damage_amount or event.original_damage_amount or 0)

  local throttle_key = unit_num and ("u:" .. tostring(unit_num))
    or ("c:" .. tostring(math.floor(entity.position.x / 32)) .. ":" .. tostring(math.floor(entity.position.y / 32)))
  if world_events.should_emit_damage(throttle_key, game.tick) then
    world_events.push("entity_damaged", {
      entity_name = entity.name,
      entity_type = entity.type,
      unit_number = unit_num,
      owner_agent_id = owner_agent_id,
      position = pos,
      health = health,
      max_health = max_health,
      damage_amount = damage_amount,
      cause_name = cause_name,
      cause_force = cause_force,
      agent_id = damaged_agent_id,
    })
  end

  -- Lightweight 60 Hz Lua safety reflex: retreat immediately when a hostile hits an unpaused agent.
  local is_hostile = (cause_force == "enemy")
    or (cause_force ~= nil and cause_force ~= entity.force.name and cause_force ~= "neutral")
  if
    damaged_agent
    and damaged_agent.reflex_retreat_on_damage ~= false
    and not damaged_agent.paused
    and is_hostile
    and (entity.health or 0) > 0
    and (event.final_health == nil or event.final_health > 0)
    and (game.tick - (damaged_agent.last_reflex_tick or -REFLEX_COOLDOWN_TICKS)) >= REFLEX_COOLDOWN_TICKS
  then
    local retreat_target = compute_safe_retreat_target(entity, cause)
    if retreat_target then
      actions.cancel_active_task(damaged_agent, true)
      damaged_agent.last_reflex_tick = game.tick
      pathing.start_move_to(damaged_agent, retreat_target, 1.0)
      if damaged_agent.active_task then
        damaged_agent.active_task.is_reflex_retreat = true
      end
      overlay.sync_all_overlays()
      world_events.push("reflex_retreat", {
        agent_id = damaged_agent.agent_id,
        from = pos,
        retreat_target = retreat_target,
        cause_name = cause_name,
        cause_force = cause_force,
        health = health,
        max_health = max_health,
      })
    end
  end
end

local function handle_entity_removed(event, reason)
  ensure_storage()
  local entity = event.entity
  if not entity then
    return
  end
  local unit_num = entity.valid and entity.unit_number or nil
  local owner_agent_id = unit_num and storage.entity_owners[unit_num] or nil

  local dead_ids = {}
  for agent_id, agent in pairs(storage.agents) do
    if agent.entity == entity or (unit_num and agent.unit_number == unit_num) then
      dead_ids[#dead_ids + 1] = agent_id
    end
  end
  table.sort(dead_ids)

  if reason == "died" and entity.valid then
    local is_friendly = entity.force and entity.force.name == "player"
    local is_agent = #dead_ids > 0
    if is_friendly or owner_agent_id ~= nil or is_agent then
      local cause = event.cause
      local cause_name = (cause and cause.valid) and cause.name or nil
      local cause_force = nil
      if event.force and event.force.name then
        cause_force = event.force.name
      elseif cause and cause.valid and cause.force and cause.force.name then
        cause_force = cause.force.name
      end
      world_events.push("entity_died", {
        entity_name = entity.name,
        entity_type = entity.type,
        unit_number = unit_num,
        owner_agent_id = owner_agent_id,
        position = { x = round2(entity.position.x), y = round2(entity.position.y) },
        cause_name = cause_name,
        cause_force = cause_force,
        is_agent = is_agent,
        agent_id = dead_ids[1],
      })
    end
  end

  if unit_num then
    storage.entity_owners[unit_num] = nil
    storage.human_entities[unit_num] = nil
    storage.tracked_poles[unit_num] = nil
  end

  for _, agent_id in ipairs(dead_ids) do
    remove_agent_record(agent_id, reason, false)
  end
end

local function handle_research_finished(event)
  ensure_storage()
  local research = event and event.research
  local tech_name = (research and research.name) or nil
  if type(tech_name) == "string" and tech_name ~= "" then
    world_events.push("research_finished", {
      technology = tech_name,
      details = { technology = tech_name },
    })
  end
end

script.on_event(defines.events.on_built_entity, handle_entity_built)
script.on_event(defines.events.on_robot_built_entity, handle_entity_built)
script.on_event(defines.events.script_raised_built, handle_entity_built)
script.on_event(defines.events.on_entity_damaged, handle_entity_damaged)
if defines.events.on_research_finished then
  script.on_event(defines.events.on_research_finished, handle_research_finished)
end

script.on_event(defines.events.on_entity_died, function(event)
  handle_entity_removed(event, "died")
end)
script.on_event(defines.events.on_player_mined_entity, function(event)
  handle_entity_removed(event, "mined")
end)
script.on_event(defines.events.on_robot_mined_entity, function(event)
  handle_entity_removed(event, "mined")
end)
script.on_event(defines.events.script_raised_destroy, function(event)
  handle_entity_removed(event, "destroyed")
end)

script.on_event(defines.events.on_player_joined_game, function(event)
  ensure_storage()
  local player = game.get_player(event.player_index)
  if player and player.valid then
    overlay.render_player_gui(player)
  end
end)

script.on_event(defines.events.on_gui_click, function(event)
  ensure_storage()
  overlay.handle_gui_click(event)
end)

script.on_event(defines.events.on_script_path_request_finished, function(event)
  ensure_storage()
  pathing.on_path_finished(event)
end)

script.on_event(defines.events.on_tick, function(event)
  local tick = event.tick
  pathing.on_tick(tick)
  actions.on_tick(tick)
  overlay.cleanup_expired_comms(tick)

  if (tick % 6) == 0 then
    overlay.update_pip_cameras()
  end

  if (tick % 300) == 0 then
    world_events.prune_throttle(tick)
  end

  if (tick % 10) == 0 then
    local ids = {}
    for agent_id, _ in pairs(storage.agents or {}) do
      ids[#ids + 1] = agent_id
    end
    table.sort(ids)

    local removed_any = false
    for _, agent_id in ipairs(ids) do
      local agent = storage.agents[agent_id]
      if agent and (not agent.entity or not agent.entity.valid) then
        remove_agent_record(agent_id, "invalid_entity", false)
        removed_any = true
      elseif agent and agent.thought_summary ~= "" and (tick - (agent.thought_tick or 0)) > 900 then
        agent.thought_summary = ""
      end
    end

    if not removed_any and #ids > 0 then
      overlay.sync_all_overlays()
    end
  end
end)
