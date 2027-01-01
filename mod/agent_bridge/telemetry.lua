-- Compact telemetry snapshot collector for Factorio 2.1 base game.
-- All mutable state lives in `storage`; this module keeps zero mutable file-local caches.

local world_events = require("world_events")

local M = {}

local THOUGHT_TTL_TICKS = 900

local function round2(value)
  return math.floor((value * 100) + 0.5) / 100
end

local function sorted_agent_ids()
  local ids = {}
  for agent_id, _ in pairs(storage.agents or {}) do
    ids[#ids + 1] = agent_id
  end
  table.sort(ids)
  return ids
end

local function read_inventory_counts(entity)
  local counts = {}
  local inv = entity.get_inventory(defines.inventory.character_main)
  if not inv or not inv.valid then
    return counts
  end
  local contents = inv.get_contents()
  if type(contents) ~= "table" then
    return counts
  end
  for k, v in pairs(contents) do
    if type(v) == "table" and v.name then
      local name = v.name
      counts[name] = (counts[name] or 0) + (v.count or 0)
    elseif type(k) == "string" and type(v) == "number" then
      counts[k] = (counts[k] or 0) + v
    end
  end
  return counts
end

local function read_crafting_queue(entity)
  local queue = {}
  local raw = entity.crafting_queue
  if type(raw) ~= "table" then
    return queue
  end
  for _, entry in ipairs(raw) do
    queue[#queue + 1] = {
      recipe = entry.recipe,
      count = entry.count or 1,
    }
  end
  return queue
end

local function active_thought_for(agent)
  local thought = agent.thought_summary or ""
  if thought == "" then
    return ""
  end
  local set_tick = agent.thought_tick or 0
  if (game.tick - set_tick) > THOUGHT_TTL_TICKS then
    return ""
  end
  return thought
end

local function serialize_active_task(task)
  if type(task) ~= "table" then
    return { kind = "idle", status = "idle" }
  end
  return {
    task_id = task.task_id,
    kind = task.kind or "idle",
    status = task.status or (task.kind == "idle" and "idle" or "running"),
    target = task.target,
    started_tick = task.started_tick or 0,
    eta_tick = task.eta_tick,
    progress = task.progress,
    path_state = task.path_state,
    craft_mode = task.craft_mode,
  }
end

local function count_owned_entities_by_agent()
  local counts = {}
  for _, owner_id in pairs(storage.entity_owners or {}) do
    if type(owner_id) == "string" and owner_id ~= "" then
      counts[owner_id] = (counts[owner_id] or 0) + 1
    end
  end
  return counts
end

local function count_owned_for_agent(agent_id)
  local count = 0
  for _, owner_id in pairs(storage.entity_owners or {}) do
    if owner_id == agent_id then
      count = count + 1
    end
  end
  return count
end

function M.serialize_agent(agent, include_details, owned_counts)
  local entity = agent.entity
  local valid = entity ~= nil and entity.valid
  local pos = { x = 0, y = 0 }
  local health = 0
  local max_health = 250
  local unit_number = agent.unit_number

  if valid then
    pos = { x = round2(entity.position.x), y = round2(entity.position.y) }
    health = round2(entity.health or 0)
    max_health = round2(entity.max_health or 250)
    unit_number = entity.unit_number
  end

  local waypoints = {}
  local raw_waypoints = agent.path_waypoints or {}
  local start_idx = (agent.active_task and agent.active_task.waypoint_index) or 1
  if start_idx < 1 then
    start_idx = 1
  end
  for i = start_idx, #raw_waypoints do
    local wp = raw_waypoints[i]
    if wp and wp.x ~= nil and wp.y ~= nil then
      waypoints[#waypoints + 1] = { x = round2(wp.x), y = round2(wp.y) }
    end
  end

  local owned = owned_counts ~= nil and (owned_counts[agent.agent_id] or 0) or count_owned_for_agent(agent.agent_id)

  local record = {
    id = agent.agent_id,
    parent_agent_id = agent.parent_agent_id,
    role = agent.role or "engineer",
    color = agent.color,
    unit_number = unit_number,
    position = pos,
    health = health,
    max_health = max_health,
    paused = agent.paused == true,
    reflex_retreat_on_damage = agent.reflex_retreat_on_damage ~= false,
    active_task = serialize_active_task(agent.active_task),
    path_waypoints = waypoints,
    thought_summary = active_thought_for(agent),
    owned_entities = owned,
    stats = {
      mined = (agent.stats and agent.stats.mined) or 0,
      crafted = (agent.stats and agent.stats.crafted) or 0,
      placed = (agent.stats and agent.stats.placed) or 0,
    },
  }

  if include_details and valid then
    record.inventory = read_inventory_counts(entity)
    record.crafting_queue = read_crafting_queue(entity)
  else
    record.inventory = {}
    record.crafting_queue = {}
  end

  return record
end

local function collect_production(force, surface)
  local produced_total = {}
  local consumed_total = {}
  local produced_per_min = {}
  local consumed_per_min = {}

  if not force or not surface then
    return {
      items_produced_total = produced_total,
      items_consumed_total = consumed_total,
      items_produced_per_min = produced_per_min,
      items_consumed_per_min = consumed_per_min,
    }
  end

  local ok_stats, stats = pcall(function()
    return force.get_item_production_statistics(surface)
  end)
  if not ok_stats or not stats then
    return {
      items_produced_total = produced_total,
      items_consumed_total = consumed_total,
      items_produced_per_min = produced_per_min,
      items_consumed_per_min = consumed_per_min,
    }
  end

  local input_counts = stats.input_counts or {}
  for item_name, count in pairs(input_counts) do
    produced_total[item_name] = count
    local ok_rate, rate = pcall(function()
      return stats.get_flow_count({
        name = item_name,
        category = "input",
        precision_index = defines.flow_precision_index.five_seconds,
        count = false,
      })
    end)
    if ok_rate and type(rate) == "number" then
      produced_per_min[item_name] = round2(rate)
    end
  end

  local output_counts = stats.output_counts or {}
  for item_name, count in pairs(output_counts) do
    consumed_total[item_name] = count
    local ok_rate, rate = pcall(function()
      return stats.get_flow_count({
        name = item_name,
        category = "output",
        precision_index = defines.flow_precision_index.five_seconds,
        count = false,
      })
    end)
    if ok_rate and type(rate) == "number" then
      consumed_per_min[item_name] = round2(rate)
    end
  end

  return {
    items_produced_total = produced_total,
    items_consumed_total = consumed_total,
    items_produced_per_min = produced_per_min,
    items_consumed_per_min = consumed_per_min,
  }
end

local function sum_electric_flow_watts(net_stats, category, counts_table)
  local total_watts = 0
  local total_joules = 0
  for proto_name, joules in pairs(counts_table or {}) do
    total_joules = total_joules + (joules or 0)
    local ok_rate, per_tick = pcall(function()
      return net_stats.get_flow_count({
        name = proto_name,
        category = category,
        precision_index = defines.flow_precision_index.five_seconds,
        count = false,
      })
    end)
    if ok_rate and type(per_tick) == "number" then
      total_watts = total_watts + (per_tick * 60)
    end
  end
  return round2(total_watts), round2(total_joules)
end

local function collect_power()
  local seen_networks = {}
  local networks = {}
  local total_prod_w = 0
  local total_cons_w = 0
  local total_prod_j = 0
  local total_cons_j = 0
  local total_acc_j = 0

  local poles = storage.tracked_poles or {}
  local unit_numbers = {}
  for unit_num, _ in pairs(poles) do
    unit_numbers[#unit_numbers + 1] = unit_num
  end
  table.sort(unit_numbers)

  for _, unit_num in ipairs(unit_numbers) do
    local pole = poles[unit_num]
    if not pole or not pole.valid then
      poles[unit_num] = nil
    else
      local net_id = pole.electric_network_id
      if net_id and not seen_networks[net_id] then
        seen_networks[net_id] = true
        local net_stats = pole.electric_network_statistics
        if net_stats then
          local prod_w, prod_j = sum_electric_flow_watts(net_stats, "input", net_stats.input_counts)
          local cons_w, cons_j = sum_electric_flow_watts(net_stats, "output", net_stats.output_counts)

          local ok_storage, storage_counts = pcall(function()
            return net_stats.storage_counts
          end)
          if ok_storage and type(storage_counts) == "table" then
            for _, val in pairs(storage_counts) do
              if type(val) == "number" then
                total_acc_j = total_acc_j + val
              end
            end
          end

          total_prod_w = total_prod_w + prod_w
          total_cons_w = total_cons_w + cons_w
          total_prod_j = total_prod_j + prod_j
          total_cons_j = total_cons_j + cons_j

          networks[#networks + 1] = {
            network_id = net_id,
            production_watts = prod_w,
            consumption_watts = cons_w,
            produced_joules = prod_j,
            consumed_joules = cons_j,
          }
        end
      end
    end
  end

  return {
    network_count = #networks,
    production_watts = round2(total_prod_w),
    consumption_watts = round2(total_cons_w),
    produced_joules = round2(total_prod_j),
    consumed_joules = round2(total_cons_j),
    accumulator_joules = round2(total_acc_j),
    networks = networks,
  }
end

local function collect_research(force)
  if not force then
    return {
      current_research = nil,
      research_progress = 0,
      completed_technologies = {},
    }
  end
  local completed = {}
  local techs = force.technologies
  if techs ~= nil then
    local ok_iter = pcall(function()
      for tname, tech in pairs(techs) do
        if tech and tech.researched == true then
          completed[#completed + 1] = tostring(tname)
        end
      end
    end)
    if ok_iter then
      table.sort(completed)
    end
  end
  return {
    current_research = force.current_research and force.current_research.name or nil,
    research_progress = force.current_research and round2(force.research_progress or 0) or 0,
    completed_technologies = completed,
  }
end

function M.collect(params)
  local owned_counts = count_owned_entities_by_agent()
  local agents = {}
  for _, agent_id in ipairs(sorted_agent_ids()) do
    local agent = storage.agents[agent_id]
    if agent and agent.entity and agent.entity.valid then
      agents[#agents + 1] = M.serialize_agent(agent, true, owned_counts)
    end
  end

  local surface = game.surfaces["nauvis"] or game.surfaces[1]
  local force = game.forces["player"]
  local after_id = type(params) == "table" and params.after_world_event_id or 0
  local drained = world_events.collect_after(after_id)

  local map_seed = nil
  if surface then
    local ok_seed, seed_val = pcall(function()
      return surface.map_gen_settings and surface.map_gen_settings.seed
    end)
    if ok_seed and type(seed_val) == "number" then
      map_seed = math.floor(seed_val)
    end
  end

  return {
    tick = game.tick,
    map_seed = map_seed,
    overlay_enabled = storage.overlay_enabled == true,
    agents = agents,
    landmarks = storage.landmarks or {},
    production = collect_production(force, surface),
    power = collect_power(),
    research = collect_research(force),
    world_events = drained.world_events,
    last_world_event_id = drained.last_world_event_id,
  }
end

return M
