-- Fair-play character actions and on_tick task stepper for Factorio 2.1 base game.
-- All mutable state lives in `storage`; zero mutable file-local caches.

local overlay = require("overlay")
local pathing = require("pathing")
local scan = require("scan")
local world_events = require("world_events")

local M = {}

local CRAFT_PROBE_TICKS = 10

local function round2(value)
  return math.floor((value * 100) + 0.5) / 100
end

local function distance_2d(a, b)
  local dx = a.x - b.x
  local dy = a.y - b.y
  return math.sqrt(dx * dx + dy * dy)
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

local function get_char_inv(char)
  if char.get_main_inventory then
    local ok, main_inv = pcall(function()
      return char.get_main_inventory()
    end)
    if ok and main_inv and main_inv.valid then
      return main_inv
    end
  end
  return scan.get_inventory_safe(char, defines and defines.inventory and defines.inventory.character_main)
end

local function snapshot_inv_counts(inv)
  local counts = {}
  if not inv or not inv.valid then
    return counts
  end
  local contents = inv.get_contents()
  if type(contents) ~= "table" then
    return counts
  end
  for k, v in pairs(contents) do
    if type(v) == "table" and type(v.name) == "string" then
      counts[v.name] = (counts[v.name] or 0) + (v.count or 0)
    elseif type(k) == "string" and type(v) == "number" then
      counts[k] = (counts[k] or 0) + v
    end
  end
  return counts
end

local function face_position(char, target_pos)
  if not char or not char.valid or not target_pos then
    return
  end
  local dx = target_pos.x - char.position.x
  local dy = target_pos.y - char.position.y
  if math.abs(dx) < 0.01 and math.abs(dy) < 0.01 then
    return
  end
  local dir_enum
  if math.abs(dx) >= math.abs(dy) then
    dir_enum = dx >= 0 and defines.direction.east or defines.direction.west
  else
    dir_enum = dy >= 0 and defines.direction.south or defines.direction.north
  end
  pcall(function()
    char.direction = dir_enum
  end)
end

local function record_item_flow(char, item_name, delta)
  if not delta or delta == 0 then
    return
  end
  local ok_stats, prod_stats = pcall(function()
    return char.force.get_item_production_statistics(char.surface)
  end)
  if ok_stats and prod_stats then
    pcall(function()
      prod_stats.on_flow(item_name, delta)
    end)
  end
end

local function harvest_resource_unit(char, target)
  local inv = get_char_inv(char)
  if not inv or not inv.valid then
    return false, "INVENTORY_FULL"
  end

  local drops = {}
  local props = target.prototype and target.prototype.mineable_properties
  local products = props and props.products
  if type(products) == "table" then
    for _, prod in ipairs(products) do
      if prod and prod.type ~= "fluid" and type(prod.name) == "string" then
        local prob = prod.probability
        if prob == nil then
          prob = prod.independent_probability
        end
        local roll_ok = true
        if type(prob) == "number" and prob < 1 then
          roll_ok = math.random() <= prob
        end
        if roll_ok then
          local qty = prod.amount
          if qty == nil then
            local min_a = prod.amount_min or 1
            local max_a = prod.amount_max or min_a
            if max_a > min_a then
              qty = math.random(min_a, max_a)
            else
              qty = min_a
            end
          end
          if type(qty) == "number" and qty > 0 then
            drops[#drops + 1] = { name = prod.name, count = math.floor(qty) }
          end
        end
      end
    end
  else
    drops[#drops + 1] = { name = target.name, count = 1 }
  end

  -- Pre-check inventory capacity before modifying inventory or resource tile.
  if inv.can_insert then
    for _, drop in ipairs(drops) do
      if not inv.can_insert({ name = drop.name, count = drop.count }) then
        return false, "INVENTORY_FULL"
      end
    end
  end

  local inserted_drops = {}
  for _, drop in ipairs(drops) do
    local inserted = inv.insert({ name = drop.name, count = drop.count })
    if inserted < drop.count then
      if inserted > 0 then
        inv.remove({ name = drop.name, count = inserted })
      end
      for _, prev in ipairs(inserted_drops) do
        inv.remove({ name = prev.name, count = prev.count })
      end
      return false, "INVENTORY_FULL"
    end
    inserted_drops[#inserted_drops + 1] = { name = drop.name, count = inserted }
  end

  local is_infinite = target.prototype and target.prototype.infinite_resource == true
  if target.amount ~= nil then
    if is_infinite then
      local min_amt = (target.prototype and target.prototype.minimum_resource_amount) or 1
      if target.amount > min_amt then
        target.amount = target.amount - 1
      end
    elseif target.amount <= 1 then
      target.destroy()
    else
      target.amount = target.amount - 1
    end
  end

  for _, drop in ipairs(inserted_drops) do
    record_item_flow(char, drop.name, drop.count)
  end

  return true, inserted_drops
end

local function get_mining_speed(char)
  local ok, speed = pcall(function()
    return char.character_mining_speed
  end)
  if ok and type(speed) == "number" and speed > 0 then
    return speed
  end
  local ok2, proto_speed = pcall(function()
    return char.prototype.mining_speed
  end)
  if ok2 and type(proto_speed) == "number" and proto_speed > 0 then
    return proto_speed
  end
  return 0.5
end

local function compute_mining_ticks(char, target)
  local mining_time = 1.0
  local ok, props = pcall(function()
    return target.prototype.mineable_properties
  end)
  if ok and props and type(props.mining_time) == "number" and props.mining_time > 0 then
    mining_time = props.mining_time
  end
  local speed = get_mining_speed(char)
  return math.max(1, math.ceil((mining_time / speed) * 60))
end

local function cancel_native_crafting(char)
  pcall(function()
    local guard = 0
    while char.crafting_queue_size and char.crafting_queue_size > 0 and guard < 64 do
      guard = guard + 1
      local first = char.crafting_queue[1]
      if not first then
        break
      end
      char.cancel_crafting({ index = 1, count = first.count or 1 })
    end
  end)
end

local function refund_script_craft(char, task)
  if not task or not task.deducted_ingredients then
    return
  end
  local inv = get_char_inv(char)
  if not inv or not inv.valid then
    return
  end
  for _, ing in ipairs(task.deducted_ingredients) do
    inv.insert({ name = ing.name, count = ing.count })
  end
  task.deducted_ingredients = nil
end

local function finish_task(agent, status, result, err_obj)
  local task = agent.active_task
  local tid = task and task.task_id or nil
  local kind = task and task.kind or "idle"
  local pos = (agent.entity and agent.entity.valid) and {
    x = round2(agent.entity.position.x),
    y = round2(agent.entity.position.y),
  } or { x = 0, y = 0 }

  if tid then
    pathing.record_completed_task(agent, {
      task_id = tid,
      kind = kind,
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
      kind = kind,
      code = (err_obj and err_obj.code) or "TASK_FAILED",
      message = (err_obj and err_obj.message) or "Task failed",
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

function M.cancel_active_task(agent, record_cancelled)
  local task = agent.active_task
  if not task or task.kind == "idle" or not task.task_id then
    return {
      cancelled = false,
      task_id = nil,
      previous_kind = "idle",
    }
  end

  local prev_id = task.task_id
  local prev_kind = task.kind

  if prev_kind == "walking" then
    pathing.clear_agent_requests(agent.agent_id, prev_id)
    agent.path_waypoints = {}
    overlay.clear_agent_path(agent)
  elseif prev_kind == "crafting" and agent.entity and agent.entity.valid then
    if task.craft_mode == "native" then
      cancel_native_crafting(agent.entity)
    elseif task.craft_mode == "script" then
      refund_script_craft(agent.entity, task)
    end
  end

  if record_cancelled ~= false then
    finish_task(agent, "cancelled", { cancelled = true, previous_kind = prev_kind }, nil)
  else
    agent.active_task = {
      task_id = nil,
      kind = "idle",
      status = "idle",
      target = nil,
      started_tick = game.tick,
      eta_tick = nil,
    }
  end

  return {
    cancelled = true,
    task_id = prev_id,
    previous_kind = prev_kind,
  }
end

local NATURAL_MINABLE_TYPES = {
  resource = true,
  tree = true,
  ["simple-entity"] = true,
}

local function check_human_owned(target, action_name)
  local unit_num = target and target.unit_number
  if unit_num and storage.human_entities and storage.human_entities[unit_num] then
    local owner = (storage.entity_owners and storage.entity_owners[unit_num]) or "human"
    return {
      code = "HUMAN_OWNED_ENTITY",
      message = "Cannot execute '" .. tostring(action_name) .. "' on human-owned entity '" .. tostring(target.name) .. "' (#" .. tostring(unit_num) .. ")",
      details = {
        unit_number = unit_num,
        name = target.name,
        owner_agent_id = owner,
        action = action_name,
      },
      hint = "Human-built factory structures are protected from bot deconstruction, rotation, recipe overrides, and looting.",
    }
  end
  return nil
end

local function find_nearest_minable(char, params)
  local surface = char.surface
  local radius = math.min(32, math.max(1, tonumber(params.radius) or 10))
  local filter = {
    position = char.position,
    radius = radius,
  }
  local explicit_name = false
  local entity_type = type(params.entity_type) == "string" and params.entity_type ~= "" and params.entity_type or nil
  if type(params.resource) == "string" and params.resource ~= "" then
    filter.type = "resource"
    filter.name = params.resource
  elseif type(params.name) == "string" and params.name ~= "" then
    filter.name = params.name
    explicit_name = true
    if entity_type and NATURAL_MINABLE_TYPES[entity_type] then
      filter.type = entity_type
    end
  elseif entity_type and NATURAL_MINABLE_TYPES[entity_type] then
    filter.type = entity_type
  else
    filter.type = "resource"
  end

  local candidates = surface.find_entities_filtered(filter)
  local best = nil
  local best_dist = math.huge
  local non_natural = nil
  local non_natural_dist = math.huge
  for _, ent in ipairs(candidates) do
    if ent and ent.valid and ent ~= char and ent.minable then
      local d = distance_2d(char.position, ent.position)
      if NATURAL_MINABLE_TYPES[ent.type] then
        if d < best_dist then
          best_dist = d
          best = ent
        end
      elseif explicit_name and d < non_natural_dist then
        non_natural_dist = d
        non_natural = ent
      end
    end
  end
  return best, best_dist, non_natural
end

function M.mine_nearest(agent, params)
  local char = agent.entity
  local count = math.min(100, math.max(1, math.floor(tonumber(params.count) or 1)))
  local target, dist, non_natural = find_nearest_minable(char, params)

  if not target and non_natural then
    return nil, {
      code = "INVALID_TARGET",
      message = "Cannot mine non-natural entity '" .. non_natural.name .. "' (type '" .. tostring(non_natural.type) .. "') via mine_nearest",
      details = {
        name = non_natural.name,
        type = non_natural.type,
        unit_number = non_natural.unit_number,
      },
      hint = "Use pick_up_entity to deconstruct player or agent-built buildings; mine_nearest only harvests natural resources, trees, and rocks.",
    }
  end

  if not target then
    local wanted = params.resource or params.name or params.entity_type or "resource"
    return nil, {
      code = "RESOURCE_NOT_FOUND",
      message = "No minable '" .. tostring(wanted) .. "' found within radius " .. tostring(params.radius or 10),
      details = { resource = params.resource, name = params.name, entity_type = params.entity_type, radius = params.radius or 10 },
      hint = "Call scan_resources to locate a patch and move_to its nearest_tile first.",
    }
  end

  if not NATURAL_MINABLE_TYPES[target.type] then
    return nil, {
      code = "INVALID_TARGET",
      message = "Cannot mine non-natural entity '" .. target.name .. "' (type '" .. tostring(target.type) .. "') via mine_nearest",
      details = { name = target.name, type = target.type, unit_number = target.unit_number },
      hint = "Use pick_up_entity to deconstruct player or agent-built buildings; mine_nearest only harvests natural resources, trees, and rocks.",
    }
  end

  -- Reject resources requiring mining fluid (e.g., uranium-ore).
  local mine_props = target.prototype.mineable_properties
  if mine_props and mine_props.required_fluid ~= nil then
    return nil, {
      code = "REQUIRES_FLUID",
      message = "Resource '" .. target.name .. "' requires fluid '" .. tostring(mine_props.required_fluid) .. "' and cannot be hand-mined",
      details = { resource = target.name, required_fluid = mine_props.required_fluid },
      hint = "Use an electric mining drill supplied with " .. tostring(mine_props.required_fluid) .. ".",
    }
  end

  if not char.can_reach_entity(target) then
    local max_reach = (target.type == "resource") and (char.resource_reach_distance or 2.7) or (char.reach_distance or 10)
    return nil, {
      code = "OUT_OF_REACH",
      message = "Target '" .. target.name .. "' is out of reach (" .. tostring(round2(dist)) .. " > " .. tostring(round2(max_reach)) .. " tiles)",
      details = {
        target = target.name,
        position = { x = round2(target.position.x), y = round2(target.position.y) },
        distance = round2(dist),
        max_reach = round2(max_reach),
      },
      hint = "Call move_to within " .. tostring(math.max(1, math.floor(max_reach))) .. " tiles of (" .. tostring(round2(target.position.x)) .. ", " .. tostring(round2(target.position.y)) .. ") first.",
    }
  end

  M.cancel_active_task(agent, true)

  local is_resource = target.type == "resource"
  local effective_count = is_resource and count or 1
  local unit_ticks = compute_mining_ticks(char, target)
  local total_ticks = unit_ticks * effective_count
  local tid = next_task_id(agent.agent_id)

  face_position(char, target.position)

  agent.active_task = {
    task_id = tid,
    kind = "mining",
    status = "running",
    target = { x = round2(target.position.x), y = round2(target.position.y), name = target.name },
    target_entity = target,
    target_name = target.name,
    target_is_resource = is_resource,
    requested_count = effective_count,
    mined_count = 0,
    unit_ticks = unit_ticks,
    remaining_unit_ticks = unit_ticks,
    started_tick = game.tick,
    eta_tick = game.tick + total_ticks,
    progress = 0.0,
  }

  return {
    task_id = tid,
    kind = "mining",
    status = "running",
    target = target.name,
    count = effective_count,
    eta_ticks = total_ticks,
  }, nil
end

local function check_direct_ingredients(char, recipe_proto, units)
  local inv = get_char_inv(char)
  local missing = {}
  local has_missing = false
  for _, ing in ipairs(recipe_proto.ingredients or {}) do
    if ing.type == "fluid" then
      return false, nil, {
        code = "CANNOT_HAND_CRAFT",
        message = "Recipe '" .. recipe_proto.name .. "' requires fluid '" .. ing.name .. "' and cannot be hand-crafted",
        details = { recipe = recipe_proto.name, fluid = ing.name },
        hint = "Use an assembling machine with fluid pipes for this recipe.",
      }
    end
    local needed = (ing.amount or 1) * units
    local have = inv and inv.valid and inv.get_item_count(ing.name) or 0
    if have < needed then
      has_missing = true
      missing[ing.name] = {
        needed = needed,
        have = have,
        missing = needed - have,
      }
    end
  end
  if has_missing then
    return false, missing, nil
  end
  return true, nil, nil
end

local function deduct_one_unit_ingredients(char, recipe_proto)
  local inv = get_char_inv(char)
  if not inv or not inv.valid then
    return nil, "Character inventory invalid"
  end
  local deducted = {}
  for _, ing in ipairs(recipe_proto.ingredients or {}) do
    local needed = ing.amount or 1
    if inv.get_item_count(ing.name) < needed then
      for _, prev in ipairs(deducted) do
        inv.insert(prev)
      end
      return nil, "Missing ingredient " .. ing.name
    end
    local removed = inv.remove({ name = ing.name, count = needed })
    if removed < needed then
      if removed > 0 then
        inv.insert({ name = ing.name, count = removed })
      end
      for _, prev in ipairs(deducted) do
        inv.insert(prev)
      end
      return nil, "Insufficient ingredient " .. ing.name
    end
    deducted[#deducted + 1] = { name = ing.name, count = removed }
  end
  return deducted, nil
end

local function advance_script_craft_triggers(char, produced)
  if not char or not char.valid or not char.force or not char.force.technologies then
    return
  end
  if type(produced) ~= "table" or next(produced) == nil then
    return
  end

  storage.script_craft_triggers = storage.script_craft_triggers or {}
  local force_name = char.force.name or "player"
  local force_progress = storage.script_craft_triggers[force_name]
  if not force_progress then
    force_progress = {}
    storage.script_craft_triggers[force_name] = force_progress
  end

  local tech_names = {}
  pcall(function()
    for tname, _ in pairs(char.force.technologies) do
      tech_names[#tech_names + 1] = tname
    end
  end)
  table.sort(tech_names)

  for _, tname in ipairs(tech_names) do
    local tech = char.force.technologies[tname]
    if tech and tech.enabled and not tech.researched then
      local ok_trig, trigger = pcall(function()
        return tech.prototype and tech.prototype.research_trigger
      end)
      if ok_trig and type(trigger) == "table" and trigger.type == "craft-item" then
        local trigger_item = nil
        if type(trigger.item) == "string" then
          trigger_item = trigger.item
        elseif type(trigger.item) == "table" and type(trigger.item.name) == "string" then
          trigger_item = trigger.item.name
        end

        local crafted_qty = trigger_item and produced[trigger_item] or 0
        if crafted_qty and crafted_qty > 0 then
          local prereqs_met = true
          pcall(function()
            for _, ptech in pairs(tech.prerequisites or {}) do
              if not ptech.researched then
                prereqs_met = false
                break
              end
            end
          end)

          if prereqs_met then
            local next_count = (force_progress[tname] or 0) + crafted_qty
            force_progress[tname] = next_count
            local required = tonumber(trigger.count) or 1
            if next_count >= required then
              pcall(function()
                tech.researched = true
              end)
              force_progress[tname] = nil
            end
          end
        end
      end
    end
  end
end

local function complete_one_script_craft(agent, task)
  local char = agent.entity
  local inv = get_char_inv(char)
  local recipe_proto = prototypes.recipe[task.recipe]
  if not recipe_proto or not inv or not inv.valid then
    return false, "Recipe or inventory invalid"
  end

  -- Insert all products atomically first; roll back all products + refund ingredients on any failure.
  local produced = {}
  local inserted_list = {}
  for _, prod in ipairs(recipe_proto.products or {}) do
    if prod.type ~= "fluid" then
      local qty = prod.amount or prod.amount_min or 1
      if qty > 0 then
        local inserted = inv.insert({ name = prod.name, count = qty })
        if inserted < qty then
          if inserted > 0 then
            inv.remove({ name = prod.name, count = inserted })
          end
          for _, prev in ipairs(inserted_list) do
            inv.remove({ name = prev.name, count = prev.count })
          end
          refund_script_craft(char, task)
          return false, "INVENTORY_FULL"
        end
        inserted_list[#inserted_list + 1] = { name = prod.name, count = inserted }
        produced[prod.name] = (produced[prod.name] or 0) + inserted
      end
    end
  end

  -- Only record flow statistics after all product insertions have succeeded.
  local prod_stats = nil
  local ok_stats, stats = pcall(function()
    return char.force.get_item_production_statistics(char.surface)
  end)
  if ok_stats and stats then
    prod_stats = stats
  end
  if prod_stats then
    if task.deducted_ingredients then
      for _, ing in ipairs(task.deducted_ingredients) do
        pcall(function()
          prod_stats.on_flow(ing.name, -ing.count)
        end)
      end
    end
    for _, item in ipairs(inserted_list) do
      pcall(function()
        prod_stats.on_flow(item.name, item.count)
      end)
    end
  end

  -- Advance Factorio 2.1 craft-item research_trigger technologies (e.g. lab -> automation-science-pack).
  advance_script_craft_triggers(char, produced)

  task.deducted_ingredients = nil
  task.crafted_count = (task.crafted_count or 0) + 1
  agent.stats.crafted = (agent.stats.crafted or 0) + 1
  return true, produced
end

function M.craft_item(agent, params)
  local char = agent.entity
  local recipe_name = params.recipe
  local count = math.min(100, math.max(1, math.floor(tonumber(params.count) or 1)))

  local recipe_proto = prototypes.recipe[recipe_name]
  if not recipe_proto then
    return nil, {
      code = "UNKNOWN_RECIPE",
      message = "Unknown recipe: '" .. tostring(recipe_name) .. "'",
      details = { recipe = recipe_name },
      hint = "Call get_recipes to inspect valid unlocked recipes.",
    }
  end

  local force_recipe = char.force.recipes[recipe_name]
  if not force_recipe or not force_recipe.enabled then
    return nil, {
      code = "RECIPE_LOCKED",
      message = "Recipe '" .. recipe_name .. "' is not unlocked for force '" .. char.force.name .. "'",
      details = { recipe = recipe_name },
      hint = "Call get_technologies to research the technology that unlocks this recipe.",
    }
  end

  if not scan.entity_supports_recipe(char.prototype, recipe_proto) then
    local cats = scan.get_recipe_categories(recipe_proto)
    local cat = cats[1] or "crafting"
    return nil, {
      code = "CANNOT_HAND_CRAFT",
      message = "Recipe '" .. recipe_name .. "' (category '" .. cat .. "') cannot be hand-crafted",
      details = { recipe = recipe_name, category = cat, categories = cats },
      hint = "Craft this item inside an appropriate machine such as a furnace or assembling machine.",
    }
  end

  local ok_ing, missing, fluid_err = check_direct_ingredients(char, recipe_proto, count)
  if fluid_err then
    return nil, fluid_err
  end

  local craftable_via_engine = 0
  local ok_cc, cc = pcall(function() return char.get_craftable_count(recipe_name) end)
  if ok_cc and type(cc) == "number" then
    craftable_via_engine = cc
  end

  if not ok_ing and craftable_via_engine < count then
    return nil, {
      code = "MISSING_ITEM",
      message = "Missing ingredients to craft " .. tostring(count) .. "x '" .. recipe_name .. "'",
      details = { recipe = recipe_name, count = count, missing = missing or {} },
      hint = "Mine, smelt, or craft the missing ingredients first.",
    }
  end

  M.cancel_active_task(agent, true)

  local unit_ticks = math.max(1, math.ceil((recipe_proto.energy or 0.5) * 60))
  local total_ticks = unit_ticks * count
  local tid = next_task_id(agent.agent_id)

  -- Try native playerless begin_crafting first; on_tick falls back to script crafting if stalled.
  local started_native = 0
  local ok_bc, bc = pcall(function()
    return char.begin_crafting({ count = count, recipe = recipe_name, silent = true })
  end)
  if ok_bc and type(bc) == "number" and bc > 0 then
    started_native = bc
  end

  if started_native >= count then
    agent.active_task = {
      task_id = tid,
      kind = "crafting",
      status = "running",
      craft_mode = "native",
      recipe = recipe_name,
      target = { recipe = recipe_name, count = count },
      requested_count = count,
      crafted_count = 0,
      unit_ticks = unit_ticks,
      remaining_unit_ticks = unit_ticks,
      initial_queue_size = char.crafting_queue_size or 0,
      initial_queue_progress = char.crafting_queue_progress or 0,
      probe_ticks_elapsed = 0,
      started_tick = game.tick,
      eta_tick = game.tick + total_ticks,
      progress = 0.0,
    }
  else
    if started_native > 0 then
      cancel_native_crafting(char)
    end
    if not ok_ing then
      return nil, {
        code = "MISSING_ITEM",
        message = "Missing direct ingredients to script-craft " .. tostring(count) .. "x '" .. recipe_name .. "'",
        details = { recipe = recipe_name, count = count, missing = missing or {} },
        hint = "Craft intermediate ingredients explicitly before crafting '" .. recipe_name .. "'.",
      }
    end
    local deducted, deduct_err = deduct_one_unit_ingredients(char, recipe_proto)
    if not deducted then
      return nil, {
        code = "MISSING_ITEM",
        message = deduct_err or "Missing ingredients",
        details = { recipe = recipe_name, count = count },
        hint = "Ensure required ingredients are in the character main inventory.",
      }
    end
    agent.active_task = {
      task_id = tid,
      kind = "crafting",
      status = "running",
      craft_mode = "script",
      recipe = recipe_name,
      target = { recipe = recipe_name, count = count },
      requested_count = count,
      crafted_count = 0,
      unit_ticks = unit_ticks,
      remaining_unit_ticks = unit_ticks,
      deducted_ingredients = deducted,
      started_tick = game.tick,
      eta_tick = game.tick + total_ticks,
      progress = 0.0,
    }
  end

  return {
    task_id = tid,
    kind = "crafting",
    status = "running",
    recipe = recipe_name,
    count = count,
    craft_mode = agent.active_task.craft_mode,
    eta_ticks = total_ticks,
  }, nil
end

function M.place_entity(agent, params)
  local char = agent.entity
  local surface = char.surface
  local name = params.name
  local proto = prototypes.entity[name]
  if not proto then
    return nil, {
      code = "UNKNOWN_ENTITY",
      message = "Unknown entity prototype: '" .. tostring(name) .. "'",
      details = { name = name },
      hint = "Use a valid Factorio base-game entity name such as 'stone-furnace' or 'burner-mining-drill'.",
    }
  end

  local dir_str = params.direction or "north"
  local dir_enum = scan.dir_to_enum(dir_str)
  if dir_enum == nil then
    return nil, {
      code = "INVALID_PARAMS",
      message = "Invalid direction '" .. tostring(dir_str) .. "'",
      details = { direction = dir_str },
      hint = "Use one of: 'north', 'east', 'south', 'west'.",
    }
  end

  local pos = { x = tonumber(params.x), y = tonumber(params.y) }
  if not pos.x or not pos.y then
    return nil, {
      code = "INVALID_PARAMS",
      message = "x and y must be numeric coordinates",
      details = { x = params.x, y = params.y },
      hint = "Provide numeric x and y coordinates.",
    }
  end

  local items_to_place = proto.items_to_place_this
  if not items_to_place or #items_to_place == 0 then
    return nil, {
      code = "NOT_PLACEABLE",
      message = "Entity '" .. name .. "' cannot be placed from an inventory item",
      details = { name = name },
      hint = "Only buildable entity prototypes can be placed.",
    }
  end

  local dist = distance_2d(char.position, pos)
  local max_reach = char.build_distance or 10
  if dist > max_reach then
    return nil, {
      code = "OUT_OF_REACH",
      message = "Build position (" .. tostring(round2(pos.x)) .. ", " .. tostring(round2(pos.y)) .. ") is out of reach (" .. tostring(round2(dist)) .. " > " .. tostring(max_reach) .. ")",
      details = {
        position = { x = round2(pos.x), y = round2(pos.y) },
        distance = round2(dist),
        max_reach = max_reach,
      },
      hint = "Call move_to within " .. tostring(math.floor(max_reach)) .. " tiles of the build position first.",
    }
  end

  local inv = get_char_inv(char)
  local chosen_item = nil
  local chosen_count = 1
  for _, entry in ipairs(items_to_place) do
    local needed = entry.count or 1
    if inv and inv.valid and inv.get_item_count(entry.name) >= needed then
      chosen_item = entry.name
      chosen_count = needed
      break
    end
  end

  if not chosen_item then
    local first = items_to_place[1]
    local needed = first.count or 1
    local have = (inv and inv.valid) and inv.get_item_count(first.name) or 0
    return nil, {
      code = "MISSING_ITEM",
      message = "Missing '" .. first.name .. "' to place '" .. name .. "' (have " .. tostring(have) .. ", need " .. tostring(needed) .. ")",
      details = { item = first.name, needed = needed, have = have, missing = needed - have },
      hint = "Craft or obtain '" .. first.name .. "' before calling place_entity.",
    }
  end

  local can_place = surface.can_place_entity({
    name = name,
    position = pos,
    direction = dir_enum,
    force = char.force,
    build_check_type = defines.build_check_type.manual,
  })
  if not can_place then
    local blocker, nearest = scan.find_blocker_and_nearest(surface, name, pos, proto)
    local hint = nearest
      and ("Retry place_entity at nearest_valid_position (" .. tostring(nearest.x) .. ", " .. tostring(nearest.y) .. ") or call check_placement.")
      or "Choose an unobstructed location (mining drills also require ore tiles underneath)."
    return nil, {
      code = "COLLISION",
      message = "Cannot place '" .. name .. "' at (" .. tostring(round2(pos.x)) .. ", " .. tostring(round2(pos.y)) .. ")",
      details = {
        name = name,
        position = { x = round2(pos.x), y = round2(pos.y) },
        direction = dir_str,
        blocking_entity = blocker,
        nearest_valid_position = nearest,
      },
      hint = hint,
    }
  end

  local removed = inv.remove({ name = chosen_item, count = chosen_count })
  if removed < chosen_count then
    if removed > 0 then
      inv.insert({ name = chosen_item, count = removed })
    end
    return nil, {
      code = "MISSING_ITEM",
      message = "Failed to deduct '" .. chosen_item .. "' from inventory",
      details = { item = chosen_item, needed = chosen_count, removed = removed },
      hint = "Verify agent inventory via get_state.",
    }
  end

  storage.pending_build_agent_id = agent.agent_id
  local ok_create, created = pcall(function()
    return surface.create_entity({
      name = name,
      position = pos,
      direction = dir_enum,
      force = char.force,
      raise_built = true,
    })
  end)
  storage.pending_build_agent_id = nil

  if not ok_create or not created or not created.valid then
    inv.insert({ name = chosen_item, count = chosen_count })
    return nil, {
      code = "PLACE_FAILED",
      message = "Engine failed to create '" .. name .. "' (item refunded)",
      details = { name = name, position = pos, error = not ok_create and tostring(created) or nil },
      hint = "Call check_placement to confirm valid build coordinates.",
    }
  end

  if created.unit_number then
    storage.entity_owners = storage.entity_owners or {}
    storage.entity_owners[created.unit_number] = agent.agent_id
  end
  agent.stats.placed = (agent.stats.placed or 0) + 1

  return {
    unit_number = created.unit_number,
    name = created.name,
    position = { x = round2(created.position.x), y = round2(created.position.y) },
    direction = scan.enum_to_dir(created.direction),
    owner_agent_id = agent.agent_id,
  }, nil
end

function M.rotate_entity(agent, params)
  local char = agent.entity
  local target, err_code, err_msg = scan.resolve_entity(char.surface, char, params)
  if not target then
    return nil, {
      code = err_code,
      message = err_msg,
      details = params,
      hint = "Call scan_entities to obtain a valid unit_number or position.",
    }
  end

  local human_err = check_human_owned(target, "rotate_entity")
  if human_err then
    return nil, human_err
  end

  if not char.can_reach_entity(target) then
    local dist = distance_2d(char.position, target.position)
    local max_reach = char.reach_distance or 10
    return nil, {
      code = "OUT_OF_REACH",
      message = "Entity '" .. target.name .. "' is out of reach",
      details = { distance = round2(dist), max_reach = max_reach, unit_number = target.unit_number },
      hint = "Call move_to within " .. tostring(math.floor(max_reach)) .. " tiles first.",
    }
  end

  if not target.supports_direction then
    return nil, {
      code = "NOT_ROTATABLE",
      message = "Entity '" .. target.name .. "' does not support rotation",
      details = { unit_number = target.unit_number, name = target.name },
      hint = "Only directional entities (drills, inserters, belts, assemblers with fluids) can be rotated.",
    }
  end

  if params.direction ~= nil then
    local dir_enum = scan.dir_to_enum(params.direction)
    if dir_enum == nil then
      return nil, {
        code = "INVALID_PARAMS",
        message = "Invalid direction '" .. tostring(params.direction) .. "'",
        details = { direction = params.direction },
        hint = "Use one of: 'north', 'east', 'south', 'west'.",
      }
    end
    target.direction = dir_enum
  else
    local rotated = target.rotate({ reverse = params.reverse == true })
    if rotated == false then
      return nil, {
        code = "ROTATE_FAILED",
        message = "Entity '" .. target.name .. "' could not be rotated",
        details = { unit_number = target.unit_number, name = target.name },
        hint = "Verify the entity supports rotation and is not blocked from changing orientation.",
      }
    end
  end

  return {
    unit_number = target.unit_number,
    name = target.name,
    direction = scan.enum_to_dir(target.direction),
  }, nil
end

local REPAIR_PACK_HP_PER_PACK = 300.0

local function get_stack_max_durability(stack)
  local ok_q, dur_q = pcall(function()
    if stack.prototype and stack.prototype.get_durability then
      return stack.prototype.get_durability(stack.quality)
    end
    return nil
  end)
  if ok_q and type(dur_q) == "number" and dur_q > 0 then
    return dur_q
  end
  local ok, dur = pcall(function()
    if stack.prototype and stack.prototype.get_durability then
      return stack.prototype.get_durability()
    end
    return nil
  end)
  if ok and type(dur) == "number" and dur > 0 then
    return dur
  end
  return REPAIR_PACK_HP_PER_PACK
end

local function consume_repair_pack_durability(inv, needed_hp)
  local healed = 0.0
  local remaining = needed_hp
  local used_drain_api = false

  local ok_len, inv_len = pcall(function() return #inv end)
  if ok_len and type(inv_len) == "number" and inv_len > 0 then
    local guard = 0
    while remaining > 0.001 and guard < 64 do
      guard = guard + 1
      local drained_this_pass = 0.0
      for i = 1, inv_len do
        if remaining <= 0.001 then
          break
        end
        local ok_s, stack = pcall(function() return inv[i] end)
        if ok_s and stack and stack.valid_for_read and stack.name == "repair-pack" and (stack.count or 0) > 0 then
          local max_dur = get_stack_max_durability(stack)
          local ok_bd, raw_bd = pcall(function() return stack.durability end)
          local before_dur = (ok_bd and type(raw_bd) == "number") and raw_bd or max_dur
          local before_total = ((stack.count - 1) * max_dur) + before_dur
          local to_drain = math.min(remaining, before_total)
          local ok_d = pcall(function()
            stack.drain_durability(to_drain)
          end)
          if ok_d then
            used_drain_api = true
            local after_total = 0.0
            if stack.valid_for_read and (stack.count or 0) > 0 then
              local ok_ad, raw_ad = pcall(function() return stack.durability end)
              local after_dur = (ok_ad and type(raw_ad) == "number") and raw_ad or 0.0
              after_total = ((stack.count - 1) * max_dur) + after_dur
            end
            local actual_drained = math.max(0.0, before_total - after_total)
            if actual_drained > 0 then
              healed = healed + actual_drained
              remaining = remaining - actual_drained
              drained_this_pass = drained_this_pass + actual_drained
            end
          end
        end
      end
      if drained_this_pass <= 0 then
        break
      end
    end
  end

  if not used_drain_api and remaining > 0.001 then
    local avail_packs = inv.get_item_count("repair-pack")
    if avail_packs > 0 then
      local max_heal = avail_packs * REPAIR_PACK_HP_PER_PACK
      local actual_heal = math.min(remaining, max_heal)
      local packs_needed = math.min(avail_packs, math.max(1, math.ceil(actual_heal / REPAIR_PACK_HP_PER_PACK)))
      local removed = inv.remove({ name = "repair-pack", count = packs_needed })
      if removed > 0 then
        healed = healed + math.min(remaining, removed * REPAIR_PACK_HP_PER_PACK)
      end
    end
  end

  return healed
end

function M.repair_entity(agent, params)
  local char = agent.entity
  local target, err_code, err_msg = scan.resolve_entity(char.surface, char, params)
  if not target or not target.valid then
    return nil, {
      code = err_code or "ENTITY_NOT_FOUND",
      message = err_msg or "Repair target not found",
      details = params,
      hint = "Call scan_entities to obtain a valid unit_number or position.",
    }
  end

  if target.force and char.force and target.force.name ~= char.force.name then
    return nil, {
      code = "INVALID_TARGET",
      message = "Cannot repair entity '" .. target.name .. "' belonging to force '" .. tostring(target.force.name) .. "'",
      details = { unit_number = target.unit_number, name = target.name, force = target.force.name },
      hint = "Only friendly-force entities can be repaired.",
    }
  end

  if target.type == "character" then
    return nil, {
      code = "NOT_REPAIRABLE",
      message = "Entity '" .. target.name .. "' (type 'character') cannot be repaired with a repair-pack",
      details = { unit_number = target.unit_number, name = target.name, type = target.type },
      hint = "Target a repairable friendly building or vehicle.",
    }
  end

  local ok_flag, not_repairable = pcall(function()
    return target.prototype and target.prototype.has_flag and target.prototype.has_flag("not-repairable")
  end)
  if ok_flag and not_repairable == true then
    return nil, {
      code = "NOT_REPAIRABLE",
      message = "Entity '" .. target.name .. "' has prototype flag 'not-repairable'",
      details = { unit_number = target.unit_number, name = target.name, type = target.type },
      hint = "Target a repairable friendly building or entity.",
    }
  end

  local max_hp = target.max_health
  local cur_hp = target.health
  if type(max_hp) ~= "number" or max_hp <= 0 or type(cur_hp) ~= "number" then
    return nil, {
      code = "NOT_REPAIRABLE",
      message = "Entity '" .. target.name .. "' does not have repairable health",
      details = { unit_number = target.unit_number, name = target.name },
      hint = "Target a damageable friendly building or entity.",
    }
  end

  if cur_hp >= max_hp then
    return nil, {
      code = "NOT_DAMAGED",
      message = "Entity '" .. target.name .. "' is already at full health (" .. tostring(round2(cur_hp)) .. "/" .. tostring(round2(max_hp)) .. ")",
      details = { unit_number = target.unit_number, name = target.name, health = round2(cur_hp), max_health = round2(max_hp) },
      hint = "No repair needed.",
    }
  end

  if not char.can_reach_entity(target) then
    local dist = distance_2d(char.position, target.position)
    local max_reach = char.reach_distance or 10
    return nil, {
      code = "OUT_OF_REACH",
      message = "Target '" .. target.name .. "' is out of reach (" .. tostring(round2(dist)) .. " > " .. tostring(round2(max_reach)) .. " tiles)",
      details = {
        unit_number = target.unit_number,
        name = target.name,
        position = { x = round2(target.position.x), y = round2(target.position.y) },
        distance = round2(dist),
        max_reach = round2(max_reach),
      },
      hint = "Call move_to within " .. tostring(math.floor(max_reach)) .. " tiles of the target first.",
    }
  end

  local inv = get_char_inv(char)
  local pack_count = (inv and inv.valid) and inv.get_item_count("repair-pack") or 0
  if pack_count < 1 then
    return nil, {
      code = "INSUFFICIENT_ITEMS",
      message = "Missing 'repair-pack' in character inventory to repair '" .. target.name .. "'",
      details = { item = "repair-pack", needed = 1, have = pack_count, unit_number = target.unit_number },
      hint = "Craft or obtain a 'repair-pack' before calling repair_entity.",
    }
  end

  local missing_hp = max_hp - cur_hp
  local desired = missing_hp
  if params.amount ~= nil then
    local req_amt = tonumber(params.amount)
    if not req_amt or req_amt <= 0 then
      return nil, {
        code = "INVALID_PARAMS",
        message = "amount must be a positive number",
        details = { amount = params.amount },
        hint = "Pass a positive numeric amount or omit amount to repair to full health.",
      }
    end
    desired = math.min(missing_hp, req_amt)
  end

  local health_before = round2(cur_hp)
  local healed = consume_repair_pack_durability(inv, desired)
  if healed <= 0 then
    return nil, {
      code = "INSUFFICIENT_ITEMS",
      message = "Unable to consume 'repair-pack' durability",
      details = { item = "repair-pack", have = inv.get_item_count("repair-pack") },
      hint = "Ensure a valid 'repair-pack' is in the character main inventory.",
    }
  end

  face_position(char, target.position)
  target.health = math.min(max_hp, cur_hp + healed)
  local health_after = round2(target.health)

  return {
    repaired = true,
    unit_number = target.unit_number,
    name = target.name,
    health_before = health_before,
    health_after = health_after,
    max_health = round2(max_hp),
  }, nil
end

function M.pick_up_entity(agent, params)
  local char = agent.entity
  local target, err_code, err_msg = scan.resolve_entity(char.surface, char, params)
  if not target then
    return nil, {
      code = err_code,
      message = err_msg,
      details = params,
      hint = "Call scan_entities to obtain a valid unit_number or position.",
    }
  end

  local human_err = check_human_owned(target, "pick_up_entity")
  if human_err then
    return nil, human_err
  end

  if target.type == "character" then
    return nil, {
      code = "INVALID_TARGET",
      message = "Cannot pick up a character entity",
      details = { unit_number = target.unit_number, name = target.name },
      hint = "Target a placed building instead.",
    }
  end

  if target.type == "tree" or target.type == "simple-entity" or target.type == "resource" then
    return nil, {
      code = "INVALID_TARGET",
      message = "Cannot pick up natural entity '" .. target.name .. "' (type '" .. target.type .. "') instantaneously",
      details = { unit_number = target.unit_number, name = target.name, type = target.type },
      hint = "Use mine_nearest to harvest trees, rocks, and resources with fair-play mining time.",
    }
  end

  if not char.can_reach_entity(target) then
    local dist = distance_2d(char.position, target.position)
    local max_reach = char.reach_distance or 10
    return nil, {
      code = "OUT_OF_REACH",
      message = "Entity '" .. target.name .. "' is out of reach",
      details = { distance = round2(dist), max_reach = max_reach, unit_number = target.unit_number },
      hint = "Call move_to within " .. tostring(math.floor(max_reach)) .. " tiles first.",
    }
  end

  if not target.minable then
    return nil, {
      code = "NOT_MINABLE",
      message = "Entity '" .. target.name .. "' cannot be picked up",
      details = { unit_number = target.unit_number, name = target.name },
      hint = "Choose a minable building or entity.",
    }
  end

  local t_name = target.name
  local t_unit = target.unit_number
  local ok = char.mine_entity(target, false)
  if not ok then
    return nil, {
      code = "INVENTORY_FULL",
      message = "Could not pick up '" .. t_name .. "' because character inventory is full",
      details = { unit_number = t_unit, name = t_name },
      hint = "Deposit items into a chest or furnace before picking up entities.",
    }
  end

  if t_unit then
    if storage.entity_owners then
      storage.entity_owners[t_unit] = nil
    end
    if storage.tracked_poles then
      storage.tracked_poles[t_unit] = nil
    end
  end

  return {
    picked_up = true,
    unit_number = t_unit,
    name = t_name,
  }, nil
end

local function resolve_inventory_for_insert(target, inv_kind)
  if inv_kind == "fuel" then
    return scan.get_fuel_inventory_safe(target)
  elseif inv_kind == "input" then
    return scan.get_input_inventory(target)
  elseif inv_kind == "chest" then
    return scan.get_chest_inventory_safe(target)
  elseif inv_kind == "ammo" then
    return scan.get_ammo_inventory_safe(target)
  end
  return nil
end

function M.insert_items(agent, params)
  local item = params.item
  if type(item) ~= "string" or not prototypes.item[item] then
    return nil, {
      code = "UNKNOWN_ITEM",
      message = "Unknown item prototype: '" .. tostring(item) .. "'",
      details = { item = item },
      hint = "Use a valid Factorio item name such as 'coal', 'iron-ore', or 'iron-plate'.",
    }
  end

  local char = agent.entity
  local target, err_code, err_msg = scan.resolve_entity(char.surface, char, params)
  if not target then
    return nil, {
      code = err_code,
      message = err_msg,
      details = params,
      hint = "Call scan_entities to obtain a valid unit_number or position.",
    }
  end

  if not char.can_reach_entity(target) then
    local dist = distance_2d(char.position, target.position)
    local max_reach = char.reach_distance or 10
    return nil, {
      code = "OUT_OF_REACH",
      message = "Target '" .. target.name .. "' is out of reach",
      details = { distance = round2(dist), max_reach = max_reach, unit_number = target.unit_number },
      hint = "Call move_to within " .. tostring(math.floor(max_reach)) .. " tiles first.",
    }
  end

  local count = math.max(1, math.floor(tonumber(params.count) or 1))
  local char_inv = get_char_inv(char)
  local have = (char_inv and char_inv.valid) and char_inv.get_item_count(item) or 0
  if have < count then
    return nil, {
      code = "MISSING_ITEM",
      message = "Agent has " .. tostring(have) .. "x '" .. tostring(item) .. "', needs " .. tostring(count),
      details = { item = item, needed = count, have = have, missing = count - have },
      hint = "Mine or craft more '" .. tostring(item) .. "', or pass a smaller count.",
    }
  end

  local inv_kind = params.inventory or "auto"
  local inserted = 0
  if inv_kind == "auto" then
    inserted = target.insert({ name = item, count = count })
  else
    local dest = resolve_inventory_for_insert(target, inv_kind)
    if not dest or not dest.valid then
      return nil, {
        code = "INVALID_INVENTORY",
        message = "Target '" .. target.name .. "' has no '" .. inv_kind .. "' inventory",
        details = { target_name = target.name, inventory = inv_kind },
        hint = "Use inventory='auto' or call inspect_entity to see supported inventories.",
      }
    end
    inserted = dest.insert({ name = item, count = count })
  end

  if inserted <= 0 then
    return nil, {
      code = "TARGET_FULL_OR_REJECTED",
      message = "Target '" .. target.name .. "' could not accept '" .. tostring(item) .. "'",
      details = { unit_number = target.unit_number, target_name = target.name, item = item, inventory = inv_kind },
      hint = "Inspect the entity to verify it accepts this item and has free capacity.",
    }
  end

  char_inv.remove({ name = item, count = inserted })
  return {
    unit_number = target.unit_number,
    target_name = target.name,
    item = item,
    inserted = inserted,
    remaining_in_agent = char_inv.get_item_count(item),
  }, nil
end

local function resolve_inventory_for_take(target, inv_kind, item)
  if inv_kind == "output" then
    return scan.get_output_inventory_safe(target)
  elseif inv_kind == "fuel" then
    return scan.get_fuel_inventory_safe(target)
  elseif inv_kind == "input" then
    return scan.get_input_inventory(target)
  elseif inv_kind == "chest" then
    return scan.get_chest_inventory_safe(target)
  elseif inv_kind == "ammo" then
    return scan.get_ammo_inventory_safe(target)
  end

  -- Auto: densely collect non-nil valid inventories in priority order (output, chest, fuel, input, ammo).
  local candidates = {}
  local function add_candidate(inv)
    if inv and inv.valid then
      candidates[#candidates + 1] = inv
    end
  end
  add_candidate(scan.get_output_inventory_safe(target))
  add_candidate(scan.get_chest_inventory_safe(target))
  add_candidate(scan.get_fuel_inventory_safe(target))
  add_candidate(scan.get_input_inventory(target))
  add_candidate(scan.get_ammo_inventory_safe(target))

  for _, inv in ipairs(candidates) do
    if inv.get_item_count(item) > 0 then
      return inv
    end
  end
  return candidates[1]
end

function M.take_items(agent, params)
  local item = params.item
  if type(item) ~= "string" or not prototypes.item[item] then
    return nil, {
      code = "UNKNOWN_ITEM",
      message = "Unknown item prototype: '" .. tostring(item) .. "'",
      details = { item = item },
      hint = "Use a valid Factorio item name such as 'coal', 'iron-ore', or 'iron-plate'.",
    }
  end

  local char = agent.entity
  local target, err_code, err_msg = scan.resolve_entity(char.surface, char, params)
  if not target then
    return nil, {
      code = err_code,
      message = err_msg,
      details = params,
      hint = "Call scan_entities to obtain a valid unit_number or position.",
    }
  end

  local human_err = check_human_owned(target, "take_items")
  if human_err then
    return nil, human_err
  end

  if not char.can_reach_entity(target) then
    local dist = distance_2d(char.position, target.position)
    local max_reach = char.reach_distance or 10
    return nil, {
      code = "OUT_OF_REACH",
      message = "Target '" .. target.name .. "' is out of reach",
      details = { distance = round2(dist), max_reach = max_reach, unit_number = target.unit_number },
      hint = "Call move_to within " .. tostring(math.floor(max_reach)) .. " tiles first.",
    }
  end

  local count = math.max(1, math.floor(tonumber(params.count) or 50))
  local inv_kind = params.inventory or "auto"
  local src_inv = resolve_inventory_for_take(target, inv_kind, item)
  if not src_inv or not src_inv.valid then
    return nil, {
      code = "INVALID_INVENTORY",
      message = "Target '" .. target.name .. "' has no accessible inventory",
      details = { target_name = target.name, inventory = inv_kind },
      hint = "Call inspect_entity to check available inventories.",
    }
  end

  local avail = src_inv.get_item_count(item)
  if avail <= 0 then
    return nil, {
      code = "ITEM_NOT_FOUND",
      message = "Target '" .. target.name .. "' has 0x '" .. tostring(item) .. "'",
      details = { unit_number = target.unit_number, target_name = target.name, item = item, available = 0 },
      hint = "Call inspect_entity to check inventory contents or wait_ticks for production.",
    }
  end

  local to_take = math.min(count, avail)
  local char_inv = get_char_inv(char)
  if not char_inv or not char_inv.valid then
    return nil, {
      code = "INVENTORY_FULL",
      message = "Character inventory is unavailable; could not take '" .. tostring(item) .. "'",
      details = { item = item, requested = to_take },
      hint = "Verify agent character state via get_state.",
    }
  end
  local added = char_inv.insert({ name = item, count = to_take })
  if added <= 0 then
    return nil, {
      code = "INVENTORY_FULL",
      message = "Character inventory is full; could not take '" .. tostring(item) .. "'",
      details = { item = item, requested = to_take },
      hint = "Deposit items into a chest or drop unused items first.",
    }
  end

  src_inv.remove({ name = item, count = added })
  return {
    unit_number = target.unit_number,
    target_name = target.name,
    item = item,
    taken = added,
    remaining_in_target = src_inv.get_item_count(item),
  }, nil
end

local function return_or_spill_stack(char, char_inv, stack)
  local want = stack.count or 0
  if want <= 0 then
    return
  end
  local inserted = 0
  if char_inv and char_inv.valid then
    inserted = char_inv.insert(stack)
  end
  local overflow = want - inserted
  if overflow > 0 and char.surface and char.surface.spill_item_stack then
    local spill_stack = { name = stack.name, count = overflow }
    if stack.quality ~= nil then
      spill_stack.quality = stack.quality
    end
    pcall(function()
      char.surface.spill_item_stack({
        position = char.position,
        stack = spill_stack,
        enable_looted = true,
        force = char.force,
        allow_belts = false,
      })
    end)
  end
end

function M.set_recipe(agent, params)
  local char = agent.entity
  local target, err_code, err_msg = scan.resolve_entity(char.surface, char, params)
  if not target then
    return nil, {
      code = err_code,
      message = err_msg,
      details = params,
      hint = "Call scan_entities to obtain a valid unit_number or position.",
    }
  end

  local human_err = check_human_owned(target, "set_recipe")
  if human_err then
    return nil, human_err
  end

  if not char.can_reach_entity(target) then
    local dist = distance_2d(char.position, target.position)
    local max_reach = char.reach_distance or 10
    return nil, {
      code = "OUT_OF_REACH",
      message = "Target '" .. target.name .. "' is out of reach",
      details = { distance = round2(dist), max_reach = max_reach, unit_number = target.unit_number },
      hint = "Call move_to within " .. tostring(math.floor(max_reach)) .. " tiles first.",
    }
  end

  local recipe_name = params.recipe
  if recipe_name ~= nil and recipe_name ~= "" then
    local force_rec = char.force.recipes[recipe_name]
    if not force_rec then
      return nil, {
        code = "UNKNOWN_RECIPE",
        message = "Unknown recipe: '" .. tostring(recipe_name) .. "'",
        details = { recipe = recipe_name },
        hint = "Call get_recipes to inspect valid unlocked recipes.",
      }
    end
    if not force_rec.enabled then
      return nil, {
        code = "RECIPE_LOCKED",
        message = "Recipe '" .. recipe_name .. "' is locked",
        details = { recipe = recipe_name },
        hint = "Research the prerequisite technology first.",
      }
    end
    local recipe_proto = prototypes.recipe[recipe_name]
    if recipe_proto and target.prototype and target.prototype.crafting_categories then
      if not scan.entity_supports_recipe(target.prototype, recipe_proto) then
        local cats = scan.get_recipe_categories(recipe_proto)
        local cat = cats[1] or "crafting"
        return nil, {
          code = "RECIPE_NOT_SUPPORTED",
          message = "Entity '" .. target.name .. "' does not support recipe '" .. recipe_name .. "' (category '" .. cat .. "')",
          details = {
            unit_number = target.unit_number,
            target_name = target.name,
            recipe = recipe_name,
            category = cat,
            categories = cats,
          },
          hint = "Ensure the machine supports this recipe category (furnaces auto-select smelting recipes).",
        }
      end
    end
  else
    recipe_name = nil
  end

  local ok_set, returned = pcall(function()
    return target.set_recipe(recipe_name)
  end)
  if not ok_set then
    return nil, {
      code = "RECIPE_NOT_SUPPORTED",
      message = "Entity '" .. target.name .. "' rejected recipe '" .. tostring(recipe_name) .. "'",
      details = { unit_number = target.unit_number, target_name = target.name, recipe = recipe_name, error = tostring(returned) },
      hint = "Ensure the machine supports this recipe category (furnaces auto-select smelting recipes).",
    }
  end

  -- Return any spilled items from previous recipe to character inventory, spilling overflow on ground (Factorio 2.0/2.1 array + 1.1 dict fallback).
  if type(returned) == "table" then
    local char_inv = get_char_inv(char)
    for k, v in pairs(returned) do
      if type(v) == "table" and type(v.name) == "string" and type(v.count) == "number" and v.count > 0 then
        local stack = { name = v.name, count = v.count }
        if v.quality ~= nil then
          stack.quality = v.quality
        end
        return_or_spill_stack(char, char_inv, stack)
      elseif type(k) == "string" and type(v) == "number" and v > 0 then
        return_or_spill_stack(char, char_inv, { name = k, count = v })
      end
    end
  end

  local active_rec = target.get_recipe()
  return {
    unit_number = target.unit_number,
    name = target.name,
    recipe = active_rec and active_rec.name or nil,
  }, nil
end

function M.set_research(agent, params)
  local force = agent.entity.force
  local tech_name = params.technology
  local tech = force.technologies[tech_name]
  if not tech then
    return nil, {
      code = "UNKNOWN_TECHNOLOGY",
      message = "Unknown technology: '" .. tostring(tech_name) .. "'",
      details = { technology = tech_name },
      hint = "Call get_technologies to list available technologies.",
    }
  end
  if tech.researched then
    return nil, {
      code = "ALREADY_RESEARCHED",
      message = "Technology '" .. tech_name .. "' is already researched",
      details = { technology = tech_name },
      hint = "Call get_technologies(researchable_only=true) to pick an unresearched technology.",
    }
  end

  local missing_prereqs = {}
  for pname, ptech in pairs(tech.prerequisites or {}) do
    if not ptech.researched then
      missing_prereqs[#missing_prereqs + 1] = pname
    end
  end
  table.sort(missing_prereqs)
  if #missing_prereqs > 0 then
    return nil, {
      code = "PREREQUISITES_NOT_MET",
      message = "Technology '" .. tech_name .. "' requires unresearched prerequisites",
      details = { technology = tech_name, missing_prerequisites = missing_prereqs },
      hint = "Research prerequisite '" .. missing_prereqs[1] .. "' first.",
    }
  end

  local queued = force.add_research(tech_name)
  if not queued then
    return nil, {
      code = "RESEARCH_NOT_QUEUEABLE",
      message = "Technology '" .. tech_name .. "' could not be queued for research",
      details = { technology = tech_name },
      hint = "Check whether the technology is a trigger-only technology or if the research queue is full.",
    }
  end
  return {
    technology = tech_name,
    current_research = force.current_research and force.current_research.name or nil,
    research_progress = round2(force.research_progress or 0),
  }, nil
end

function M.wait_ticks(agent, params)
  local ticks = math.min(3600, math.max(1, math.floor(tonumber(params.ticks) or 60)))
  M.cancel_active_task(agent, true)

  local tid = next_task_id(agent.agent_id)
  agent.active_task = {
    task_id = tid,
    kind = "waiting",
    status = "running",
    target = { ticks = ticks },
    total_ticks = ticks,
    remaining_ticks = ticks,
    started_tick = game.tick,
    eta_tick = game.tick + ticks,
    progress = 0.0,
  }

  return {
    task_id = tid,
    kind = "waiting",
    status = "running",
    ticks = ticks,
    eta_ticks = ticks,
  }, nil
end

function M.get_task_status(agent, params)
  local char = agent.entity
  local pos = { x = round2(char.position.x), y = round2(char.position.y) }
  local requested_id = params and params.task_id or nil
  local active = agent.active_task

  if requested_id ~= nil then
    if active and active.task_id == requested_id then
      local eta_ticks = active.eta_tick and math.max(0, active.eta_tick - game.tick) or 0
      return {
        task_id = active.task_id,
        kind = active.kind,
        status = "running",
        path_state = active.path_state,
        craft_mode = active.craft_mode,
        progress = active.progress or 0.0,
        eta_ticks = eta_ticks,
        position = pos,
        paused = agent.paused == true,
      }
    end
    local done = agent.completed_tasks and agent.completed_tasks[requested_id]
    if done then
      return {
        task_id = done.task_id,
        kind = done.kind,
        status = done.status,
        progress = done.progress or 1.0,
        eta_ticks = 0,
        position = pos,
        completed_tick = done.completed_tick,
        result = done.result,
        error = done.error,
        paused = agent.paused == true,
      }
    end
    return {
      task_id = requested_id,
      kind = "unknown",
      status = "unknown",
      progress = 0.0,
      eta_ticks = 0,
      position = pos,
      paused = agent.paused == true,
    }
  end

  if active and active.task_id then
    local eta_ticks = active.eta_tick and math.max(0, active.eta_tick - game.tick) or 0
    return {
      task_id = active.task_id,
      kind = active.kind,
      status = "running",
      path_state = active.path_state,
      craft_mode = active.craft_mode,
      progress = active.progress or 0.0,
      eta_ticks = eta_ticks,
      position = pos,
      paused = agent.paused == true,
    }
  end

  return {
    task_id = nil,
    kind = "idle",
    status = "idle",
    progress = 1.0,
    eta_ticks = 0,
    position = pos,
    paused = agent.paused == true,
  }
end

local function step_mining_task(agent, task, tick)
  local char = agent.entity
  local target = task.target_entity

  -- If current resource tile depleted, try to re-acquire an adjacent tile of the same resource within reach.
  if (not target or not target.valid) and task.target_is_resource then
    local reach = char.resource_reach_distance or 2.7
    local replacements = char.surface.find_entities_filtered({
      position = char.position,
      radius = reach,
      type = "resource",
      name = task.target_name,
    })
    for _, ent in ipairs(replacements) do
      if ent and ent.valid and char.can_reach_entity(ent) then
        target = ent
        task.target_entity = ent
        break
      end
    end
  end

  -- TOCTOU safety: verify character, target, and reachability continuously while mining.
  if not target or not target.valid then
    if (task.mined_count or 0) > 0 then
      finish_task(agent, "completed", {
        mined = task.mined_count,
        requested = task.requested_count,
        target = task.target_name,
        depleted = true,
      }, nil)
    else
      finish_task(agent, "failed", nil, {
        code = "TARGET_DEPLETED",
        message = "Mining target '" .. tostring(task.target_name) .. "' disappeared before harvest completed",
        details = { target = task.target_name, mined = task.mined_count or 0 },
        hint = "Call scan_resources and move_to another tile.",
      })
    end
    return
  end

  if not char.can_reach_entity(target) then
    local dist = distance_2d(char.position, target.position)
    local max_reach = (target.type == "resource") and (char.resource_reach_distance or 2.7) or (char.reach_distance or 10)
    finish_task(agent, "failed", nil, {
      code = "OUT_OF_REACH",
      message = "Mining target '" .. target.name .. "' moved out of reach during harvest",
      details = { distance = round2(dist), max_reach = round2(max_reach), mined = task.mined_count or 0 },
      hint = "Call move_to closer to the target and retry mine_nearest.",
    })
    return
  end

  face_position(char, target.position)

  task.remaining_unit_ticks = (task.remaining_unit_ticks or 1) - 1
  local units_left_after = math.max(0, (task.requested_count or 1) - (task.mined_count or 0) - 1)
  local total_remaining = math.max(0, task.remaining_unit_ticks) + (units_left_after * (task.unit_ticks or 1))
  task.eta_tick = tick + total_remaining
  local total_expected = math.max(1, (task.requested_count or 1) * (task.unit_ticks or 1))
  task.progress = math.max(0.0, math.min(0.99, round2(1.0 - (total_remaining / total_expected))))

  if task.remaining_unit_ticks <= 0 then
    local ok_mine = false
    if task.target_is_resource or target.type == "resource" then
      ok_mine = harvest_resource_unit(char, target)
    else
      local inv = get_char_inv(char)
      local before_counts = snapshot_inv_counts(inv)
      ok_mine = char.mine_entity(target, false)
      if ok_mine then
        local after_counts = snapshot_inv_counts(inv)
        for item_name, after_qty in pairs(after_counts) do
          local delta = after_qty - (before_counts[item_name] or 0)
          if delta > 0 then
            record_item_flow(char, item_name, delta)
          end
        end
      end
    end

    if not ok_mine then
      finish_task(agent, "failed", nil, {
        code = "INVENTORY_FULL",
        message = "Inventory full while mining '" .. tostring(task.target_name) .. "'",
        details = { target = task.target_name, mined = task.mined_count or 0, requested = task.requested_count },
        hint = "Deposit items into a furnace or chest before mining more.",
      })
      return
    end

    task.mined_count = (task.mined_count or 0) + 1
    agent.stats.mined = (agent.stats.mined or 0) + 1

    if task.mined_count >= (task.requested_count or 1) or not task.target_is_resource then
      finish_task(agent, "completed", {
        mined = task.mined_count,
        requested = task.requested_count,
        target = task.target_name,
      }, nil)
    else
      task.remaining_unit_ticks = task.unit_ticks or 1
    end
  end
end

local function step_crafting_task(agent, task, tick)
  local char = agent.entity

  if task.craft_mode == "native" then
    local qsize = char.crafting_queue_size or 0
    local qprog = char.crafting_queue_progress or 0
    if qsize == 0 then
      local crafted_qty = task.requested_count or 1
      local recipe_proto = prototypes.recipe[task.recipe]
      if recipe_proto then
        local native_produced = {}
        for _, prod in ipairs(recipe_proto.products or {}) do
          if prod.type ~= "fluid" then
            local qty = (prod.amount or prod.amount_min or 1) * crafted_qty
            if qty > 0 then
              native_produced[prod.name] = (native_produced[prod.name] or 0) + qty
            end
          end
        end
        advance_script_craft_triggers(char, native_produced)
      end
      agent.stats.crafted = (agent.stats.crafted or 0) + crafted_qty
      finish_task(agent, "completed", {
        recipe = task.recipe,
        crafted = task.requested_count,
        craft_mode = "native",
      }, nil)
      return
    end

    local progressed = (qprog > (task.initial_queue_progress or 0))
      or (qsize < (task.initial_queue_size or 0))
    if progressed then
      task.native_confirmed = true
      local done_units = math.max(0, (task.initial_queue_size or 1) - qsize)
      task.progress = math.max(0.0, math.min(0.99, round2((done_units + qprog) / math.max(1, task.requested_count or 1))))
      local rem_units = math.max(0, qsize - qprog)
      task.eta_tick = tick + math.max(1, math.ceil(rem_units * (task.unit_ticks or 30)))
      return
    end

    task.probe_ticks_elapsed = (task.probe_ticks_elapsed or 0) + 1
    if not task.native_confirmed and task.probe_ticks_elapsed >= CRAFT_PROBE_TICKS then
      -- Playerless character crafting_queue stalled: seamlessly fall back to script crafting.
      cancel_native_crafting(char)
      local recipe_proto = prototypes.recipe[task.recipe]
      if not recipe_proto then
        finish_task(agent, "failed", nil, {
          code = "UNKNOWN_RECIPE",
          message = "Recipe disappeared during crafting fallback",
          details = { recipe = task.recipe },
          hint = "Retry craft_item.",
        })
        return
      end
      local deducted, deduct_err = deduct_one_unit_ingredients(char, recipe_proto)
      if not deducted then
        finish_task(agent, "failed", nil, {
          code = "MISSING_ITEM",
          message = deduct_err or "Missing direct ingredients for script crafting fallback",
          details = { recipe = task.recipe },
          hint = "Craft intermediate ingredients explicitly before crafting '" .. tostring(task.recipe) .. "'.",
        })
        return
      end
      task.craft_mode = "script"
      task.deducted_ingredients = deducted
      task.remaining_unit_ticks = task.unit_ticks or 30
      task.eta_tick = tick + (task.remaining_unit_ticks * (task.requested_count or 1))
    end
    return
  end

  -- Script-crafting fallback tick stepper
  task.remaining_unit_ticks = (task.remaining_unit_ticks or 1) - 1
  local units_left_after = math.max(0, (task.requested_count or 1) - (task.crafted_count or 0) - 1)
  local total_remaining = math.max(0, task.remaining_unit_ticks) + (units_left_after * (task.unit_ticks or 1))
  task.eta_tick = tick + total_remaining
  local total_expected = math.max(1, (task.requested_count or 1) * (task.unit_ticks or 1))
  task.progress = math.max(0.0, math.min(0.99, round2(1.0 - (total_remaining / total_expected))))

  if task.remaining_unit_ticks <= 0 then
    local ok_done, done_info = complete_one_script_craft(agent, task)
    if not ok_done then
      finish_task(agent, "failed", nil, {
        code = done_info == "INVENTORY_FULL" and "INVENTORY_FULL" or "CRAFT_FAILED",
        message = "Failed to insert crafted '" .. tostring(task.recipe) .. "' (" .. tostring(done_info) .. ")",
        details = { recipe = task.recipe, crafted = task.crafted_count or 0 },
        hint = "Free space in character inventory and retry craft_item.",
      })
      return
    end

    if (task.crafted_count or 0) >= (task.requested_count or 1) then
      finish_task(agent, "completed", {
        recipe = task.recipe,
        crafted = task.crafted_count,
        craft_mode = "script",
      }, nil)
    else
      local recipe_proto = prototypes.recipe[task.recipe]
      local deducted, deduct_err = deduct_one_unit_ingredients(char, recipe_proto)
      if not deducted then
        finish_task(agent, "failed", nil, {
          code = "MISSING_ITEM",
          message = deduct_err or "Ran out of ingredients mid-craft",
          details = { recipe = task.recipe, crafted = task.crafted_count or 0, requested = task.requested_count },
          hint = "Gather more ingredients to finish crafting.",
        })
        return
      end
      task.deducted_ingredients = deducted
      task.remaining_unit_ticks = task.unit_ticks or 1
    end
  end
end

local function step_waiting_task(agent, task, tick)
  task.remaining_ticks = (task.remaining_ticks or 1) - 1
  local total = math.max(1, task.total_ticks or 1)
  task.eta_tick = tick + math.max(0, task.remaining_ticks)
  task.progress = math.max(0.0, math.min(0.99, round2(1.0 - (math.max(0, task.remaining_ticks) / total))))
  if task.remaining_ticks <= 0 then
    finish_task(agent, "completed", {
      waited_ticks = task.total_ticks,
    }, nil)
  end
end

function M.on_tick(tick)
  for _, agent_id in ipairs(sorted_agent_ids()) do
    local agent = storage.agents[agent_id]
    if agent and not agent.paused and agent.entity and agent.entity.valid then
      local task = agent.active_task
      if task and task.kind == "mining" then
        step_mining_task(agent, task, tick)
      elseif task and task.kind == "crafting" then
        step_crafting_task(agent, task, tick)
      elseif task and task.kind == "waiting" then
        step_waiting_task(agent, task, tick)
      end
    end
  end
end

return M
