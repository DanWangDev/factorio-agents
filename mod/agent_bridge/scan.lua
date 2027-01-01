-- Bounded hybrid map and prototype inspection for Factorio 2.1 base game.
-- All mutable state lives in `storage`; zero mutable file-local caches.

local M = {}

local MAX_SCAN_RADIUS = 64
local MAX_RESOURCE_LIMIT = 20
local MAX_ENTITY_LIMIT = 50
local MAX_HOSTILE_LIMIT = 30
local MAX_PROTOTYPE_LIMIT = 30
local MAX_LANDMARKS = 500
local CLUSTER_CELL_SIZE = 4

local DIR_TO_ENUM = {
  north = defines.direction.north,
  east = defines.direction.east,
  south = defines.direction.south,
  west = defines.direction.west,
}

local function round2(value)
  return math.floor((value * 100) + 0.5) / 100
end

local function distance_2d(a, b)
  local dx = a.x - b.x
  local dy = a.y - b.y
  return math.sqrt(dx * dx + dy * dy)
end

function M.dir_to_enum(dir_str)
  if dir_str == nil then
    return defines.direction.north
  end
  if type(dir_str) ~= "string" then
    return nil
  end
  return DIR_TO_ENUM[dir_str]
end

function M.enum_to_dir(d)
  if d == defines.direction.north then
    return "north"
  elseif d == defines.direction.east then
    return "east"
  elseif d == defines.direction.south then
    return "south"
  elseif d == defines.direction.west then
    return "west"
  elseif type(d) == "number" then
    if d >= 14 or d < 2 then
      return "north"
    elseif d >= 2 and d < 6 then
      return "east"
    elseif d >= 6 and d < 10 then
      return "south"
    else
      return "west"
    end
  end
  return "north"
end

local function status_to_name(status_val)
  if status_val == nil then
    return nil
  end
  for k, v in pairs(defines.entity_status) do
    if v == status_val then
      return k
    end
  end
  return tostring(status_val)
end

local function read_inv_map(inv)
  local counts = {}
  if not inv or not inv.valid then
    return counts
  end
  local contents = inv.get_contents()
  if type(contents) ~= "table" then
    return counts
  end
  for k, v in pairs(contents) do
    if type(v) == "table" and v.name then
      counts[v.name] = (counts[v.name] or 0) + (v.count or 0)
    elseif type(k) == "string" and type(v) == "number" then
      counts[k] = (counts[k] or 0) + v
    end
  end
  return counts
end

local function record_patch_landmark(name, center, agent_id)
  storage.landmarks = storage.landmarks or {}
  local rx = round2(center.x)
  local ry = round2(center.y)
  for _, existing in ipairs(storage.landmarks) do
    if existing.kind == "resource_patch_discovered" and existing.name == name then
      local dx = existing.x - rx
      local dy = existing.y - ry
      if (dx * dx + dy * dy) <= 64.0 then
        return
      end
    end
  end
  storage.landmarks[#storage.landmarks + 1] = {
    kind = "resource_patch_discovered",
    name = name,
    x = rx,
    y = ry,
    agent_id = agent_id,
    tick = game.tick,
  }
  while #storage.landmarks > MAX_LANDMARKS do
    table.remove(storage.landmarks, 1)
  end
end

local function chart_bounded_area(force, surface, origin, radius)
  if not force or not surface then
    return
  end
  pcall(function()
    force.chart(surface, {
      { origin.x - radius, origin.y - radius },
      { origin.x + radius, origin.y + radius },
    })
  end)
end

local CHEST_ENTITY_TYPES = {
  ["container"] = true,
  ["logistic-container"] = true,
  ["infinity-container"] = true,
  ["linked-container"] = true,
  ["temporary-container"] = true,
}

local CRAFTER_ENTITY_TYPES = {
  ["furnace"] = true,
  ["assembling-machine"] = true,
  ["rocket-silo"] = true,
}

local TURRET_ENTITY_TYPES = {
  ["ammo-turret"] = true,
  ["artillery-turret"] = true,
}

function M.get_inventory_safe(target, inv_id)
  if inv_id == nil then
    return nil
  end
  local ok, inv = pcall(function()
    return target.get_inventory(inv_id)
  end)
  if ok and inv and inv.valid then
    return inv
  end
  return nil
end

function M.get_input_inventory(target)
  local inv_defs = defines and defines.inventory or {}
  local ttype = target.type
  if ttype == "lab" then
    return M.get_inventory_safe(target, inv_defs.lab_input)
  end
  if ttype == nil or CRAFTER_ENTITY_TYPES[ttype] then
    return M.get_inventory_safe(target, inv_defs.crafter_input)
      or M.get_inventory_safe(target, inv_defs.furnace_source)
      or M.get_inventory_safe(target, inv_defs.assembling_machine_input)
  end
  return nil
end

function M.get_output_inventory_safe(target)
  local ok, inv = pcall(function()
    return target.get_output_inventory()
  end)
  if ok and inv and inv.valid then
    return inv
  end
  if CRAFTER_ENTITY_TYPES[target.type] then
    local inv_defs = defines and defines.inventory or {}
    return M.get_inventory_safe(target, inv_defs.crafter_output)
      or M.get_inventory_safe(target, inv_defs.furnace_result)
      or M.get_inventory_safe(target, inv_defs.assembling_machine_output)
  end
  return nil
end

function M.get_fuel_inventory_safe(target)
  local ok, inv = pcall(function()
    return target.get_fuel_inventory()
  end)
  if ok and inv and inv.valid then
    return inv
  end
  return nil
end

function M.get_chest_inventory_safe(target)
  if target.type ~= nil and not CHEST_ENTITY_TYPES[target.type] then
    return nil
  end
  local inv_defs = defines and defines.inventory or {}
  return M.get_inventory_safe(target, inv_defs.chest)
end

function M.get_ammo_inventory_safe(target)
  if target.type ~= nil and not TURRET_ENTITY_TYPES[target.type] then
    return nil
  end
  local inv_defs = defines and defines.inventory or {}
  return M.get_inventory_safe(target, inv_defs.turret_ammo)
end

function M.get_recipe_categories(recipe_proto)
  if not recipe_proto then
    return { "crafting" }
  end
  local cats = recipe_proto.categories
  if type(cats) == "table" and #cats > 0 then
    return cats
  end
  return { "crafting" }
end

function M.entity_supports_recipe(entity_proto, recipe_proto)
  local supported = entity_proto and entity_proto.crafting_categories
  if type(supported) ~= "table" then
    return false
  end
  for _, cat in ipairs(M.get_recipe_categories(recipe_proto)) do
    if supported[cat] then
      return true
    end
  end
  return false
end

function M.resolve_entity(surface, char, params)
  if params.unit_number ~= nil then
    local target_unit = tonumber(params.unit_number)
    if not target_unit then
      return nil, "INVALID_PARAMS", "unit_number must be an integer"
    end
    local search_radius = math.max(char.reach_distance or 10, 64)
    local candidates = surface.find_entities_filtered({
      position = char.position,
      radius = search_radius,
    })
    for _, ent in ipairs(candidates) do
      if ent and ent.valid and ent.unit_number == target_unit then
        return ent, nil, nil
      end
    end
    -- Bounded force-only fallback for inspecting distant player-force buildings without scanning neutral terrain.
    if char.force ~= nil then
      local force_candidates = surface.find_entities_filtered({ force = char.force })
      for _, ent in ipairs(force_candidates) do
        if ent and ent.valid and ent.unit_number == target_unit then
          return ent, nil, nil
        end
      end
    end
    return nil, "ENTITY_NOT_FOUND", "No entity found with unit_number " .. tostring(target_unit)
  end

  if params.x ~= nil and params.y ~= nil then
    local pos = { x = tonumber(params.x), y = tonumber(params.y) }
    if not pos.x or not pos.y then
      return nil, "INVALID_PARAMS", "x and y must be numeric coordinates"
    end
    local candidates = surface.find_entities_filtered({
      position = pos,
      radius = 1.5,
    })
    local best = nil
    local best_dist = math.huge
    for _, ent in ipairs(candidates) do
      if ent and ent.valid and ent ~= char and ent.type ~= "resource" and ent.type ~= "item-entity" then
        local d = distance_2d(ent.position, pos)
        if d < best_dist then
          best_dist = d
          best = ent
        end
      end
    end
    if best then
      return best, nil, nil
    end
    return nil, "ENTITY_NOT_FOUND", "No entity found near (" .. tostring(pos.x) .. ", " .. tostring(pos.y) .. ")"
  end

  return nil, "INVALID_PARAMS", "Specify either unit_number or both x and y coordinates"
end

local UNBUILDABLE_TILE_NAMES = {
  "water",
  "deepwater",
  "water-green",
  "deepwater-green",
  "water-shallow",
  "water-mud",
  "out-of-map",
}

local UNBUILDABLE_TILE_LOOKUP = {
  ["water"] = true,
  ["deepwater"] = true,
  ["water-green"] = true,
  ["deepwater-green"] = true,
  ["water-shallow"] = true,
  ["water-mud"] = true,
  ["out-of-map"] = true,
}

local function is_tile_unbuildable(surface, tx, ty)
  if type(surface.get_tile) ~= "function" then
    return false
  end
  local ok_t, tile = pcall(function()
    return surface.get_tile(tx, ty)
  end)
  if ok_t and tile and tile.valid ~= false and UNBUILDABLE_TILE_LOOKUP[tile.name] then
    return true
  end
  return false
end

local function delta_to_dir_name(dx, dy)
  if dx == 0 and dy < 0 then
    return "north"
  elseif dx > 0 and dy == 0 then
    return "east"
  elseif dx == 0 and dy > 0 then
    return "south"
  elseif dx < 0 and dy == 0 then
    return "west"
  end
  return "north"
end

local function is_clear_off_ore_tile(surface, force, px, py)
  local tx = math.floor(px)
  local ty = math.floor(py)
  for dx = -1, 1 do
    for dy = -1, 1 do
      if is_tile_unbuildable(surface, tx + dx, ty + dy) then
        return false
      end
    end
  end

  local ok_ent, nearby = pcall(function()
    return surface.find_entities_filtered({
      area = {
        { px - 1.2, py - 1.2 },
        { px + 1.2, py + 1.2 },
      },
    })
  end)
  if ok_ent and type(nearby) == "table" then
    for _, ent in ipairs(nearby) do
      if ent and ent.valid then
        if ent.type == "resource" or ent.type == "cliff" then
          return false
        end
        if ent.force and ent.force.name == "player" and ent.type ~= "character" then
          return false
        end
      end
    end
  end

  if type(surface.can_place_entity) == "function" and prototypes and prototypes.entity and prototypes.entity["stone-furnace"] then
    local ok_cp, can_place = pcall(function()
      return surface.can_place_entity({
        name = "stone-furnace",
        position = { x = px, y = py },
        direction = defines.direction.north,
        force = force,
        build_check_type = defines.build_check_type.manual,
      })
    end)
    if ok_cp and can_place == false then
      return false
    end
  end

  return true
end

local function find_patch_perimeter_clear_tiles(surface, force, patch, origin)
  local b = patch.bounds
  local cx = math.floor(patch.center.x) + 0.5
  local cy = math.floor(patch.center.y) + 0.5
  local east_x = math.ceil(b.max_x) + 2.0
  local west_x = math.floor(b.min_x) - 2.0
  local south_y = math.ceil(b.max_y) + 2.0
  local north_y = math.floor(b.min_y) - 2.0

  local raw_candidates = {
    { x = east_x, y = cy },
    { x = east_x, y = cy - 3.0 },
    { x = east_x, y = cy + 3.0 },
    { x = west_x, y = cy },
    { x = west_x, y = cy - 3.0 },
    { x = west_x, y = cy + 3.0 },
    { x = cx, y = south_y },
    { x = cx - 3.0, y = south_y },
    { x = cx + 3.0, y = south_y },
    { x = cx, y = north_y },
    { x = cx - 3.0, y = north_y },
    { x = cx + 3.0, y = north_y },
  }

  local verified = {}
  local seen = {}
  for _, cand in ipairs(raw_candidates) do
    local rx = round2(cand.x)
    local ry = round2(cand.y)
    local key = tostring(rx) .. ":" .. tostring(ry)
    if not seen[key] then
      seen[key] = true
      if is_clear_off_ore_tile(surface, force, rx, ry) then
        verified[#verified + 1] = {
          x = rx,
          y = ry,
          _dist = distance_2d(origin, { x = rx, y = ry }),
        }
      end
    end
  end

  table.sort(verified, function(a, b_item)
    if a._dist ~= b_item._dist then
      return a._dist < b_item._dist
    end
    if a.x ~= b_item.x then
      return a.x < b_item.x
    end
    return a.y < b_item.y
  end)

  local out = {}
  for i = 1, math.min(#verified, 8) do
    out[#out + 1] = { x = verified[i].x, y = verified[i].y }
  end
  return out
end

local function compute_inland_clear_depth(surface, tx, ty, out_dx, out_dy, is_water_tile)
  local depth = 0
  for step = 1, 10 do
    local ix = tx + out_dx * step
    local iy = ty + out_dy * step
    if is_water_tile(ix, iy) or is_tile_unbuildable(surface, ix, iy) then
      break
    end
    local blocked = false
    local ok_ent, ents = pcall(function()
      return surface.find_entities_filtered({
        area = {
          { ix, iy },
          { ix + 1, iy + 1 },
        },
      })
    end)
    if ok_ent and type(ents) == "table" then
      for _, ent in ipairs(ents) do
        if ent and ent.valid then
          if ent.type == "cliff" or (ent.force and ent.force.name == "player" and ent.type ~= "character") then
            blocked = true
            break
          end
        end
      end
    end
    if blocked then
      break
    end
    depth = step
  end
  return depth
end

function M.scan_resources(agent, params)
  local char = agent.entity
  local surface = char.surface
  local radius = math.min(MAX_SCAN_RADIUS, math.max(1, tonumber(params.radius) or 48))
  local limit = math.min(MAX_RESOURCE_LIMIT, math.max(1, math.floor(tonumber(params.limit) or 10)))
  local origin = {
    x = tonumber(params.x) or char.position.x,
    y = tonumber(params.y) or char.position.y,
  }

  chart_bounded_area(char.force, surface, origin, radius)

  local filter = {
    position = origin,
    radius = radius,
    type = "resource",
  }
  if type(params.resource) == "string" and params.resource ~= "" then
    filter.name = params.resource
  end

  local tiles = surface.find_entities_filtered(filter)

  -- Group tiles by resource name into coarse grid cells, then BFS into contiguous patches.
  local by_resource = {}
  for _, ent in ipairs(tiles) do
    if ent and ent.valid then
      local rname = ent.name
      local pos = ent.position
      local cx = math.floor(pos.x / CLUSTER_CELL_SIZE)
      local cy = math.floor(pos.y / CLUSTER_CELL_SIZE)
      local key = tostring(cx) .. ":" .. tostring(cy)
      local grid = by_resource[rname]
      if not grid then
        grid = {}
        by_resource[rname] = grid
      end
      local cell = grid[key]
      if not cell then
        cell = { cx = cx, cy = cy, tiles = {} }
        grid[key] = cell
      end
      cell.tiles[#cell.tiles + 1] = {
        x = pos.x,
        y = pos.y,
        amount = ent.amount or 0,
      }
    end
  end

  local patches = {}
  local resource_names = {}
  for rname, _ in pairs(by_resource) do
    resource_names[#resource_names + 1] = rname
  end
  table.sort(resource_names)

  for _, rname in ipairs(resource_names) do
    local grid = by_resource[rname]
    local visited = {}
    for key, start_cell in pairs(grid) do
      if not visited[key] then
        local queue = { start_cell }
        visited[key] = true
        local head = 1

        local tile_count = 0
        local total_amount = 0
        local sum_x = 0
        local sum_y = 0
        local min_x = math.huge
        local min_y = math.huge
        local max_x = -math.huge
        local max_y = -math.huge
        local nearest_x = 0
        local nearest_y = 0
        local nearest_dist = math.huge

        while head <= #queue do
          local cell = queue[head]
          head = head + 1

          for _, t in ipairs(cell.tiles) do
            tile_count = tile_count + 1
            total_amount = total_amount + t.amount
            sum_x = sum_x + t.x
            sum_y = sum_y + t.y
            if t.x < min_x then min_x = t.x end
            if t.y < min_y then min_y = t.y end
            if t.x > max_x then max_x = t.x end
            if t.y > max_y then max_y = t.y end
            local d = distance_2d(char.position, t)
            if d < nearest_dist then
              nearest_dist = d
              nearest_x = t.x
              nearest_y = t.y
            end
          end

          for dx = -1, 1 do
            for dy = -1, 1 do
              if not (dx == 0 and dy == 0) then
                local nkey = tostring(cell.cx + dx) .. ":" .. tostring(cell.cy + dy)
                if grid[nkey] and not visited[nkey] then
                  visited[nkey] = true
                  queue[#queue + 1] = grid[nkey]
                end
              end
            end
          end
        end

        if tile_count > 0 then
          local center = {
            x = round2(sum_x / tile_count),
            y = round2(sum_y / tile_count),
          }
          patches[#patches + 1] = {
            resource = rname,
            center = center,
            nearest_tile = { x = round2(nearest_x), y = round2(nearest_y) },
            distance = round2(nearest_dist),
            tile_count = tile_count,
            total_amount = total_amount,
            bounds = {
              min_x = round2(min_x),
              min_y = round2(min_y),
              max_x = round2(max_x),
              max_y = round2(max_y),
            },
          }
        end
      end
    end
  end

  table.sort(patches, function(a, b)
    if a.distance ~= b.distance then
      return a.distance < b.distance
    end
    if a.resource ~= b.resource then
      return a.resource < b.resource
    end
    return a.center.x < b.center.x
  end)

  local sliced = {}
  for i = 1, math.min(#patches, limit) do
    local p = patches[i]
    p.perimeter_clear_tiles = find_patch_perimeter_clear_tiles(surface, char.force, p, origin)
    sliced[#sliced + 1] = p
    record_patch_landmark(p.resource, p.center, agent.agent_id)
  end

  return {
    origin = { x = round2(origin.x), y = round2(origin.y) },
    radius = radius,
    total_patches = #patches,
    patches = sliced,
  }
end

function M.scan_entities(agent, params)
  local char = agent.entity
  local surface = char.surface
  local radius = math.min(MAX_SCAN_RADIUS, math.max(1, tonumber(params.radius) or 32))
  local limit = math.min(MAX_ENTITY_LIMIT, math.max(1, math.floor(tonumber(params.limit) or 25)))
  local offset = math.max(0, math.floor(tonumber(params.offset) or 0))
  local origin = {
    x = tonumber(params.x) or char.position.x,
    y = tonumber(params.y) or char.position.y,
  }

  chart_bounded_area(char.force, surface, origin, radius)

  local filter = {
    position = origin,
    radius = radius,
  }
  if type(params.name) == "string" and params.name ~= "" then
    filter.name = params.name
  end
  if type(params.type) == "string" and params.type ~= "" then
    filter.type = params.type
  end
  if type(params.force) == "string" and params.force ~= "" then
    filter.force = params.force
  end

  local raw = surface.find_entities_filtered(filter)
  local include_resources = (params.type == "resource")
  local matched = {}

  for _, ent in ipairs(raw) do
    if ent and ent.valid then
      local etype = ent.type
      if
        (include_resources or etype ~= "resource")
        and etype ~= "particle"
        and etype ~= "smoke"
        and etype ~= "corpse"
      then
        local dist = distance_2d(char.position, ent.position)
        local unit_num = ent.unit_number
        matched[#matched + 1] = {
          unit_number = unit_num,
          name = ent.name,
          type = etype,
          position = { x = round2(ent.position.x), y = round2(ent.position.y) },
          distance = round2(dist),
          direction = M.enum_to_dir(ent.direction),
          force = ent.force and ent.force.name or "neutral",
          owner_agent_id = unit_num and storage.entity_owners and storage.entity_owners[unit_num] or nil,
        }
      end
    end
  end

  table.sort(matched, function(a, b)
    if a.distance ~= b.distance then
      return a.distance < b.distance
    end
    if (a.unit_number or 0) ~= (b.unit_number or 0) then
      return (a.unit_number or 0) < (b.unit_number or 0)
    end
    if a.position.x ~= b.position.x then
      return a.position.x < b.position.x
    end
    return a.position.y < b.position.y
  end)

  local sliced = {}
  for i = offset + 1, math.min(#matched, offset + limit) do
    sliced[#sliced + 1] = matched[i]
  end

  return {
    origin = { x = round2(origin.x), y = round2(origin.y) },
    radius = radius,
    total = #matched,
    offset = offset,
    limit = limit,
    entities = sliced,
  }
end

function M.inspect_entity(agent, params)
  local char = agent.entity
  local target, err_code, err_msg = M.resolve_entity(char.surface, char, params)
  if not target then
    return nil, err_code, err_msg
  end

  local inventories = {}
  local fuel_inv = M.get_fuel_inventory_safe(target)
  if fuel_inv then
    inventories.fuel = read_inv_map(fuel_inv)
  end
  local out_inv = M.get_output_inventory_safe(target)
  if out_inv then
    inventories.output = read_inv_map(out_inv)
  end
  local in_inv = M.get_input_inventory(target)
  if in_inv then
    inventories.input = read_inv_map(in_inv)
  end
  local chest_inv = M.get_chest_inventory_safe(target)
  if chest_inv then
    inventories.chest = read_inv_map(chest_inv)
  end
  local ammo_inv = M.get_ammo_inventory_safe(target)
  if ammo_inv then
    inventories.ammo = read_inv_map(ammo_inv)
  end

  local recipe_name = nil
  local ok_rec, rec = pcall(function() return target.get_recipe() end)
  if ok_rec and rec then
    recipe_name = rec.name
  end

  local crafting_progress = nil
  local ok_cp, cp = pcall(function() return target.crafting_progress end)
  if ok_cp and type(cp) == "number" then
    crafting_progress = round2(cp)
  end

  local mining_progress = nil
  local ok_mp, mp = pcall(function() return target.mining_progress end)
  if ok_mp and type(mp) == "number" then
    mining_progress = round2(mp)
  end

  local energy = 0
  local ok_en, en = pcall(function() return target.energy end)
  if ok_en and type(en) == "number" then
    energy = round2(en)
  end

  local electric_network_id = nil
  local ok_enet, enet = pcall(function() return target.electric_network_id end)
  if ok_enet and type(enet) == "number" then
    electric_network_id = enet
  end

  local unit_num = target.unit_number
  return {
    unit_number = unit_num,
    name = target.name,
    type = target.type,
    force = target.force and target.force.name or "neutral",
    position = { x = round2(target.position.x), y = round2(target.position.y) },
    distance = round2(distance_2d(char.position, target.position)),
    in_reach = char.can_reach_entity(target),
    direction = M.enum_to_dir(target.direction),
    health = target.health and round2(target.health) or nil,
    max_health = target.max_health and round2(target.max_health) or nil,
    status = status_to_name(target.status),
    energy = energy,
    electric_network_id = electric_network_id,
    recipe = recipe_name,
    crafting_progress = crafting_progress,
    mining_progress = mining_progress,
    owner_agent_id = unit_num and storage.entity_owners and storage.entity_owners[unit_num] or nil,
    inventories = inventories,
  }, nil, nil
end

local HOSTILE_ENTITY_TYPES = {
  ["unit"] = true,
  ["unit-spawner"] = true,
  ["turret"] = true,
  ["ammo-turret"] = true,
  ["electric-turret"] = true,
  ["fluid-turret"] = true,
  ["spider-unit"] = true,
}

function M.scan_hostiles(agent, params)
  local char = agent.entity
  local surface = char.surface
  local radius = math.min(MAX_SCAN_RADIUS, math.max(1, tonumber(params.radius) or 48))
  local limit = math.min(MAX_HOSTILE_LIMIT, math.max(1, math.floor(tonumber(params.limit) or 20)))
  local center = {
    x = tonumber(params.x) or char.position.x,
    y = tonumber(params.y) or char.position.y,
  }

  chart_bounded_area(char.force, surface, center, radius)

  local raw = surface.find_entities_filtered({
    position = center,
    radius = radius,
    force = "enemy",
  })

  local matched = {}
  for _, ent in ipairs(raw) do
    if ent and ent.valid and HOSTILE_ENTITY_TYPES[ent.type] then
      local dist = distance_2d(center, ent.position)
      matched[#matched + 1] = {
        unit_number = ent.unit_number,
        name = ent.name,
        type = ent.type,
        position = { x = round2(ent.position.x), y = round2(ent.position.y) },
        distance = round2(dist),
        health = ent.health and round2(ent.health) or nil,
        max_health = ent.max_health and round2(ent.max_health) or nil,
      }
    end
  end

  table.sort(matched, function(a, b)
    if a.distance ~= b.distance then
      return a.distance < b.distance
    end
    if (a.unit_number or 0) ~= (b.unit_number or 0) then
      return (a.unit_number or 0) < (b.unit_number or 0)
    end
    if a.position.x ~= b.position.x then
      return a.position.x < b.position.x
    end
    return a.position.y < b.position.y
  end)

  local sliced = {}
  for i = 1, math.min(#matched, limit) do
    sliced[#sliced + 1] = matched[i]
  end

  return {
    center = { x = round2(center.x), y = round2(center.y) },
    radius = radius,
    total = #matched,
    hostiles = sliced,
  }
end

local WATER_TILE_NAMES = {
  "water",
  "deepwater",
  "water-green",
  "deepwater-green",
}

local WATER_TILE_LOOKUP = {
  ["water"] = true,
  ["deepwater"] = true,
  ["water-green"] = true,
  ["deepwater-green"] = true,
}

local CARDINAL_DIRS = {
  { name = "north", enum = defines.direction.north, dx = 0, dy = -1 },
  { name = "east", enum = defines.direction.east, dx = 1, dy = 0 },
  { name = "south", enum = defines.direction.south, dx = 0, dy = 1 },
  { name = "west", enum = defines.direction.west, dx = -1, dy = 0 },
}

function M.scan_water_edges(agent, params)
  local char = agent.entity
  local surface = char.surface
  local radius = math.min(MAX_SCAN_RADIUS, math.max(1, tonumber(params.radius) or 48))
  local limit = math.min(20, math.max(1, math.floor(tonumber(params.limit) or 8)))
  local origin = {
    x = tonumber(params.x) or char.position.x,
    y = tonumber(params.y) or char.position.y,
  }

  chart_bounded_area(char.force, surface, origin, radius)

  local tiles = {}
  if surface.find_tiles_filtered then
    local query_radius = radius + 1
    local ok_tiles, found = pcall(function()
      return surface.find_tiles_filtered({
        area = {
          { origin.x - query_radius, origin.y - query_radius },
          { origin.x + query_radius, origin.y + query_radius },
        },
        name = WATER_TILE_NAMES,
      })
    end)
    if ok_tiles and type(found) == "table" then
      tiles = found
    end
  end

  local water_set = {}
  local water_coords = {}
  for _, tile in ipairs(tiles) do
    if tile and tile.valid ~= false and tile.position then
      local tx = math.floor(tile.position.x)
      local ty = math.floor(tile.position.y)
      local key = tostring(tx) .. ":" .. tostring(ty)
      if not water_set[key] then
        water_set[key] = true
        if math.abs(tx - origin.x) <= radius and math.abs(ty - origin.y) <= radius then
          water_coords[#water_coords + 1] = { x = tx, y = ty }
        end
      end
    end
  end

  local function is_water_tile(tx, ty)
    local key = tostring(tx) .. ":" .. tostring(ty)
    if water_set[key] then
      return true
    end
    if type(surface.get_tile) == "function" then
      local ok_t, tile = pcall(function()
        return surface.get_tile(tx, ty)
      end)
      if ok_t and tile and tile.valid ~= false and WATER_TILE_LOOKUP[tile.name] then
        water_set[key] = true
        return true
      end
    end
    return false
  end

  -- Collect deduplicated shoreline candidate tiles (both land edge neighbors and water edge tiles)
  -- and sort by distance to origin before probing can_place_entity so scan stays < 2 ms.
  local seen_cand = {}
  local candidates = {}
  local function add_candidate(cx, cy)
    local key = tostring(cx) .. ":" .. tostring(cy)
    if seen_cand[key] then
      return
    end
    seen_cand[key] = true
    local px = cx + 0.5
    local py = cy + 0.5
    local dist = distance_2d(origin, { x = px, y = py })
    candidates[#candidates + 1] = { x = px, y = py, dist = dist }
  end

  for _, wc in ipairs(water_coords) do
    local is_shore_water = false
    for _, d in ipairs(CARDINAL_DIRS) do
      local nx = wc.x + d.dx
      local ny = wc.y + d.dy
      if not is_water_tile(nx, ny) then
        is_shore_water = true
        add_candidate(nx, ny)
      end
    end
    if is_shore_water then
      add_candidate(wc.x, wc.y)
    end
  end

  table.sort(candidates, function(a, b)
    if a.dist ~= b.dist then
      return a.dist < b.dist
    end
    if a.x ~= b.x then
      return a.x < b.x
    end
    return a.y < b.y
  end)

  local placements = {}
  local max_probes = math.min(#candidates, 160)
  for i = 1, max_probes do
    local cand = candidates[i]
    local cand_pos = { x = cand.x, y = cand.y }
    for _, dir in ipairs(CARDINAL_DIRS) do
      local ok_place, can_place = pcall(function()
        return surface.can_place_entity({
          name = "offshore-pump",
          position = cand_pos,
          direction = dir.enum,
          force = char.force,
          build_check_type = defines.build_check_type.manual,
        })
      end)
      if ok_place and can_place == true then
        local tx = math.floor(cand.x)
        local ty = math.floor(cand.y)
        local plus_is_water = is_water_tile(tx + dir.dx, ty + dir.dy)
        local minus_is_water = is_water_tile(tx - dir.dx, ty - dir.dy)
        -- In Factorio 2.1, offshore-pump direction points toward water; fluid outputs on the land side.
        local out_dx, out_dy = -dir.dx, -dir.dy
        if minus_is_water and not plus_is_water then
          out_dx, out_dy = dir.dx, dir.dy
        end
        local inland_dir = delta_to_dir_name(out_dx, out_dy)
        local inland_depth = compute_inland_clear_depth(surface, tx, ty, out_dx, out_dy, is_water_tile)
        placements[#placements + 1] = {
          position = { x = round2(cand.x), y = round2(cand.y) },
          direction = dir.name,
          distance = round2(cand.dist),
          output_position = {
            x = round2(cand.x + out_dx),
            y = round2(cand.y + out_dy),
          },
          inland_dir = inland_dir,
          inland_clear_depth = inland_depth,
        }
        break
      end
    end
    if #placements >= limit * 2 then
      break
    end
  end

  table.sort(placements, function(a, b)
    if a.distance ~= b.distance then
      return a.distance < b.distance
    end
    if a.position.x ~= b.position.x then
      return a.position.x < b.position.x
    end
    if a.position.y ~= b.position.y then
      return a.position.y < b.position.y
    end
    return a.direction < b.direction
  end)

  local sliced = {}
  for i = 1, math.min(#placements, limit) do
    sliced[#sliced + 1] = placements[i]
  end

  return {
    origin = { x = round2(origin.x), y = round2(origin.y) },
    radius = radius,
    total = #placements,
    placements = sliced,
  }
end

function M.scan_buildable_area(agent, params)
  local char = agent.entity
  local surface = char.surface
  local radius = math.min(48, math.max(1, tonumber(params.radius) or 32))
  local width = math.min(16, math.max(1, math.floor(tonumber(params.width) or 8)))
  local height = math.min(16, math.max(1, math.floor(tonumber(params.height) or 8)))
  local avoid_resources = (params.avoid_resources ~= false)
  local max_results = math.min(12, math.max(1, math.floor(tonumber(params.max_results) or 6)))

  local origin = { x = char.position.x, y = char.position.y }
  if type(params.origin) == "table" and tonumber(params.origin.x) and tonumber(params.origin.y) then
    origin = { x = tonumber(params.origin.x), y = tonumber(params.origin.y) }
  elseif tonumber(params.x) and tonumber(params.y) then
    origin = { x = tonumber(params.x), y = tonumber(params.y) }
  end

  chart_bounded_area(char.force, surface, origin, radius)

  local half_w = math.ceil(width / 2)
  local half_h = math.ceil(height / 2)
  local min_tx = math.floor(origin.x - radius) - half_w
  local max_tx = math.ceil(origin.x + radius) + half_w
  local min_ty = math.floor(origin.y - radius) - half_h
  local max_ty = math.ceil(origin.y + radius) + half_h
  local grid_w = (max_tx - min_tx) + 1
  local grid_h = (max_ty - min_ty) + 1
  local stride_row = grid_w + 1

  local blocked_grid = {}
  local tree_grid = {}
  local function mark_blocked(tx, ty)
    if tx < min_tx or tx > max_tx or ty < min_ty or ty > max_ty then
      return
    end
    local idx = (ty - min_ty + 1) * stride_row + (tx - min_tx + 1)
    blocked_grid[idx] = 1
  end
  local function add_tree(tx, ty)
    if tx < min_tx or tx > max_tx or ty < min_ty or ty > max_ty then
      return
    end
    local idx = (ty - min_ty + 1) * stride_row + (tx - min_tx + 1)
    tree_grid[idx] = (tree_grid[idx] or 0) + 1
  end

  local scan_area = {
    { min_tx, min_ty },
    { max_tx + 1, max_ty + 1 },
  }

  -- 1. Unbuildable / water tiles
  if type(surface.find_tiles_filtered) == "function" then
    local ok_tiles, bad_tiles = pcall(function()
      return surface.find_tiles_filtered({
        area = scan_area,
        name = UNBUILDABLE_TILE_NAMES,
      })
    end)
    if ok_tiles and type(bad_tiles) == "table" then
      for _, tile in ipairs(bad_tiles) do
        if tile and tile.valid ~= false and tile.position then
          mark_blocked(math.floor(tile.position.x), math.floor(tile.position.y))
        end
      end
    end
  end

  -- 2. Entities: cliffs, player buildings, hostiles, optional resources, and trees
  local ok_ents, ents = pcall(function()
    return surface.find_entities_filtered({ area = scan_area })
  end)
  if ok_ents and type(ents) == "table" then
    for _, ent in ipairs(ents) do
      if ent and ent.valid and ent.position then
        local etype = ent.type
        if etype == "tree" then
          add_tree(math.floor(ent.position.x), math.floor(ent.position.y))
        else
          local is_blocker = false
          if etype == "cliff" then
            is_blocker = true
          elseif etype == "resource" and avoid_resources then
            is_blocker = true
          elseif etype == "simple-entity" then
            local ok_proto, proto = pcall(function() return ent.prototype end)
            local box = nil
            if ok_proto and proto ~= nil then
              local ok_cb, cb = pcall(function() return proto.collision_box end)
              if ok_cb and type(cb) == "table" then
                box = cb
              end
            else
              local ok_bb, raw_bb = pcall(function() return ent.bounding_box end)
              if ok_bb and type(raw_bb) == "table" then
                box = raw_bb
              end
            end
            if box and box.left_top and box.right_bottom
              and (box.right_bottom.x > box.left_top.x)
              and (box.right_bottom.y > box.left_top.y) then
              is_blocker = true
            end
          elseif etype ~= "character" and etype ~= "particle" and etype ~= "smoke" and etype ~= "corpse" and etype ~= "item-entity" then
            local fname = ent.force and ent.force.name or "neutral"
            if fname == "player" or fname == "enemy" then
              is_blocker = true
            end
          end

          if is_blocker then
            local bb = nil
            local ok_bb, raw_bb = pcall(function() return ent.bounding_box end)
            if ok_bb and type(raw_bb) == "table" and raw_bb.left_top and raw_bb.right_bottom then
              bb = raw_bb
            end
            if bb then
              local bx0 = math.floor(bb.left_top.x)
              local by0 = math.floor(bb.left_top.y)
              local bx1 = math.floor(bb.right_bottom.x - 0.0001)
              local by1 = math.floor(bb.right_bottom.y - 0.0001)
              if bx1 < bx0 then bx1 = bx0 end
              if by1 < by0 then by1 = by0 end
              for bx = bx0, bx1 do
                for by = by0, by1 do
                  mark_blocked(bx, by)
                end
              end
            else
              mark_blocked(math.floor(ent.position.x), math.floor(ent.position.y))
            end
          end
        end
      end
    end
  end

  -- 3. Build 2D prefix sums for O(1) rectangle queries
  local pref_b = {}
  local pref_t = {}
  for y = 1, grid_h do
    local row_off = y * stride_row
    local prev_off = (y - 1) * stride_row
    local run_b = 0
    local run_t = 0
    for x = 1, grid_w do
      local idx = row_off + x
      run_b = run_b + (blocked_grid[idx] or 0)
      run_t = run_t + (tree_grid[idx] or 0)
      pref_b[idx] = (pref_b[prev_off + x] or 0) + run_b
      pref_t[idx] = (pref_t[prev_off + x] or 0) + run_t
    end
  end

  local function rect_sum(pref, x1, y1, x2, y2)
    return (pref[y2 * stride_row + x2] or 0)
      - (pref[(y1 - 1) * stride_row + x2] or 0)
      - (pref[y2 * stride_row + (x1 - 1)] or 0)
      + (pref[(y1 - 1) * stride_row + (x1 - 1)] or 0)
  end

  -- 4. Scan 2-tile stride rectangles within bounded radius
  local raw_candidates = {}
  local start_x = 1
  local start_y = 1
  local end_x = grid_w - width + 1
  local end_y = grid_h - height + 1
  for gx = start_x, end_x, 2 do
    local tx0 = min_tx + gx - 1
    local cx = tx0 + (width / 2.0)
    for gy = start_y, end_y, 2 do
      local ty0 = min_ty + gy - 1
      local cy = ty0 + (height / 2.0)
      local dist = distance_2d(origin, { x = cx, y = cy })
      if dist <= radius then
        local bsum = rect_sum(pref_b, gx, gy, gx + width - 1, gy + height - 1)
        if bsum == 0 then
          local tsum = rect_sum(pref_t, gx, gy, gx + width - 1, gy + height - 1)
          raw_candidates[#raw_candidates + 1] = {
            center = { x = round2(cx), y = round2(cy) },
            area = {
              left_top = { x = round2(tx0), y = round2(ty0) },
              right_bottom = { x = round2(tx0 + width), y = round2(ty0 + height) },
            },
            distance = round2(dist),
            tree_count = tsum,
          }
        end
      end
    end
  end

  table.sort(raw_candidates, function(a, b)
    if a.distance ~= b.distance then
      return a.distance < b.distance
    end
    if a.tree_count ~= b.tree_count then
      return a.tree_count < b.tree_count
    end
    if a.center.x ~= b.center.x then
      return a.center.x < b.center.x
    end
    return a.center.y < b.center.y
  end)

  -- Select diverse, well-spaced candidates (avoid returning near-duplicate shifted rectangles).
  local min_spacing = math.max(2.0, math.min(width, height) * 0.5)
  local selected = {}
  for _, cand in ipairs(raw_candidates) do
    local too_close = false
    for _, prev in ipairs(selected) do
      if distance_2d(cand.center, prev.center) < min_spacing then
        too_close = true
        break
      end
    end
    if not too_close then
      selected[#selected + 1] = cand
      if #selected >= max_results then
        break
      end
    end
  end

  return {
    origin = { x = round2(origin.x), y = round2(origin.y) },
    radius = radius,
    width = width,
    height = height,
    avoid_resources = avoid_resources,
    total_candidates = #raw_candidates,
    candidates = selected,
  }
end

function M.find_blocker_and_nearest(surface, name, pos, proto)
  local blocker_info = nil
  local box = proto and proto.collision_box
  if box and box.left_top and box.right_bottom then
    local area = {
      { pos.x + box.left_top.x - 0.1, pos.y + box.left_top.y - 0.1 },
      { pos.x + box.right_bottom.x + 0.1, pos.y + box.right_bottom.y + 0.1 },
    }
    local nearby = surface.find_entities_filtered({ area = area })
    for _, ent in ipairs(nearby) do
      if ent and ent.valid and ent.type ~= "resource" and ent.type ~= "item-entity" and ent.type ~= "corpse" then
        blocker_info = {
          unit_number = ent.unit_number,
          name = ent.name,
          type = ent.type,
          position = { x = round2(ent.position.x), y = round2(ent.position.y) },
        }
        break
      end
    end
  end
  local nearest = surface.find_non_colliding_position(name, pos, 16, 0.5)
  local nearest_out = nearest and { x = round2(nearest.x), y = round2(nearest.y) } or nil
  return blocker_info, nearest_out
end

function M.check_placement(agent, params)
  local char = agent.entity
  local surface = char.surface
  local name = params.name
  local proto = prototypes.entity[name]
  if not proto then
    return nil, "UNKNOWN_ENTITY", "Unknown entity prototype: " .. tostring(name)
  end

  local dir_str = params.direction or "north"
  local dir_enum = M.dir_to_enum(dir_str)
  if dir_enum == nil then
    return nil, "INVALID_PARAMS", "direction must be 'north', 'east', 'south', or 'west'"
  end

  local pos = { x = tonumber(params.x), y = tonumber(params.y) }
  if not pos.x or not pos.y then
    return nil, "INVALID_PARAMS", "x and y must be numeric"
  end

  local dist = distance_2d(char.position, pos)
  local max_reach = char.build_distance or 10
  local can_place = surface.can_place_entity({
    name = name,
    position = pos,
    direction = dir_enum,
    force = char.force,
    build_check_type = defines.build_check_type.manual,
  })

  local blocker_info = nil
  local nearest = nil
  if not can_place then
    blocker_info, nearest = M.find_blocker_and_nearest(surface, name, pos, proto)
  end

  return {
    name = name,
    position = { x = round2(pos.x), y = round2(pos.y) },
    direction = dir_str,
    can_place = can_place,
    in_reach = dist <= max_reach,
    distance = round2(dist),
    max_reach = max_reach,
    blocking_entity = blocker_info,
    nearest_valid_position = nearest,
  }, nil, nil
end

function M.get_recipes(agent, params)
  local char = agent.entity
  local force = char.force
  local limit = math.min(MAX_PROTOTYPE_LIMIT, math.max(1, math.floor(tonumber(params.limit) or 20)))
  local offset = math.max(0, math.floor(tonumber(params.offset) or 0))
  local category_filter = type(params.category) == "string" and params.category ~= "" and params.category or nil
  local search = type(params.search) == "string" and params.search ~= "" and string.lower(params.search) or nil
  local craftable_only = params.craftable_only == true

  local names = {}
  for rname, rec in pairs(force.recipes) do
    if rec.enabled then
      names[#names + 1] = rname
    end
  end
  table.sort(names)

  local matched = {}
  for _, rname in ipairs(names) do
    local rec = force.recipes[rname]
    local proto = prototypes.recipe[rname]
    if rec and proto then
      local cats = M.get_recipe_categories(proto)
      local cat = cats[1] or "crafting"
      local ok = true
      if category_filter then
        local cat_match = false
        for _, c in ipairs(cats) do
          if c == category_filter then
            cat_match = true
            break
          end
        end
        if not cat_match then
          ok = false
        end
      end
      if ok and search and not string.find(string.lower(rname), search, 1, true) then
        ok = false
      end
      if ok and craftable_only then
        local ok_cnt, cnt = pcall(function() return char.get_craftable_count(rname) end)
        if not ok_cnt or (cnt or 0) <= 0 then
          ok = false
        end
      end
      if ok then
        local ingredients = {}
        for _, ing in ipairs(proto.ingredients or {}) do
          ingredients[#ingredients + 1] = {
            name = ing.name,
            amount = ing.amount or 1,
          }
        end
        local products = {}
        for _, prod in ipairs(proto.products or {}) do
          products[#products + 1] = {
            name = prod.name,
            amount = prod.amount or prod.amount_min or 1,
          }
        end
        matched[#matched + 1] = {
          name = rname,
          category = cat,
          energy = round2(proto.energy or 0.5),
          ingredients = ingredients,
          products = products,
        }
      end
    end
  end

  local sliced = {}
  for i = offset + 1, math.min(#matched, offset + limit) do
    sliced[#sliced + 1] = matched[i]
  end

  return {
    total = #matched,
    offset = offset,
    limit = limit,
    recipes = sliced,
  }
end

function M.get_technologies(agent, params)
  local force = agent.entity.force
  local limit = math.min(MAX_PROTOTYPE_LIMIT, math.max(1, math.floor(tonumber(params.limit) or 20)))
  local offset = math.max(0, math.floor(tonumber(params.offset) or 0))
  local researchable_only = params.researchable_only ~= false
  local search = type(params.search) == "string" and params.search ~= "" and string.lower(params.search) or nil

  local names = {}
  for tname, _ in pairs(force.technologies) do
    names[#names + 1] = tname
  end
  table.sort(names)

  local matched = {}
  for _, tname in ipairs(names) do
    local tech = force.technologies[tname]
    if tech and tech.enabled then
      local prereq_names = {}
      local all_prereqs_done = true
      for pname, ptech in pairs(tech.prerequisites or {}) do
        prereq_names[#prereq_names + 1] = pname
        if not ptech.researched then
          all_prereqs_done = false
        end
      end
      table.sort(prereq_names)

      local researchable = (not tech.researched) and all_prereqs_done
      local ok = true
      if researchable_only and not researchable then
        ok = false
      end
      if ok and search and not string.find(string.lower(tname), search, 1, true) then
        ok = false
      end

      if ok then
        local ingredients = {}
        for _, ing in ipairs(tech.research_unit_ingredients or {}) do
          ingredients[#ingredients + 1] = {
            name = ing.name,
            amount = ing.amount or 1,
          }
        end
        local unlocks = {}
        for _, eff in ipairs(tech.prototype.effects or {}) do
          if eff.type == "unlock-recipe" and eff.recipe then
            unlocks[#unlocks + 1] = eff.recipe
          end
        end
        matched[#matched + 1] = {
          name = tname,
          researched = tech.researched == true,
          researchable = researchable,
          count = tech.research_unit_count or 1,
          ingredients = ingredients,
          prerequisites = prereq_names,
          unlocks = unlocks,
        }
      end
    end
  end

  local sliced = {}
  for i = offset + 1, math.min(#matched, offset + limit) do
    sliced[#sliced + 1] = matched[i]
  end

  return {
    current_research = force.current_research and force.current_research.name or nil,
    research_progress = round2(force.research_progress or 0),
    total = #matched,
    offset = offset,
    limit = limit,
    technologies = sliced,
  }
end

return M
