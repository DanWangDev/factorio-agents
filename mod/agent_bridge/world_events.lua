-- Bounded world event ring buffer and per-entity damage throttler for Factorio 2.1.
-- All mutable state lives in `storage`; zero mutable file-local caches.

local M = {}

local MAX_WORLD_EVENTS = 200
local DAMAGE_THROTTLE_TICKS = 60

function M.ensure_storage()
  storage.world_events = storage.world_events or {}
  storage.damage_throttle = storage.damage_throttle or {}
  if storage.next_world_event_id == nil then
    storage.next_world_event_id = 1
  end
end

function M.push(subtype, fields)
  M.ensure_storage()
  local id = storage.next_world_event_id
  storage.next_world_event_id = id + 1

  local record = {}
  if type(fields) == "table" then
    for k, v in pairs(fields) do
      record[k] = v
    end
  end
  record.id = id
  record.tick = (game and game.tick) or 0
  record.subtype = subtype

  local buf = storage.world_events
  buf[#buf + 1] = record
  while #buf > MAX_WORLD_EVENTS do
    table.remove(buf, 1)
  end
  return record
end

function M.should_emit_damage(throttle_key, tick)
  M.ensure_storage()
  local now = tick or ((game and game.tick) or 0)
  local last = storage.damage_throttle[throttle_key]
  if last ~= nil and (now - last) < DAMAGE_THROTTLE_TICKS then
    return false
  end
  storage.damage_throttle[throttle_key] = now
  return true
end

function M.prune_throttle(tick)
  M.ensure_storage()
  local now = tick or ((game and game.tick) or 0)
  local cutoff = now - (DAMAGE_THROTTLE_TICKS * 2)
  local stale = {}
  for k, t in pairs(storage.damage_throttle) do
    if t < cutoff then
      stale[#stale + 1] = k
    end
  end
  for _, k in ipairs(stale) do
    storage.damage_throttle[k] = nil
  end
end

function M.collect_after(after_id)
  M.ensure_storage()
  local cursor = tonumber(after_id) or 0
  local out = {}
  local last_id = cursor
  local highest_issued = (storage.next_world_event_id or 1) - 1
  if highest_issued > last_id then
    last_id = highest_issued
  end

  for _, ev in ipairs(storage.world_events) do
    if ev and ev.id and ev.id > cursor then
      out[#out + 1] = ev
      if ev.id > last_id then
        last_id = ev.id
      end
    end
  end

  return {
    world_events = out,
    last_world_event_id = last_id,
  }
end

return M
