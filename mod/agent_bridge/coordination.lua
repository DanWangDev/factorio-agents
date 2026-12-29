-- Multi-agent coordination actions (chat broadcasts and map chart tags) for Factorio 2.1.
-- All mutable state lives in `storage`; zero mutable file-local caches.

local overlay = require("overlay")

local M = {}

local MAX_MESSAGE_CHARS = 200
local MAX_TAG_TEXT_CHARS = 80

local function round2(value)
  return math.floor((value * 100) + 0.5) / 100
end

local function sanitize_single_line(raw, max_chars)
  if raw == nil then
    return ""
  end
  local cleaned = tostring(raw):gsub("[\r\n\t]+", " "):gsub("^%s+", ""):gsub("%s+$", "")
  if #cleaned > max_chars then
    return cleaned:sub(1, max_chars)
  end
  return cleaned
end

local function resolve_icon_signal(icon_name)
  if type(icon_name) ~= "string" or icon_name == "" then
    return nil
  end
  if prototypes then
    if prototypes.item and prototypes.item[icon_name] then
      return { type = "item", name = icon_name }
    end
    if prototypes.fluid and prototypes.fluid[icon_name] then
      return { type = "fluid", name = icon_name }
    end
    if prototypes.virtual_signal and prototypes.virtual_signal[icon_name] then
      return { type = "virtual", name = icon_name }
    end
  end
  return nil
end

function M.say(agent, params)
  if type(params) ~= "table" or type(params.message) ~= "string" then
    return nil, {
      code = "INVALID_PARAMS",
      message = "say requires a non-empty message string",
      details = {},
      hint = "Provide { message = '...' } (1 to 200 characters).",
    }
  end

  local message = sanitize_single_line(params.message, MAX_MESSAGE_CHARS)
  if message == "" then
    return nil, {
      code = "INVALID_PARAMS",
      message = "say message must not be blank",
      details = {},
      hint = "Provide a non-empty message string (<= 200 characters).",
    }
  end

  local color = overlay.hex_to_color(agent.color)
  local formatted = "[" .. tostring(agent.agent_id) .. "] " .. message
  if game and game.print then
    game.print(formatted, { color = color })
  end

  return {
    spoken = true,
    message = message,
    tick = game.tick,
  }, nil
end

function M.add_chart_tag(agent, params)
  params = type(params) == "table" and params or {}
  local x = tonumber(params.x)
  local y = tonumber(params.y)
  if x == nil or y == nil then
    return nil, {
      code = "INVALID_PARAMS",
      message = "add_chart_tag requires numeric x and y coordinates",
      details = { x = params.x, y = params.y },
      hint = "Provide numeric { x, y } coordinates and text or icon.",
    }
  end

  if params.text ~= nil and type(params.text) ~= "string" then
    return nil, {
      code = "INVALID_PARAMS",
      message = "add_chart_tag text must be a string",
      details = {},
      hint = "Pass text as a string up to 80 characters.",
    }
  end
  local text = sanitize_single_line(params.text or "", MAX_TAG_TEXT_CHARS)

  local icon_signal = nil
  local icon_name = params.icon
  if icon_name ~= nil and icon_name ~= "" then
    icon_signal = resolve_icon_signal(icon_name)
    if not icon_signal then
      return nil, {
        code = "INVALID_ICON",
        message = "Unknown chart tag icon '" .. tostring(icon_name) .. "'",
        details = { icon = icon_name },
        hint = "Pass a valid Factorio item, fluid, or virtual signal name (e.g. 'iron-plate', 'copper-ore', 'coal') or omit icon.",
      }
    end
  end

  if text == "" and icon_signal == nil then
    return nil, {
      code = "INVALID_PARAMS",
      message = "add_chart_tag requires non-empty text or a valid icon",
      details = {},
      hint = "Provide text (<= 80 chars) and/or a valid icon name.",
    }
  end

  local char = agent.entity
  local surface = char.surface
  local force = char.force
  local tag_spec = {
    position = { x = x, y = y },
    text = text,
  }
  if icon_signal then
    tag_spec.icon = icon_signal
  end

  local ok_tag, tag = pcall(function()
    return force.add_chart_tag(surface, tag_spec)
  end)
  if not ok_tag or not tag then
    pcall(function()
      if force.chart then
        force.chart(surface, { { x - 16, y - 16 }, { x + 16, y + 16 } })
      end
    end)
    return nil, {
      code = "CHART_TAG_FAILED",
      message = "Could not place chart tag at (" .. tostring(round2(x)) .. ", " .. tostring(round2(y)) .. ")",
      details = {
        position = { x = round2(x), y = round2(y) },
        error = (not ok_tag) and tostring(tag) or nil,
      },
      hint = "Ensure the chunk is charted (call scan_resources near this position or wait a few ticks) and retry.",
    }
  end

  local out = {
    tag_number = tag.tag_number,
    position = {
      x = round2(tag.position.x),
      y = round2(tag.position.y),
    },
    text = tag.text or "",
  }
  if icon_signal then
    out.icon = icon_signal.name
  end
  return out, nil
end

return M
