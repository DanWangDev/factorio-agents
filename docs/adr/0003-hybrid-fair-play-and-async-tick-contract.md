# 0003. Hybrid fair-play character rules and async tick contract

## Status

Accepted on 2026-12-28.

## Context

Factorio 2.0 enforces strict simulation rules that interact poorly with naive LLM tool loops:

1. Standalone `character` entities spawned by script have no human keyboard controller, so setting `walking_state` does not drive normal movement, while `LuaControl.mine_entity` harvests in one tick without enforcing reach or mining time.
2. `/agent_rpc` executes synchronously inside a single 16.67 ms tick. Blocking RCON until a multi-second walk or harvest finishes would stall the entire simulation and all other agents.
3. Factorio 2.0 expanded `defines.direction` from 8 values to 16 values, causing numeric direction bugs when LLMs rely on Factorio 1.1 knowledge.
4. Factorio's `helpers.table_to_json({})` encodes empty Lua tables as JSON objects (`{}`) rather than arrays (`[]`), which breaks typed list deserialization in Python.

## Decision

Adopt a hybrid gameplay and execution contract across `mod/agent_bridge/` and `bridge/src/factorio_bridge/`:

1. **Hybrid fair-play characters with bounded wide map inspection.** Each agent owns a dedicated `character` entity in `storage.agents[agent_id]` with an explicit `starter_kit` (`"freeplay"` or `"empty"`). Movement uses `LuaSurface.request_path` stepped along waypoints in `on_tick` with per-step collision checks and stuck-repathing. Mining enforces `can_reach_entity` and counts down `entity.prototype.mineable_properties.mining_time` inside `on_tick`. Crafting and building consume real inventory items. To prevent blind wandering, agents get structured spatial inspection (`scan_resources` returning clustered patches, `scan_entities` including `unit_number`, and `check_placement`).
2. **Non-blocking tick tasks with `await_completion`.** Multi-tick actions (`move_to`, `mine_nearest`, `craft_item`) start a task in Lua and return `{ "task_id", "status": "running", "eta_ticks" }` inside one tick. The Python SDK and MCP server default to `await_completion=True` (`timeout_s=20`), polling `get_task_status` asynchronously while honoring `cancel_task` and `AGENT_PAUSED` immediately. Exceeding `timeout_s` returns a non-error progress response with position, ETA, and a hint.
3. **String directions and self-correcting errors.** External APIs accept `"north"`, `"east"`, `"south"`, and `"west"`, translated in Lua to Factorio 2.0's 16-way `defines.direction.*` enum. Action failures return `{ "code", "message", "details", "hint" }` (for example, `OUT_OF_REACH` includes `distance`, `max_reach`, and a move hint) so agents recover in one turn.
4. **Empty-table coercion and single-source action registry.** Define one Pydantic `EmptyDictAsList` `BeforeValidator` in `bridge/src/factorio_bridge/models.py` to coerce Lua `{}` into `[]` on all list fields. Define all action schemas once in `bridge/src/factorio_bridge/actions.py` to drive FastAPI validation, `FactorioAgentClient` and `SyncFactorioAgentClient`, `FastMCP` tool registration, and `docs/reference.md`.

## Alternatives considered

- **Strict fog-of-war play without wide map scanning.** Causes LLM agents to burn most of their token budget exploring empty terrain instead of designing automation.
- **God-mode instant teleportation and item spawning.** Removes Factorio logistics constraints and invalidates multi-agent division-of-labor benchmarks.
- **Blocking synchronous RCON actions.** Freezes the 60 UPS Factorio server loop and serializes multi-agent tasks into lockstep turns.
- **Separate schema definitions for REST, SDK, and MCP.** Leads to silent drift between HTTP endpoints, Python helper methods, and LLM tool schemas.

## Consequences

- Agents play under authentic Factorio resource, reach, collision, and timing constraints while receiving clean spatial feedback.
- Multiple agents walk, mine, and craft concurrently without stalling the simulation tick loop or operator pause controls.
- The Lua mod must maintain `on_tick` task runners, `storage.path_requests` retry logic, and `on_entity_died` cleanup.
- `EmptyDictAsList` and string directions eliminate two common Factorio 2.0 integration failure modes across fresh saves and empty scans.
