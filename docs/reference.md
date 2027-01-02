# API, WebSocket, and MCP Reference

This reference documents the single-writer FastAPI broker REST API, the `WS /ws/events` event envelope, the registry-driven MCP tool catalog, and structured error codes. All action schemas are defined once in [actions.py](../bridge/src/factorio_bridge/actions.py).

## REST API endpoints

Base URL default: `http://127.0.0.1:8000`.

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/api/health` | Reports `bridge_ok`, `rcon_ok`, `rcon_error`, `factorio_version`, `active_mods`, `run_id`, `tick`, `missed_polls`, `overlay_enabled`, `maintenance_mode`, and `map_seed`. |
| `GET` | `/api/telemetry?fresh=false` | Returns the latest `TelemetrySnapshot` (cached from the 2 Hz poller or polled live when `fresh=true`, including `map_seed`). |
| `GET` | `/api/dag` | Returns the latest published `DagSnapshot` (including `preset`, `mode`, `map_seed`, `runner_state`, and optional per-node `blocker`, or `null` when inactive). |
| `POST` | `/api/dag` | Validates and publishes a `DagSnapshot`, emitting `EventEnvelope(kind="dag_update")` onto `WS /ws/events`, `RunLogger`, and `EventSink`s, and syncing the in-game `sync_mission_overlay` HUD. |
| `POST` | `/api/dag/goal` | Updates the active swarm goal (`goal`, optional `preset`, `strategy`: `"append" \| "replan_tail"`), increments `goal_version`, syncs the in-game mission HUD, and emits a `control` event (`action="goal_updated"`). |
| `GET` | `/api/swarm/control` | Returns the live `SwarmControlState` (`goal`, `goal_version`, `preset`, `mode`, `policy_mode`, `effective_policy_mode`, `runner_state`, `llm_frozen`, `auto_expand_phases`, `budget_cap_usd`, `max_rpm`). |
| `POST` | `/api/swarm/control` | Partially updates `SwarmControlState` (e.g., freezing LLM calls or switching policy mode to `"heuristic"`) and syncs the in-game mission HUD. |
| `GET` | `/api/swarm/commands?status=pending` | Lists queued or acknowledged `SwarmCommandRecord` operator commands. |
| `POST` | `/api/swarm/commands` | Enqueues a swarm command (`reset_bot`, `retry_node`, `force_replan`, `inject_fault`, `save_checkpoint`, `stop_swarm`). Returns `201`. |
| `POST` | `/api/swarm/commands/{command_id}/ack` | Marks a queued swarm command `"acknowledged"` or `"failed"` with an optional `note`. |
| `POST` | `/api/telemetry/llm` | Records an `LlmCallRecord` (tokens, latency, estimated USD cost, status, rationale) and emits `EventEnvelope(kind="llm_call")`. Returns `201`. |
| `GET` | `/api/telemetry/llm/summary` | Returns rolling `LlmSummary` (totals, error/rate-limit counts, RPM, per-agent/model breakdown, recent calls). |
| `POST` | `/api/checkpoints` | Triggers a Factorio `game.server_save(name)` checkpoint (`^[A-Za-z0-9_-]{1,48}$`) and records it in run metadata. |
| `POST` | `/api/drills/{kind}` | Admin-only sandboxed crisis drill (`furnace_loss`, `power_outage`, `defense_drill`); never touches human-owned structures and is excluded from default MCP tools. |
| `POST` | `/api/reset` | Clears in-memory directives/pause state, rotates `RunLogger` atomically to a fresh `runs/<run_id>.jsonl`, clears the in-game mission HUD, and reconciles Lua state. |
| `POST` | `/api/world/reset` | Operator-only world reset: stops optional managed swarm, enters single-writer RCON maintenance mode, wipes `/factorio/saves/*.zip` with optional `seed` / `peaceful_mode` override, reconnects RCON, and rotates `RunLogger`. Excluded from default MCP tools. |
| `POST` | `/api/swarm/launch` | Operator-only managed launch of `examples/gemini_swarm.py` (`mode`, `preset`, `goal`, `model`, `coordinator_model`, `duration_s`, `inject_fault`, `budget_cap_usd`, `max_rpm`) with secret-redacted log capture. Excluded from default MCP tools. |
| `POST` | `/api/swarm/stop` | Operator-only graceful stop (`stop_swarm` command + process-group signal + fallback tree kill) with optional agent/reservation cleanup. Excluded from default MCP tools. |
| `GET` | `/api/swarm/runner` | Reports managed swarm runner `state`, `pid`, timestamps, `exit_code`, sanitized `config`, `gemini_key_available`, `active_macro`, and redacted `recent_logs`. |
| `POST` | `/api/macros/reset-and-run` | Operator-only 5-step background macro (`stop_swarm` -> `world_reset` -> `broker_reset` -> `apply_goal_and_control` -> `launch_swarm`), returning `202 Accepted` and streaming `control` (`action="macro_progress"`) WS events. Excluded from default MCP tools. |
| `GET` | `/api/macros/{macro_id}` | Returns live `MacroStatus` step breakdown, result, or error for a launched macro. |
| `GET` | `/api/agents` | Lists all active agents reconciled from authoritative Lua `storage.agents`. |
| `POST` | `/api/agents` | Spawns an agent (`agent_id`, optional `parent_agent_id`, `role`, `color`, `starter_kit`: `"freeplay" \| "empty"`, `position`, `force`, `reflex_retreat_on_damage`: `true \| false`). Returns `201`. |
| `DELETE` | `/api/agents/{agent_id}` | Despawns an agent character, destroys its `LuaRenderObject`s, and clears pending directives. |
| `GET` | `/api/agents/{agent_id}/state` | Returns live character position, health, pause status, active task, inventory, crafting queue, stats, and `pending_directives`. |
| `POST` | `/api/agents/{agent_id}/actions/{action}` | Validates parameters against `ACTION_REGISTRY`, mirrors optional `thought` (`<= 48` chars), dispatches via RCON, and optionally polls multi-tick tasks (`await_completion`). |
| `POST` | `/api/batch` | Validates 1–16 gameplay ops (`{"ops": [{"agent_id", "action", "params"}, ...]}`) against `ACTION_REGISTRY` (rejecting admin/internal RPCs and nested `batch`), skips paused agents per-op, and executes all remaining ops in a single Lua tick (1 RCON RTT). |
| `POST` | `/api/agents/{agent_id}/pause` | Lua-first pause (`set_agent_paused(true)` then commits broker pause state and interrupts active `await_completion` waiters). |
| `POST` | `/api/agents/{agent_id}/resume` | Lua-first resume (`set_agent_paused(false)` then clears broker pause state). |
| `POST` | `/api/agents/{agent_id}/cancel` | Convenience endpoint cancelling the agent's active walking, mining, crafting, or waiting task (`cancel_task`). |
| `POST` | `/api/agents/{agent_id}/directive` | Appends an operator directive (`text`, optional `pause: true` for atomic Send & Pause) in `"queued"` state. |
| `POST` | `/api/agents/{agent_id}/directives/{directive_id}/ack` | Marks a directive `"acknowledged"` or `"failed"` with an optional `note`. |
| `POST` | `/api/overlay` | Idempotently toggles world-space `LuaRendering` overlays (`{"enabled": true \| false}`), including zone reservation boxes. |
| `GET` | `/api/reservations?agent_id=...` | Lists active multi-agent zone and `task_key` reservations (purging expired TTL entries first). |
| `POST` | `/api/reservations` | Claims a spatial `area` and/or `task_key` with `label`, `strict`, and `ttl_s` (`10–600`, default `120`). Returns `201` (with advisory `conflicts` if non-strict) or `409` (`RESERVATION_CONFLICT`) when strict. |
| `POST` | `/api/reservations/{reservation_id}/renew` | Extends an active reservation's heartbeat TTL (`{"ttl_s": 120.0}`). |
| `DELETE` | `/api/reservations/{reservation_id}` | Releases an active reservation and updates Factorio zone overlays. |
| `GET` | `/api/runs` | Lists recorded `runs/*.jsonl` files with active status, byte size, and mtime. |
| `GET` | `/api/runs/{run_id}/metadata` | Returns structured `RunMetadataRecord` (goal, mode, models, checkpoint, tags, notes) from SQLite/in-memory store. |
| `POST` | `/api/runs/{run_id}/metadata` | Upserts `RunMetadataRequest` fields for `run_id` into SQLite `runs` table and emits a `control` event. |
| `GET` | `/api/runs/{run_id}/index` | Returns tick range, duration, agent list, and discrete event markers for replay scrubbing (`run_id` validated against `^[A-Za-z0-9_-]{1,64}$`). |
| `GET` | `/api/runs/{run_id}/events?after_seq=0&limit=500&stride=1` | Cursor-paged replay stream via sparse byte-offset index. `stride` downsamples `telemetry` snapshots while preserving all discrete events. |

## WebSocket contract (`WS /ws/events`)

Every JSONL line in `runs/<run_id>.jsonl` and every WebSocket text frame shares the `EventEnvelope` schema:

```json
{
  "seq": 42,
  "ts_ms": 1735400000000,
  "tick": 12345,
  "kind": "telemetry",
  "agent_id": "eng-1",
  "parent_agent_id": null,
  "payload": {}
}
```

- **Current `kind` values:** `"telemetry"`, `"agent_action"`, `"agent_thought"`, `"control"`, `"error"`, `"map_landmark"`, `"reservation"`, `"world_event"` (bounded Factorio ring-buffer events: `entity_damaged`, `entity_died`, `reflex_retreat`, `task_failed`, `research_finished`), `"alert"` (chunk-coalesced incidents from `AlertCoalescer`: `SECTOR_ATTACKED`, `ENTITY_LOST`, `REFLEX_RETREAT`, `TASK_FAILED`), `"dag_update"` (Milestone DAG updates per [ADR 0006](adr/0006-tiered-control-frequency-and-policy-agnostic-broker.md)), `"llm_call"` (structured Coordinator/Worker LLM token, latency, and cost telemetry), and `"comms"` (inter-bot `say` broadcasts and `message_agent` direct messages with sender/recipient coordinates); consumers should ignore or render unknown kinds gracefully.
- **Backpressure:** Each WebSocket client has a bounded 64-frame queue and 5 s send timeout. Oldest `telemetry` frames are dropped first; slow consumers blocking discrete events are closed with code `1008`.
- **SDK streaming:** `FactorioAgentClient.stream_events(after_seq=...)` replays missed events via `/api/runs/{run_id}/events` and seamlessly continues over `WS /ws/events` without duplicating `seq` numbers.

## MCP tool catalog (`factorio-mcp`)

All MCP tools return compact JSON (`< 2 KB` typical) and default `agent_id` to the session-bound agent (`--agent-id` / `FACTORIO_AGENT_ID` or the first `spawn_agent` call). Gameplay action tools automatically mirror a concise `<= 48`-character `thought` onto the in-game overlay whenever `thought` is omitted.

### Lifecycle, state, and directives (always registered)

| Tool | Purpose |
| :--- | :--- |
| `spawn_agent` | Spawn a character (`freeplay` or `empty` kit, optional `parent_agent_id`, `role`, `color`, `x`, `y`) and auto-bind default `agent_id`. |
| `remove_agent` | Despawn an agent character and clear its overlay labels. |
| `get_agent_state` | Return position, health, pause flag, active task, top inventory items, stats, and `pending_directives`. |
| `get_telemetry_summary` | Return compact factory tick/UPS, agent summaries, top production totals/rates, power watts, and active research. |
| `get_pending_directives` | List queued operator directives awaiting acknowledgement. |
| `acknowledge_directive` | Mark a queued directive `"acknowledged"` or `"failed"` with an optional `note`. |
| `reserve_zone` | Claim a spatial bounding box (`left_top_x/y`, `right_bottom_x/y`) and/or `task_key` with advisory warnings or `strict: true` lock (`120 s` default TTL). |
| `list_reservations` | List active multi-agent zone and task reservations (optionally filtered by `agent_id`). |
| `release_reservation` | Release an active reservation by `reservation_id`. |

### Gameplay actions (generated from `ACTION_REGISTRY`)

| Tool | Category | Async | Key parameters |
| :--- | :--- | :---: | :--- |
| `move_to` | movement | Yes | `x`, `y`, `radius=1.0`, `await_completion=true`, `timeout_s=20` |
| `mine_nearest` | gathering | Yes | `resource`, `name`, or `entity_type` (`resource\|tree\|simple-entity`; natural entities only), `count=1`, `radius=10.0`, `await_completion=true` |
| `craft_item` | crafting | Yes | `recipe`, `count=1`, `await_completion=true` |
| `place_entity` | building | No | `name`, `x`, `y`, `direction="north"` (`north\|east\|south\|west`) |
| `rotate_entity` | building | No | `unit_number` or `(x, y)`, `direction` or `reverse=false` |
| `pick_up_entity` | building | No | `unit_number` or `(x, y)` (for placed buildings) |
| `repair_entity` | building | No | `unit_number` or `(x, y)`, optional `amount` (drains real `repair-pack` durability within reach; rejects non-repairable entities/characters) |
| `insert_items` | inventory | No | `item`, `count=1`, `unit_number` or `(x, y)`, `inventory="auto\|fuel\|input\|chest\|ammo"` |
| `take_items` | inventory | No | `item`, `count=50`, `unit_number` or `(x, y)`, `inventory="auto\|output\|fuel\|input\|chest\|ammo"` |
| `set_recipe` | factory | No | `recipe` (or `null` to clear), `unit_number` or `(x, y)` |
| `set_research` | factory | No | `technology` |
| `cancel_task` | task | No | *(none; allowed while paused)* |
| `get_task_status` | task | No | `task_id=null` *(allowed while paused)* |
| `wait_ticks` | task | Yes | `ticks=60`, `await_completion=true` |
| `scan_resources` | inspection | No | `radius=48`, `resource=null`, `limit=10`, optional `(x, y)` — returns patch `bounds`, `center`, `nearest_tile`, and off-ore `perimeter_clear_tiles` |
| `scan_entities` | inspection | No | `radius=32`, `name`, `type`, `force`, `limit=25`, `offset=0`, optional `(x, y)` |
| `scan_hostiles` | inspection | No | `radius=48` (max `64`), `limit=20` (max `30`), optional `(x, y)` — distance-sorted enemy units, spawners, and worms |
| `scan_water_edges` | inspection | No | `radius=48` (max `64`), `limit=8` (max `20`), optional `(x, y)` — distance-sorted valid `offshore-pump` shoreline placements with `output_position`, `inland_dir`, and `inland_clear_depth` |
| `scan_buildable_area` | inspection | No | `radius=32` (max `48`), `width`/`height` (`1..16`), `avoid_resources=true`, `max_results=6` (max `12`), optional `origin`/`(x, y)` — returns clear buildable rectangles with `center`, `area`, `distance`, and `tree_count` |
| `inspect_entity` | inspection | No | `unit_number` or `(x, y)` — returns health, status, inventories, recipe, owner, and `electric_network_id` (when connected to an electric network) |
| `check_placement` | inspection | No | `name`, `x`, `y`, `direction="north"` |
| `get_recipes` | inspection | No | `category`, `craftable_only=false`, `search`, `limit=20`, `offset=0` |
| `get_technologies` | inspection | No | `researchable_only=true`, `search`, `limit=20`, `offset=0` |
| `say` | coordination | No | `message` (`<= 200` chars; broadcasts color-coded chat via `game.print`, renders a 5.5 s speech bubble, and emits a `"comms"` event) |
| `message_agent` | coordination | No | `to_agent_id`, `message` (`<= 160` chars; sends direct inter-bot chat, renders a 5.5 s speech bubble + 3 s sender-colored comm line, and emits a `"comms"` event) |
| `add_chart_tag` | coordination | No | `x`, `y`, `text` (`<= 80` chars), optional `icon` (valid item, fluid, or virtual signal) |

### Admin / operator tools (`--expose-admin-tools` only)

`pause_agent`, `resume_agent`, `send_directive`, `toggle_overlay`, `reset_world`.

### MCP resources

- `factorio://guide` (`text/markdown`): concise Factorio 2.1 workflow, coordinate system, fair-play rules, and error recovery.

## Structured error codes

All REST, SDK (`FactorioApiError`), and MCP errors follow `{ "ok": false, "error": { "code", "message", "details", "hint" } }`:

| Code | HTTP | Meaning & recovery |
| :--- | :---: | :--- |
| `BROKER_UNREACHABLE` | `503` | SDK/MCP cannot connect to the FastAPI broker. Start the stack (`python scripts/dev.py up` + `factorio-bridge`). |
| `BROKER_TIMEOUT` | `504` | HTTP request to the broker timed out. Increase `timeout_s` or poll `get_task_status`. |
| `RCON_UNREACHABLE` / `RCON_AUTH_FAILED` / `RCON_TIMEOUT` | `503` | Broker cannot reach or authenticate to Factorio RCON. Run `python scripts/dev.py doctor`. |
| `WORLD_RESET_IN_PROGRESS` | `503` | Broker is in single-writer RCON maintenance mode during a Factorio world reset; retry once `world_reset_complete` fires. |
| `OPERATION_IN_PROGRESS` / `SWARM_ALREADY_RUNNING` | `409` | Another lifecycle operation, macro, or managed swarm runner is already active. Wait or call `POST /api/swarm/stop`. |
| `MACRO_NOT_FOUND` | `404` | Macro ID unknown or evicted. Check `GET /api/swarm/runner` for `active_macro`. |
| `WORLD_RESET_FAILED` / `SWARM_LAUNCH_FAILED` | `500` | Docker compose reset or managed swarm subprocess spawn failed (`details` sanitized). |
| `MOD_NOT_LOADED` / `DLC_ACTIVE` | `503` | `agent_bridge` mod missing or Space Age DLC enabled. Run `python scripts/dev.py reload-mod`. |
| `NO_AGENT_BOUND` | `400` | MCP tool omitted `agent_id` before any agent was spawned/bound. Call `spawn_agent` first. |
| `AGENT_NOT_FOUND` / `AGENT_ALREADY_EXISTS` | `404` / `409` | Target `agent_id` missing or duplicate. Inspect `/api/agents` or pick a new ID. |
| `AGENT_PAUSED` | `409` | Agent is paused by an operator; actions and `await_completion` stop immediately. |
| `DIRECTIVE_NOT_FOUND` | `404` | Directive ID not found for agent. Read `pending_directives` from `get_agent_state`. |
| `COMMAND_NOT_FOUND` | `404` | Swarm command ID not found. List active commands via `GET /api/swarm/commands`. |
| `CHECKPOINT_FAILED` | `400` | `game.server_save(name)` failed in Factorio. Ensure multiplayer server mode and a writable saves directory. |
| `SURFACE_NOT_FOUND` | `400` | No active Factorio surface (`nauvis`) is loaded for the requested admin drill. |
| `INVALID_PARAMS` / `UNKNOWN_ACTION` | `422` / `400` | Invalid parameter types, numeric direction, or unknown action name. Follow `error.hint`. |
| `OUT_OF_REACH` | `400` | Target exceeds reach distance (~2.7 tiles resource, ~10 tiles build/interact). Call `move_to` closer. |
| `COLLISION` | `400` | Build tile blocked. Retry at `details.nearest_valid_position` or call `check_placement`. |
| `MISSING_ITEM` / `INSUFFICIENT_ITEMS` / `INVENTORY_FULL` | `400` | Missing crafting/building items (`details.missing`), missing `repair-pack`, or full character inventory. |
| `INVALID_TARGET` / `NOT_REPAIRABLE` / `NOT_DAMAGED` | `400` | Wrong entity category, non-repairable entity/character, or target already at full health. |
| `HUMAN_OWNED_ENTITY` | `400` | Target entity was placed by a human player and is protected from bot `pick_up_entity`, `rotate_entity`, `set_recipe`, and `take_items`. |
| `RESOURCE_NOT_FOUND` / `ENTITY_NOT_FOUND` | `400` | No matching resource or entity in range. Call `scan_resources` or `scan_entities`. |
| `REQUIRES_FLUID` / `CANNOT_HAND_CRAFT` / `RECIPE_LOCKED` | `400` | Resource needs mining fluid or recipe cannot be hand-crafted / is locked. |
| `PATH_BLOCKED` | `400` | `request_path` could not reach destination; pick an unobstructed waypoint. |
| `RESERVATION_CONFLICT` | `409` | Overlapping zone or `task_key` blocked by a `strict: true` reservation (`details.conflicts`). |
| `RESERVATION_NOT_FOUND` | `404` | Reservation ID unknown or already expired by TTL. Inspect `GET /api/reservations`. |
| `INVALID_ICON` | `400` | `add_chart_tag` icon is not a valid base-game item, fluid, or virtual signal prototype. |
| `CHART_TAG_FAILED` | `400` | Target chunk is not charted yet; call `scan_resources` near the coordinates and retry. |
| `INVALID_RUN_ID` / `RUN_NOT_FOUND` | `400` / `404` | Run ID failed `^[A-Za-z0-9_-]{1,64}$` or JSONL file does not exist. |

## Browser Dashboard Verification (`scripts/verify_dashboard_browser.py`)

Run zero-Docker headless Chrome/Edge CDP verification across `1440x900` and `1280x720` viewports (Live and Replay modes) against an embedded seeded FastAPI broker and Vite proxy:

```sh
python scripts/verify_dashboard_browser.py --json
```

Asserts `0` console errors, `0` uncaught page errors, `0` HTTP 4xx/5xx responses (including favicon), `0` overlapping or clipped header/mission-strip elements, interactive SVG DAG rendering + Node Inspector drawer, Blocked Queue remediation, right-rail Bot Comms feed + composer, Mission Control modal (CLI params, Reset World, 5-step macro), and strict Replay read-only locks.
