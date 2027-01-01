# ADR 0009: Operator lifecycle macros, in-game mission HUD, and upfront terrain planner

## Status

Accepted

## Context

After deploying PR-9 and PR-10, independent isolated QA audits (headless Chrome screenshots, real Factorio `2.1.28` run forensics, frontend UX audit, control-plane audit, and Factorio `2.1.28` Red/Green Science prototype audit) uncovered four structural gaps:

1. **Fragmented multi-terminal operator lifecycle:** Resetting the Factorio map with a seed required a separate `scripts/reset_world.py` command that opened a competing RCON TCP connection while the FastAPI broker's 2 Hz poller was running, and launching or stopping `examples/gemini_swarm.py` required a second terminal with CLI flags.
2. **In-game goal and blocker invisibility:** The Factorio `LuaGui` spectator HUD showed only `Agents: N` and a PiP camera without active mission goals, presets, DAG progress, or active blockers, and `surface.map_gen_settings.seed` was not exposed in telemetry or health responses.
3. **Ad-hoc greedy building placement and Factorio 2.1 trigger-tech blockage:** Greedy `find_open_tile` placement built iron furnaces directly on top of iron ore and paved boilers parallel to shorelines with crooked multi-bend pipes, while playerless `script` crafting in `mod/agent_bridge/actions.lua` did not advance Factorio 2.1 `craft-item` `research_trigger` technologies (blocking `lab -> automation-science-pack`).
4. **Lack of structured runtime blockers:** `MilestoneNode` only represented dependency blocking (`blocked_by`) without exposing runtime failures (`PATH_NOT_FOUND`, `RECIPE_LOCKED`, `ITEM_NOT_FOUND`) or specific entity-name counts in `DoneRule(kind="owned_entities")`.

## Decision

1. **Broker maintenance mode and operator lifecycle macros:**
   - Add single-writer RCON maintenance mode (`enter_maintenance` / `exit_maintenance_and_reconnect`) on `FactorioBroker` so `POST /api/world/reset` cleanly closes RCON, suspends polling without inflating `_missed_polls`, wipes `/factorio/saves/*.zip` via fixed-argv `docker compose` (passing validated `seed` and `peaceful_mode` through runtime `/factorio/config/map-gen-override.json` read by `server/entrypoint.sh` without modifying tracked repository files), reconnects through the single `PriorityRconClient`, and rotates `RunLogger`.
   - Add `POST /api/swarm/launch`, `POST /api/swarm/stop`, `GET /api/swarm/runner`, `POST /api/macros/reset-and-run` (`202 Accepted`), and `GET /api/macros/{macro_id}` guarded by `_lifecycle_lock` (`409 OPERATION_IN_PROGRESS` / `SWARM_ALREADY_RUNNING`), zero `shell=True`, graceful `stop_swarm` command + `CREATE_NEW_PROCESS_GROUP` / `taskkill` fallback, and Windows `HKCU\Environment` `GEMINI_API_KEY` inheritance with strict secret redaction across runner status, logs, JSONL, and WebSocket events.
   - Exclude all Docker and subprocess lifecycle endpoints from `ACTION_REGISTRY` and default `factorio-mcp` tools.
2. **In-game mission HUD and `map_seed` exposure:**
   - Expose `map_seed` in `mod/agent_bridge/telemetry.lua`, `get_health`, `HealthStatus`, `TelemetrySnapshot`, and `DagSnapshot`.
   - Add control RPC `sync_mission_overlay` (excluded from `BATCH_ALLOWED_ACTIONS`) rendering `[PRESET · MODE] DAG vN (done/total)`, goal text, red/amber active blocker banners, and top milestone rows in the Factorio spectator sidebar and top-left toggle chip (`Agents: N | done/total` or `! K BLOCKED`), pushed deduplicated best-effort from the broker on DAG, goal, control, runner, and reset updates.
3. **Fair-play script-craft trigger techs and bounded terrain planning:**
   - Advance Factorio 2.1 `craft-item` `research_trigger` technologies in `mod/agent_bridge/actions.lua` (`storage.script_craft_triggers`) only when all technology prerequisites are already researched.
   - Add bounded gameplay action `scan_buildable_area` (26th action in `ACTION_REGISTRY` and `BATCH_ALLOWED_ACTIONS`), enrich `scan_resources` with off-ore `perimeter_clear_tiles`, and enrich `scan_water_edges` with `inland_dir` and `inland_clear_depth`.
   - Add deterministic pure-Python `BaseLayoutPlanner` (`bridge/src/factorio_bridge/layout.py`) computing five guaranteed pairwise-disjoint districts (`depot`, off-ore `iron` row, off-ore `copper` row, perpendicular inland `power` strip, and `science` district + verified `pole_trunk` with hops `<= 6.8` tiles).
   - Add optional `RuntimeBlocker` on `MilestoneNode`, `entity_names` filtering on `DoneRule(kind="owned_entities")`, and `stop_swarm` in `SwarmCommandKind`.

## Alternatives considered

- **Running `scripts/reset_world.py` out-of-band without broker coordination:** Rejected because concurrent RCON connections race with the broker's 2 Hz poller and cannot stream step-by-step macro progress to the Dashboard.
- **Writing `--seed` overrides directly into tracked `server/config/map-gen-settings.json`:** Rejected because it dirties the git working tree; writing `/factorio/config/map-gen-override.json` inside the container volume preserves clean git state and zero shell interpolation.
- **Exposing world reset and swarm launch as MCP agent tools:** Rejected because host Docker/subprocess lifecycle belongs strictly to the human operator control plane, not autonomous in-game agents.

## Consequences

- Operators can reset Factorio with custom seeds, launch/stop `examples/gemini_swarm.py` with full CLI parameters, and run the 5-step `Reset World + Set Goal + Start Swarm` macro from HTTP or the Dashboard without juggling terminals or breaking single-writer RCON.
- Both in-game Factorio spectators and browser Dashboard users immediately see the active goal, preset, map seed, DAG progress, and runtime blockers.
- Playerless character crafting now cleanly unlocks Factorio 2.1 `craft-item` trigger technologies such as `automation-science-pack` when crafting `lab`, unblocking Red and Green Science automation.
- Upfront site planning eliminates ore-burying furnaces and shoreline-blocking boilers while remaining deterministic and unit-testable offline.
