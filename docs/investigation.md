# Investigation: Playing and observing Factorio 2.0 base game with external agents

This document explains how external programs control Factorio 2.0 through its Lua API, how to render live in-game spectator overlays and collect factory telemetry, how well these APIs align with single-agent and multi-agent play, and what engine constraints shape the design.

## Overview

Factorio mods run inside a deterministic Lua sandbox. They cannot open arbitrary TCP connections or call external HTTP APIs. External AI agents and observability tools therefore connect through a four-part architecture:

1. **Factorio 2.0 server or hosted multiplayer instance.** Runs the deterministic simulation loop and loads a companion Lua mod.
2. **Companion Lua mod (`control.lua`).** Registers structured RPC commands, executes actions on each agent's `character` entity, collects factory statistics, and renders native in-game overlays for human spectators.
3. **Bridge broker and observability server (Python or TypeScript).** Holds one RCON connection to Factorio, serializes requests from multiple agents, records a replayable JSONL event log, and streams live state over WebSockets.
4. **Spectator views.** A human can connect with the regular Factorio 2.0 desktop client to watch bots live with in-game overlays, and open a browser dashboard for full agent traces, production graphs, and run controls.

This Lua bridge approach aligns closely with your goal. Compared to screen-capture and mouse-keyboard automation, it gives exact coordinates, exact inventory counts, deterministic state snapshots, headless replayability, native multi-agent support, and pixel-locked world overlays without running multiple graphical game clients.

## How external communication works in Factorio 2.0

Factorio 2.0 offers three official channels between the Lua runtime and an external process.

### RCON over TCP (recommended primary channel)

Factorio's built-in Remote Console (`--rcon-port` and `--rcon-password` on a headless server, or `local-rcon-socket` and `local-rcon-password` in `config.ini` when hosting multiplayer from the desktop client) implements Valve's binary TCP RCON protocol.

- External clients send text commands over TCP and receive the exact string printed by `rcon.print(...)`.
- Rather than injecting raw `/c` Lua strings on every turn (which disables achievements and mixes transport with game logic), a companion mod registers named commands with `commands.add_command(name, help, callback)`.
- The callback parses JSON arguments with `helpers.json_to_table(str)`, runs deterministic game logic, and replies with `rcon.print(helpers.table_to_json(result))`.
- Factorio executes each RCON command cleanly inside the game tick loop. Every connected multiplayer client (including a human spectator watching from the desktop game) stays in sync.

### Local UDP helpers (Factorio 2.0.59+)

Factorio 2.0.59 added `helpers.send_udp(port, data, for_player)` and `helpers.recv_udp(for_player)`, paired with `defines.events.on_udp_packet_received`.

- Requires launching Factorio with `--enable-lua-udp`.
- Restricted strictly to `localhost`.
- Uses a 256 KB OS receive buffer. Packets arriving faster than `recv_udp` polls them, or during pauses and saves, are dropped silently.
- Useful later if you want 10 to 30 Hz raw telemetry streaming without polling, but unreliable as the primary command transport because UDP does not guarantee delivery or ordering.

### File output (`helpers.write_file`)

In Factorio 2.0, file output moved from `game.write_file` to `helpers.write_file(filename, data, append)` under the `script-output/` directory. It is one-way (Lua can write files, but cannot read arbitrary external files at runtime). It works well for bulk map dumps or offline exports, not for interactive two-way control.

### Channel comparison

| Channel | Direction | Reliability | Extra launch flag | Best use |
| :--- | :--- | :--- | :--- | :--- |
| RCON + `commands.add_command` | Two-way request and reply | TCP (ordered, reliable) | `--rcon-port`, `--rcon-password` | Primary agent RPC and 1 to 2 Hz telemetry snapshots |
| `helpers.send_udp` / `recv_udp` | Two-way datagrams | UDP (256 KB buffer, lossy on pause) | `--enable-lua-udp` | Optional high-frequency event push to bridge |
| `helpers.write_file` | Lua to disk only | Local filesystem | None | Offline map dumps and bulk exports |

## Native in-game overlay vs. external OS overlay

Watching agents play live is a core requirement. Factorio 2.0 supports rich native overlays directly inside the game engine, which avoids the fragility of an external transparent Windows window.

### World-space overlay (`LuaRendering`)

Factorio's global `rendering` interface draws shapes and text directly onto the game surface at 60 FPS for every connected spectator.

- **Entity-locked labels (`rendering.draw_text`).** Passing `target = agent_entity` and `target_offset = {0, -1.8}` locks a bot's name, current task, and short LLM status line above its character automatically. The engine updates screen position every frame with zero per-tick Lua coordinate math.
- **Path and target visualization (`rendering.draw_line`, `rendering.draw_rectangle`, `rendering.draw_circle`).** Draws dashed pathfinding routes from `LuaSurface.request_path`, outlines the entity a bot is mining or placing, and marks claimed work zones in multi-agent sessions.
- **Map markers (`LuaForce.add_chart_tag`).** Pins agent assignments and factory milestones on the zoom-out world map.

### In-game spectator HUD (`LuaGui`)

Factorio's `player.gui.left` and `player.gui.screen` let the companion mod render a clean, collapsible spectator panel inside the game window.

- **Bot roster.** Lists each agent's ID, status, current goal, and last action.
- **Picture-in-Picture camera (`type = "camera"`) and remote view follow.** Setting `cam.entity = agent_entity` binds a live viewport directly to any bot inside the sidebar. Clicking a bot switches the spectator to Factorio 2.0 remote view via `player.set_controller{type = defines.controllers.remote, surface = surface}` and sets `player.centered_on = agent_entity` to follow it smoothly. (Legacy `player.open_map` and `zoom_to_world` were removed in Factorio 2.0.)
- **Clean toggle.** One button in the top bar hides or shows all HUD panels and world annotations without restarting the server.

### Why native Factorio overlays win here

An external OS-level transparent overlay has to track window position, monitor scaling, camera pan, and zoom level, and still cannot anchor path lines cleanly to moving entities. Native `LuaRendering` and `LuaGui` stay pixel-locked to the simulation, work on Windows, macOS, and Linux, require no extra client-side screen-capture software, and ship inside the same replayable companion mod.

## Dashboard observability and telemetry

The native in-game overlay keeps gameplay readable while you watch. Deep monitoring belongs in a separate browser dashboard served by the bridge broker so it does not clutter the Factorio viewport.

### Factory telemetry in Factorio 2.0 (`LuaFlowStatistics`)

Factorio 2.0 changed how production and power metrics are queried:

- **Per-surface item and fluid statistics.** Direct attributes such as `force.item_production_statistics` were removed in 2.0. You must call `force.get_item_production_statistics(surface)` and `force.get_fluid_production_statistics(surface)` to get a `LuaFlowStatistics` object, then read `get_input_count`, `get_output_count`, and `get_flow_count`.
- **Electric network statistics.** Read `pole.electric_network_statistics` (a `LuaFlowStatistics` object) for power production (`input`), consumption (`output`), and accumulator buffer (`storage`, added in 2.0). Electric flow rates are normalized per tick, whereas item and fluid rates are normalized per minute.
- **Polling budget.** Reading a compact telemetry snapshot over RCON at 1 to 2 Hz takes negligible simulation time, avoids UDP packet loss, and pushes updates to any number of connected dashboard browsers over WebSockets without adding extra load to Factorio.

### Unified observability pipeline

Because the bridge broker sits between the agents and Factorio, it sees both sides of every turn:

- **From agents.** Prompts, short reasoning summaries, tool call arguments, model latency, token counts, and task transitions.
- **From Factorio.** Tick count, agent positions, health, inventories, crafting queues, production rates, power satisfaction, and research progress.

Combining both streams into one typed event bus lets the bridge drive three consumers from one source of truth: the live browser dashboard (WebSockets), the short status text pushed back to the Factorio in-game overlay, and a replayable JSONL run log on disk.

## Alignment with single-agent and multi-agent goals

The Lua API fits both single-agent and multi-agent play when each agent owns a dedicated `character` entity.

- **One server, many agent bodies.** The companion mod spawns N independent `character` entities on the `"player"` force (or separate forces for competitive tests), indexed by `agent_id`.
- **Isolated per-agent state.** Each `character` entity has its own position, health, inventory, equipment, and hand-crafting queue (`begin_crafting`, `crafting_queue`).
- **Serialized world mutations.** Agents still share the map (`LuaSurface`), power grid, belts, chests, and force research queue. Factorio executes all Lua callbacks sequentially on the simulation thread, and the bridge broker serializes RCON calls through one connection so concurrent agent processes do not contend on sockets or race on shared reservations.

## Critical Factorio 2.0 gotchas

Research uncovered five engine details that would break a naive implementation.

### 1. Base game (no DLC) requires `DLC_SPACE_AGE=false` and explicit server settings

Factorio 2.0 headless server builds (including `factoriotools/factorio`) bundle `space-age`, `quality`, and `elevated-rails` as built-in mods and enable them by default. The `factoriotools/factorio` entrypoint script also rewrites `/factorio/mods/mod-list.json` on startup unless `DLC_SPACE_AGE=false` is set in container environment variables.

Additionally, Factorio's default `server-settings.json` sets `auto_pause` to `true` (which freezes `game.tick` when zero human players are connected) and `require_user_verification` and `visibility.public` to `true`. For reproducible headless agent runs with local LAN spectating:

1. Set `DLC_SPACE_AGE=false` in `docker-compose.yml` and mount custom mods into `/factorio/mods/`.
2. Pre-seed `mods/mod-list.json` before generating the first save:

```json
{
	"mods": [
		{ "name": "base", "enabled": true },
		{ "name": "elevated-rails", "enabled": false },
		{ "name": "quality", "enabled": false },
		{ "name": "space-age", "enabled": false }
	]
}
```

3. Set `"auto_pause": false`, `"require_user_verification": false`, and `"visibility": { "public": false, "lan": true }` in `server-settings.json`.

### 2. Standalone `character` entities do not walk like `LuaPlayer`

In Factorio's Lua API, a `LuaPlayer` (connected human session) is distinct from a `LuaEntity` of type `"character"`.

- A standalone `character` spawned by script on a headless server has no keyboard controller attached. Setting `walking_state` or `mining_state` does not drive normal continuous player input.
- A `character` entity is not a biter `unit`, so `entity.set_command({type = defines.command.go_to_location, ...})` fails with an error.
- **Movement and action approach.** Request collision-aware paths from Factorio's native pathfinder using `LuaSurface.request_path` (completing asynchronously via `defines.events.on_script_path_request_finished`), then advance the character step by step along waypoints inside `on_tick` at real character running speed with per-step collision checks and stuck-repathing. Because `LuaControl.mine_entity` executes instantaneously in 1 tick without reach enforcement, fair-play mining must verify `can_reach_entity` and count down ticks against `entity.prototype.mineable_properties.mining_time` inside `on_tick` before completing the harvest. Likewise, `surface.create_entity{name="character"}` spawns with an empty inventory, so `spawn_agent` must explicitly grant a configured starter kit (mirroring Freeplay) when running crash-site scenarios.

### 3. Factorio 2.0 API breaking changes from 1.1

Many tutorials and older agent repositories target Factorio 1.1. In Factorio 2.0:

- `game.write_file`, `game.table_to_json`, and `game.json_to_table` moved to `helpers.*`.
- Persistent mod storage renamed from `global` to `storage`.
- `LuaPlayer.open_map`, `zoom_to_world`, and `close_map` were removed; use `player.set_controller{type = defines.controllers.remote, surface = surface}` and `player.centered_on = entity`.
- `LuaRendering` methods return `LuaRenderObject` instances instead of integer IDs; update via `obj.text = ...`, check `obj.valid`, and clean up with `obj.destroy()`.
- `force.item_production_statistics` became `force.get_item_production_statistics(surface)` (aggregated per force, not per character).
- `LuaFlowStatistics.get_flow_count` uses category strings (`"input"`, `"output"`, `"storage"`) instead of booleans.
- `LuaSurface.request_path` updated its parameters and collision masks.

### 4. Spectator client version must match the server

To watch live inside Factorio with the native overlay, your desktop Factorio client must run the exact same Factorio 2.0 version (and have the same `agent_bridge` mod synced, which Factorio handles automatically on multiplayer join) as the server, with Space Age disabled. Pinning the Docker server tag to match your desktop client version prevents version-mismatch disconnects.

### 5. Spatial reasoning is the main LLM bottleneck

Existing research (Factorio Learning Environment and community MCP bots) shows that LLMs struggle most with collision boxes, belt and inserter orientation, and pipe connections. Exposing structured spatial queries (nearby entities, resource patch bounds, `can_place_entity` dry-run checks) alongside fair-play character actions prevents agents from burning turns getting stuck.

## Build vs. adopt comparison

| Option | Target Factorio version | Multi-agent + overlay ready | Pros | Cons |
| :--- | :--- | :--- | :--- | :--- |
| **Thin custom Lua mod + bridge broker + web dashboard (recommended)** | 2.0 base game from day 1 | Yes (native `agent_id` registry, `LuaRendering`/`LuaGui` overlay, unified WebSocket telemetry) | Minimal code, unified state for agents and UI, easy to document and replay, no 1.1 debt | Must build core character actions, overlay, and dashboard ourselves |
| **Factorio Learning Environment (FLE)** (`JackHopkins/factorio-learning-environment`) | Originally 1.1 (`1.1.110`), evolving toward newer builds | Multi-agent yes, custom live spectator overlay no | Rich benchmark tasks, paper-backed API design | Heavy research dependency tree, 1.1 heritage, harder to tailor for live spectator UX |
| **Community 2.0 MCP repos** (`linsyking/factorio-mcp`, `Tsyklop/factorio-llm-use`, `WidAmi/FactoMCP`) | 2.0 / 2.1 (mostly Space Age) | Mostly single-agent, limited dashboard | Useful design references for fair-play character actions and MCP schemas | Single-agent assumptions, Space Age defaults, external churn |

## Recommendation

Build a small, self-contained **Factorio 2.0 base-game companion mod** (handling agent bodies, actions, telemetry snapshots, and the native `LuaRendering` + `LuaGui` spectator overlay), paired with a **bridge broker** that exposes both an agent interface (MCP or API) and a **live browser observability dashboard** fed by one unified event stream. Run Factorio on a pinned **Docker headless server** (base game only via `mod-list.json`) so anyone can replay it headlessly or join from their Factorio 2.0 desktop client to watch live.

## Sources

- Factorio 2.0 Runtime API (`LuaRCON`, `LuaHelpers`, `LuaCommandProcessor`, `LuaSurface.request_path`, `LuaControl`, `LuaRendering`, `LuaGuiElement`, `LuaFlowStatistics`), verified via official Factorio documentation search.
- Factorio Learning Environment (`JackHopkins/factorio-learning-environment`) architecture overview.
- Community Factorio 2.0 MCP implementations (`linsyking/factorio-mcp`, `Tsyklop/factorio-llm-use`, `WidAmi/FactoMCP`, `OLDIN/factorio-mcp`).
- `factoriotools/factorio` Docker image documentation and Factorio 2.0 `mod-list.json` DLC-disabling workflow.
