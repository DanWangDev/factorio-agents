# Implementation plan

## Implementation plan

This plan turns the locked design choices into six small, verifiable delivery units (`PR-1` through `PR-6`). Each unit owns disjoint files where possible, ends with unit, live, and performance checks against a running Factorio 2.0 base-game server, and produces documentation so anyone can replay the project from a fresh clone.

### Locked decisions

| Decision | Choice | Why it fits |
| :--- | :--- | :--- |
| Gameplay rules | **Hybrid** (fair-play `character` entities for walking, tick-timed mining, crafting, and building, plus bounded wide map and resource inspection) | Preserves authentic Factorio mechanics and multi-agent division of labor without wasting LLM turns wandering blind in fog |
| Factorio runtime | **Docker headless Factorio 2.0 server** (`factoriotools/factorio`, base game only via `DLC_SPACE_AGE=false` and `mod-list.json`), with optional desktop Factorio 2.0 client join to spectate | Reproducible on any machine without a local Factorio install, while supporting 60 FPS live watching over LAN |
| Bridge and dashboard stack | **Python FastAPI** backend (`3.14` installed) + **TypeScript Vite** frontend (`Node v24.11` installed) | Matches local tooling, keeps async RCON, WebSockets, and MCP clean in Python, and gives fast hot-reload iteration for the dashboard |
| Agent interface | **Both** (clean core HTTP and Python API plus an **MCP server** wrapper) | Lets Claude, Gemini, or any MCP client play immediately while also supporting scripted bots and custom multi-agent orchestrators |

### What changes

The repository starts with documentation only. Completing `PR-1` through `PR-6` builds four decoupled subsystems:

```text
factorio/
	README.md
	.gitignore
	.gitattributes                # PR-1: enforce LF endings so Windows CRLF never corrupts rconpw/configs
	.env.example                  # PR-1: FACTORIO_VERSION, RCON_PASSWORD, BRIDGE_PORT, DASHBOARD_ORIGIN
	docker-compose.yml            # PR-1: root Compose file (platform: linux/amd64, 127.0.0.1:27015, DLC_SPACE_AGE=false)
	docs/
		investigation.md          # Explanation: Factorio 2.0 Lua API, overlay, telemetry
		plan.md                   # This phased delivery checklist and review record
		setup-server.md           # How-to: boot headless base-game server and join as spectator (PR-1)
		mcp-usage.md              # How-to: copy-paste configs for Claude Desktop, Cursor, Gemini CLI, HTTP MCP (PR-4)
		reference.md              # Reference: REST endpoints, MCP tool catalog, structured error codes (PR-4)
		run-agents.md             # Tutorial: run single and multi-agent games with overlay + dashboard (PR-6)
	server/                       # PR-1: entrypoint.sh, mods/mod-list.json, config/server-settings.json, config/map-gen-settings.json
	mod/agent_bridge/             # PR-2, PR-3, PR-6: Factorio 2.0 companion mod (RPC, overlay, actions, coordination)
	bridge/                       # PR-2, PR-3, PR-4, PR-6: Python FastAPI broker (requires-python >=3.11,<3.15), stdlib RCON, MCP
	dashboard/                    # PR-5, PR-6: TypeScript Vite browser observability UI (with /api and /ws dev proxy)
	examples/                     # PR-4: minimal ~30-line hello_bot.py custom agent example
	scripts/                      # PR-1..PR-6: dev.py (up/down/reset/doctor/reload-mod/test), probe_rcon.py, reset_world.py, verifiers
	runs/                         # Gitignored JSONL replay logs generated at runtime
```

### Target architecture

```text
+-------------------+   +-------------------+      +-------------------------------+
| MCP Client (LLM)  |   | Custom Bot / Loop |      | Browser Observability UI      |
+---------+---------+   +---------+---------+      |  dashboard/ (TypeScript Vite) |
          | MCP (stdio/HTTP)      | HTTP / Python  |  - Agent cards and live trace |
          v                       v                |  - Production & power charts  |
+-------------------+             |                |  - 2D map & paged replay      |
| MCP Server Wrapper|-------------+                |  - Pause / directive controls |
| (HTTP -> Broker)  |                              +---------------+---------------+
+-------------------+                                              ^
          | HTTP REST (single broker, never a 2nd RCON socket)     | WebSocket + HTTP
          v                                                        |
        +----------------------------------------------------------+
        |    Python FastAPI Bridge Broker (bridge/)                |
        |  - Single serialized stdlib asyncio TCP RCON client      |
        |  - Per-agent pause state, directive inbox, reservations  |------> runs/<run_id>.jsonl
        |  - 1 to 2 Hz telemetry poller + paged replay API         |        (replayable log)
        |  - Pushes short thought labels to game overlay           |
        +-------------------------+--------------------------------+
                                  | TCP RCON (port 27015, length-prefixed framing)
                                  v
+----------------------------------------------------------------------------------+
| Factorio 2.0 Headless Server (server/, Docker, base game only)                   |
|  - DLC_SPACE_AGE=false + /factorio/mods/mod-list.json                            |
|  - server-settings.json (auto_pause=false, require_user_verification=false, LAN) |
|  - map-gen-settings.json (pinned seed, peaceful_mode=true for deterministic CI)  |
|  - Companion Lua mod (mod/agent_bridge/ mounted at /factorio/mods/agent_bridge)  |
|    - storage.agents[agent_id] -> character entity, task, path, LuaRenderObjects  |
|    - commands.add_command("agent_rpc", ...) -> base64/single-line JSON RPC       |
|    - on_tick path walker, tick-timed miner, and action runner                    |
|    - on_entity_died cleanup of agent state, LuaRenderObjects, and GUI cameras    |
|    - Native overlay: LuaRendering + LuaGui HUD (set_controller + centered_on)    |
+-----------------------------------------+----------------------------------------+
                                          | UDP 34197 (LAN multiplayer)
                                          v
                        +-----------------------------------+
                        | Human Factorio 2.0 Desktop Client |
                        |  - Live 60 FPS world + overlays   |
                        |  - PiP bot cam & click-to-follow  |
                        +-----------------------------------+
```

### Core data shapes and execution contract

Defining these contracts first keeps the Lua mod, bridge broker, in-game overlay, MCP tools, and browser dashboard aligned without duplicate state models.

- **Agent record in Lua `storage.agents[agent_id]`.** Holds `agent_id`, `color` (assigned from a shared Okabe-Ito colorblind-safe palette: `#38BDF8`, `#F472B6`, `#FACC15`, `#A78BFA`, `#FB923C`, `#2DD4BF`), `entity` (`LuaEntity` of type `"character"`), `force_name`, `paused` (boolean), `active_task` (`{ task_id, kind = "idle" | "walking" | "mining" | "crafting", target, started_tick, eta_tick }`), `path_waypoints`, `thought_summary` (capped at 48 chars single line for world overlay), `stats` (`mined`, `crafted`, `placed` per-agent action counters), and `render_objects` (`LuaRenderObject` handles checked with `.valid` and cleaned up via `.destroy()`).
- **Spectator record in Lua `storage.spectators[player_index]`.** Tracks per-player GUI state (`sidebar_open`, `pip_agent_id`, `pip_zoom` in `{0.25, 0.5, 1.0}`, `follow_agent_id`) so multiple human spectators never clobber each other's camera or sidebar.
- **Entity ownership table in Lua `storage.entity_owners[unit_number]`.** Records `agent_id` for entities built via `place_entity` so multi-agent attribution works cleanly even when agents share the `"player"` force.
- **RPC framing over RCON (`/agent_rpc <payload>`).** Single-line JSON with escaped control characters (no raw newlines) or base64-encoded JSON if payload contains arbitrary LLM text. Entry guard `if not rcon then return end` rejects non-RCON chat calls; all Lua dispatch runs inside `pcall` with validate-all -> mutate -> respond discipline (explicit item refund on `create_entity == nil`) so errors return `{ "ok": false, "error": { "code": "LUA_RUNTIME_ERROR", "message": "..." } }`. Response prints via `rcon.print(helpers.table_to_json(resp))`. Our stdlib `asyncio` RCON client packs each frame in a single `writer.write(frame)` + `drain()`, uses monotonic `int32` request IDs (`1..2^31-1`), loops auth frames until `pkt_type == 2` (`id == -1` -> `RCON_AUTH_FAILED`), reads `readexactly(4)` with `10 <= size <= 4_194_304` -> `readexactly(size)` -> `b'\x00\x00'` trailer check (never sending empty Valve sentinel packets that Factorio rejects), serializes calls via a priority queue (`control > action > telemetry`), and atomically closes the socket (`_force_close()` with `suppress(OSError)` + 1s `wait_closed` timeout) on any `TimeoutError`/`CancelledError`/`OSError` inside the lock so unread bytes never poison subsequent frames. A central Pydantic `EmptyDictAsList` `BeforeValidator` in `models.py` coerces Lua's `helpers.table_to_json({})` (`{}`) to `[]` on all list fields. Typical tool responses are capped under `2 KB`.
- **Lua lifecycle and determinism rules.** All mutable mod state lives in `storage` (forbidding mutable file-local caches that cause multiplayer desync). An idempotent `ensure_storage()` runs in both `on_init` and `on_configuration_changed`. Every `LuaEntity` and `LuaRenderObject` access checks `.valid`; `on_tick` iterates agents in sorted `agent_id` order; `storage.entity_owners[unit_number]` is pruned on `on_entity_died`, `on_player_mined_entity`, `on_robot_mined_entity`, and `on_script_raised_destroy`; `storage.tracked_poles[unit_number]` is maintained via build/destroy events and deduplicated by `pole.electric_network_id` to aggregate disjoint grids without 2 Hz full-surface scans.
- **Cross-layer state authority and WebSocket isolation.** Lua `storage` is authoritative for agent existence and `paused`. On broker startup and after every RCON reconnect, `reconcile_from_lua()` hydrates bridge agent/pause state from `list_agents` and clears orphaned Lua reservation overlays. `POST /api/agents/{id}/pause` calls Lua `set_agent_paused` first and commits bridge state only on success. `RunLogger` guards JSONL writes and `rotate()` with an `asyncio.Lock` (atomic `\n`-terminated line flush). Each WebSocket client runs a dedicated writer task backed by a bounded `asyncio.Queue(maxsize=64)` with a 5s send timeout (dropping oldest `telemetry` frames or closing slow consumers with code `1008`).
- **RPC request.** `{ "req_id": "...", "agent_id": "eng-1", "action": "...", "params": { ... } }`.
- **RPC response and self-correcting error envelope.** `{ "req_id": "...", "tick": 12345, "ok": true, "data": { ... }, "error": null }`. Failed actions return `{ "code": "...", "message": "...", "details": { ... }, "hint": "..." }` (for example, `OUT_OF_REACH` returns `distance`, `max_reach`, and `"Call move_to within 10 tiles first"`; `COLLISION` returns blocking entity name/position and `nearest_valid_position`; `MISSING_ITEM` lists exact missing counts) so LLMs self-correct in one turn.
- **Direction & entity targeting abstraction (AX).** All API/SDK/MCP placement and rotation actions accept string directions (`"north" | "east" | "south" | "west"`) translated inside Lua to Factorio 2.0's 16-way `defines.direction.*` enum (preventing 1.1 vs. 2.0 numeric direction errors). `scan_resources` returns contiguous resource patches (`resource`, `center`, `nearest_tile`, `distance`, `tile_count`, `total_amount`, `bounds`), and `scan_entities` includes `unit_number` so `insert_items`, `take_items`, `rotate_entity`, and `inspect_entity` target entities unambiguously by `unit_number` or `(x, y)`. Every action tool accepts an optional `thought` string (`<= 48` chars) to update the in-game overlay without an extra turn.
- **Async-action vs. tick execution contract.** Factorio executes `/agent_rpc` synchronously inside one 16.67 ms tick. Multi-tick actions (`move_to`, `mine_nearest`, `craft_item`) start a non-blocking task in Lua and return `{ "task_id": "...", "status": "running", "eta_ticks": N }` immediately. The Python SDK and MCP server default to `await_completion=True` with `timeout_s=20` (polling `get_task_status` asynchronously without blocking other agents or pause/cancel); if a long task exceeds `timeout_s`, it returns a non-error progress response (`status: "running"`, `progress`, `position`, `eta_ticks`, `hint`) instead of throwing a hard timeout error, paired with `cancel_task` and `wait_ticks`.
- **Pause and directive contract.** `POST /api/agents/{id}/pause` sets `paused = true` in both the bridge (rejecting new agent action RPCs with `AGENT_PAUSED`) and Lua (halting `on_tick` timers for that agent). `POST /api/agents/{id}/directive` appends an operator note (optional `pause: true` for atomic Send and Pause) into the agent's bridge inbox with explicit states (`queued` -> `acknowledged` | `failed`), surfaced in `get_state` and every tool response until the agent calls `POST /api/agents/{id}/directives/{directive_id}/ack` (`acknowledge_directive` tool with `status = "acknowledged" | "failed"` and optional `note`).
- **Unified telemetry snapshot (1 to 2 Hz, non-overlapping sleep loop).** Tick, simulation tick rate, `overlay_enabled` (boolean), all agent summaries (position, color, health, paused flag, active task + progress, `path_waypoints` / destination target, inventory counts, crafting queue, per-agent action counters, unacknowledged directive count), spatial landmarks (recent `entity_placed` and `resource_patch_discovered` coordinates capped at 500 entries so `LiveMapCanvas` renders real factory context on Y-down coordinates), force per-surface item production and consumption rates (`LuaForce.get_item_production_statistics(surface)`), electric grid production and consumption aggregated across all distinct `electric_network_id`s from `storage.tracked_poles` (zeroed cleanly when no electric poles exist yet; accumulator energy tracked separately if accumulators are built), and active research progress.
- **Event envelope (JSONL log and WebSocket stream).** `{ "seq": 42, "ts_ms": 1735400000000, "tick": 12345, "kind": "telemetry" | "agent_action" | "agent_thought" | "control" | "error" | "map_landmark", "agent_id": "...", "payload": { ... } }`.
- **Single-source-of-truth action registry & frozen REST/WS contract (landed in `PR-2`).** Pydantic action definitions in `bridge/src/factorio_bridge/actions.py` drive FastAPI validation, SDK typing (`FactorioAgentClient` + `SyncFactorioAgentClient` returning scoped `AgentHandle`), `FastMCP` tool registration, and `docs/reference.md`. Endpoints:
  - `GET /api/health` (reports bridge status, RCON status, active mods, and Factorio version separately)
  - `POST /api/reset` (called by `scripts/reset_world.py` to clear stale pause/directive/reservation state and rotate to a fresh `runs/<run_id>.jsonl` after a world wipe)
  - `GET /api/agents`, `POST /api/agents`, `DELETE /api/agents/{id}`, `GET /api/agents/{id}/state`
  - `POST /api/agents/{id}/actions/{action}` (generic validated dispatch used by `sdk.py` and `mcp_server.py`)
  - `POST /api/agents/{id}/pause`, `POST /api/agents/{id}/resume`, `POST /api/agents/{id}/directive`, `POST /api/agents/{id}/directives/{directive_id}/ack`
  - `POST /api/overlay` (idempotent `{ "enabled": true | false }`, toggles world-space `LuaRendering` only while keeping `LuaGui` controls accessible; returns `{ "enabled": bool }`)
  - `GET /api/runs`, `GET /api/runs/{run_id}/index` (tick range, duration, agent list, discrete event marker timestamps; `run_id` validated against `^[A-Za-z0-9_-]{1,64}$`), `GET /api/runs/{run_id}/events?after_seq=0&limit=500&stride=1` (monotonic `seq` cursor pagination returning `{ events, next_seq, has_more }` via sparse byte-offset index, skipping incomplete trailing lines on active runs; `stride` downsamples `telemetry` snapshots only while preserving all discrete events)
  - `WS /ws/events` (plus FastAPI `CORSMiddleware` configured via `DASHBOARD_ORIGIN` and Vite `/api` + `/ws` dev proxy)

### UI and overlay design specification

- **Native Factorio 2.0 overlay (`mod/agent_bridge/overlay.lua`).**
  - Toggle chip anchored in `mod_gui.get_button_flow(player)` (`Agents: N`, collapsed by default when `N = 0`). Collapsible sidebar in `player.gui.left` capped at `280px` wide by `680px` tall (zero textboxes inside `LuaGui` so `WASD`, `M`, `E`, and `Esc` keys stay free; optional `Shift+O` custom-input toggles world overlays).
  - Roster separates **PiP** (click row pins bot to bottom `256x192` `camera` widget updated at 10 to 15 Hz with `0.25 / 0.5 / 1.0` zoom buttons) from **Follow** (click `[Follow]` switches main viewport to `defines.controllers.remote` with `centered_on = entity` and shows an `"Exit Follow"` banner).
  - On `on_entity_died` or `despawn_agent`, clear `centered_on = nil` with a flyout notice and replace any dead PiP frame with a `"Target offline"` placeholder.
  - World-space `LuaRendering` labels sit on a dark translucent backing box (`rgba(16, 18, 22, 0.80)`) with a 2px agent-color left bar, `scale_with_zoom = false`, 48-char thought truncation (hidden after 15s idle), and vertical staggering when agents are within 4 tiles.
- **Browser observability dashboard (`dashboard/`).**
  - Visual system: Factorio Industrial Dark (`#141619` canvas, `#1D2026` panels, `#2A2F38` 1px borders, `#E89B2D` amber accent, tabular monospace numerals, shared Okabe-Ito agent palette with text callsign redundancy).
  - Layout: fixed `48px` **Top Command Bar** (`LIVE/REPLAY` mode pill + run picker, 4-state connection badge `LIVE` / `STALE` / `FACTORIO OFFLINE` / `BRIDGE DISCONNECTED`, Tick/UPS/Research strip, global `Pause All` / `Resume All` and idempotent `Overlay` switch) over a **3-Region Workspace** (Wide `>= 1280px`: `LiveMapCanvas` hero + docked bottom Tabbed Analytics Dock for `TelemetryCharts` and PR-6 `AgentComparison` on left ~65%, `AgentRoster` right rail ~35%; Compact `< 1280px`: single-column/tabbed split for half-screen side-by-side play with no horizontal scroll down to `640px`).
  - Strict **Live vs. Replay isolation**: Replay mode switches the top bar to a read-only banner (`Return to Live` button), locks all mutation controls, preserves last frame during chunk fetch, and renders discrete event markers on the scrubber (`Play/Pause`, `1x/2x/5x/10x`, `Prev/Next Event`).
  - **Progressive disclosure & control safety**: Agent cards show L1 (swatch, callsign, state badge, health, quick Pause/Resume), L2 (2-line thought + directive queue pill `Queued` / `Acknowledged` / `Failed`), and expandable L3 (coords, top-8 inventory, crafting queue, last 10 events, per-agent directive input with `"Send & Pause"`). Cross-panel `selectedAgentId` syncs Map, Roster, and Comparison. Global hotkeys (`Space`, arrows, `1-9`, `f`, `/`, `Esc`) are suppressed when inputs have focus.
  - **Charts & Map defaults**: `TelemetryCharts` plots Top 5 items by recent rate + searchable item filter, `1m / 5m / 15m / All` window, and empty `"No electric network detected yet"` state when no grid exists. `LiveMapCanvas` uses Y-down coordinates, 32x32 chunk grid, `(0,0)` crosshair, wheel-zoom-to-cursor, drag-pan, 60-step agent trails, active path vectors, spatial landmarks, and `Fit All` / `Lock Selected` toggles.

### Delivery order and dependency graph

Landing order: `PR-1` -> `PR-2` -> (`PR-3` and `PR-5` in parallel after `PR-2`) -> `PR-4` -> `PR-6`.

```text
PR-1 (Headless 2.0 base server + deterministic seed + RCON probe)
  |
  v
PR-2 (Lua mod core + native overlay + FastAPI broker + REST/WS contract + mock replay fixture)
  |
  +-----------------------------------------+
  |                                         |
  v                                         v
PR-3 (Hybrid fair-play actions +        PR-5 (TypeScript Vite observability
      wide map inspection + bot check)        dashboard + paged JSONL replay)
  |                                         |
  v                                         |
PR-4 (Core SDK + MCP server wrapper +       |
      real-LLM smoke validation)            |
  |                                         |
  +--------------------+--------------------+
                       |
                       v
                PR-6 (Multi-agent coordination + end-to-end replay guide)
```

- **Disjoint ownership for parallel work.** Once `PR-2` lands the frozen REST/WebSocket contract and a mock multi-agent replay fixture, `PR-3` touches `mod/agent_bridge/` (`actions.lua`, `pathing.lua`, `scan.lua`, `control.lua`) and `bridge/src/factorio_bridge/` (`actions.py`, `app.py`), while `PR-5` touches only `dashboard/`. They run in parallel with zero file overlap.
- **Interaction review gates.** `PR-2` (in-game `LuaRendering` + `LuaGui` overlay), `PR-4` (MCP tool schema and real-LLM trace review), and `PR-5` (browser dashboard UX) wait for your review before merging.

---

### PR-1: Reproducible Factorio 2.0 base-game server

- [ ] **Depends on.** None (branches from initial repo commit).
- [ ] **Files.** `.gitignore`, `.gitattributes`, `.env.example`, `docker-compose.yml`, `server/entrypoint.sh`, `server/mods/mod-list.json`, `server/config/server-settings.json`, `server/config/map-gen-settings.json`, `scripts/probe_rcon.py`, `scripts/reset_world.py`, `scripts/dev.py`, `bridge/tests/test_server_config.py`, `docs/setup-server.md`, `README.md` (initial Quickstart).
- [ ] **The one change.** Package a root `docker-compose.yml` for Factorio 2.0 base game (`platform: linux/amd64` for Apple Silicon parity, `factoriotools/factorio:${FACTORIO_VERSION}` pinned in `.env.example`, `DLC_SPACE_AGE=false`, `127.0.0.1:27015:27015` localhost-only RCON + `34197:34197/udp` LAN, Docker named volume for `/factorio`). Mount git-tracked `./server` and `./mod/agent_bridge` read-only outside `/factorio` (`/repo/server:ro`, `/repo/mod/agent_bridge:ro`) with a small `server/entrypoint.sh` wrapper (running before `exec /docker-entrypoint.sh`) that copies configs and mods into `/factorio/` and writes `printf '%s' "$RCON_PASSWORD" > /factorio/config/rconpw` (failing fast if unset, zero host UID `845` `chown` corruption). Include `server/mods/mod-list.json`, `server/config/server-settings.json` (`auto_pause: false`, `require_user_verification: false`, LAN visibility), `server/config/map-gen-settings.json` (fixed seed, `peaceful_mode: true`), `.gitattributes` (LF enforcement), stdlib `scripts/probe_rcon.py` (reading root `.env` and handling Factorio's first-`/sc` achievement warning retry), `scripts/reset_world.py` (explicit stop -> ephemeral save wipe inside named volume -> up -> RCON ready wait -> `POST /api/reset`), and initial `scripts/dev.py`.
- [ ] **Result you see.** Running `python scripts/dev.py up` (or `docker compose up -d`) boots a clean vanilla Factorio 2.0 world on UDP `34197` and localhost RCON `127.0.0.1:27015` with ticking active at 60 UPS on Windows, Linux, and Apple Silicon macOS.
- [ ] **Unit check.** `pytest bridge/tests/test_server_config.py` validates `docker-compose.yml` (`platform: linux/amd64`, `127.0.0.1:27015`, `DLC_SPACE_AGE=false`), `mod-list.json`, `server-settings.json`, and `map-gen-settings.json`.
- [ ] **Live check.** Start the container and run `python scripts/probe_rcon.py`. Pass predicate: `game.active_mods` contains `base` and none of `space-age`, `quality`, or `elevated-rails`, and two `game.tick` readings 1 second apart advance by at least 30 ticks.
- [ ] **Perf check.** Measure 20 sequential RCON round trips with `scripts/probe_rcon.py`. Record median and p95 latency as the baseline; fail if p95 exceeds 100 ms on localhost.

### PR-2: Companion mod core, native overlay, and bridge event bus

- [ ] **Depends on.** `PR-1`.
- [ ] **Files.** `docker-compose.yml` (wire `mod/agent_bridge` cleanly without host UID `845` `chown` corruption), `server/mods/mod-list.json` (enable `agent_bridge`), `mod/agent_bridge/info.json`, `mod/agent_bridge/control.lua`, `mod/agent_bridge/overlay.lua`, `mod/agent_bridge/telemetry.lua`, `bridge/pyproject.toml` (`requires-python = ">=3.11,<3.15"`, `[project.scripts]` for `factorio-bridge` and `factorio-mcp`), `bridge/uv.lock`, `bridge/src/factorio_bridge/rcon_client.py`, `bridge/src/factorio_bridge/broker.py`, `bridge/src/factorio_bridge/models.py`, `bridge/src/factorio_bridge/app.py`, `bridge/tests/test_broker.py`, `bridge/tests/fixtures/sample_run.jsonl`, `scripts/verify_pr2.py`, `scripts/dev.py` (add `reload-mod` and full `doctor` checks), `README.md`.
- [ ] **The one change.** Implement `pcall`-wrapped `/agent_rpc`, agent lifecycle (`spawn_agent` with `starter_kit = "freeplay" | "empty"`, `despawn_agent`, `list_agents`, `get_state`, `set_agent_thought`, `set_agent_paused`, `get_telemetry`, `set_overlay_enabled`), `on_entity_died` cleanup, native `LuaRendering` (`LuaRenderObject` handles) + `LuaGui` spectator sidebar (`storage.spectators`, `mod_gui` chip, `256x192` PiP, `set_controller` + `centered_on`), and the FastAPI single-writer broker (`asyncio` stdlib RCON client with >4 KB framing + `RCON_UNREACHABLE`/`RCON_AUTH_FAILED`/`MOD_NOT_LOADED`/`DLC_ACTIVE` diagnostics, `CORSMiddleware`, `POST /api/reset`, pause/directive/ack endpoints, idempotent `POST /api/overlay`, 1 to 2 Hz telemetry loop, WebSocket broadcast, JSONL logging, `/api/runs/{id}/index`, telemetry-only-downsampled `/api/runs/{id}/events`, and a multi-agent sample replay fixture for `PR-5`).
- [ ] **Result you see.** Running `python scripts/dev.py doctor` reports all green checks; spawning `eng-1` and `eng-2` creates two engineers with color-coded floating labels and a collapsible spectator sidebar in Factorio, while `ws://127.0.0.1:8000/ws/events` streams live telemetry JSON and writes `runs/<run_id>.jsonl`.
- [ ] **Unit check.** `pytest -m unit` verifies stdlib RCON packet assembly (including single >4096-byte packets split across arbitrary TCP chunks, auth packet count handling, mid-read timeout socket reset, and no empty sentinel), `EmptyDictAsList` coercion for Lua `{}`, priority queue ordering (`control > action > telemetry`), pause/directive/ack state transitions, Lua-first pause write ordering, `POST /api/reset` atomic `RunLogger` rotation, `run_id` traversal rejection, `after_seq` cursor paging on actively-appending JSONL, and bounded WS slow-consumer eviction.
- [ ] **Live check.** Run `python scripts/verify_pr2.py` against the Docker server. Pass predicate: confirms `agent_bridge` in `game.active_mods`, spawns `eng-1` and `eng-2` with distinct `unit_number` values, updates thought labels, confirms `LuaRenderObject.valid` is `true`, verifies fresh-save `get_telemetry` returns valid zeroed production/power schema AND after a fixture places a burner + pole returns non-empty flow structures, toggles pause/directive/ack/overlay via REST, tests `on_entity_died` cleanup (killing a test agent destroys `LuaRenderObject`s and removes it from `list_agents`), verifies `scripts/dev.py reload-mod` persistence (`on_configuration_changed` + `reconcile_from_lua()`), and confirms matching lines in `runs/<run_id>.jsonl`.
- [ ] **Perf check.** Run the 2 Hz telemetry poller for 60 seconds with 4 spawned agents. Measure ticks/sec vs `PR-1` baseline and telemetry RPC p95 latency; fail if tick rate drops below 58 ticks/sec or telemetry RPC p95 exceeds 150 ms.
- [ ] **Operator review gate.** Review the automated overlay/GUI verification output (and optionally join from desktop Factorio if installed locally to inspect the in-game overlay and PiP camera).

### PR-3: Hybrid fair-play character actions and wide map inspection

- [ ] **Depends on.** `PR-2`.
- [ ] **Files.** `mod/agent_bridge/actions.lua`, `mod/agent_bridge/pathing.lua`, `mod/agent_bridge/scan.lua`, `mod/agent_bridge/control.lua`, `bridge/src/factorio_bridge/actions.py` (single-source-of-truth Pydantic action registry), `bridge/src/factorio_bridge/app.py`, `bridge/tests/test_actions.py`, `scripts/verify_pr3_bot.py`.
- [ ] **The one change.** Implement non-blocking fair-play character actions and hybrid inspection backed by one Pydantic action registry (`actions.py`), string directions (`"north"|"east"|"south"|"west"` mapped to Factorio 2.0 16-way `defines.direction.*`), `unit_number` entity targeting, clustered `scan_resources` patches, optional `thought` parameter, and self-correcting error envelopes (`code`, `message`, `details`, `hint`): `move_to` (with `storage.path_requests[request_id]` `{agent_id, task_id, retries}` correlation, `try_again_later` 3x retry with 15-tick backoff, `character.prototype.collision_box`/`collision_mask` + `entity_to_ignore = character`, and `rendering.draw_line` path overlay), tick-timed `mine_nearest` (rejecting `required_fluid ~= nil`, re-checking `valid` + `can_reach_entity` against `mining_time`, handling `mine_entity(target, false) == false` as `INVENTORY_FULL`), `craft_item` (probing playerless `begin_crafting` first with script-crafting fallback if headless `crafting_queue` stalls), `place_entity` (resolving `prototypes.entity[name].items_to_place_this`, `build_check_type.manual`, `raise_built = true`, and item refund on `nil`), `rotate_entity`, `pick_up_entity`, `insert_items`, `take_items`, `set_recipe`, `set_research`, `cancel_task`, `get_task_status`, `wait_ticks`, `inspect_entity`, `get_recipes`, `get_technologies`, `check_placement`, `scan_resources`, and `scan_entities`.
- [ ] **Result you see.** A bot visibly walks around trees and rocks along a dashed path line, mines coal and iron over real mining time, crafts and places a burner mining drill feeding a stone furnace, and produces iron plates with zero cheated items.
- [ ] **Unit check.** `pytest -m unit bridge/tests/test_actions.py` verifies async task lifecycle (`running` -> `completed` / `cancelled` / `timeout` progress response), `await_completion` immediate interruption when an agent is paused (`AGENT_PAUSED`), string-direction validation, self-correcting error envelopes, `EmptyDictAsList` on empty scan results, and response payload caps (`<= 2 KB` typical).
- [ ] **Live check.** Reset world with `scripts/reset_world.py` (pinned seed, peaceful mode) and run `python scripts/verify_pr3_bot.py`. Pass predicate: starting with `starter_kit = "freeplay"`, the scripted bot produces at least 10 `iron-plate` verified by `force.get_item_production_statistics("nauvis").get_input_count("iron-plate") >= 10` without spawning items.
- [ ] **Perf check.** Run 4 agents walking continuously along `request_path` routes for 60 seconds. Measure ticks/sec vs `PR-2` baseline; fail if tick rate drops below 55 ticks/sec or path requests fail to resolve within 2 seconds.

### PR-4: Core Python SDK, MCP server wrapper, and real-LLM smoke validation

- [ ] **Depends on.** `PR-3`.
- [ ] **Files.** `bridge/src/factorio_bridge/sdk.py`, `bridge/src/factorio_bridge/mcp_server.py`, `bridge/tests/test_mcp.py`, `examples/hello_bot.py`, `scripts/verify_pr4_mcp.py`, `scripts/verify_pr4_llm_smoke.py`, `docs/mcp-usage.md`, `docs/reference.md`, `README.md`.
- [ ] **The one change.** Expose all actions from the `actions.py` registry through both async/sync Python SDKs (`FactorioAgentClient` / `SyncFactorioAgentClient` returning scoped `AgentHandle`) and a `FastMCP` server (`factorio-mcp`, `stdio` + streamable HTTP, HTTP-only to broker, clean startup even when broker/Factorio is offline with actionable error hints, default session-bound `agent_id` via `FACTORIO_AGENT_ID` or `spawn_agent`, gameplay-only toolset by default with `--expose-admin-tools` opt-in, `acknowledge_directive` tool, `factorio://guide` MCP resource, compact `< 2 KB` replies, and automatic `thought` mirroring). Add `examples/hello_bot.py` (~30 lines), copy-pasteable configs for Claude Desktop / Cursor / Gemini CLI in `docs/mcp-usage.md`, `docs/reference.md`, and optional-extra (`bridge[llm]`) multi-provider `scripts/verify_pr4_llm_smoke.py`.
- [ ] **Result you see.** A new developer runs `python examples/hello_bot.py` or pastes the MCP snippet into Claude Desktop, Cursor, or Gemini CLI and watches an agent scan, walk, and mine iron within 5 minutes of cloning.
- [ ] **Unit check.** `pytest -m unit bridge/tests/test_mcp.py` verifies registry-driven MCP tool schemas, admin-tool gating, offline-broker startup resilience, session `agent_id` defaulting, payload size bounds, and automatic thought mirroring.
- [ ] **Live check.** Run `python scripts/verify_pr4_mcp.py` over `stdio` MCP against the live broker and server (pass predicate: spawns `mcp-1`, scans clustered iron patch, walks within reach, mines at least 5 `iron-ore`, and acknowledges a test directive). Run `scripts/verify_pr4_llm_smoke.py` when an LLM API key is set (skips cleanly with instructions when unset) to document real-LLM spatial traces.
- [ ] **Perf check.** Measure median response byte size across all MCP tools (fail if typical response exceeds `2 KB`) and end-to-end MCP-to-broker overhead vs `PR-2` baseline (fail if p95 adds more than 50 ms).
- [ ] **Operator review gate.** Review the MCP tool schemas, payload sizes, and real-LLM smoke trace before scaling to multi-agent in `PR-6`.

### PR-5: TypeScript Vite browser observability dashboard

- [ ] **Depends on.** `PR-2` (runs in parallel with `PR-3` and `PR-4` using `PR-2`'s frozen REST/WebSocket contract and `sample_run.jsonl` fixture).
- [ ] **Files.** `dashboard/package.json`, `dashboard/package-lock.json`, `dashboard/tsconfig.json`, `dashboard/vite.config.ts` (with `/api` and `/ws` proxy to `127.0.0.1:8000`), `dashboard/src/App.tsx`, `dashboard/src/types/events.ts`, `dashboard/src/components/AgentRoster.tsx`, `dashboard/src/components/TelemetryCharts.tsx`, `dashboard/src/components/LiveMapCanvas.tsx`, `dashboard/src/components/ControlBar.tsx`, `dashboard/src/hooks/useEventStream.ts`, `dashboard/tests/replay.test.ts`, `README.md`.
- [ ] **The one change.** Build the browser observability dashboard following the Top Command Bar + 3-Region Workspace spec (with the tabbed Analytics Dock ready for PR-6's `AgentComparison`), connected via Vite dev proxy to `/ws/events`, `/api/runs/{id}/index`, and telemetry-only-downsampled `/api/runs/{id}/events`, enforcing strict Live vs. Replay mode isolation, 4-state connection health, cross-panel `selectedAgentId` sync, per-agent pause/directive safety (`Send & Pause`), compact `< 1280px` split-screen layout, and keyboard focus guards.
- [ ] **Result you see.** Opening `http://localhost:5173` displays live updating bot cards, items/min and power graphs, bot positions on the 2D canvas, and lets you load any `runs/*.jsonl` run via `/api/runs` to scrub through past games even when Factorio is offline.
- [ ] **Unit check.** `npm test` (Vitest) verifies event envelope parsing, paged replay state reconstruction, empty/disconnected/error UI states, and WebSocket reconnect backoff.
- [ ] **Live check.** Start the bridge and Vite dev server against the live Factorio server with 2 spawned agents (plus the sample replay fixture), run a headless browser check verifying WebSocket connects with zero console errors, click pause on `eng-1` and send a test directive, and assert the bridge reports `eng-1` paused and directive queued.
- [ ] **Perf check.** Serve a 10,000-event JSONL fixture through `/api/runs/{id}/events` with server-side paging and downsampling (`stride`), scrub across timestamps in the browser; fail if page parse exceeds 200 ms or canvas redraw drops below 30 FPS.
- [ ] **Operator review gate.** Inspect the live dashboard layout and confirm the panels give clear observability without clutter.

### PR-6: Multi-agent coordination and full replay documentation

- [ ] **Depends on.** `PR-4` and `PR-5`.
- [ ] **Files.** `mod/agent_bridge/coordination.lua`, `bridge/src/factorio_bridge/reservations.py`, `bridge/tests/test_reservations.py`, `dashboard/src/components/AgentComparison.tsx`, `scripts/verify_pr6_multiagent.py`, `docs/run-agents.md`, `README.md`.
- [ ] **The one change.** Add multi-agent coordination (`say` chat broadcasts, `LuaForce.add_chart_tag` map markers, bridge-level zone and task reservations with advisory conflict warnings, optional `strict: true` lock mode, and 120-second heartbeat TTL auto-release rendered as colored rectangles on the Factorio overlay), add per-agent action and attributed-entity comparison (`storage.agents[id].stats` + `storage.entity_owners`) to the dashboard, and write `docs/run-agents.md`.
- [ ] **Result you see.** Two agents split work concurrently (`eng-1` builds iron smelting and `eng-2` builds copper smelting), their claimed zones appear as colored boxes in Factorio and on the dashboard map, and a fresh user can replay the whole stack in under 5 minutes by following `docs/run-agents.md`.
- [ ] **Unit check.** `pytest -m unit bridge/tests/test_reservations.py` verifies overlapping zone reservation detection, strict-mode rejection, and automatic TTL release when an agent heartbeat expires.
- [ ] **Live check.** Reset world with `scripts/reset_world.py` and run `python scripts/verify_pr6_multiagent.py` (spawning `eng-1` with `starter_kit = "freeplay"` and `eng-2` with `starter_kit = "freeplay"` for symmetric multi-agent bootstrapping, documented in `docs/run-agents.md`). Pass predicate: `eng-1` and `eng-2` run concurrently, produce at least 10 `iron-plate` and 10 `copper-plate` verified via `LuaFlowStatistics`, emit zero overlapping reservation conflicts, record distinct per-agent build/mine attribution counters, and leave a replayable JSONL log that loads cleanly in the dashboard.
- [ ] **Perf check.** Run 2 concurrent scripted agents plus the 2 Hz telemetry poller and an open dashboard browser for 120 seconds. Measure Factorio tick rate and bridge process RSS; fail if tick rate drops below 55 ticks/sec or bridge RSS grows by more than 20 MB over the 120-second window.

### What stays unproven until execution starts

- **Local Docker Desktop daemon.** `docker info` failed inside the sandboxed shell with access denied on `npipe:////./pipe/docker_engine`. We will verify Docker container startup outside the sandbox at the start of `PR-1`.
- **Your desktop Factorio 2.0 exact version.** If you plan to join from your desktop Factorio client, we will pin `FACTORIO_VERSION` in `.env` / `docker-compose.yml` to that exact `2.0.x` patch version so client and server versions match.
- **Playerless `character` tick progression (`begin_crafting` & `walking_state`), Factorio 2.0 `request_path` collision mask, and `LuaGui` camera death cleanup.** Verified via live probes against the real `factoriotools/factorio` container in `PR-2` and `PR-3` (with explicit script-crafting fallback specified in `PR-3` if detached `crafting_queue` stalls).
- **Python `3.14` Windows native wheel availability (`pydantic-core`, `uvicorn`, `mcp`).** Verified during `uv sync` at the start of `PR-2`; if any wheel lacks `cp314-win_amd64`, pin `.python-version` to `3.13` within `requires-python = ">=3.11,<3.15"`.

---

## Review record

<!-- autoplan-accepted:ceo -->
- PR-1 configures `DLC_SPACE_AGE=false`, `auto_pause: false`, `require_user_verification: false`, `visibility: {public: false, lan: true}`, pinned `map-gen-settings.json` with fixed seed and `peaceful_mode: true`, `/factorio/mods` mount for `agent_bridge`, `scripts/reset_world.py`, and active_mods predicate allowing `base` (PR-1) or `base` + `agent_bridge` (PR-2+).
- Core data shapes specify non-blocking Lua multi-tick tasks (`task_id`, `status`, `eta_ticks`), `cancel_task`/`get_task_status`/`wait_ticks`, Python SDK/MCP `await_completion` with timeout, single-line escaped JSON or base64 `/agent_rpc` framing, stdlib `asyncio` length-prefixed RCON client handling >4 KB payloads, and `< 2 KB` typical tool responses.
- Lua 2.0 APIs corrected to `LuaRenderObject` (`.valid`, `.text`, `.destroy()`) and `player.set_controller{type = defines.controllers.remote}` + `player.centered_on = entity` (replacing removed `open_map`).
- Fair-play character rules specify `starter_kit = "freeplay" | "empty"` on `spawn_agent`, tick-timed mining gated by `can_reach_entity` and `mining_time`, per-step collision checks and stuck-repathing on `request_path` movement, and `on_entity_died` cleanup.
- PR-2 freezes the complete FastAPI REST + WebSocket contract (including pause, resume, directive inbox, overlay toggle, and server-side paged `/api/runs/{id}/events`) plus a sample replay fixture so PR-5 genuinely runs in parallel with PR-3; PR-2 live check verifies both fresh-save empty schema and fixture-populated flow statistics; desktop client join is optional visual review rather than an unrunnable CI blocker.
- PR-3 adds essential gameplay tools (`rotate_entity`, `inspect_entity`, `get_recipes`, `get_technologies`, `cancel_task`) and bounded chunk charting on `scan_*`; PR-4 adds a real-LLM smoke validation runner (`scripts/verify_pr4_llm_smoke.py`) and enforces HTTP-only broker wiring from `mcp_server.py`.
- PR-6 tracks per-agent attribution via `storage.agents[id].stats` and `storage.entity_owners[unit_number]`, defines zone reservations as advisory with optional `strict: true` lock and 120s TTL expiry, and bounds bridge RSS growth to `< 20 MB` over 120 seconds.
<!-- /autoplan-accepted:ceo -->

### Phase 1: CEO Review (Mode: SELECTIVE EXPANSION)

#### Step 0 summary

- **0A. Premise challenge.** The core premise (structured Lua API over RCON instead of pixel-clicking) is strong and validated. Three unstated operational premises failed under review and were fixed: Factorio headless servers pause when empty (`auto_pause: true`), Factorio 2.0 Docker images enable Space Age unless `DLC_SPACE_AGE=false`, and real-time 60 UPS ticks cannot synchronize with multi-second LLM calls without an explicit non-blocking task contract. Three higher-level strategic challenges (dual UI scope, continuous real-time vs tick-stepped mode, and atomic tools vs spatial macros) affect the user's settled choices and are queued as **User Challenges** for the Phase 4 Final Approval Gate.
- **0B. Existing code leverage.** The repository is greenfield (docs only). Existing external projects (`JackHopkins/factorio-learning-environment`, `linsyking/factorio-mcp`, `Tsyklop/factorio-llm-use`, `WidAmi/FactoMCP`) remain design references for Factorio 2.0 tool ergonomics without importing 1.1 or single-agent dependencies. Python 3.14 stdlib `asyncio` + `struct` replaces unmaintained PyPI RCON libraries.
- **0C. Dream state delta.**
```text
CURRENT STATE                     THIS PLAN (PR-1..PR-6)                    12-MONTH IDEAL
Empty repo + Factorio 2.0 docs -> Reproducible 2.0 base-game Docker      -> Multi-agent benchmark & live
                                  server, fair-play + hybrid Lua mod,       spectator arena with spatial
                                  native overlay, FastAPI/MCP broker,       blueprints, tick-stepped
                                  Vite dashboard, 2-agent smelting run      evals, and rocket-launch runs
```
- **0I. Temporal interrogation.**
  - **Hour 1 (PR-1 foundations, human ~1d / CC ~20m).** Docker daemon access outside sandbox, `DLC_SPACE_AGE=false`, `auto_pause: false`, Windows-to-Linux bind mount permissions (`UID 845`), and pinned `map-gen-settings.json` seed.
  - **Hour 2 to 3 (PR-2/PR-3 core logic, human ~4d / CC ~1.5h).** Multi-packet >4 KB TCP RCON framing, non-blocking `on_tick` task runner (`move_to`, tick-timed `mine_nearest`), Factorio 2.0 `LuaRenderObject` and `remote` controller APIs.
  - **Hour 4 to 5 (PR-4/PR-5 integration, human ~4d / CC ~1.5h).** MCP `stdio` talking over HTTP to FastAPI broker, real-LLM spatial/orientation failure traces, paged replay scrubbing for large JSONL logs.
  - **Hour 6+ (PR-6 multi-agent + polish, human ~2d / CC ~45m).** Concurrent reservation TTL expiry, per-agent entity ownership attribution, and clean fresh-clone replay docs.

#### CEO Dual Voices consensus table

Note: Codex CLI outside review is unavailable in this environment (`~/.claude/skills/gstack/bin/gstack-codex-probe` is outside the sandbox). Per `/autoplan` rules, all six Consensus cells remain `N/A` and never `CONFIRMED`.

| Dimension | Native subagent (CEO Adversary) | Outside voice (Codex) | Consensus |
| :--- | :--- | :--- | :--- |
| 1. Premises valid? | Flagged (real-time vs LLM latency, Docker defaults, fresh-save inventory) | unavailable | N/A |
| 2. Right problem to solve? | Flagged (zero real-LLM validation across 6 PRs; User Challenge queued) | unavailable | N/A |
| 3. Scope calibration correct? | Flagged (dual UI scope before LLM validation; User Challenge queued) | unavailable | N/A |
| 4. Alternatives sufficiently explored? | Flagged (spatial macros vs atomic tools, auditing 2.0 MCP mods; User Challenges queued) | unavailable | N/A |
| 5. Competitive / ecosystem risks covered? | Flagged (Python 3.14 wheel compat, floating `:stable` tag drift) | unavailable | N/A |
| 6. 6-month trajectory sound? | Flagged (shared-force attribution, 10k JSONL browser RAM, reservation TTL) | unavailable | N/A |

#### CEO Review sections (1 through 11)

- **Section 1 (Architecture).** Fixed single-writer broker boundary so `mcp_server.py` calls FastAPI over HTTP rather than opening a competing RCON socket. Defined explicit state machine for `active_task` (`idle` -> `running` -> `completed` / `cancelled` / `failed`) and `paused` guard.
- **Section 2 (Error and Rescue Map).**

| Method / codepath | What can go wrong | Exception / error class | Rescued? | Rescue action | User / agent sees |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `rcon_client.send` | Server restart or broken TCP pipe | `ConnectionResetError` / `EOFError` | Y | Exponential backoff reconnect (3x), fail active call cleanly | Structured `RCON_DISCONNECTED` error + dashboard banner |
| `rcon_client.send` | Response >4096 bytes split across TCP packets | Partial frame truncation | Y | Length-prefixed `read_exact` loop + multi-packet reassembly | Complete JSON payload |
| `/agent_rpc` Lua parser | Unescaped newline or invalid JSON from LLM | `helpers.json_to_table` returns `nil` | Y | Bridge escapes single-line JSON/base64; Lua returns `{ok:false, error:"INVALID_JSON"}` | Action rejected with schema hint, never crashes tick |
| `pathing.lua` (`request_path`) | Goal blocked by water/cliffs or entity moved | `event.path == nil` or stuck >60 ticks | Y | Re-request path once, then fail task with `PATH_BLOCKED` | Agent receives `PATH_BLOCKED` and replans |
| `actions.lua` (`place_entity`) | Out of reach, collision, or missing item | Precondition failure | Y | Check `can_reach`, `can_place_entity`, inventory before mutation | Structured `OUT_OF_REACH` / `COLLISION` / `MISSING_ITEM` |
| `control.lua` (`on_entity_died`) | Bot killed by biter/train | Invalid `LuaEntity` reference | Y | Destroy `LuaRenderObject`s, unbind GUI cameras, emit `agent_died` event | Dashboard alert + clean respawn option |
| `broker.py` telemetry poller | Factorio busy saving or paused | `TimeoutError` (2s) | Y | Skip tick, increment missed-poll counter, alert after 3 misses | Dashboard shows stale-telemetry indicator |
| `dashboard` WebSocket | Broker restarts | `CloseEvent` | Y | Exponential reconnect + resync snapshot from `GET /api/agents` | Reconnecting badge, recovers automatically |

- **Section 3 (Security and threat model).** Threat 1: RCON bound publicly (`0.0.0.0:27015`) allows arbitrary Lua execution — mitigated by binding RCON to `127.0.0.1:27015` in `docker-compose.yml` and loading `RCON_PASSWORD` from `.env` (gitignored, never hardcoded). Threat 2: Raw `/c` injection via LLM text — mitigated by routing all traffic through `/agent_rpc` JSON parser with a strict action allowlist (never `load()` / `loadstring()`). Threat 3: Unbounded `scan_entities` DoS — mitigated by hard radius (`<= 64` tiles) and item count (`<= 100`) caps.
- **Section 4 (Data flow and interaction edge cases).** Traced overlapping async calls (`pause` racing with `await_completion` polling; two agents racing to `place_entity` on the same tile). Factorio's single-threaded Lua tick serializes tile placement cleanly (second returns `COLLISION`); bridge pause flag atomically rejects new dispatches and sends `set_agent_paused` to Lua. Dashboard double-click on pause/resume is idempotent (`POST /pause` sets `paused=true` rather than blind toggle).
- **Section 5 (Code quality).** Avoided third-party RCON wrappers (80 lines of stdlib `asyncio` + `struct` is safer on Python 3.14). Kept Lua mod split cleanly by responsibility (`control.lua`, `overlay.lua`, `telemetry.lua`, `actions.lua`, `pathing.lua`, `scan.lua`, `coordination.lua`).
- **Section 6 (Test review).** Fixed all four broken live checks (PR-1 `auto_pause` + `active_mods`, PR-2 fresh-save telemetry fixture, PR-3 `starter_kit = "freeplay"`, PR-6 per-agent attribution) and added real-LLM smoke validation in PR-4.
- **Section 7 (Performance review).** Replaced client-side 10k full-snapshot JSONL parsing with server-side paging and downsampling (`GET /api/runs/{id}/events?offset&limit&stride`), added numeric RSS bound (`< 20 MB` over 120s), and capped MCP tool responses (`< 2 KB` typical) to protect LLM context windows.
- **Section 8 (Observability and debuggability).** Every RPC carries `req_id` and `tick`, persisted to `runs/<run_id>.jsonl` and streamed to the dashboard; failed actions log structured error codes rather than generic strings.
- **Section 9 (Deployment and rollout).** Local Docker deployment with pinned `2.0.x` image tag, deterministic `scripts/reset_world.py`, and `.env.example` template so fresh contributors boot cleanly with zero hidden state.
- **Section 10 (Long-term trajectory).** Reversibility is high (4/5): Lua mod, FastAPI broker, MCP wrapper, and Vite dashboard communicate over versioned JSON contracts, so higher-level spatial macros or tick-stepped benchmark modes can be added cleanly later.
- **Section 11 (Design and UX).** UI scope is confirmed (both native Factorio overlay and Vite dashboard). Full pixel and interaction review proceeds in Phase 2 (`plan-design-review`).

#### Failure modes registry (Phase 1)

| Failure mode | Trigger | Detection | Mitigation in plan | Critical gap? |
| :--- | :--- | :--- | :--- | :--- |
| Headless server freezes at tick 0 | Default `auto_pause: true` | `probe_rcon.py` tick delta check | Explicit `"auto_pause": false` in PR-1 | Closed |
| Space Age DLC silently re-enabled | `factoriotools` entrypoint rewrites `mod-list.json` | `probe_rcon.py` `active_mods` check | `DLC_SPACE_AGE=false` env + `mod-list.json` in PR-1 | Closed |
| Lua runtime crash on spectator follow / overlay | Removed 1.1 `open_map` / integer `render_id` APIs | `verify_pr2.py` | Factorio 2.0 `set_controller` + `centered_on` + `LuaRenderObject` | Closed |
| LLM stalls or acts before arrival | Async multi-tick action vs sync RCON | `test_actions.py` + `verify_pr4_llm_smoke.py` | Non-blocking Lua tasks + SDK/MCP `await_completion` + `cancel_task` | Closed |
| Orphaned zone reservation lock | Agent process crashes mid-task | `test_reservations.py` | 120s heartbeat TTL auto-release in PR-6 | Closed |
| Browser OOM on long replay log | 10k full snapshots loaded at once | PR-5 perf check | Server-side paged/downsampled `/api/runs/{id}/events` | Closed |

#### NOT in scope (Phase 1)

- Space Age DLC mechanics (planets, quality, elevated rails).
- Automated biter combat AI and military turret defense (dev/CI worlds use `peaceful_mode = true`; deferred to future `TODOS.md`).
- Full train signaling and blueprint string compiler (deferred to future `TODOS.md`, pending User Challenge UC-3 on spatial macros).
- Multi-server Clusterio federation or public internet hosting (localhost / LAN only).

#### What already exists

- `README.md`, `docs/investigation.md`, `docs/plan.md` (Phase 0 documentation).
- Local tools: Git `2.50.0`, Python `3.14.0`, Node `v24.11.1`, Docker CLI `29.10.2`, GitHub CLI (`DanWangDev` authenticated via SSH).
- No runtime code exists yet; external Factorio 2.0 MCP repos and FLE serve as read-only references.

#### Phase 1 completion summary

- **Mode:** SELECTIVE EXPANSION (auto-selected per `/autoplan`).
- **Native adversarial score before amendments:** 4/10 (12 findings: 4 Critical, 5 High, 2 Medium, 1 Low).
- **Resolved in Phase 1:** All 12 technical/spec findings addressed in `docs/plan.md` and `docs/investigation.md`.
- **Queued for Phase 4:** 3 User Challenges (dual UI scope, continuous real-time vs tick-stepped mode, atomic tools vs spatial macros) and 2 Taste decisions (real-LLM smoke gate in PR-4, advisory-vs-strict zone reservation default in PR-6).

<!-- AUTONOMOUS DECISION LOG -->
### Decision Audit Trail

| # | Phase | Decision | Classification | Principle | Rationale | Rejected |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | CEO | Set `DLC_SPACE_AGE=false`, `auto_pause: false`, LAN-only `server-settings.json`, pinned seed + `peaceful_mode: true`, and `/factorio/mods` mount in PR-1 | Mechanical | P1 Completeness | Prevents guaranteed PR-1 boot/tick/DLC failures on `factoriotools/factorio` | Static `mod-list.json` only |
| 2 | CEO | Define non-blocking Lua multi-tick tasks + `cancel_task` + SDK/MCP `await_completion` with timeout | Mechanical | P5 Explicit | Bridges 16.67 ms RCON ticks and multi-second walking/mining/LLM turns cleanly | Blocking Lua or unspecified polling |
| 3 | CEO | Fix Factorio 2.0 APIs (`set_controller` + `centered_on`, `LuaRenderObject`, tick-timed mining, `starter_kit = "freeplay"`, `on_entity_died` cleanup) | Mechanical | P1 Completeness | Removes 1.1 APIs that throw Lua errors in 2.0 and makes PR-3 fair-play check possible | Legacy `open_map` / instant `mine_entity` |
| 4 | CEO | Build `rcon_client.py` on Python 3.14 stdlib `asyncio` + `struct` with >4 KB length-prefixed framing and single-line/base64 JSON | Mechanical | P5 Explicit | Avoids unmaintained PyPI RCON wheels on Python 3.14 and >4096-byte truncation | Third-party `mcrcon` wrapper |
| 5 | CEO | Freeze full FastAPI REST contract (pause, resume, directive, overlay toggle, paged replay) + mock replay fixture in PR-2; enforce MCP-over-HTTP | Mechanical | P1 Completeness | Unblocks parallel PR-5 and prevents competing RCON sockets from MCP subprocesses | Undocumented REST or dual RCON sockets |
| 6 | CEO | Add `rotate_entity`, `inspect_entity`, `get_recipes`, `get_technologies`, and bounded chunk charting to PR-3; track per-agent `entity_owners` + action counters in PR-6 | Mechanical | P1 Completeness | Eliminates impossible shared-force throughput comparison and missing basic gameplay tools | Shared-force stats attribution |
| 7 | CEO | Add real-LLM smoke validation (`verify_pr4_llm_smoke.py`) to PR-4 and cap tool responses `< 2 KB` | Taste | P2 Boil lakes | Catches real LLM spatial/token issues before multi-agent PR-6 without delaying PR-1..PR-3 | Scripted Python bots only through PR-6 |
| 8 | CEO | Default PR-6 zone reservations to advisory warnings + optional `strict: true` lock + 120s TTL expiry; bound bridge RSS `< 20 MB` over 120s | Taste | P3 Pragmatic | Prevents crashed-agent deadlocks while supporting hard locks when desired | Permanent hard locks without TTL |
| 9 | CEO | Queue dual-UI scope, real-time vs tick-stepped mode, and atomic tools vs spatial macros as User Challenges (preserving current locked choices in plan) | User Challenge | P6 Bias to action | User's stated choices stand unless explicitly changed at Phase 4 gate | Auto-overriding user's locked answers |
| 10 | Design | Add spatial landmarks (`entity_placed`, `resource_patch_discovered`, chunk grid, 60-step trails) to PR-2 telemetry/events and lock Y-down camera math for `LiveMapCanvas` | Mechanical | P1 Completeness | Prevents `LiveMapCanvas` from rendering two dots on an empty void in PR-5 | Dots-only map without landmarks |
| 11 | Design | Replace `POST /api/overlay/toggle` with idempotent `POST /api/overlay` (`{enabled}`) + `overlay_enabled` in telemetry; restrict toggle to world-space `LuaRendering` only | Mechanical | P5 Explicit | Eliminates dashboard-vs-game overlay state desync and prevents locking out the in-game toggle button | Blind toggle endpoint |
| 12 | Design | Split Factorio PiP camera (`256x192`, per-player `storage.spectators`) from main-screen `[Follow]` (`set_controller` + `centered_on`), with `on_entity_died` placeholder and follow release | Mechanical | P1 Completeness | Resolves contradictory PiP-vs-follow UX and prevents crashes or blank frames on bot death/multi-spectator join | Shared global camera or merged PiP/follow click |
| 13 | Design | Enforce strict Live vs. Replay isolation, 4-state split-brain connection indicator, and telemetry-only `stride` downsampling + `/api/runs/{id}/index` | Mechanical | P1 Completeness | Prevents accidental live mutations while scrubbing history, distinguishes bridge vs. RCON outages, and preserves discrete events during replay | Uniform line-skipping `stride` and shared mutable toolbar |
| 14 | Design | Adopt Top Command Bar + 3-Region Workspace (Hero Map + Right AgentRoster + Bottom Tabbed Analytics Dock) with `< 1280px` split-screen breakpoint and per-agent Pause/Directive + `Send & Pause` | Mechanical | P5 Explicit | Accommodates PR-6 `AgentComparison` without rework, supports side-by-side play, and prevents targeting wrong agent | Flat 4-panel grid with global directive input |
| 15 | Design | Specify world-space label backing (`rgba(16,18,22,0.80)`), 48-char truncation, 4-tile vertical stagger, zero `LuaGui` textboxes, and input-gated dashboard hotkeys | Mechanical | P1 Completeness | Ensures legibility over animated Nauvis terrain and prevents keybinding collisions in Factorio and browser | Bare floating text and ungated hotkeys |
| 16 | Design | Standardize Factorio Industrial Dark theme (`#141619` / `#1D2026` / `#E89B2D` amber, tabular monospace) and shared Okabe-Ito colorblind-safe agent palette | Taste | P5 Explicit | Avoids generic SaaS dashboard slop and Nauvis terrain camouflage across both UI surfaces | Unspecified colors or default light theme |
| 17 | Design | Default `TelemetryCharts` to Top 5 items by rate + searchable multi-select filter and rolling `1m / 5m / 15m / All` windows | Taste | P3 Pragmatic | Prevents 50-series unreadable spaghetti charts while keeping any item inspectable on demand | Plotting all produced items on one axis |
| 18 | DX | Move `docker-compose.yml` to repo root, add `platform: linux/amd64`, localhost-only `127.0.0.1:27015`, named volume for mutable `/factorio` state (UID `845` protection), `.gitattributes` LF, and explicit `RCON_PASSWORD` -> `rconpw` sync | Mechanical | P1 Completeness | Fixes broken macOS Apple Silicon boot, Linux host-file `chown` lockouts, root `.env` mismatch, CRLF RCON auth failures, and LAN RCON exposure | `server/docker-compose.yml` with host bind-mount `chown` |
| 19 | DX | Add `scripts/dev.py` (`up`, `down`, `reset`, `doctor`, `reload-mod`, `test`), `POST /api/reset`, `[project.scripts]` (`factorio-bridge`, `factorio-mcp`), `requires-python >=3.11,<3.15`, `uv.lock`, and Vite `/api`+`/ws` proxy + CORS | Mechanical | P5 Explicit | Cuts TTHW from ~25–60 min across 4 terminals to <5 min in 2 commands and prevents first-load CORS and cross-run log corruption | 4 manual terminals without `doctor` or Vite proxy |
| 20 | DX | Abstract Factorio 2.0 16-way directions to `"north"|"east"|"south"|"west"`, add `acknowledge_directive`, self-correcting error envelopes (`code`, `message`, `details`, `hint`), clustered `scan_resources`, `unit_number` targeting, optional `thought` param, and Lua `pcall` boundary | Mechanical | P1 Completeness | Prevents LLMs from passing Factorio 1.1 numeric directions, wasting turns diagnosing errors, or leaving directives permanently unacknowledged | Raw integer directions and bare error codes |
| 21 | DX | Add single-source-of-truth Pydantic action registry (`actions.py`), async/sync `AgentHandle` SDK, `examples/hello_bot.py`, `docs/reference.md`, and copy-pasteable MCP configs for Claude Desktop, Cursor, and Gemini CLI | Mechanical | P4 DRY | Eliminates 4-layer schema drift across FastAPI/SDK/MCP/docs and gives contributors a 30-line starting point | Hand-maintained duplicate schemas across 4 files |
| 22 | DX | Auto-bind session `agent_id` in `factorio-mcp`, gate operator/admin tools behind `--expose-admin-tools=false`, boot MCP cleanly even when broker is offline, and return non-error progress JSON on `await_completion` timeout (20s default) | Taste | P5 Explicit | Keeps single-agent MCP prompts lean, prevents paused LLMs from unpausing themselves, and stops MCP hosts from showing opaque disconnect crashes | Exposing admin tools by default and hard-failing on 20s walk timeout |
| 23 | Eng | Mount `./server` and `./mod/agent_bridge` read-only outside `/factorio` (`/repo/*:ro`) with `server/entrypoint.sh` copying files into the named volume and writing `rconpw` from `$RCON_PASSWORD` | Mechanical | P1 Completeness | Prevents `factoriotools` `set -e` `chown -R` crash on `:ro` mounts, protects Linux host files from UID 845, and fixes `RCON_PASSWORD` sync | Direct `:ro` or `:rw` bind mounts inside `/factorio` |
| 24 | Eng | Specify exact Factorio TCP RCON wire protocol (single `write()`, loop auth until type 2, `10..4MB` frame cap, no empty sentinel, atomic `_force_close()` on timeout/cancel, priority queue `control > action > telemetry`) | Mechanical | P5 Explicit | Prevents `Couldn't parse RCON data`, stream poisoning after timeout, and operator pause starvation | Naive Valve sentinel client or FIFO lock without close-on-timeout |
| 25 | Eng | Add Pydantic `EmptyDictAsList` validator, Lua `ensure_storage()` in `on_init`+`on_configuration_changed`, sorted `agent_id` iteration, `entity_owners` pruning, `if not rcon then return end`, and event-driven `storage.tracked_poles` | Mechanical | P1 Completeness | Prevents empty-array `{}` crashes, mod-upgrade `nil` crashes, multiplayer desync, memory leaks, and 2 Hz pole-scan UPS loss | Raw `table_to_json` lists and 2 Hz `find_entities_filtered` |
| 26 | Eng | Lock playerless `character` mechanics (`request_path` `task_id` correlation + `try_again_later` retry, `mining_time` TOCTOU re-checks + `required_fluid`/`INVENTORY_FULL`, `prototypes.entity[name].items_to_place_this` + `raise_built`, `begin_crafting` probe + fallback) | Mechanical | P1 Completeness | Eliminates stale path races, instant/cheating mining bugs, and item-vs-entity placement bugs | Uncorrelated path callbacks and naive `create_entity` |
| 27 | Eng | Make Lua `storage` authoritative for agent/pause state with `reconcile_from_lua()` on reconnect, `RunLogger` lock + `after_seq` cursor replay + `run_id` regex validation, and bounded WS `Queue(maxsize=64)` per client | Mechanical | P5 Explicit | Eliminates bridge-vs-Lua split-brain, JSONL rotation races, O(N^2) replay offset bugs, path traversal, and slow-consumer RSS blowup | Dual-source pause state, raw `offset`, and unbounded WS broadcast |
| 28 | Eng | Handle first-`/sc` warning in `probe_rcon.py`, add `on_entity_died` + `reload-mod` live tests in PR-2, `await_completion` pause-interruption tests in PR-3, explicit `reset_world.py` stop/wipe/start sequence, and write `docs/test-plan.md` + `TODOS.md` | Mechanical | P1 Completeness | Eliminates guaranteed first-run CI failures and closes death/reload/pause test gaps | Assuming first `/sc` succeeds and omitting death/reload live checks |

<!-- autoplan-accepted:design -->
- Telemetry snapshots and events include `overlay_enabled`, agent `color` (Okabe-Ito palette), `path_waypoints`, and spatial landmarks (`entity_placed` and `resource_patch_discovered` capped at 500 entries) so `LiveMapCanvas` renders real world context on Y-down coordinates.
- `POST /api/overlay` is idempotent (`{ "enabled": true | false }`) and toggles world-space `LuaRendering` only while keeping `LuaGui` toggle controls accessible; `GET /api/health` reports bridge and Factorio RCON status separately for the 4-state dashboard indicator (`LIVE`, `STALE`, `FACTORIO OFFLINE`, `BRIDGE DISCONNECTED`).
- `GET /api/runs/{run_id}/index` provides tick range, agents, and discrete event markers; `stride` on `/api/runs/{run_id}/events` downsamples `telemetry` snapshots only while preserving all discrete events.
- `storage.spectators[player_index]` tracks per-player `LuaGui` state in `mod_gui` + `player.gui.left` (`<= 280x680`, zero textboxes), separating row-click PiP (`256x192`, `0.25/0.5/1.0` zoom) from `[Follow]` (`set_controller` + `centered_on`) with clean death/despawn fallback; world-space labels use dark translucent backing, 48-char truncation, and 4-tile vertical staggering.
- Dashboard uses Factorio Industrial Dark styling, Top Command Bar + 3-Region Workspace (with Tabbed Analytics Dock absorbing PR-6 `AgentComparison` and `< 1280px` split-screen breakpoint), strict Live vs. Replay isolation, 3-level agent card disclosure with per-agent Pause/Directive (`Send & Pause`) and directive queue status pills, cross-panel `selectedAgentId` sync, Top-5 filterable charts, and input-gated keyboard shortcuts.
<!-- /autoplan-accepted:design -->

### Phase 2: Design Review (UI Surfaces: Factorio Overlay + Vite Dashboard)

#### Design Outside Voices litmus scorecard

Note: Codex CLI outside review is unavailable in this environment (`gstack-codex-probe` outside sandbox). All Consensus cells stay `N/A`, never `CONFIRMED`.

| Litmus Check | Native Design Reviewer | Outside Voice (Codex) | Consensus |
| :--- | :--- | :--- | :--- |
| 1. Brand / domain unmistakable in first screen? | NO before fixes -> YES (Factorio Industrial Dark + spatial map hero) | unavailable | N/A |
| 2. One strong visual anchor present? | NO before fixes -> YES (`LiveMapCanvas` hero + Top Command Bar) | unavailable | N/A |
| 3. Scannable by headlines / status badges only? | NO before fixes -> YES (3-level card disclosure + 4-state health pill) | unavailable | N/A |
| 4. Each section has one job? | NO before fixes -> YES (Map spatial, Roster agents, Tabbed Analytics) | unavailable | N/A |
| 5. Cards actually necessary? | YES for agent roster rows/accordions; NO decorative KPI card mosaics | unavailable | N/A |
| 6. Motion improves hierarchy? | Minimal utility transitions only (amber pulse on pending directive; no decorative animations) | unavailable | N/A |
| 7. Premium without decorative shadows? | YES (1px `#2A2F38` industrial borders, `4px` radius, zero glassmorphism) | unavailable | N/A |
| Hard rejections triggered | #4 Busy imagery behind text (bare `draw_text` on Nauvis) and #7 App UI made of stacked cards — both resolved by Phase 2 amendments | unavailable | N/A |

#### Design passes (1 through 7) before and after amendments

| Pass | Dimension | Before | After | Key amendments applied |
| :--- | :--- | :--- | :--- | :--- |
| 1 | Information Architecture | 4/10 | 9/10 | Top Command Bar (48px) owns Tick/UPS/Research/Health; 3-Region Workspace reserves Tab 2 for PR-6 `AgentComparison`; 3-level agent card disclosure; `player.gui.left` vertical stack |
| 2 | Interaction States | 3/10 | 9/10 | 4-state split-brain connection indicator; agent death/despawn spectator recovery; directive `Queued`/`Acknowledged`/`Failed` pills; zero-agent and no-power empty states; non-flashing replay fetch |
| 3 | User Journey & Flow | 3/10 | 9/10 | Separate PiP vs. `[Follow]` actions; strict Live vs. Replay read-only isolation; cross-panel `selectedAgentId` sync; anomaly alert jump |
| 4 | Visual Direction & Craft | 2/10 | 9/10 | Factorio Industrial Dark tokens + tabular numerals; shared Okabe-Ito colorblind-safe palette + callsign badges; dark translucent backing behind `LuaRendering` text |
| 5 | Responsive & Multi-Monitor | 2/10 | 9/10 | `mod_gui` + `280x680` left sidebar avoiding chat/minimap; Wide (`>= 1280px`) and Compact (`< 1280px`) breakpoints down to `640px` |
| 6 | Accessibility & Controls | 2/10 | 9/10 | Per-agent Pause/Directive + `Send & Pause` safety; zero `LuaGui` textboxes; input-gated dashboard hotkeys; `:focus-visible` amber rings and ARIA scrubber labels |
| 7 | Unresolved Ambiguities | 2/10 (unscored) | 8 resolved, 0 deferred | Spatial landmarks in telemetry, idempotent `POST /api/overlay`, 48-char label cap + stagger, per-spectator PiP state, telemetry-only `stride` + `/runs/{id}/index`, Top-5 chart filter |

**Overall design score (min of Passes 1 to 6):** `2/10 -> 9/10` (all rated passes >= 8; visual craft tokens remain Taste decisions surfaced at Phase 4).

#### Interaction state coverage map

| Feature | Loading | Empty | Error | Success | Partial |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Top Command Bar connection | `Connecting...` neutral dot | N/A | `FACTORIO OFFLINE` (keeps Replay usable) or `BRIDGE DISCONNECTED` + backoff + `Retry` | `LIVE` green dot + Tick/UPS | `STALE` amber dot + elapsed seconds |
| `LiveMapCanvas` | Last frame kept + thin scrubber progress bar | Centered `(0,0)` `[-64,64]` + `"Waiting for agents"` chip | Fallback grid + toast on malformed event | Y-down chunk grid, trails, paths, landmarks, zones | Some agents offline (shown muted at last coords) |
| `AgentRoster` | Skeleton 2-row placeholder | Actionable CLI/MCP spawn hint | Inline red error banner with retry | L1/L2 cards + expandable L3 trace | Mixed running/paused/dead cards (`OFFLINE` group) |
| `TelemetryCharts` | Skeleton axis frame | `"No electric network detected yet"` / `"No items produced yet"` | Error state with retry | Top-5 production + power + accumulator charts | Production active while electric grid not yet built |
| Factorio `LuaGui` sidebar | N/A (sync on join) | Collapsed `Agents: 0` chip in `mod_gui` | `"Target offline"` PiP placeholder on death | Roster + `256x192` PiP + `[Follow]` + toggle | World overlay hidden while sidebar remains accessible |

#### Spectator user journey storyboard

| Step | User does | User feels | Plan supports it via |
| :--- | :--- | :--- | :--- |
| 1 (5s) | Opens Factorio LAN game + browser dashboard side by side | Immediate clarity on who is running and where bots are | Compact `<1280px` dark dashboard + `mod_gui` chip + high-contrast colorblind-safe nameplates |
| 2 (1m) | Watches `eng-1` walk and smelt while keeping an eye on `eng-2` | Effortless multi-bot awareness | Main viewport `[Follow]` on `eng-1` + sidebar PiP camera pinned to `eng-2` |
| 3 (5m) | Sees `eng-2` stuck on collision in dashboard alert strip | Confident intervention without chaos | One-click alert jump selects `eng-2`, operator uses `Send & Pause` with confirmation pill |
| 4 (later) | Opens yesterday's JSONL run to inspect why smelting stalled | Safe offline debugging | Replay mode read-only banner locks live controls, `/runs/{id}/index` marks error ticks on scrubber |

#### NOT in scope (Phase 2)

- Full mobile phone (`< 640px`) responsive layout (monitoring a live desktop Factorio server is a desktop or split-screen workflow).
- Custom in-game Factorio directive text input inside `LuaGui` (deliberately omitted to avoid stealing Factorio keyboard controls; directives live in the browser dashboard).
- Custom `DESIGN.md` standalone file (tokens live inline in `plan.md` until `PR-5` creates CSS variables).

<!-- autoplan-accepted:dx -->
- Root `docker-compose.yml` uses `platform: linux/amd64`, `127.0.0.1:27015:27015`, `DLC_SPACE_AGE=false`, `FACTORIO_VERSION` from root `.env`, named volume for mutable `/factorio` state so UID `845` never `chown`s git-tracked source files, explicit `RCON_PASSWORD` -> `rconpw` sync, and `.gitattributes` enforcing LF line endings.
- `scripts/dev.py` (`up`, `down`, `reset`, `doctor`, `reload-mod`, `test`) plus `[project.scripts]` (`factorio-bridge`, `factorio-mcp`), `requires-python = ">=3.11,<3.15"`, `uv.lock`, `dashboard/package-lock.json`, `CORSMiddleware`, Vite `/api` + `/ws` proxy, and incremental `README.md` Quickstart keep TTHW under 5 minutes across Windows, macOS, and Linux.
- Single-source-of-truth Pydantic action registry (`actions.py`) drives FastAPI, async/sync `AgentHandle` SDK (`examples/hello_bot.py`), `FastMCP`, and `docs/reference.md`, with string directions (`north|east|south|west`), `unit_number` targeting, clustered `scan_resources` patches, optional `thought` param, `acknowledge_directive`, self-correcting `{code, message, details, hint}` errors, and Lua `pcall` error boundaries.
- `factorio-mcp` boots cleanly offline with actionable remediation hints, auto-binds session `agent_id`, gates admin tools behind `--expose-admin-tools=false`, exposes `factorio://guide`, returns non-error progress on `await_completion` timeout (`20s` default), and ships copy-pasteable configs for Claude Desktop, Cursor, and Gemini CLI in `docs/mcp-usage.md`.
- `scripts/reset_world.py` notifies `POST /api/reset` to clear stale broker state and rotate `run_id`; `pytest` separates `-m unit`, `-m live`, and `-m perf`; `verify_pr4_llm_smoke.py` uses optional extra `bridge[llm]` and skips gracefully without a key.
<!-- /autoplan-accepted:dx -->

### Phase 2.5: DX Review (Mode: DX POLISH)

#### Developer persona card

- **Primary persona:** Full-stack / AI engineer cloning the repo on Windows, macOS (Apple Silicon), or Linux to run LLM agents against Factorio 2.0 base game and watch them live.
- **Secondary persona:** MCP client user (Claude Desktop, Cursor, Gemini CLI) connecting an existing LLM directly to the Factorio MCP server without reading Lua internals.
- **Product types:** API/Service + Library/SDK + MCP Server + Local Docker Platform + Docs.

#### Developer empathy narrative (pre-amendment friction)

"I just cloned the repo on my M3 MacBook to watch Claude build a Factorio base. I copied `.env.example` to `.env` at the repo root and ran `docker compose -f server/docker-compose.yml up -d`. Docker immediately errored with `no matching manifest for linux/arm64/v8`. Once I forced `amd64`, Compose ignored my root `.env`, generated a random `rconpw`, and the Python bridge failed to authenticate with an opaque error. After wiring four terminals manually (Docker, uvicorn, Vite, and a bot script), the dashboard hit CORS errors against `:8000`, and when Claude called `place_entity` with `direction=2` expecting East, Factorio 2.0 placed every inserter crooked because directions are now 16-way."

#### DX Dual Voices consensus table

Note: Codex CLI outside review is unavailable in this environment (`gstack-codex-probe` outside sandbox). All Consensus cells remain `N/A`, never `CONFIRMED`.

| Dimension | Native DX Reviewer | Outside Voice (Codex) | Consensus |
| :--- | :--- | :--- | :--- |
| 1. Getting started < 5 min? | NO before fixes (25–60 min) -> YES (< 5 min via `scripts/dev.py up` + `hello_bot.py`) | unavailable | N/A |
| 2. API / CLI / MCP naming guessable? | Flagged (16-way direction trap, missing `acknowledge_directive`, no session `agent_id`) -> Fixed | unavailable | N/A |
| 3. Error messages actionable? | Flagged (bare error codes, no `doctor`, no `MOD_NOT_LOADED`/`RCON_AUTH_FAILED`) -> Fixed | unavailable | N/A |
| 4. Docs findable and complete? | Flagged (no `docs/reference.md`, README delayed to PR-6, no MCP configs) -> Fixed | unavailable | N/A |
| 5. Upgrade / reset path safe? | Flagged (`reset_world.py` vs live broker state, pinned `FACTORIO_VERSION` + lockfiles) -> Fixed | unavailable | N/A |
| 6. Dev environment friction-free? | Flagged (ARM64, UID 845 `chown`, CRLF, Vite proxy/CORS) -> Fixed | unavailable | N/A |

#### Developer journey map (6 stages)

| Stage | Developer does | Friction points addressed | Status |
| :--- | :--- | :--- | :--- |
| 1. Discover | Reads root `README.md` | Incremental Quickstart added in PR-1 instead of waiting for PR-6 | Fixed |
| 2. Install | Clones repo, runs `uv sync` + `npm ci` + `docker compose` | Root `docker-compose.yml`, `platform: linux/amd64`, UID 845 named volume, `requires-python >=3.11,<3.15`, lockfiles, `.gitattributes` LF | Fixed |
| 3. Hello World | Runs `python scripts/dev.py up` then `python examples/hello_bot.py` | Replaced 4 manual terminals with 2-command launcher and 30-line `hello_bot.py` | Fixed |
| 4. Real Usage | Connects Claude Desktop / Cursor / Gemini CLI via `factorio-mcp` | Copy-paste MCP configs, session `agent_id` binding, string directions, clustered patches, `acknowledge_directive`, `< 2 KB` replies | Fixed |
| 5. Debug | Runs `python scripts/dev.py doctor` or reads error hint | 5-layer `doctor` check, distinct `RCON_AUTH_FAILED`/`MOD_NOT_LOADED`/`DLC_ACTIVE` errors, Lua `pcall`, self-correcting `{code, message, details, hint}` | Fixed |
| 6. Upgrade / Reset | Bumps `FACTORIO_VERSION` in `.env` or resets map | Parameterized `FACTORIO_VERSION`, `scripts/dev.py reload-mod`, `reset_world.py` -> `POST /api/reset` rotating `run_id` | Fixed |

#### DX Scorecard and TTHW

| Dimension | Before | After | Key amendments |
| :--- | :---: | :---: | :--- |
| 1. Getting Started / TTHW | 4/10 | 9/10 | Root `docker-compose.yml`, `scripts/dev.py up`, incremental `README.md`, `examples/hello_bot.py` |
| 2. Local Dev & OS Parity | 3/10 | 9/10 | `platform: linux/amd64`, UID 845 named volume, `.gitattributes` LF, `uv.lock`, Vite proxy + CORS, `reload-mod` |
| 3. API & MCP Ergonomics (AX) | 5/10 | 9/10 | String directions, `acknowledge_directive`, self-correcting errors, clustered patches, session `agent_id`, admin gating |
| 4. Debugging & Diagnostics | 5/10 | 9/10 | `scripts/dev.py doctor`, startup handshake error codes, Lua `pcall` boundary |
| 5. Docs & Replayability | 6/10 | 9/10 | Added `docs/reference.md`, copy-paste MCP client configs, PR-1 Quickstart |
| 6. Testing Workflow | 6/10 | 9/10 | `POST /api/reset` run rotation, `pytest -m unit|live|perf`, missing test files added, optional `bridge[llm]` |
| 7. Config & Secrets Hygiene | 5/10 | 9/10 | `RCON_PASSWORD` -> `rconpw` sync, `127.0.0.1:27015` localhost bind, parameterized `FACTORIO_VERSION` |
| 8. Extensibility | 5/10 | 9/10 | Single-source Pydantic `actions.py` registry, async/sync `AgentHandle`, offline-resilient `factorio-mcp` |

- **Overall DX score:** `4.9/10 -> 9.0/10` (min dimension `3/10 -> 9/10`).
- **TTHW assessment:** `25–60 min` estimated pre-amendment -> **target `< 5 min`** active human time (Competitive/Champion tier, excluding first Docker image pull) via `python scripts/dev.py up` + `python examples/hello_bot.py`.
- **Magical moment:** Running two commands from a fresh clone and watching a bot walk around trees on the live dashboard map (and in Factorio) while smelting iron plates.

#### DX implementation checklist

- [ ] Root `docker-compose.yml` boots cleanly on Windows, Linux, and Apple Silicon (`platform: linux/amd64`) without `chown`ing git-tracked Lua files.
- [ ] `python scripts/dev.py up` + `python examples/hello_bot.py` achieves `< 5 min` active TTHW.
- [ ] `python scripts/dev.py doctor` checks Docker, RCON auth, `agent_bridge` active, no DLC active, FastAPI health, and Vite reachability.
- [ ] Every error returns `{code, message, details, hint}` (problem + cause + fix).
- [ ] Directions use `"north"|"east"|"south"|"west"` everywhere outside Lua.
- [ ] `factorio-mcp` starts cleanly even when Docker/FastAPI are stopped and returns exact start instructions on call.
- [ ] `docs/mcp-usage.md` ships copy-pasteable configs for Claude Desktop, Cursor, and Gemini CLI, and `docs/reference.md` documents all tools and error codes.

#### NOT in scope (Phase 2.5)

- Publishing packages to PyPI or npm (local editable `uv sync` / `npm ci` replay is sufficient for v1).
- Hosted cloud Factorio sandbox (local Docker replay is the project scope).
- Non-Python SDKs such as Go/Rust clients (HTTP REST + MCP covers other languages).

<!-- autoplan-accepted:eng -->
- `docker-compose.yml` mounts `./server` and `./mod/agent_bridge` read-only outside `/factorio` (`/repo/*:ro`), and `server/entrypoint.sh` copies configs/mods into `/factorio/` and writes `printf '%s' "$RCON_PASSWORD" > /factorio/config/rconpw` before `exec /docker-entrypoint.sh`.
- `rcon_client.py` sends each RCON packet in a single `writer.write()` + `drain()`, loops auth packets until `pkt_type == 2`, validates `10 <= size <= 4_194_304` with `b'\x00\x00'` trailer (never sending empty Valve sentinel packets), prioritizes `control > action > telemetry`, and atomically calls `_force_close()` on any timeout/cancellation/OS error inside the lock.
- `models.py` applies `EmptyDictAsList` (`BeforeValidator`) to all Lua-sourced list fields; Lua implements idempotent `ensure_storage()` in `on_init` and `on_configuration_changed`, forbids mutable file-local caches, guards `/agent_rpc` with `if not rcon then return end`, sorts `agent_id` iteration, prunes `storage.entity_owners`, and aggregates electric networks from event-tracked `storage.tracked_poles` deduplicated by `electric_network_id`.
- `PR-3` correlates `request_path` via `storage.path_requests[request_id]` (`agent_id`, `task_id`, `retries`) with 3x `try_again_later` retry, enforces mining TOCTOU re-checks + `required_fluid` rejection + `INVENTORY_FULL` handling, uses `prototypes.entity[name].items_to_place_this` + `raise_built = true` + refund on `nil`, and probes playerless `begin_crafting` with script-crafting fallback.
- Lua `storage` is authoritative for agents and `paused` (`reconcile_from_lua()` on startup and RCON reconnect; Lua-first pause write); `RunLogger` locks JSONL write/rotate; replay uses `after_seq` cursor pagination + `^[A-Za-z0-9_-]{1,64}$` `run_id` validation; WS uses per-client bounded `asyncio.Queue(maxsize=64)` dropping stale telemetry on slow consumers.
- `probe_rcon.py` handles Factorio's first-`/sc` achievement warning; `reset_world.py` follows stop -> ephemeral save wipe -> start -> RCON wait -> `POST /api/reset`; `PR-2` tests `on_entity_died` + `reload-mod`; `PR-3` tests `await_completion` pause interruption; `docs/test-plan.md` and `TODOS.md` persisted on disk.
<!-- /autoplan-accepted:eng -->

### Phase 3: Eng Review (Final Gate across CEO, Design, and DX)

#### Scope challenge summary

- **Complexity check:** 6 incremental PRs touching 4 decoupled layers (`server/`, `mod/agent_bridge/`, `bridge/`, `dashboard/`) with ~45 planned files total. Scope is accepted as-is per `/autoplan` Eng override (no scope reduction; complexity is controlled by freezing contracts in `PR-2` and keeping `PR-5` cleanly isolated in `dashboard/`).
- **Existing code leverage:** Greenfield repository (docs only). Zero third-party RCON library needed (stdlib `asyncio` + `struct` eliminates Python 3.14 wheel and framing risks); FastAPI built-in WebSockets + OpenAPI; single Pydantic action registry in `actions.py` avoids 4-layer schema duplication.

#### ENG Dual Voices consensus table

Note: Codex CLI outside review is unavailable in this environment (`gstack-codex-probe` outside sandbox). All Consensus cells remain `N/A`, never `CONFIRMED`.

| Dimension | Native Eng Reviewer | Outside Voice (Codex) | Consensus |
| :--- | :--- | :--- | :--- |
| 1. Architecture sound? | Flagged (`entrypoint.sh` volume copy, Lua-authoritative `reconcile_from_lua()`, WS bounded queue, `after_seq` cursor) -> Fixed | unavailable | N/A |
| 2. Test coverage sufficient? | Flagged (first-`/sc` warning, `on_entity_died`, `reload-mod`, `await_completion` pause, RCON timeout recovery) -> Fixed | unavailable | N/A |
| 3. Performance risks addressed? | Flagged (2 Hz full-surface pole scan -> event-tracked `storage.tracked_poles`; slow-consumer WS RSS -> bounded queue) -> Fixed | unavailable | N/A |
| 4. Security threats covered? | Flagged (`run_id` path traversal regex, unguarded `rcon.print`, RCON frame max 4 MB cap) -> Fixed | unavailable | N/A |
| 5. Error paths handled? | Flagged (RCON stream poisoning on timeout, `table_to_json({})`, `request_path` `try_again_later`, mining TOCTOU) -> Fixed | unavailable | N/A |
| 6. Deployment / reset risk manageable? | Flagged (`chown -R` crash on `:ro` mounts, `rconpw` sync, `reset_world.py` ordering) -> Fixed | unavailable | N/A |

#### Section 1: Architecture dependency graph

```text
docker-compose.yml + server/entrypoint.sh
  ├── reads /repo/server:ro + /repo/mod/agent_bridge:ro + $RCON_PASSWORD
  └── populates named volume /factorio -> runs Factorio 2.0 base game
        │
        ├── TCP 127.0.0.1:27015 (length-prefixed RCON, single socket)
        │     │
        │     ▼
        │   bridge/src/factorio_bridge/rcon_client.py (stdlib asyncio, priority queue, close-on-timeout)
        │     │
        │     ▼
        │   bridge/src/factorio_bridge/broker.py (reconcile_from_lua, 2 Hz non-overlapping poller, RunLogger lock)
        │     ├── models.py (EmptyDictAsList, Pydantic contracts)
        │     ├── actions.py (single-source-of-truth action registry)
        │     ├── reservations.py (PR-6: advisory/strict + 120s TTL)
        │     └── app.py (FastAPI REST + CORSMiddleware + bounded-queue WS /ws/events + /api/runs after_seq)
        │           ├── sdk.py -> examples/hello_bot.py & verify scripts
        │           ├── mcp_server.py (HTTP-only to broker, offline-safe startup)
        │           └── dashboard/ (TypeScript Vite via /api + /ws proxy)
        │
        └── UDP 34197 (LAN multiplayer)
              └── Human Factorio 2.0 Desktop Client (native LuaRendering + LuaGui spectator sidebar)
```

#### Section 2: Code quality review

- **Single source of truth (`actions.py`).** Eliminates 4-way schema drift between FastAPI, `sdk.py`, `mcp_server.py`, and `docs/reference.md`.
- **Lua hygiene.** `ensure_storage()` prevents mod-upgrade `nil` crashes; zero mutable file-local state prevents multiplayer desync; validate-all -> mutate -> respond prevents half-mutated world state inside `pcall`.
- **No external RCON dependency.** ~80 lines of stdlib `asyncio` + `struct` avoids unmaintained PyPI RCON wheels on Python 3.14 and handles Factorio's exact wire quirks cleanly.

#### Section 3: Codepath-to-test coverage diagram

Full test plan with Value Cards is persisted on disk at [docs/test-plan.md](test-plan.md).

```text
CODE PATHS                                              USER / AGENT FLOWS
[+] server/entrypoint.sh + docker-compose.yml           [+] First-run onboarding (<5 min TTHW)
  ├── [★★★ PLANNED] config schema + rconpw sync (PR-1)    ├── [★★★ PLANNED] [→E2E] dev.py up + probe_rcon (PR-1)
  ├── [★★★ PLANNED] [→E2E] first-/sc retry + ticks (PR-1) └── [★★★ PLANNED] [→E2E] examples/hello_bot.py (PR-4)
  └── [★★★ PLANNED] [→E2E] reset_world.py wipe (PR-1)
[+] rcon_client.py + broker.py + models.py              [+] Live spectating & overlay (Factorio + Browser)
  ├── [★★★ PLANNED] >4KB split frames + auth loop (PR-2)  ├── [★★★ PLANNED] [→E2E] LuaRenderObject + PiP + death (PR-2)
  ├── [★★★ PLANNED] timeout _force_close recovery (PR-2)  ├── [★★★ PLANNED] [→E2E] WS live + pause + directive (PR-5)
  ├── [★★★ PLANNED] EmptyDictAsList coercion (PR-2)       └── [★★★ PLANNED] [→E2E] Replay after_seq + 10k perf (PR-5)
  ├── [★★★ PLANNED] priority queue + RunLogger lock (PR-2)
  ├── [★★★ PLANNED] run_id regex + WS Queue(64) (PR-2)  [+] Single-agent & multi-agent gameplay
  └── [★★★ PLANNED] [→E2E] reload-mod reconcile (PR-2)    ├── [★★★ PLANNED] [→E2E] Freeplay -> 10 iron-plate (PR-3)
[+] actions.lua + pathing.lua + scan.lua                  ├── [★★★ PLANNED] [→E2E] MCP stdio + directive ack (PR-4)
  ├── [★★★ PLANNED] request_path + try_again_later (PR-3) ├── [★★  PLANNED] [→EVAL] verify_pr4_llm_smoke.py (PR-4)
  ├── [★★★ PLANNED] tick-timed mining + TOCTOU (PR-3)     └── [★★★ PLANNED] [→E2E] 2-agent iron+copper + TTL (PR-6)
  ├── [★★★ PLANNED] await_completion pause interrupt (PR-3)
  └── [★★★ PLANNED] place_entity refund + direction (PR-3)

PLANNED COVERAGE: 18/18 critical paths mapped (100%) | ★★★: 17, ★★: 1 (optional-key LLM eval) | CRITICAL GAPS: 0
```

#### Section 4: Performance review

- **Factorio simulation UPS.** Event-tracked `storage.tracked_poles` avoids 2 Hz full-surface scans; `PiP` updates capped at 10 to 15 Hz; non-overlapping telemetry sleep prevents autosave pileups; perf gates enforce `>= 58 UPS` (PR-2) and `>= 55 UPS` (PR-3/PR-6).
- **Bridge memory and latency.** Bounded per-client `asyncio.Queue(maxsize=64)` caps slow-consumer memory; `RunLogger` streams to disk without retaining full runs in RAM; PR-6 gates bridge RSS delta `< 20 MB` over 120s.
- **LLM token efficiency.** Clustered `scan_resources` patches and hard `scan_*` bounds keep median MCP responses `< 2 KB`.
- **Dashboard replay.** `after_seq` cursor paging + telemetry-only `stride` + `/runs/{id}/index` keeps 10k-event scrub parsing `< 200 ms` at `>= 30 FPS`.

#### Final failure modes registry (Phase 3)

| Failure mode | Trigger | Detection | Mitigation in plan | Critical gap? |
| :--- | :--- | :--- | :--- | :--- |
| Container crash on boot (`chown -R` / wrong `rconpw`) | `:ro` bind mount inside `/factorio` or unset `rconpw` | `probe_rcon.py` | `/repo/*:ro` + `server/entrypoint.sh` copy + `printf` `rconpw` | Closed |
| RCON framing corruption / hang | Empty sentinel, split write, or timeout mid-read | `test_broker.py` | Single `write()`, no sentinel, `10..4MB` cap, `_force_close()` on timeout | Closed |
| Fresh-save JSON parse crash | `helpers.table_to_json({})` emits `{}` for empty lists | `test_broker.py` + `verify_pr2.py` | Pydantic `EmptyDictAsList` `BeforeValidator` | Closed |
| Mod upgrade crash or multiplayer desync | Missing `on_configuration_changed` or module-level caches | `verify_pr2.py` `reload-mod` | `ensure_storage()` in `on_init`+`on_configuration_changed`, all state in `storage` | Closed |
| Bridge vs. Lua split-brain on restart | Bridge or Factorio restarts independently | `verify_pr2.py` | Lua-authoritative state + `reconcile_from_lua()` + Lua-first pause | Closed |
| Slow browser tab OOMs bridge | Backgrounded tab stops reading WS | `test_broker.py` + PR-6 perf | Per-client bounded `Queue(maxsize=64)` + drop telemetry / close `1008` | Closed |
| `run_id` path traversal or active-run JSONL race | Malicious `run_id` or concurrent `reset` vs. append | `test_broker.py` | Regex `^[A-Za-z0-9_-]{1,64}$`, `RunLogger` lock, `after_seq` cursor | Closed |
| Stale `request_path` or mining TOCTOU | Agent paused/cancelled mid-path or ore depleted mid-mine | `test_actions.py` | `storage.path_requests[id]` `task_id` check + per-tick mining re-check | Closed |

#### Phase 3 completion summary

- **Native Eng findings:** 15 findings (3 Critical, 8 High, 3 Medium, 1 Low) — all 15 resolved and integrated into `docs/plan.md`.
- **Artifacts persisted:** [docs/test-plan.md](test-plan.md) and [TODOS.md](../TODOS.md).
- **Critical gaps remaining:** 0 (3 runtime assumptions explicitly tracked in `What stays unproven until execution starts` and gated by live probes in PR-1 through PR-3).

#### Cross-phase themes (raised independently in 2+ phases)

1. **Docker `factoriotools/factorio` bootstrap & cross-platform mount traps** (CEO + DX + Eng): `DLC_SPACE_AGE=false`, `auto_pause: false`, `platform: linux/amd64`, UID `845` `chown -R` crash on `:ro` mounts, and `RCON_PASSWORD` -> `rconpw` sync — solved cleanly once via root `docker-compose.yml` + `/repo/*:ro` + `server/entrypoint.sh`.
2. **Factorio 2.0 API migration traps** (CEO + Design + DX + Eng): `open_map` -> `set_controller`+`centered_on`, `LuaRenderObject`, 16-way `defines.direction`, `prototypes.entity`, per-surface `LuaFlowStatistics`, per-pole `electric_network_statistics`, and `table_to_json({})` empty-array `{}` — all explicitly locked in the plan.
3. **Live-vs-Replay & active-run JSONL scalability** (CEO + Design + DX + Eng): evolved from raw client-side 10k parse -> server-side paging -> telemetry-only `stride` + `/runs/{id}/index` -> atomic `RunLogger` lock + `after_seq` cursor + `POST /api/reset` rotation.
4. **Pause, directive, and async-task coordination** (CEO + Design + DX + Eng): unified into non-blocking Lua tasks + `await_completion` pause interruption + Lua-first `paused` authority + `acknowledge_directive` lifecycle + dashboard `Send & Pause`.

---

## GSTACK REVIEW REPORT

| Review | Trigger | Why | Runs | Status | Findings |
| :--- | :--- | :--- | :---: | :--- | :--- |
| CEO Review | `/plan-ceo-review` (via `/autoplan`) | Scope & strategy | 1 | clean (after amendments; 3 User Challenges + 2 Taste queued) | 12 issues fixed, 3 User Challenges, 2 Taste decisions |
| Design Review | `/plan-design-review` (via `/autoplan`) | UI/UX gaps (Overlay + Dashboard) | 1 | clean (after amendments; 2 Taste queued) | score: 2/10 -> 9/10, 26 issues fixed, 2 Taste decisions |
| DX Review | `/plan-devex-review` (via `/autoplan`) | Developer & Agent experience | 1 | clean (after amendments; 1 Taste queued) | score: 4.9/10 -> 9.0/10, TTHW: 25–60 min -> <5 min, 24 issues fixed |
| Eng Review | `/plan-eng-review` (via `/autoplan`) | Architecture, concurrency & tests | 1 | clean (after amendments) | 15 issues fixed, 0 critical gaps, `docs/test-plan.md` + `TODOS.md` written |
| Outside Review | Codex CLI (via `/autoplan`) | Independent 2nd opinion | 0 | unavailable | `gstack-codex-probe` outside sandbox; all 4 phases ran independent native subagents |

- **OUTSIDE COVERAGE:** Codex CLI outside review is `unavailable` across CEO, Design, DX, and Eng phases in this environment (`~/.claude/skills/gstack/bin/gstack-codex-probe` is outside sandbox). Native independent adversarial subagents completed all four phases (`in-host`, no cross-model confirmation credit claimed).
- **VERDICT:** APPROVED AS-IS (CEO + DESIGN + DX + ENG CLEARED; all 5 Taste defaults and original directions accepted by operator; execution authorized starting with PR-1).

NO UNRESOLVED DECISIONS
