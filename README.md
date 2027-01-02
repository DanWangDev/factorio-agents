English | [简体中文](README.zh-CN.md)

# Factorio multi-agent project

This repository builds a reproducible single-agent and multi-agent platform for playing vanilla Factorio 2.0 base game (`2.1.28`, `DLC_SPACE_AGE=false`) through the Factorio Lua runtime API, with a native in-game spectator overlay and a TypeScript Vite browser observability dashboard.

## System architecture

External AI agents and scripted bots connect through a single-writer Python FastAPI broker rather than opening competing RCON sockets. The broker serializes TCP RCON commands to a companion Lua mod running inside a pinned Docker Factorio headless server, writes replayable JSONL logs, and broadcasts live telemetry to the browser dashboard.

```mermaid
flowchart TD
    mcp_client["MCP Client (Claude, Cursor, Gemini)"] -->|"MCP stdio or HTTP"| mcp_server["MCP Server Wrapper (FastMCP, HTTP-only)"]
    custom_bot["Custom Bot or Orchestrator (Python SDK)"] -->|"HTTP REST"| broker["FastAPI Bridge Broker (bridge/, port 8000)"]
    mcp_server -->|"HTTP REST"| broker

    broker -->|"Serialized TCP RCON (127.0.0.1:27025 to 27015)"| factorio["Factorio 2.1.28 Headless Server (Docker, Base Game Only)"]
    broker -->|"Atomic JSONL append"| runlog["Replayable Run Logs (runs/run_id.jsonl)"]
    broker -->|"WebSocket and Paged REST (/ws/events, /api/runs)"| dashboard["Browser Observability UI (dashboard/, Vite port 5173)"]

    subgraph factorio_box["Factorio 2.1.28 Runtime (DLC_SPACE_AGE=false)"]
        factorio --- mod["Companion Lua Mod (mod/agent_bridge/)"]
        mod --- tasks["on_tick Path Walker, Timed Miner, and RPC Dispatcher"]
        mod --- overlay["Native Spectator Overlay (LuaRendering and LuaGui)"]
    end

    factorio -->|"LAN Multiplayer (UDP 34197)"| desktop["Human Factorio 2.1.28 Desktop Client (60 FPS Spectator)"]
```

### ASCII architecture overview

```text
+-----------------------+    +------------------------+    +-----------------------------------+
| MCP Client (LLM)      |    | Custom Bot / Loop      |    | Browser Observability Dashboard   |
+-----------+-----------+    +-----------+------------+    |  dashboard/ (TypeScript Vite)     |
            | MCP (stdio/HTTP)           | HTTP / SDK      |  - Agent roster and live trace    |
            v                            |                 |  - Production and power charts    |
+-----------------------+                |                 |  - 2D map and paged JSONL replay  |
| MCP Server Wrapper    |----------------+                 |  - Pause and directive controls   |
| (HTTP-only to broker) |                                  +-----------------+-----------------+
+-----------+-----------+                                                    ^
            | HTTP REST (single broker, never a 2nd RCON socket)             | WS /ws/events + REST
            v                                                                |
          +------------------------------------------------------------------+
          |   Python FastAPI Bridge Broker (bridge/, port 8000)              |
          |   - Single serialized stdlib asyncio TCP RCON client             |---> runs/<run_id>.jsonl
          |   - Priority queue (control > action > telemetry)                |
          |   - Pause state, directive inbox, zone reservations              |
          +--------------------------------+---------------------------------+
                                           | TCP RCON (127.0.0.1:27025 -> 27015)
                                           v
+------------------------------------------------------------------------------------------------+
| Factorio 2.1.28 Headless Server (Docker, linux/amd64, DLC_SPACE_AGE=false, auto_pause=false)   |
|   - Read-only /repo/server and /repo/mod copied into factorio_data via server/entrypoint.sh    |
|   - Companion Lua Mod (mod/agent_bridge/): /agent_rpc, on_tick tasks, LuaRendering + LuaGui    |
+------------------------------------------+-----------------------------------------------------+
                                           | UDP 34197 (LAN multiplayer)
                                           v
                         +-----------------------------------+
                         | Human Factorio 2.1.28 Client      |
                         | - Live 60 FPS world + annotations |
                         | - PiP bot cam and remote follow   |
                         +-----------------------------------+
```

## Key capabilities

- **Reproducible base-game Docker runtime.** Pins `factoriotools/factorio:2.1.28` on `linux/amd64` with `DLC_SPACE_AGE=false`, `auto_pause: false`, deterministic seed `424242`, and `peaceful_mode: true`. Mounts `./server` and `./mod` read-only at `/repo/` so container UID `845` never modifies host files.
- **Single-writer stdlib RCON broker.** Uses Python stdlib `asyncio` TCP RCON framing with support for payloads larger than 4 KB, priority scheduling (`control > action > telemetry`), immediate socket close on timeout, and `EmptyDictAsList` coercion for empty Lua tables.
- **Hybrid fair-play character contract.** Agents control real `character` entities with collision-aware `request_path` movement, tick-timed mining, real crafting and building recipes, string directions (`"north"`, `"east"`, `"south"`, `"west"`), and structured wide map scans (`scan_resources`, `scan_entities`, `check_placement`).
- **Dual spectator and observability views.** Combines a native 60 FPS in-game Factorio `LuaRendering` and `LuaGui` overlay (entity-anchored labels, auto-fading speech bubbles, 3-second colored inter-bot comm lines, path lines, `256x192` PiP camera, remote-view follow) with a Factorio Industrial Dark TypeScript Vite browser ops console featuring a dedicated full-height `2D Map | DAG Graph | Split` SVG Milestone DAG workspace with clickable Node Inspector drawer, a unified 6-category Blocked Tasks & Remediation Queue, a right-rail `Roster | Comms` Bot Comms Feed with interactive directive composer, an honest Mission Context Strip + unified Mission Control Modal (CLI params, 2-click World Reset, 5-step Reset & Start Swarm macro stepper), Tab 4 Live Logs + LLM Decision Inspector, and strictly read-only `after_seq` paged JSONL replay.
- **Multi-agent ready.** Supports N independent agents on one server with per-agent inventories, action attribution (`storage.entity_owners`), advisory or strict zone reservations with 120-second TTL expiry, and per-agent pause and operator directive workflows.

## Quickstart

Prerequisites: Docker Engine or Docker Desktop with Compose v2, Python 3.11–3.14, and Node.js 20+.

1. Install the bridge package and dashboard dependencies:

```sh
python -m pip install -e "./bridge[dev]"
npm --prefix dashboard install
```

2. Launch the full stack in one command (Docker Factorio `2.1.28`, FastAPI bridge on `:8000`, and Vite dashboard on `:5173`):

```sh
python scripts/dev.py stack
```

3. Open the observability dashboard at `http://127.0.0.1:5173`, join as an optional 60 FPS LAN spectator at `127.0.0.1:34197`, and run the minimal custom bot, the multi-agent Milestone DAG swarm (heuristic or Gemini with `GEMINI_API_KEY`), or connect an LLM via MCP:

```sh
python examples/hello_bot.py
python examples/gemini_swarm.py --mode heuristic --inject-fault
```

4. Run diagnostics, reset the deterministic world save (`seed: 424242`), or run the zero-Docker unit test suites:

```sh
python scripts/dev.py doctor
python scripts/reset_world.py
python -m pytest -m unit -v -W error
npm --prefix dashboard test
python scripts/verify_dashboard_browser.py --json
```

Follow the complete step-by-step tutorial in [docs/run-agents.md](docs/run-agents.md) for multi-agent smelting, zone reservations, MCP setup ([docs/mcp-usage.md](docs/mcp-usage.md)), offline Replay mode, and desktop Factorio `2.1.28` spectating ([docs/setup-server.md](docs/setup-server.md)).

## Roadmap

Delivery is organized into six phased pull requests (`PR-1` through `PR-6`) tracked in [docs/plan.md](docs/plan.md). `PR-3` and `PR-5` run in parallel once `PR-2` freezes the REST and WebSocket contract.

| Unit | Scope | Dependencies | Status |
| :--- | :--- | :--- | :--- |
| `PR-1` | Docker Factorio `2.1.28` base-game server, `server/entrypoint.sh`, deterministic seed, stdlib RCON probe, reset and dev CLI, unit tests | None | Complete |
| `PR-2` | Companion Lua mod core (`mod/agent_bridge/`), native `LuaRendering` and `LuaGui` overlay, FastAPI broker, WebSocket bus, JSONL `RunLogger`, paged replay API, sample fixture | `PR-1` | Complete |
| `PR-3` | Hybrid fair-play character actions (`move_to`, tick-timed `mine_nearest`, `craft_item`, `place_entity`), wide map scans, single-source Pydantic action registry, smelting bot verifier | `PR-2` | Complete |
| `PR-4` | Async and sync Python SDK (`sdk.py`), HTTP-only `FastMCP` server (`mcp_server.py`), `examples/hello_bot.py`, MCP client docs, optional real-LLM smoke runner | `PR-3` | Complete |
| `PR-5` | TypeScript Vite browser observability dashboard (`dashboard/`), Factorio Industrial Dark layout, `LiveMapCanvas`, `TelemetryCharts`, `AgentRoster`, Live vs. Replay mode isolation | `PR-2` | Complete |
| `PR-6` | Multi-agent coordination (`say`, chart tags, zone reservations with 120s TTL), per-agent comparison panel, 2-agent iron and copper verifier, full replay tutorial | `PR-4`, `PR-5` | Complete |
| `PR-7` | Phase 2 world-event interrupts, `AlertCoalescer`, 60 Hz damage-retreat reflexes, `repair_entity`, `scan_hostiles`, `POST /api/batch` 1-tick RPC, optional SQLite `EventSink` | `PR-6` | Complete |
| `PR-8` | Deterministic `MilestoneDagReconciler`, `GET/POST /api/dag` (`dag_update`), `examples/gemini_swarm.py` (`--mode heuristic|gemini`, `--inject-fault`), Dashboard Tab 3 (`Milestone DAG`) | `PR-7` | Complete |
| `PR-9` | Long-horizon control plane (`/api/swarm/control`, `/api/dag/goal`, `/api/swarm/commands`, `/api/telemetry/llm`, `/api/checkpoints`, `/api/drills/*`), human-entity co-op protection, `scan_water_edges`, steam power & automation swarm presets | `PR-8` | Complete |
| `PR-10` | Inter-bot `message_agent` with speech bubbles & 3s comm lines (`comms` events), Lua `handle_batch` allowlist, Dashboard Mission Pill/Command Popover, Tab 4 `Live Logs` + LLM Decision Inspector, interactive Roster & Map tile controls | `PR-9` | Complete |
| `PR-11` | Operator lifecycle macros (`POST /api/world/reset`, `POST /api/swarm/launch`, `POST /api/swarm/stop`, `GET /api/swarm/runner`, 5-step `POST /api/macros/reset-and-run`), Lua `scan_buildable_area` & `perimeter_clear_tiles`, in-game Mission HUD | `PR-10` | Complete |
| `PR-12` | Upfront 5-district terrain planner, `green_science` 7-agent swarm preset (1.8 MW steam power, 4 Labs, 6+ Assemblers, Red & Green Science), `craft_tree` chunking, per-node `RuntimeBlocker` | `PR-11` | Complete |
| `PR-13` | Full-height `2D Map \| DAG Graph \| Split` interactive SVG DAG workspace + Node Inspector, unified 6-category Blocked Queue, right-rail Bot Comms Feed + composer, Mission Context Strip + Mission Control Modal (CLI params, 5-step macro stepper), headless Chrome CDP browser verifier (`scripts/verify_dashboard_browser.py`) | `PR-12` | Complete |

## Documentation and ADRs

### Guides and specifications

| Document | Type | Description |
| :--- | :--- | :--- |
| [docs/run-agents.md](docs/run-agents.md) | Tutorial | End-to-end walkthrough: `dev.py stack`, dashboard, LAN spectator, `examples/hello_bot.py`, MCP, multi-agent zones, and Replay mode. |
| [docs/setup-server.md](docs/setup-server.md) | How-to | Boot the Docker base-game server, probe RCON, reset the save, and join from desktop Factorio. |
| [docs/mcp-usage.md](docs/mcp-usage.md) | How-to | Configure `factorio-mcp` for Claude Desktop, Cursor, Gemini CLI, and streamable HTTP, plus `factorio://guide`. |
| [docs/reference.md](docs/reference.md) | Reference | REST API endpoints, `WS /ws/events` contract, MCP tool catalog, and structured error codes. |
| [docs/investigation.md](docs/investigation.md) | Explanation | Factorio 2.0 Lua API channels, native overlay mechanics, `LuaFlowStatistics` telemetry, and 2.0 engine gotchas. |
| [docs/plan.md](docs/plan.md) | Reference | Locked decisions, core data shapes, REST and WebSocket contract, UI spec, and `PR-1` through `PR-6` checklists. |
| [docs/test-plan.md](docs/test-plan.md) | Reference | Unit, live, performance, and optional LLM smoke test matrix across every delivery unit. |
| [TODOS.md](TODOS.md) | Reference | Explicitly deferred items and the triggers that bring them into scope. |
| [AGENTS.md](AGENTS.md) | Governance | Enforced branching, Conventional Commits, and strict zero-shared-context Dev, Review, and Testing agent rules. |
| [CONTRIBUTING.md](CONTRIBUTING.md) | How-to | Branch prefixes, Release Please semver mapping, ADR authoring steps, and local test commands. |

### Architecture Decision Records

All locked architectural decisions are indexed in [docs/adr/README.md](docs/adr/README.md):

| ADR | Title | Status |
| :--- | :--- | :--- |
| [0001](docs/adr/0001-lua-rcon-bridge-architecture.md) | Lua companion mod and single-writer RCON bridge | Accepted |
| [0002](docs/adr/0002-base-game-docker-runtime-and-entrypoint.md) | Base-game Docker runtime and read-only entrypoint copy | Accepted |
| [0003](docs/adr/0003-hybrid-fair-play-and-async-tick-contract.md) | Hybrid fair-play character rules and async tick contract | Accepted |
| [0004](docs/adr/0004-native-overlay-and-browser-observability.md) | Native Factorio overlay and TypeScript Vite browser observability | Accepted |
| [0005](docs/adr/0005-release-please-and-isolated-agent-workflow.md) | Release Please automation and isolated three-agent workflow | Accepted |
| [0006](docs/adr/0006-tiered-control-frequency-and-policy-agnostic-broker.md) | Tiered control frequency and policy-agnostic broker | Accepted |
| [0007](docs/adr/0007-long-horizon-control-plane-and-live-intervention.md) | Long-horizon control plane, live intervention, and co-op safety primitives | Accepted |
| [0008](docs/adr/0008-inter-agent-comms-overlay-and-console-control.md) | Inter-agent comms overlay, batch allowlist, and browser ops console | Accepted |

## Development workflow

This repository enforces automated semantic releases and isolated multi-agent verification:

1. **Feature branches and Conventional Commits.** Work on typed branches (`feat/<slug>`, `fix/<slug>`, `docs/<slug>`, `ci/<slug>`, `chore/<slug>`). GitHub Actions (`.github/workflows/ci.yml`) validates pull request titles against Conventional Commits and runs `pytest -m unit -v -W error` on Python 3.12.
2. **Automated releases.** Merging Conventional Commits to `main` triggers Release Please (`.github/workflows/release-please.yml`) to maintain version bumps (`.release-please-manifest.json`, `release-please-config.json`) and `CHANGELOG.md`.
3. **Strict zero-shared-context agent isolation.** Every pull request passes sequentially through three independent sessions with zero shared conversation history: a **Dev Agent** that implements the branch, a **Review Agent** that audits only `git diff main...HEAD` and repo docs, and a **Testing Agent** that runs unit, live, and performance checks independently and reports raw evidence.

See [AGENTS.md](AGENTS.md) and [CONTRIBUTING.md](CONTRIBUTING.md) for the complete protocol.
