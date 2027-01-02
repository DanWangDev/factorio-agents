# Run Single and Multi-Agent Factorio Games

This tutorial walks from a fresh `git clone` to watching multiple fair-play AI agents smelt iron and copper concurrently in Factorio `2.1.28`, inspecting live overlays and zone reservations in the browser dashboard and desktop Factorio client, and replaying recorded runs offline.

## Prerequisites

- **Docker Engine or Docker Desktop** with Compose v2
- **Python 3.11–3.14**
- **Node.js 20+** (for the browser observability dashboard)
- *(Optional)* Desktop **Factorio `2.1.28`** client with **Space Age disabled** to spectate live at 60 FPS over LAN

---

## Step 1: Clone and install dependencies

```sh
git clone <your-repo-url> factorio
cd factorio
python -m pip install -e ./bridge
npm --prefix dashboard install
```

Create your local `.env` from `.env.example` (or let `scripts/dev.py` create it automatically on first boot):

```sh
cp .env.example .env
```

Default `.env` values pin `FACTORIO_VERSION=2.1.28`, `DLC_SPACE_AGE=false`, localhost-only RCON (`127.0.0.1:27025`), FastAPI bridge port `8000`, and dashboard origin `http://localhost:5173`.

---

## Step 2: Launch the full local stack in one command

Start the Docker Factorio `2.1.28` server, the single-writer FastAPI bridge broker (`:8000`), and the Vite observability dashboard (`:5173`) together:

```sh
python scripts/dev.py stack
```

When ready, the terminal prints every endpoint:

- **Observability Dashboard:** `http://127.0.0.1:5173`
- **FastAPI Bridge & Swagger Docs:** `http://127.0.0.1:8000/docs`
- **Factorio LAN Spectator:** `127.0.0.1:34197` (UDP)
- **Factorio RCON:** `127.0.0.1:27025` (localhost only)

> Press `Ctrl+C` in the `dev.py stack` terminal to stop the bridge and dashboard cleanly. The Factorio container continues running until you run `python scripts/dev.py down`.
>
> To check server health, active mods, `/agent_rpc`, and tick rate at any time, run `python scripts/dev.py doctor` in another terminal.

---

## Step 3: Open the Dashboard and (optional) Desktop Spectator

### Browser Observability Dashboard

Open [http://127.0.0.1:5173](http://127.0.0.1:5173) in your browser:

- **Top Command Bar & Mission Context Strip:** `LIVE` / `REPLAY` mode switcher, 4-state connection badge (hidden in clean Replay mode alongside live-only mutation controls), live Tick / UPS / Research readout, **Mission Control** modal trigger, `Pause All`, world-space `Overlay` toggle, and `?` Keyboard Shortcuts modal. Below the header, the **Mission Context Strip** hosts the top-level workspace mode switcher (`2D Map | DAG Graph | Split`), preset badge (`green_science`, `steam_power`, `smelting`, `red_science`, `automation`), honest effective policy mode (`Gemini`, `Heuristic`, `LLM ERR → Heuristic`, `FROZEN`), active goal, `map_seed`, runner status, and `X/Y DONE` milestone counter.
- **Mission Control Modal:** Unified operator modal wired to `/api/world/reset`, `/api/swarm/launch`, `/api/swarm/stop`, `/api/swarm/runner`, `/api/macros/reset-and-run`, and `/api/runs/{id}/metadata` — exposes CLI parameters (`preset`, `mode`, `seed`, `duration_s`, `inject_fault`, `goal`, `strategy`, `budget_cap_usd`, `max_rpm`, `auto_expand_phases`), 2-click confirmed World Reset / Freeze LLM (restoring pre-freeze mode on unfreeze) / Crisis Drills, and a **1-click "Reset World + Set Goal + Start Swarm" 5-step macro** with live step progress. Strictly read-only in Replay mode.
- **2D Factory Map & Full-Height Interactive DAG Graph (`2D Map | DAG Graph | Split`):**
  - **2D Map:** Y-down chunk grid (`32x32`), wheel-zoom-to-cursor, drag-pan, 60-step agent trails, parent-to-subagent delegation lines, 3-second inter-bot **comm-line flashes + staggered speech bubbles**, collision-avoiding landmark labels, colored **zone reservation rectangles**, and **Right-click / `Shift+Click` tile direct controls** (move selected bot, send tile directive, reserve 16×16 zone, copy coords).
  - **DAG Graph:** Full-height interactive SVG topological DAG (`dagLayout.ts`) with zoom/pan/`Fit Graph`, curved status-aware Bézier edges (red pulse on blocking edges, amber flow on `RUNNING`, green on `DONE`), progress bars, assigned bot badges, collapsible Patch History, and a clickable **Node Inspector Side-Drawer** (`done_rule`, `invariant_rule`, `depends_on`, blocking reasons, and Live-only 1-click `Retry Node`, `Force Replan`, `Reset Assigned Bot`, `Focus Map`, and inline quick directive).
- **Resizable Analytics Dock (`1`–`4`):** Switch between **Telemetry** (Top-5 items/min production/consumption + electric grid load), **Agent Comparison** (per-agent `mined`, `crafted`, `placed`, server-attributed `owned_entities`, error rate, active zones, and Coordinator → Sub-Agent team rollups), **Blocked** (unified 6-category remediation queue aggregating `DAG_DEGRADED`, `DAG_BLOCKED`, tick-based `AGENT_STUCK`, auto-clearing `PATH_OR_TASK_ERROR`, `AGENT_PAUSED`, and `CRISIS_ALERT` / `LLM_THROTTLED` with Live 1-click actions and strictly read-only Replay `Jump #seq` + `Focus Map`), and **Live Logs** (wrapping filter bar with `telemetry` and `map_landmark` off by default, smart auto-scroll pause, Replay `Jump #seq`, and a dedicated **LLM Decision Inspector** + rolling LLM Summary bar).
- **Right Rail (`Roster | Comms`):** Switch between **Agent Roster** (`+ Spawn`, expandable Agent → Sub-Agent cards auto-expanding on map click, task progress/ETA, tick-based `STUCK` badge, inventory slot load bar, `Center Map`, `Cancel Task`, 2-click `Despawn`, per-agent `Pause` / `Resume`, and directives) and **Bot Comms Feed** (unread count badge, merged `comms` + operator directive lifecycle bubbles with participant filters, `Focus Map` vector highlighting, `Reply`, and a pinned interactive composer locked in Replay mode).

### Desktop Factorio 2.1.28 LAN Spectator (Optional)

1. Sync the companion `agent_bridge` mod into your local Factorio desktop `mods/` directory so you never hit the infinite "Sync mods with server" popup on a fresh clone:

```sh
python scripts/dev.py sync-client-mod
```

> Pass `--mods-dir /path/to/Factorio/mods` if your desktop Factorio install uses a custom data directory.

2. Launch Factorio `2.1.28` and disable Space Age under **Mods** so only `base` and `agent_bridge` are enabled (see [docs/setup-server.md](setup-server.md)).
3. Go to **Multiplayer → Connect to address** and enter `127.0.0.1:34197`.
4. Click the **Agents: N** button in the top-left corner to open the native `LuaGui` spectator sidebar, pin any bot to the `256x192` PiP camera, or click **Follow** to lock remote view onto a bot.

---

## Step 4: Run your first single-agent bot

In a second terminal (while `dev.py stack` is running), run the minimal synchronous Python SDK example:

```sh
python examples/hello_bot.py
```

`hello_bot.py` spawns `hello-1` (`starter_kit="freeplay"`), scans for `iron-ore`, walks to the nearest tile along a dashed `request_path` line, and mines 5 iron ore over real mining time. Watch `hello-1` move simultaneously on the browser map and in the Factorio window.

---

## Step 5: Connect an LLM client via MCP

`factorio-mcp` wraps the FastAPI broker over HTTP (never opening a competing RCON socket) and exposes all 25 `ACTION_REGISTRY` actions (including `say`, `message_agent`, `add_chart_tag`, `scan_water_edges`), `reserve_zone` / `list_reservations` / `release_reservation`, directives, and the `factorio://guide` resource.

Copy-paste the snippet for **Claude Desktop**, **Cursor**, **Gemini CLI**, or **Streamable HTTP** from [docs/mcp-usage.md](mcp-usage.md). For example, in Claude Desktop (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "factorio": {
      "command": "python",
      "args": ["-m", "factorio_bridge.mcp_server", "--transport", "stdio"],
      "env": {
        "PYTHONPATH": "/ABS/PATH/TO/factorio/bridge/src",
        "FACTORIO_BROKER_URL": "http://127.0.0.1:8000"
      }
    }
  }
}
```

Prompt your LLM: *"Read `factorio://guide`, spawn as `eng-1`, reserve a zone around the nearest iron patch, announce it with `say`, place a chart tag, and start smelting iron plates."*

---

## Step 6: Run coordinated multi-agent smelting (Iron + Copper)

Multiple agents can bootstrap symmetrically on one server (`starter_kit="freeplay"` gives each engineer a starting burner mining drill and stone furnace) while coordinating work areas with **zone reservations**, **in-game chat (`say`)**, and **map chart tags (`add_chart_tag`)**.

To run the full concurrent multi-agent scenario (resets the world to deterministic `seed: 424242`, spawns coordinator `eng-1`, child scout `eng-1-scout`, and engineer `eng-2`, reserves non-overlapping strict iron and copper smelting zones, smelts `>= 10 iron-plate` and `>= 10 copper-plate` concurrently, verifies per-agent `owned_entities` attribution, and measures UPS + RSS):

```sh
python scripts/verify_pr6_multiagent.py --perf-seconds 30
```

> If `python scripts/dev.py stack` is already running, pass `--bridge-url http://127.0.0.1:8000` so the verifier streams directly into your live dashboard session!

### How zone reservations work

- **Advisory vs. Strict locks:** `POST /api/reservations` (or MCP `reserve_zone`) checks axis-aligned bounding box overlaps and `task_key` collisions against other agents.
  - With `strict: false` (default), overlapping claims succeed and return structured conflict warnings in `conflicts`.
  - When either the incoming claim or an existing conflicting claim has `strict: true`, the broker rejects the overlap with HTTP `409 Conflict` (`RESERVATION_CONFLICT`).
- **120-second heartbeat TTL:** Every reservation expires automatically after `ttl_s` (default `120 s`, configurable `10–600 s`) unless renewed via `POST /api/reservations/{reservation_id}/renew`. Reservations are also released automatically when an agent is despawned, dies, or `/api/reset` runs.
- **Dual rendering:** Active spatial reservations appear as translucent colored boxes with corner labels (`agent_id: label`) in both Factorio (`LuaRendering`) and the browser dashboard's `LiveMapCanvas`.

---

## Step 7: Run the Milestone DAG + Gemini Swarm (`examples/gemini_swarm.py`)

`examples/gemini_swarm.py` runs a concurrent multi-bot swarm (`coord-1` coordinator + `iron-1`, `copper-1`, and `scout-1` mounted under `parent_agent_id="coord-1"`) coordinated by `MilestoneDagReconciler` (`POST /api/dag` → `dag_update` events streamed live to the Dashboard **Milestone DAG** tab and recorded in `runs/<run_id>.jsonl`).

### Zero-API-key heuristic mode (with optional live fault injection)

Run immediately without any external LLM key, and pass `--inject-fault` to watch live `DONE -> DEGRADED -> Coordinator Patch -> Rebuild -> DONE` recovery in both Factorio and the Dashboard **Milestone DAG** tab:

```sh
python examples/gemini_swarm.py --mode heuristic --inject-fault
```

### Full 7-Agent Red + Green Science preset (`--preset green_science`)

Run the full upfront-planned 5-district base (`Hub: Depot`, `District: Iron Row` strictly off-ore, `District: Copper Row` strictly off-ore, `District: Steam Strip` with 1.8 MW `2x steam-engine` + Power Pole Trunk, and `District: Science & Assembly` with 4 powered Labs + 6+ powered Assembling Machine 1s producing Red & Green Science for dual-pack `landfill` research):

```sh
python examples/gemini_swarm.py --preset green_science --mode heuristic --duration 900
```

Or run the end-to-end live verifier against deterministic `seed=424242`:

```sh
python scripts/verify_red_green_science.py --json
```

### Real Gemini Swarm mode (`GEMINI_API_KEY`)

Install the optional LLM extra (`google-genai`), set `GEMINI_API_KEY`, and launch the event-driven patch-only Coordinator + concurrent short-context Gemini worker loops:

```sh
python -m pip install -e "./bridge[llm]"
export GEMINI_API_KEY="your-api-key"
python examples/gemini_swarm.py --mode gemini --model gemini-2.5-flash --coordinator-model gemini-2.5-flash
```

> With `--mode auto` (default), the runner automatically selects `gemini` when `GEMINI_API_KEY` and `google-genai` are available and falls back to `heuristic` otherwise. Pass `--duration 0` to keep the swarm running until `Ctrl+C`, or run `python scripts/verify_pr8_swarm.py --json` for the end-to-end fault-recovery verifier.

---

## Step 8: Replay recorded runs offline

Every broker session writes an atomic JSONL event log to `runs/<run_id>.jsonl` containing telemetry snapshots, actions, thoughts, control events, errors, landmarks, and zone reservation transitions.

1. In the browser dashboard (`http://127.0.0.1:5173`), click **REPLAY** in the top bar (or pick any run from the run dropdown).
2. The top bar switches to **READ-ONLY REPLAY** and locks all live mutation buttons (`Pause`, `Overlay`, directives).
3. Use the scrubber, **Play / Pause** (`Space`), **1x / 2x / 5x / 10x** speed, **Prev / Next Event** (`ArrowLeft` / `ArrowRight`), and **Stride** (`1x / 5x / 10x` telemetry downsampling that keeps every discrete event) to inspect any moment of the run, including the **Agent Comparison** tab and historical zone rectangles.
4. Click **LIVE** (or **Return to Live**) to resume live WebSocket streaming with automatic `after_seq` catch-up.

Replay works even when the Docker Factorio container is stopped (`python scripts/dev.py down`) as long as the FastAPI bridge (`factorio-bridge`) is serving `/api/runs`.

---

## Next steps

- Full REST, WebSocket, MCP tool, and error code catalog: [docs/reference.md](reference.md)
- MCP client configuration details and optional LLM smoke test: [docs/mcp-usage.md](mcp-usage.md)
- Headless server internals and desktop spectator troubleshooting: [docs/setup-server.md](setup-server.md)
