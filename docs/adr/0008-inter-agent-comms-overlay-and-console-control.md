# 0008. Inter-agent comms overlay, batch allowlist, and browser ops console

## Status

Accepted on 2027-01-01.

## Context

With the PR-9 long-horizon control plane (`GET`/`POST /api/swarm/control`, `POST /api/dag/goal`, `/api/swarm/commands`, `/api/telemetry/llm`, `/api/checkpoints`, `/api/drills/*`) live in the FastAPI broker, two operator-experience and safety gaps remained:

1. **Invisible inter-bot dialogue.** Multi-agent swarms coordinated silently through broker state or global chat (`say`), making it hard for human spectators in Factorio or the browser dashboard to see which bot was talking to which teammate (e.g., task dispatch, Shared Depot handoffs, power-online notifications, and fault-rebuild alerts).
2. **Command-line-only operator controls and log inspection.** Operators still had to use curl or scripts to edit the live goal, freeze LLM calls, trigger checkpoints/drills, spawn/despawn/cancel individual bots, inspect structured `llm_call` decisions, or issue tile-targeted commands, and `handle_batch` in Lua used a small denylist instead of an explicit gameplay-action allowlist.

## Decision

Extend the `agent_bridge` Lua mod, FastAPI broker/SDK/MCP stack, and TypeScript Vite dashboard with unified inter-agent communication events and interactive read-only-safe browser console controls:

1. **Direct inter-bot messaging (`message_agent`) and auto-fading visual comms.**
   - Add fair-play action `message_agent(to_agent_id, message)` (`<= 160` chars, rejecting self-messages and missing recipients) to `mod/agent_bridge/coordination.lua`, `ACTION_REGISTRY` (25 actions total), `sdk.py` (with `SAFE_IDENTIFIER_RE` validation on both IDs), and `mcp_server.py`.
   - Upgrade `mod/agent_bridge/overlay.lua` to render save-safe `storage`-backed speech bubbles (~330 ticks / 5.5 s, truncated to 56 chars, replacing any prior active bubble per sender) for both `say` and `message_agent`, plus 3-second (`180`-tick) sender-colored communication lines (`rendering.draw_line`) for `message_agent`. Expire handles on `on_tick` and destroy them immediately on `overlay_enabled=false`, agent despawn/death, or world init/config change.
   - Emit structured `EventEnvelope(kind="comms")` (`comm_kind="broadcast" | "direct"`, including positions) on both `say` and `message_agent` so live WebSockets, JSONL `RunLogger`, SQLite `EventSink`, and Dashboard Replay all capture inter-bot dialogue and render 3-second comm-line flashes on `LiveMapCanvas`.
2. **Lua `handle_batch` gameplay allowlist and strict finite floats.**
   - Replace `BATCH_DISALLOWED_ACTIONS` with an explicit `BATCH_ALLOWED_ACTIONS` allowlist covering only the 25 gameplay actions in `ACTION_REGISTRY`, blocking all admin/control RPCs (`spawn_agent`, `despawn_agent`, `set_agent_paused`, `set_overlay_enabled`, `sync_zone_overlays`, `save_checkpoint`, `trigger_drill`, `batch`) at the Lua boundary as well as the broker boundary.
   - Enforce `allow_inf_nan=False` on `budget_cap_usd`, `latency_ms`, and `est_cost_usd` in `models.py`.
   - Expose convenience route `POST /api/agents/{agent_id}/cancel` delegating to `cancel_task`.
3. **Browser ops console upgrades preserving the 3-region layout and Replay isolation.**
   - Add a **Mission Pill + Swarm Command Popover** in `ControlBar.tsx` and inline **Mission Command Bar** in `DagProgressView.tsx` (goal editor, presets, Gemini/Heuristic toggle, `Freeze LLM -> Heuristic Fallback`, `Force Replan`, `Save Checkpoint`, and sandboxed Crisis Drills).
   - Add **Tab 4: `Live Logs`** (`LiveLogsPanel.tsx`) with agent/kind/severity/search filters (`telemetry` off by default), smart auto-scroll pause, Replay `Jump #seq`, and a dedicated **LLM Decision Inspector** + rolling LLM Summary bar in both Live and Replay modes.
   - Extend `AgentRoster.tsx` (`+ Spawn` inline form, 2-click `Despawn`, `Cancel Task`, `Center Map`, Quick Directive chips, task progress/ETA, 20 s `STUCK` badge, inventory slot load bar), `LiveMapCanvas.tsx` (3 s comm-line flashes + right-click / `Shift+Click` tile context menu with amber ping ring), and `App.tsx` (`?` Keyboard Shortcuts modal). All mutating console APIs remain strictly blocked by `ReplayReadOnlyError` in Replay and Offline modes.

## Alternatives considered

- **Adding a separate chat/logs side panel outside the 3-region workspace.** Would crowd narrow `1280px` and split-screen (`640px`) viewports; docking `Live Logs` as Tab 4 in the existing Analytics Dock and tucking swarm controls into a compact Mission Pill popover preserves the clean 3-region Factorio Industrial Dark layout.
- **Rendering speech bubbles and comm lines purely in the browser dashboard.** Would leave desktop Factorio 60 FPS LAN spectators blind to inter-bot coordination; storing short-TTL `LuaRenderObject` handles in `storage` gives live in-game visibility with deterministic save-safe cleanup.

## Consequences

- Human spectators in both Factorio and the browser dashboard immediately see bot-to-bot coordination via color-coded speech bubbles, 3-second communication lines, and filterable `comms` logs in Live and Replay modes.
- Operators can steer goals, freeze LLMs, spawn/cancel/despawn bots, issue tile commands, and run checkpoints or crisis drills directly from the browser without breaking Replay read-only isolation.
- `ACTION_REGISTRY` expands additively to 25 actions (`message_agent`), and `EventEnvelope.kind` adds `"comms"`, remaining backward-compatible with existing replay logs and clients.
