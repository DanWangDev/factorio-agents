# 0004. Native Factorio overlay and TypeScript Vite browser observability

## Status

Accepted on 2026-12-28.

## Context

Watching external agents play Factorio requires two distinct views. Inside the Factorio 2.0 desktop client, a human spectator wants 60 FPS world-anchored labels, path lines, claimed zone boxes, and quick camera switching without leaving the game. Outside the game, an engineer wants production and power curves, full agent thought traces, pause and directive controls, multi-agent comparisons, and offline replay of completed runs. Factorio 2.0 also replaced integer `LuaRendering` IDs with `LuaRenderObject` handles and removed `LuaPlayer.open_map` in favor of `defines.controllers.remote` plus `player.centered_on`.

## Decision

Split live visualization and deep observability across two UIs fed by one broker event pipeline:

1. **Native in-game overlay (`mod/agent_bridge/overlay.lua`).** Draw world-space agent labels, dashed path lines, target outlines, and claimed zone boxes using `LuaRendering` (`LuaRenderObject` handles verified with `.valid` and removed with `.destroy()`). Render a collapsible `LuaGui` spectator sidebar stored per player in `storage.spectators[player_index]` with zero textboxes (preserving `WASD`, `M`, `E`, and `Esc` hotkeys), separating a `256x192` Picture-in-Picture `camera` widget from main-viewport `[Follow]` via `player.set_controller{type = defines.controllers.remote}` and `player.centered_on = entity`.
2. **Factorio Industrial Dark browser dashboard (`dashboard/`).** Build a TypeScript Vite web app (`#141619` canvas, `#1D2026` panels, `#2A2F38` borders, `#E89B2D` accent, shared Okabe-Ito agent palette) with a fixed 48px Top Command Bar and a 3-Region Workspace (`LiveMapCanvas`, tabbed `TelemetryCharts` and `AgentComparison`, and `AgentRoster`). Enforce strict Live vs. Replay mode isolation so replay locks all live mutation buttons, and support split-screen layouts down to 640px width.
3. **Single `RunLogger` JSONL bus, bounded WebSocket fan-out, and `after_seq` replay.** Guard writes and `rotate()` on `runs/<run_id>.jsonl` with an `asyncio.Lock` and atomic newline-terminated flushes. Broadcast live events over `WS /ws/events` using one dedicated writer task and a bounded `asyncio.Queue(maxsize=64)` with a 5-second send timeout per browser client (dropping oldest `telemetry` frames or closing slow consumers with code `1008`). Serve offline and active replay through `GET /api/runs/{run_id}/index` and `GET /api/runs/{run_id}/events?after_seq=0&limit=500&stride=1`, where `stride` downsamples only `telemetry` snapshots while preserving every discrete action, thought, control, and error event.

## Alternatives considered

- **External OS-level transparent overlay window.** Breaks on DPI scaling, monitor moves, camera pan, and zoom, requires OS-specific window hooks, and cannot anchor path lines cleanly to moving entities.
- **Placing full charts, replay scrubbing, and LLM logs inside Factorio `LuaGui`.** Clutters the game viewport, lacks smooth interactive charting, and cannot inspect runs when Factorio is offline.
- **Loading complete JSONL logs into browser memory in one request.** Degrades scrubbing and stalls rendering on 10,000-event multi-agent runs.
- **Unbounded WebSocket broadcast buffers.** Allows one stalled browser tab to accumulate unbounded RAM or block the broker event loop.

## Consequences

- Spectators get pixel-locked 60 FPS world annotations on Windows, macOS, and Linux using only the standard Factorio client and companion mod.
- Engineers can inspect live factory telemetry, pause or send directives to individual agents, and scrub past JSONL logs even when Docker is stopped.
- Slow browser clients are isolated by per-connection bounded queues and never slow down RCON traffic or Factorio UPS.
- Two UI implementations (Lua and TypeScript) share the frozen REST and WebSocket event envelope, requiring contract tests (`bridge/tests/test_broker.py` and `dashboard/tests/replay.test.ts`) to prevent schema drift.
