# Architecture Decision Records

This directory records the locked architectural decisions for the Factorio multi-agent project. Each record captures the context, the chosen design, the alternatives considered, and the resulting tradeoffs.

## Index

| ID | Title | Status | Date | Summary |
| :--- | :--- | :--- | :--- | :--- |
| [0001](0001-lua-rcon-bridge-architecture.md) | Lua companion mod and single-writer RCON bridge | Accepted | 2026-12-28 | Use a Factorio 2.0 Lua companion mod, stdlib `asyncio` TCP RCON client, and FastAPI/MCP broker instead of screen capture, UDP, or FLE. |
| [0002](0002-base-game-docker-runtime-and-entrypoint.md) | Base-game Docker runtime and read-only entrypoint copy | Accepted | 2026-12-28 | Pin `factoriotools/factorio:2.1.28` on `linux/amd64` with `DLC_SPACE_AGE=false`, `/repo/*:ro` copy via `server/entrypoint.sh`, host RCON port `27025`, and `auto_pause: false`. |
| [0003](0003-hybrid-fair-play-and-async-tick-contract.md) | Hybrid fair-play character rules and async tick contract | Accepted | 2026-12-28 | Combine fair-play character entities with wide map inspection, non-blocking Lua tick tasks with `await_completion`, string directions, `EmptyDictAsList`, and one Pydantic action registry. |
| [0004](0004-native-overlay-and-browser-observability.md) | Native Factorio overlay and TypeScript Vite browser observability | Accepted | 2026-12-28 | Pair native `LuaRendering` and `LuaGui` PiP/remote-view follow with a Factorio Industrial Dark Vite dashboard sharing one `RunLogger` JSONL log, bounded WebSocket bus, and `after_seq` replay. |
| [0005](0005-release-please-and-isolated-agent-workflow.md) | Release Please automation and isolated three-agent workflow | Accepted | 2026-12-28 | Automate versioning with Release Please and Conventional Commits, require feature-branch PRs, and enforce zero-shared-context separation across Dev, Review, and Testing agents. |
| [0006](0006-tiered-control-frequency-and-policy-agnostic-broker.md) | Tiered control frequency and policy-agnostic broker | Accepted | 2026-12-29 | Partition control across 60 Hz in-Lua actuation, 2–15 Hz HTTP/WS fast loops, and 0.05–0.5 Hz strategic coordinators/evaluators over one policy-agnostic broker. |
| [0007](0007-long-horizon-control-plane-and-live-intervention.md) | Long-horizon control plane, live intervention, and co-op safety primitives | Accepted | 2027-01-01 | Add broker-owned swarm control, commands, LLM telemetry, checkpoints, sandboxed drills, human-entity protection, and Factorio 2.1 shoreline/tree/delta-DAG primitives. |
| [0008](0008-inter-agent-comms-overlay-and-console-control.md) | Inter-agent comms overlay, batch allowlist, and browser ops console | Accepted | 2027-01-01 | Add `message_agent` with `storage`-backed speech bubbles & 3s comm lines, `comms` events, Lua `handle_batch` gameplay allowlist, and Dashboard Mission/Logs/Roster/Tile console controls. |
| [0009](0009-operator-lifecycle-macros-and-terrain-planner.md) | Operator lifecycle macros, in-game mission HUD, and upfront terrain planner | Accepted | 2027-01-01 | Add single-writer RCON maintenance mode, world reset/swarm runner/macro APIs, in-game `sync_mission_overlay`, script-craft trigger-tech unlock, `scan_buildable_area`, and 5-district `BaseLayoutPlanner`. |

## Authoring rules

1. Name each file `NNNN-short-kebab-slug.md` using the next four-digit number.
2. Include these five `##` sections in order: `Status`, `Context`, `Decision`, `Alternatives considered`, and `Consequences`.
3. Add the new record to the index table above in the same pull request.
4. Keep accepted records immutable in meaning. If a later change reverses a decision, write a new ADR and update the older ADR's `Status` section to `Superseded by NNNN`.
