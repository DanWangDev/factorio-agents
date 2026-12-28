# 0001. Lua companion mod and single-writer RCON bridge

## Status

Accepted on 2026-12-28.

## Context

Factorio 2.0 mods run inside a deterministic Lua sandbox and cannot open arbitrary TCP connections or call external HTTP APIs. External AI agents and observability tools need exact tile coordinates, exact inventory counts, deterministic state snapshots, headless replayability, and safe multi-agent concurrency without running one graphical Factorio client per bot.

## Decision

Connect external agents to Factorio 2.0 through a three-layer bridge:

1. **Companion Lua mod (`mod/agent_bridge/`).** Register a structured `/agent_rpc` command via `commands.add_command` guarded by `if not rcon then return end`. Wrap dispatch in `pcall`, decode single-line escaped JSON or base64 payloads with `helpers.json_to_table`, execute deterministic simulation logic inside the game tick loop, and print structured responses with `rcon.print(helpers.table_to_json(resp))`.
2. **Single-writer Python FastAPI broker (`bridge/`).** Hold one TCP RCON connection to Factorio using Python stdlib `asyncio` and `struct`. Pack each length-prefixed frame in a single `writer.write` plus `drain`, read `readexactly(4)` with size bounds `10 <= size <= 4_194_304` and a `b'\x00\x00'` trailer check (reassembling responses larger than 4 KB without sending empty Valve sentinel packets), serialize requests through a priority queue (`control > action > telemetry`), and close the socket immediately on any timeout or I/O error so unread bytes cannot corrupt later frames.
3. **HTTP-only SDK and MCP wrapper (`bridge/src/factorio_bridge/sdk.py`, `mcp_server.py`).** Expose both a Python SDK and a `FastMCP` server (`stdio` and streamable HTTP) that talk to the FastAPI broker over HTTP REST and never open a competing RCON socket.

## Alternatives considered

- **Screen-capture and OS mouse/keyboard automation.** Fragile across monitor scaling, camera zoom, and window focus. Requires one graphical client per agent and cannot read exact inventory counts or entity IDs.
- **Factorio 2.0.59+ local UDP helpers (`helpers.send_udp` and `helpers.recv_udp`) as primary RPC transport.** Uses a 256 KB OS receive buffer that drops datagrams silently during saves, pauses, or bursts, provides no delivery ordering, and requires `--enable-lua-udp`.
- **Adopting Factorio Learning Environment (FLE) directly.** Carries Factorio 1.1 heritage and a heavy research dependency tree, and does not include our native in-game spectator overlay or unified browser observability pipeline.
- **Raw `/c` Lua string injection on every turn.** Disables achievements on first use, mixes transport framing with game logic, and increases escaping and runtime error risk.

## Consequences

- Every connected multiplayer spectator stays in lockstep sync because all mutations run sequentially inside Factorio's deterministic tick loop.
- One serialized RCON connection eliminates socket contention across concurrent agents, telemetry polling, and operator pause commands.
- Using Python stdlib `asyncio` removes dependence on unmaintained third-party RCON packages and supports Python 3.11 through 3.14 cleanly.
- The team owns and maintains the companion Lua mod actions and RCON framing tests (`bridge/tests/test_server_config.py` and `bridge/tests/test_broker.py`).
- Single-request RCON round trips are bounded by Factorio's 16.67 ms (60 UPS) tick interval, which requires multi-tick actions to run asynchronously (see [ADR 0003](0003-hybrid-fair-play-and-async-tick-contract.md)).
