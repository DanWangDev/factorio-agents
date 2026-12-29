# 0006. Tiered control frequency and policy-agnostic broker

## Status

Accepted on 2026-12-29.

## Context

Factorio runs its deterministic simulation at 60 ticks per second (`16.67 ms` per tick), whereas AI policies span three orders of magnitude in decision latency:

- Reflexive actuation and collision safety need sub-second to 60 Hz responsiveness.
- Learned fast-loop controllers (RL policies, behavior trees, hierarchical planners) operate at roughly `2` to `15 Hz` and require non-blocking action dispatch plus live state/event streams rather than blocking RPC calls.
- Frontier LLMs, multi-agent coordinators, crisis committees, and offline evaluators operate at `0.05` to `0.5 Hz` (one turn every `2` to `20` seconds) and rely on compact summaries, self-correcting error hints, and replayable JSONL logs.

Without an explicit frequency boundary, high-level LLM adapters either try to micromanage tick-level movement over RCON (stalling UPS) or hard-code one orchestration pattern inside the broker, preventing future fast-loop policies or pluggable evaluation harnesses from reusing the same runtime.

## Decision

Keep the FastAPI bridge broker strictly **policy-agnostic** and partition control into three frequency tiers sharing one HTTP/WebSocket/JSONL contract:

1. **Tier 1 (60 Hz in-Lua actuation and reflexes — `mod/agent_bridge/`).** All tick-exact execution runs deterministically inside Factorio's `on_tick` loop: waypoint stepping with collision checks, tick-timed mining and crafting countdowns, entity cleanup, and (in Phase 2 / `PR-7`) local reflexive interrupts and safety triggers.
2. **Tier 2 (`2` to `15 Hz` external fast-loop controllers — HTTP + `WS /ws/events`).** External fast-loop policies connect through `FactorioAgentClient` using non-blocking actions (`await_completion=False`), `cancel_task`, `get_task_status`, and the `stream_events(after_seq=...)` WebSocket iterator. Phase 2 (`PR-7`) extends this tier with additive `batch` RPC dispatch and world-event interrupts (`EventEnvelope.kind = "world_event"`) without breaking v1 endpoints.
3. **Tier 3 (`0.05` to `0.5 Hz` strategic coordinators, MCP LLMs, and evaluators — HTTP / MCP / JSONL).** MCP clients (`factorio-mcp`), multi-agent strategic planners, crisis committees, and post-hoc evaluators attach strictly as external HTTP/WS/JSONL consumers. The broker owns RCON serialization, authoritative Lua reconciliation, directives, reservations, and `RunLogger` event persistence, and never embeds model SDKs or policy prompts inside its core loop.

## Alternatives considered

- **Embedding an LLM agent loop directly inside `bridge/`.** Couples broker stability and RCON lifecycle to provider SDKs, prompt templates, and model rate limits, and blocks non-LLM fast-loop controllers from sharing the broker.
- **Forcing all policies through synchronous blocking MCP turns.** Works for `0.1 Hz` LLMs but prevents `2` to `15 Hz` interruptible planners or scripted fast loops from reacting mid-task.
- **Adding a second RCON or UDP control socket for fast-loop controllers.** Violates single-writer RCON serialization ([ADR 0001](0001-lua-rcon-bridge-architecture.md)) and breaks unified JSONL replayability and browser observability ([ADR 0004](0004-native-overlay-and-browser-observability.md)).

## Consequences

- `FactorioAgentClient` exposes both high-level `await_completion=True` ergonomics and non-blocking `await_completion=False` + `stream_events(after_seq=...)` primitives so Tier 2 and Tier 3 policies share one SDK.
- `EventEnvelope` remains additive: downstream consumers (such as `PR-5` dashboard) must render unknown `kind` values (for example future `"world_event"` interrupts) gracefully without crashing replay.
- `bridge/` stays lightweight and free of mandatory LLM provider dependencies (provider SDKs remain optional in `bridge[llm]`).
- Phase 2 milestones (`PR-7` interrupts/batch/60 Hz reflexes and `PR-8` pluggable controller benchmarks, DB sink, and evaluator) build cleanly on the frozen v1 HTTP/WS/JSONL contract with zero breaking changes.
