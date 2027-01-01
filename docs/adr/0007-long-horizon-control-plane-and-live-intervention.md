# 0007. Long-horizon control plane, live intervention, and co-op safety primitives

## Status

Accepted on 2027-01-01.

## Context

Long-horizon multi-agent Factorio runs (spanning burner smelting, steam power, red science, and early automation) surfaced three architectural gaps in the v1/PR-8 runtime:

1. **Missing live operator control plane and cost observability.** Operators watching a live run in the dashboard or terminal needed a structured, replayable way to change the active milestone goal mid-run, freeze LLM calls or switch to deterministic heuristic mode, enqueue per-bot or per-node recovery commands (`reset_bot`, `retry_node`, `force_replan`, `inject_fault`, `save_checkpoint`), trigger Factorio save checkpoints, run sandboxed crisis drills, and track real-time LLM token/latency/cost spend per run.
2. **Spectator and co-op safety issues in Lua.** In base Factorio 2.1 freeplay, `crash-site-spaceship` fire emits periodic zero-damage events that flooded `SECTOR_ATTACKED` alerts even without biters, and autonomous bots could accidentally pick up, rotate, change recipes on, or loot entities placed by a human spectator/co-op player.
3. **Missing long-horizon gameplay primitives and run-delta milestone accounting.** Building steam power and automation required shoreline discovery for `offshore-pump` placement, wood harvesting from trees, completed-technology tracking via `on_research_finished`, and run-delta production baselines so Milestone DAG nodes evaluate work produced during the current run rather than stale lifetime save totals.

## Decision

Extend the policy-agnostic broker, SQLite event store, and `agent_bridge` Lua companion mod with additive Phase 2 control-plane endpoints and gameplay primitives while keeping all v1 contracts backward-compatible:

1. **Broker-owned live control plane and LLM telemetry (`bridge/`).**
   - Add `GET`/`POST /api/swarm/control` (`SwarmControlState`: `goal`, `goal_version`, `preset`, `policy_mode`, `llm_frozen`, `auto_expand_phases`, `budget_cap_usd`, `max_rpm`) and `POST /api/dag/goal` (`append` or `replan_tail` strategy) emitting `control` events onto `WS /ws/events` and `RunLogger`.
   - Add queued operator commands (`GET`/`POST /api/swarm/commands`, `POST /api/swarm/commands/{command_id}/ack`) so external coordinators consume and acknowledge interventions asynchronously without coupling policy logic into the broker.
   - Add `POST /api/telemetry/llm` and `GET /api/telemetry/llm/summary` emitting `EventEnvelope(kind="llm_call")` for rolling RPM, latency, error, and estimated USD cost tracking.
   - Add `POST /api/checkpoints` (validating `^[A-Za-z0-9_-]{1,48}$` and invoking `game.server_save(name)`) and `GET`/`POST /api/runs/{run_id}/metadata` backed by the SQLite `runs` table (`SqliteEventStore`).
   - Add admin-only `POST /api/drills/{kind}` (`furnace_loss`, `power_outage`, `defense_drill`) strictly excluded from default MCP agent tools and scoped away from human-owned entities.
2. **Co-op safety and alert hygiene in Lua + `AlertCoalescer`.**
   - Filter zero-damage (`final_damage_amount <= 0`) and unowned `crash-site-*` damage events in both Lua (`control.lua`) and `AlertCoalescer` so freeplay crash-site fires never emit false `SECTOR_ATTACKED` alerts.
   - Track bot-placed vs. human-placed entity ownership in Lua and reject bot `pick_up_entity`, `rotate_entity`, `set_recipe`, and `take_items` against human-owned structures with structured error code `HUMAN_OWNED_ENTITY`.
3. **Long-horizon Factorio 2.1 primitives and run-delta DAG accounting.**
   - Add `scan_water_edges` (distance-sorted valid `offshore-pump` shoreline placements with `output_position`) to `ACTION_REGISTRY` and `mod/agent_bridge/scan.lua`, and extend `mine_nearest` with `entity_type` (`resource | tree | simple-entity`) for wood harvesting.
   - Emit `research_finished` world events and include `completed_technologies` in telemetry snapshots; capture run-start production baselines in `MilestoneDAG` so milestones score current-run delta production cleanly across resets and saves.

## Alternatives considered

- **Running a separate control-plane HTTP service inside `examples/gemini_swarm.py`.** Would fragment operator APIs, break unified `RunLogger`/`WS /ws/events` replayability, and prevent the browser dashboard or alternative controllers from sharing one control plane.
- **Allowing bots to modify any `player`-force entity.** Simplifies Lua checks, but breaks safe human co-op spectating and allows autonomous bots to dismantle human-built factories.
- **Exposing crisis drills as default MCP tools.** Would let autonomous agents trigger artificial outages or destroy infrastructure during normal gameplay; keeping drills broker-HTTP-only preserves clear operator vs. agent boundaries.

## Consequences

- Operators and dashboards can steer, freeze, checkpoint, drill, and audit any external coordinator over one broker REST/WS/JSONL contract without modifying broker internals.
- Human players can join live Factorio sessions and build alongside AI swarms without bots modifying human-owned entities or generating false crash-site fire alerts.
- `ACTION_REGISTRY` expands additively to 24 actions (adding `scan_water_edges` and `mine_nearest.entity_type`), and `EventEnvelope.kind` adds `"llm_call"`, remaining compatible with existing replay and dashboard consumers.
