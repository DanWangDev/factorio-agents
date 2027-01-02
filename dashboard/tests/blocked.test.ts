import { describe, expect, it } from "vitest";
import { computeBlockedQueue } from "../src/lib/blocked";
import { createEmptyTelemetrySnapshot, normalizeAgentSummary } from "../src/lib/replay";
import type {
  DagSnapshot,
  EventEnvelope,
  LlmSummary,
  SwarmControlState,
  TelemetrySnapshot,
} from "../src/types/events";

function makeTelemetryEvent(
  seq: number,
  tick: number,
  ups: number,
  agents: TelemetrySnapshot["agents"],
): EventEnvelope {
  return {
    seq,
    ts_ms: 1_700_000_000_000 + seq * 1000,
    tick,
    kind: "telemetry",
    agent_id: null,
    parent_agent_id: null,
    payload: {
      tick,
      ups,
      overlay_enabled: true,
      agents,
    },
  };
}

describe("computeBlockedQueue unified 6-category blocker engine", () => {
  it("aggregates all 6 blocker categories including broker runtime_blockers", () => {
    const stuckAgent = normalizeAgentSummary({
      id: "miner-1",
      position: { x: 12, y: 4 },
      paused: false,
      active_task: { kind: "mining", task_id: "t-1", target: null, started_tick: 100, eta_tick: null },
      stats: { mined: 3, crafted: 0, placed: 0 },
    });
    const pausedAgent = normalizeAgentSummary({
      id: "builder-1",
      position: { x: -6, y: 8 },
      paused: true,
      active_task: { kind: "idle", task_id: null, target: null, started_tick: 0, eta_tick: null },
    });
    const errAgent = normalizeAgentSummary({
      id: "sci-1",
      position: { x: 20, y: -10 },
      paused: false,
      active_task: { kind: "idle", task_id: null, target: null, started_tick: 0, eta_tick: null },
    });

    const snapshot: TelemetrySnapshot = {
      ...createEmptyTelemetrySnapshot(),
      tick: 2500,
      ups: 60,
      agents: [stuckAgent, pausedAgent, errAgent],
    };

    const dagSnapshot: DagSnapshot = {
      dag_version: 4,
      goal: "Green Science",
      coordinator_llm_calls: 2,
      tick: 2500,
      updated_ts_ms: 1_700_000_010_000,
      status_counts: { DEGRADED: 1, BLOCKED: 1, RUNNING: 1 },
      nodes: [
        {
          id: "M1_power",
          title: "Steam Power",
          role: "power",
          zone: "water-north",
          priority: 90,
          depends_on: [],
          status: "DEGRADED",
          assigned_agent_id: "builder-1",
          degraded_reason: "Boiler destroyed",
          blocker: {
            code: "POWER_LOSS",
            message: "Boiler offline in water-north",
            agent_id: "builder-1",
            since_ts_ms: 1_700_000_008_000,
            retry_count: 2,
          },
          blocked_by: [],
          invariant_summary: "power 0%",
        },
        {
          id: "M2_green",
          title: "Green Science",
          role: "science",
          zone: "lab-core",
          priority: 70,
          depends_on: ["M1_power"],
          status: "BLOCKED",
          assigned_agent_id: "sci-1",
          degraded_reason: null,
          blocked_by: ["M1_power"],
          invariant_summary: "waiting on M1_power",
        },
      ],
      assignments: { M1_power: "builder-1", M2_green: "sci-1" },
      patch_history: [],
    };

    const events: EventEnvelope[] = [
      makeTelemetryEvent(1, 1000, 60, [stuckAgent, pausedAgent, errAgent]),
      makeTelemetryEvent(2, 1800, 60, [stuckAgent, pausedAgent, errAgent]),
      {
        seq: 3,
        ts_ms: 1_700_000_003_000,
        tick: 2100,
        kind: "error",
        agent_id: "sci-1",
        parent_agent_id: null,
        payload: { code: "PATH_BLOCKED", message: "Cliffs blocking path to lab" },
      },
      {
        seq: 4,
        ts_ms: 1_700_000_004_000,
        tick: 2400,
        kind: "alert",
        agent_id: "builder-1",
        parent_agent_id: null,
        payload: {
          incident_type: "SECTOR_ATTACKED",
          severity: "critical",
          entity_name: "boiler",
          position: { x: -5, y: 12 },
        },
      },
      makeTelemetryEvent(5, 2500, 60, [stuckAgent, pausedAgent, errAgent]),
    ];

    const llmSummary: LlmSummary = {
      total_calls: 10,
      error_calls: 2,
      rate_limited_calls: 1,
      total_input_tokens: 1000,
      total_output_tokens: 200,
      total_cached_tokens: 0,
      total_est_cost_usd: 0.01,
      avg_latency_ms: 250,
      calls_last_minute: 3,
      by_agent: {},
      by_model: {},
      recent_calls: [],
    };

    const swarmControl: SwarmControlState = {
      goal: "Green Science",
      goal_version: 1,
      preset: "green_science",
      policy_mode: "gemini",
      llm_frozen: false,
      auto_expand_phases: true,
      budget_cap_usd: 5,
      max_rpm: 30,
      updated_ts_ms: 1_700_000_005_000,
    };

    const blockers = computeBlockedQueue({
      snapshot,
      dagSnapshot,
      events,
      currentTick: 2500,
      llmSummary,
      swarmControl,
    });

    const categories = new Set(blockers.map((b) => b.category));
    expect(categories.has("DAG_DEGRADED")).toBe(true);
    expect(categories.has("DAG_BLOCKED")).toBe(true);
    expect(categories.has("AGENT_STUCK")).toBe(true);
    expect(categories.has("PATH_OR_TASK_ERROR")).toBe(true);
    expect(categories.has("AGENT_PAUSED")).toBe(true);
    expect(categories.has("CRISIS_ALERT")).toBe(true);
    expect(categories.has("LLM_THROTTLED")).toBe(true);

    const deg = blockers.find((b) => b.category === "DAG_DEGRADED")!;
    expect(deg.detail).toContain("POWER_LOSS");
    expect(deg.retryCount).toBe(2);
  });

  it("keeps tick-based AGENT_STUCK immune when agent is paused or UPS is 0", () => {
    const busyAgent = normalizeAgentSummary({
      id: "miner-1",
      position: { x: 4, y: 4 },
      paused: false,
      active_task: { kind: "mining", task_id: "t-1", target: null, started_tick: 100, eta_tick: null },
      stats: { mined: 1, crafted: 0, placed: 0 },
    });
    const pausedBusyAgent = normalizeAgentSummary({
      ...busyAgent,
      paused: true,
    });

    // Case 1: UPS = 0 (Factorio simulation paused) -> NEVER stuck even if ticks span > 1200
    const upsZeroSnap: TelemetrySnapshot = {
      ...createEmptyTelemetrySnapshot(),
      tick: 3000,
      ups: 0,
      agents: [busyAgent],
    };
    const upsZeroBlockers = computeBlockedQueue({
      snapshot: upsZeroSnap,
      dagSnapshot: null,
      events: [
        makeTelemetryEvent(1, 1000, 60, [busyAgent]),
        makeTelemetryEvent(2, 3000, 0, [busyAgent]),
      ],
      currentTick: 3000,
      llmSummary: null,
      swarmControl: null,
    });
    expect(upsZeroBlockers.some((b) => b.category === "AGENT_STUCK")).toBe(false);

    // Case 2: Agent is paused -> flagged AGENT_PAUSED only, NEVER AGENT_STUCK
    const pausedSnap: TelemetrySnapshot = {
      ...createEmptyTelemetrySnapshot(),
      tick: 3000,
      ups: 60,
      agents: [pausedBusyAgent],
    };
    const pausedBlockers = computeBlockedQueue({
      snapshot: pausedSnap,
      dagSnapshot: null,
      events: [
        makeTelemetryEvent(1, 1000, 60, [pausedBusyAgent]),
        makeTelemetryEvent(2, 3000, 60, [pausedBusyAgent]),
      ],
      currentTick: 3000,
      llmSummary: null,
      swarmControl: null,
    });
    expect(pausedBlockers.some((b) => b.category === "AGENT_STUCK")).toBe(false);
    expect(pausedBlockers.some((b) => b.category === "AGENT_PAUSED")).toBe(true);
  });

  it("auto-clears PATH_OR_TASK_ERROR once the agent makes subsequent progress", () => {
    const agent = normalizeAgentSummary({
      id: "iron-1",
      position: { x: 10, y: 0 },
      paused: false,
      stats: { mined: 5, crafted: 0, placed: 0 },
    });
    const snapshot: TelemetrySnapshot = {
      ...createEmptyTelemetrySnapshot(),
      tick: 600,
      ups: 60,
      agents: [agent],
    };

    const errorEvent: EventEnvelope = {
      seq: 10,
      ts_ms: 1_700_000_010_000,
      tick: 500,
      kind: "error",
      agent_id: "iron-1",
      parent_agent_id: null,
      payload: { code: "COLLISION", message: "Tile occupied" },
    };

    // Before recovery: blocker is active
    const before = computeBlockedQueue({
      snapshot,
      dagSnapshot: null,
      events: [errorEvent],
      currentTick: 600,
      llmSummary: null,
      swarmControl: null,
    });
    expect(before.some((b) => b.category === "PATH_OR_TASK_ERROR")).toBe(true);

    // After subsequent successful agent_action: error auto-clears!
    const recoveryAction: EventEnvelope = {
      seq: 11,
      ts_ms: 1_700_000_011_000,
      tick: 540,
      kind: "agent_action",
      agent_id: "iron-1",
      parent_agent_id: null,
      payload: { action: "place_entity", data: { status: "ok" } },
    };
    const after = computeBlockedQueue({
      snapshot,
      dagSnapshot: null,
      events: [errorEvent, recoveryAction],
      currentTick: 600,
      llmSummary: null,
      swarmControl: null,
    });
    expect(after.some((b) => b.category === "PATH_OR_TASK_ERROR")).toBe(false);
  });
});
