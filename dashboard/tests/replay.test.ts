import fs from "node:fs";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import { AgentRoster } from "../src/components/AgentRoster";
import { ControlBar } from "../src/components/ControlBar";
import { TelemetryCharts } from "../src/components/TelemetryCharts";
import {
  ReplayReadOnlyError,
  pauseAgent,
  pauseAll,
  resumeAgent,
  resumeAll,
  sendDirective,
  toggleOverlay,
} from "../src/lib/api";
import {
  buildAgentTree,
  buildReplayTimeline,
  canMutateLiveServer,
  computeBackoffMs,
  createEmptyTelemetrySnapshot,
  deriveConnectionHealth,
  describeEvent,
  isTypingTarget,
  mergeEventsBySeq,
  normalizeAgentSummary,
  parseJsonlEvents,
  reconstructStateAtIndex,
  reconstructStateAtSeq,
} from "../src/lib/replay";
import type { EventEnvelope, HealthStatus } from "../src/types/events";

const SAMPLE_RUN_PATH = path.resolve(
  __dirname,
  "../../bridge/tests/fixtures/sample_run.jsonl",
);

describe("PR-5 replay engine, hierarchy, health, and isolation", () => {
  it("parses sample_run.jsonl, supports after_seq merging, and nests sub-1 under eng-1", () => {
    const raw = fs.readFileSync(SAMPLE_RUN_PATH, "utf-8");
    const parsed = parseJsonlEvents(raw);
    expect(parsed.malformedCount).toBe(0);
    expect(parsed.events.length).toBe(48);

    // Simulate paged after_seq loading with overlapping sequence numbers
    const page1 = parsed.events.slice(0, 25);
    const page2 = parsed.events.slice(20);
    const merged = mergeEventsBySeq(page1, page2);
    expect(merged.length).toBe(48);
    expect(merged[0].seq).toBe(1);
    expect(merged[47].seq).toBe(48);

    const timeline = buildReplayTimeline(merged);
    expect(timeline.telemetryIndices.length).toBeGreaterThan(10);
    expect(timeline.markers.length).toBeGreaterThan(10);

    // Before electric network exists (seq 24, tick 300)
    const stateAtPause = reconstructStateAtSeq(timeline, 24);
    expect(stateAtPause.snapshot).not.toBeNull();
    expect(stateAtPause.snapshot?.power.network_count).toBe(0);
    expect(stateAtPause.snapshot?.power.networks).toHaveLength(0);
    const eng1Paused = stateAtPause.snapshot?.agents.find((a) => a.id === "eng-1");
    expect(eng1Paused?.paused).toBe(true);
    expect(stateAtPause.directivesByAgent["eng-1"]?.latestStatus).toBe("queued");
    expect(stateAtPause.anomalies.some((a) => a.code === "AGENT_PAUSED")).toBe(true);

    // Final state (seq 48, tick 720)
    const finalState = reconstructStateAtIndex(timeline, timeline.events.length - 1);
    expect(finalState.currentSeq).toBe(48);
    expect(finalState.currentTick).toBe(720);
    expect(finalState.snapshot?.power.network_count).toBe(1);
    expect(finalState.snapshot?.power.production_watts).toBe(60000);
    expect(finalState.directivesByAgent["eng-1"]?.latestStatus).toBe("acknowledged");

    // Verify sub-agent hierarchy: sub-1 is nested under eng-1 with role "miner"
    const eng1Node = finalState.agentTree.find((n) => n.agent.id === "eng-1");
    const eng2Node = finalState.agentTree.find((n) => n.agent.id === "eng-2");
    expect(eng1Node).toBeDefined();
    expect(eng2Node).toBeDefined();
    expect(finalState.agentTree).toHaveLength(2);
    expect(eng1Node?.subagentCount).toBe(1);
    expect(eng1Node?.children[0].agent.id).toBe("sub-1");
    expect(eng1Node?.children[0].agent.parent_agent_id).toBe("eng-1");
    expect(eng1Node?.children[0].agent.role).toBe("miner");

    // Verify 60-step trails accumulated cleanly
    expect((finalState.trails["eng-1"] ?? []).length).toBeGreaterThan(5);
    expect((finalState.trails["sub-1"] ?? []).length).toBeGreaterThan(5);
  });

  it("builds multi-level agent trees with orphan fallback and cycle protection", () => {
    const agents = [
      normalizeAgentSummary({ id: "lead-1", parent_agent_id: null, role: "engineer" }),
      normalizeAgentSummary({ id: "sub-1", parent_agent_id: "lead-1", role: "miner" }),
      normalizeAgentSummary({ id: "sub-1a", parent_agent_id: "sub-1", role: "scout" }),
      normalizeAgentSummary({ id: "orphan-1", parent_agent_id: "missing-parent", role: "builder" }),
      normalizeAgentSummary({ id: "cyc-a", parent_agent_id: "cyc-b", role: "worker" }),
      normalizeAgentSummary({ id: "cyc-b", parent_agent_id: "cyc-a", role: "worker" }),
    ];

    const tree = buildAgentTree(agents);
    const rootIds = tree.map((n) => n.agent.id);
    expect(rootIds).toContain("lead-1");
    expect(rootIds).toContain("orphan-1");
    expect(rootIds).toContain("cyc-a");

    const lead = tree.find((n) => n.agent.id === "lead-1")!;
    expect(lead.subagentCount).toBe(2);
    expect(lead.children[0].agent.id).toBe("sub-1");
    expect(lead.children[0].depth).toBe(1);
    expect(lead.children[0].children[0].agent.id).toBe("sub-1a");
    expect(lead.children[0].children[0].depth).toBe(2);
  });

  it("enforces strict Live vs Replay read-only isolation on all mutation APIs", async () => {
    expect(canMutateLiveServer("replay", "LIVE")).toBe(false);
    expect(canMutateLiveServer("live", "LIVE")).toBe(true);
    expect(canMutateLiveServer("live", "STALE")).toBe(true);
    expect(canMutateLiveServer("live", "FACTORIO OFFLINE")).toBe(false);
    expect(canMutateLiveServer("live", "BRIDGE DISCONNECTED")).toBe(false);

    const mockFetch = vi.fn();
    await expect(pauseAgent("eng-1", "replay", mockFetch as unknown as typeof fetch)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(resumeAgent("eng-1", "replay", mockFetch as unknown as typeof fetch)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(pauseAll(["eng-1"], "replay", mockFetch as unknown as typeof fetch)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(resumeAll(["eng-1"], "replay", mockFetch as unknown as typeof fetch)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(
      sendDirective("eng-1", "Stop mining", true, "replay", mockFetch as unknown as typeof fetch),
    ).rejects.toThrow(ReplayReadOnlyError);
    await expect(toggleOverlay(false, "replay", mockFetch as unknown as typeof fetch)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    expect(mockFetch).not.toHaveBeenCalled();

    // Live mode calls the expected broker endpoints
    mockFetch.mockResolvedValue({
      ok: true,
      json: async () => ({ agent_id: "eng-1", paused: true }),
    });
    const res = await pauseAgent("eng-1", "live", mockFetch as unknown as typeof fetch);
    expect(res.paused).toBe(true);
    expect(mockFetch).toHaveBeenCalledWith(
      "/api/agents/eng-1/pause",
      expect.objectContaining({ method: "POST" }),
    );
  });

  it("handles additive and unknown EventEnvelope.kind values such as world_event gracefully", () => {
    const jsonl = [
      JSON.stringify({
        seq: 1,
        ts_ms: 1735400001000,
        tick: 100,
        kind: "world_event",
        agent_id: "eng-1",
        parent_agent_id: null,
        payload: { event: "grid_blackout", severity: "critical" },
      }),
      JSON.stringify({
        seq: 2,
        ts_ms: 1735400002000,
        tick: 120,
        kind: "future_custom_interrupt",
        agent_id: null,
        parent_agent_id: null,
        payload: { message: "Rocket silo ready" },
      }),
      JSON.stringify({
        seq: 3,
        ts_ms: 1735400003000,
        tick: 130,
        kind: "control",
        agent_id: "eng-1",
        parent_agent_id: null,
        payload: { action: "directive_failed", status: "failed", directive_id: "dir-99" },
      }),
      "not-valid-json-trailing-line",
    ].join("\n");

    const parsed = parseJsonlEvents(jsonl);
    expect(parsed.malformedCount).toBe(1);
    expect(parsed.events).toHaveLength(3);
    expect(parsed.events[0].kind).toBe("world_event");
    expect(describeEvent(parsed.events[0])).toBe("world_event: grid_blackout");
    expect(describeEvent(parsed.events[1])).toBe("future_custom_interrupt: Rocket silo ready");
    expect(describeEvent(parsed.events[2])).toBe("directive failed");

    const timeline = buildReplayTimeline(parsed.events);
    expect(timeline.markers).toHaveLength(3);
    const state = reconstructStateAtIndex(timeline, 2);
    expect(state.recentEventsByAgent["eng-1"]).toHaveLength(2);
    expect(state.directivesByAgent["eng-1"]?.latestStatus).toBe("failed");
    expect(state.anomalies.some((a) => a.code === "WORLD_EVENT")).toBe(true);
  });

  it("derives 4-state connection health accurately", () => {
    const baseHealth: HealthStatus = {
      bridge_ok: true,
      rcon_ok: true,
      rcon_error: null,
      factorio_version: "2.1.28",
      active_mods: { base: "2.1.28", agent_bridge: "0.1.0" },
      run_id: "run-1",
      tick: 500,
      missed_polls: 0,
      overlay_enabled: true,
    };

    expect(
      deriveConnectionHealth({
        wsConnected: false,
        health: null,
        lastTelemetryAtMs: null,
        nowMs: 10_000,
      }).state,
    ).toBe("BRIDGE DISCONNECTED");

    expect(
      deriveConnectionHealth({
        wsConnected: true,
        health: { ...baseHealth, rcon_ok: false },
        lastTelemetryAtMs: 9_000,
        nowMs: 10_000,
      }).state,
    ).toBe("FACTORIO OFFLINE");

    expect(
      deriveConnectionHealth({
        wsConnected: true,
        health: { ...baseHealth, missed_polls: 3 },
        lastTelemetryAtMs: 9_500,
        nowMs: 10_000,
      }).state,
    ).toBe("STALE");

    expect(
      deriveConnectionHealth({
        wsConnected: true,
        health: baseHealth,
        lastTelemetryAtMs: 2_000,
        nowMs: 10_000,
      }).state,
    ).toBe("STALE");

    expect(
      deriveConnectionHealth({
        wsConnected: true,
        health: baseHealth,
        lastTelemetryAtMs: 9_500,
        nowMs: 10_000,
      }).state,
    ).toBe("LIVE");
  });

  it("computes bounded exponential WebSocket reconnect backoff (1s -> 2s -> 4s -> 8s -> 10s)", () => {
    expect(computeBackoffMs(0)).toBe(1000);
    expect(computeBackoffMs(1)).toBe(2000);
    expect(computeBackoffMs(2)).toBe(4000);
    expect(computeBackoffMs(3)).toBe(8000);
    expect(computeBackoffMs(4)).toBe(10000);
    expect(computeBackoffMs(12)).toBe(10000);
  });

  it("suppresses global shortcuts when typing inside inputs and textareas", () => {
    expect(isTypingTarget({ tagName: "INPUT" } as unknown as EventTarget)).toBe(true);
    expect(isTypingTarget({ tagName: "TEXTAREA" } as unknown as EventTarget)).toBe(true);
    expect(isTypingTarget({ tagName: "SELECT" } as unknown as EventTarget)).toBe(true);
    expect(isTypingTarget({ tagName: "DIV", isContentEditable: true } as unknown as EventTarget)).toBe(true);
    expect(isTypingTarget({ tagName: "DIV", isContentEditable: false } as unknown as EventTarget)).toBe(false);
    expect(isTypingTarget(null)).toBe(false);
  });

  it("renders empty electric network state, replay disabled controls, and sub-agent tree markup", () => {
    const emptySnap = createEmptyTelemetrySnapshot();
    const chartsHtml = renderToStaticMarkup(
      createElement(TelemetryCharts, {
        series: [],
        power: emptySnap.power,
        agents: [],
        selectedAgentId: null,
        onSelectAgent: () => {},
      }),
    );
    expect(chartsHtml).toContain("No electric network detected yet");
    expect(chartsHtml).toContain("No items produced yet");

    const controlHtml = renderToStaticMarkup(
      createElement(ControlBar, {
        mode: "replay",
        runs: [],
        selectedRunId: "",
        onSelectRun: () => {},
        onRefreshRuns: () => {},
        onEnterReplay: () => {},
        onReturnToLive: () => {},
        connectionHealth: { state: "LIVE", detail: "Streaming" },
        reconnectAttempt: 0,
        onRetryConnection: () => {},
        tick: 720,
        ups: 60,
        research: null,
        overlayEnabled: true,
        agentCount: 2,
        anyPaused: false,
        allPaused: false,
        liveMutationsAllowed: false,
        onPauseAll: () => {},
        onResumeAll: () => {},
        onToggleOverlay: () => {},
      }),
    );
    expect(controlHtml).toContain("READ-ONLY REPLAY");
    expect(controlHtml).toContain("Disabled in Replay mode (read-only)");

    const tree = buildAgentTree([
      normalizeAgentSummary({ id: "eng-1", parent_agent_id: null, role: "engineer" }),
      normalizeAgentSummary({ id: "sub-1", parent_agent_id: "eng-1", role: "scout" }),
    ]);
    const rosterHtml = renderToStaticMarkup(
      createElement(AgentRoster, {
        mode: "replay",
        agentTree: tree,
        selectedAgentId: "eng-1",
        onSelectAgent: () => {},
        recentEventsByAgent: {},
        directivesByAgent: {},
        latestThoughtByAgent: {},
        liveMutationsAllowed: false,
        onPauseAgent: async () => false,
        onResumeAgent: async () => false,
        onSendDirective: async () => false,
      }),
    );
    expect(rosterHtml).toContain("1 sub");
    expect(rosterHtml).toContain("sub-1");
    expect(rosterHtml).toContain("scout");
  });

  it("parses and reconstructs a 10,000-event JSONL fixture in under 200 ms", () => {
    const lines: string[] = [];
    const baseTs = 1735400000000;
    for (let seq = 1; seq <= 10_000; seq += 1) {
      const tick = seq * 30;
      const ts_ms = baseTs + seq * 500;
      if (seq % 10 === 0) {
        const ev: EventEnvelope = {
          seq,
          ts_ms,
          tick,
          kind: seq % 100 === 0 ? "error" : "agent_action",
          agent_id: seq % 20 === 0 ? "sub-1" : "eng-1",
          parent_agent_id: seq % 20 === 0 ? "eng-1" : null,
          payload:
            seq % 100 === 0
              ? { code: "COLLISION", message: "Tile occupied" }
              : { action: "mine_nearest", data: { status: "running" } },
        };
        lines.push(JSON.stringify(ev));
      } else {
        const ev: EventEnvelope = {
          seq,
          ts_ms,
          tick,
          kind: "telemetry",
          agent_id: null,
          parent_agent_id: null,
          payload: {
            tick,
            ups: 60,
            overlay_enabled: true,
            agents: [
              {
                id: "eng-1",
                parent_agent_id: null,
                role: "engineer",
                color: "#E69F00",
                position: { x: seq * 0.05, y: -seq * 0.02 },
                health: 250,
                max_health: 250,
                paused: false,
                active_task: { kind: "mining", task_id: null, target: null, started_tick: 0, eta_tick: null },
                path_waypoints: [],
                thought_summary: "Smelting iron",
                inventory: { "iron-plate": seq % 100 },
                crafting_queue: [],
                stats: { mined: seq, crafted: 0, placed: 1 },
                unacknowledged_directives: 0,
              },
              {
                id: "sub-1",
                parent_agent_id: "eng-1",
                role: "miner",
                color: "#56B4E9",
                position: { x: seq * 0.05 + 2, y: -seq * 0.02 + 1 },
                health: 250,
                max_health: 250,
                paused: false,
                active_task: { kind: "walking", task_id: null, target: null, started_tick: 0, eta_tick: null },
                path_waypoints: [],
                thought_summary: "Mining ore",
                inventory: { "iron-ore": seq % 50 },
                crafting_queue: [],
                stats: { mined: seq * 2, crafted: 0, placed: 0 },
                unacknowledged_directives: 0,
              },
            ],
            landmarks: [],
            production: {
              items_produced_total: { "iron-plate": seq },
              items_consumed_total: { "iron-ore": seq },
              items_produced_per_min: { "iron-plate": 48.0 },
              items_consumed_per_min: { "iron-ore": 48.0 },
            },
            power: {
              network_count: 1,
              production_watts: 60000,
              consumption_watts: 42000,
              produced_joules: 0,
              consumed_joules: 0,
              accumulator_joules: 0,
              networks: [],
            },
            research: { current_research: "automation", research_progress: 0.5 },
          },
        };
        lines.push(JSON.stringify(ev));
      }
    }
    const rawJsonl = lines.join("\n");

    const t0 = performance.now();
    const parsed = parseJsonlEvents(rawJsonl);
    const timeline = buildReplayTimeline(parsed.events);
    const mid = reconstructStateAtIndex(timeline, 5000);
    const end = reconstructStateAtIndex(timeline, 9999);
    const elapsedMs = performance.now() - t0;

    expect(parsed.events).toHaveLength(10_000);
    expect(parsed.malformedCount).toBe(0);
    expect(mid.currentSeq).toBe(5001);
    expect(end.currentSeq).toBe(10_000);
    expect(end.trails["eng-1"]).toHaveLength(60);
    expect(end.agentTree).toHaveLength(1);
    expect(end.agentTree[0].children[0].agent.id).toBe("sub-1");
    expect(elapsedMs).toBeLessThan(200);
  });
});
