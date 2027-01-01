import fs from "node:fs";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import { AgentComparison, computeTeamRollups } from "../src/components/AgentComparison";
import { AgentRoster } from "../src/components/AgentRoster";
import { ControlBar } from "../src/components/ControlBar";
import { DagProgressView } from "../src/components/DagProgressView";
import { LiveLogsPanel } from "../src/components/LiveLogsPanel";
import { TelemetryCharts } from "../src/components/TelemetryCharts";
import {
  ReplayReadOnlyError,
  cancelAgentTask,
  createReservation,
  despawnAgent,
  enqueueSwarmCommand,
  fetchDagSnapshot,
  moveAgentTo,
  pauseAgent,
  pauseAll,
  resumeAgent,
  resumeAll,
  saveCheckpoint,
  sendDirective,
  spawnAgent,
  toggleOverlay,
  triggerDrill,
  updateGoal,
  updateSwarmControl,
} from "../src/lib/api";
import {
  ALL_LOG_KINDS,
  DEFAULT_LOG_KINDS,
  aggregateLlmSummary,
  aggregateLlmSummaryAtIndex,
  buildAgentTree,
  buildReplayTimeline,
  canMutateLiveServer,
  computeBackoffMs,
  createEmptyTelemetrySnapshot,
  deriveConnectionHealth,
  describeEvent,
  downsampleMarkers,
  extractLatestDagSnapshot,
  filterLogEvents,
  isTypingTarget,
  mergeEventsBySeq,
  mergeLiveEvents,
  normalizeAgentSummary,
  parseJsonlEvents,
  reconstructStateAtIndex,
  reconstructStateAtSeq,
  resolveEffectiveDagSnapshot,
} from "../src/lib/replay";
import { OKABE_ITO_PALETTE } from "../src/types/events";
import type {
  DiscreteEventMarker,
  EventEnvelope,
  HealthStatus,
  ProductionSample,
} from "../src/types/events";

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

  it("keeps connection health LIVE in Replay mode (lastTelemetryAtMs = null) while surfacing real bridge/Factorio/server-side staleness", () => {
    const healthyBridge: HealthStatus = {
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

    // Replay mode suppresses client-side staleness by passing lastTelemetryAtMs = null
    expect(
      deriveConnectionHealth({
        wsConnected: true,
        health: healthyBridge,
        lastTelemetryAtMs: null,
        nowMs: 100_000,
      }).state,
    ).toBe("LIVE");

    // Real failures still surface accurately during Replay
    expect(
      deriveConnectionHealth({
        wsConnected: false,
        health: healthyBridge,
        lastTelemetryAtMs: null,
        nowMs: 100_000,
      }).state,
    ).toBe("BRIDGE DISCONNECTED");

    expect(
      deriveConnectionHealth({
        wsConnected: true,
        health: { ...healthyBridge, rcon_ok: false },
        lastTelemetryAtMs: null,
        nowMs: 100_000,
      }).state,
    ).toBe("FACTORIO OFFLINE");

    expect(
      deriveConnectionHealth({
        wsConnected: true,
        health: { ...healthyBridge, missed_polls: 3 },
        lastTelemetryAtMs: null,
        nowMs: 100_000,
      }).state,
    ).toBe("STALE");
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

  it("strips synthetic seq: 0 snapshot once real broker events merge and caps live buffer", () => {
    const synthetic: EventEnvelope = {
      seq: 0,
      ts_ms: 1000,
      tick: 10,
      kind: "telemetry",
      agent_id: null,
      parent_agent_id: null,
      payload: {},
    };
    const makeReal = (seq: number): EventEnvelope => ({
      seq,
      ts_ms: 1000 + seq * 500,
      tick: 10 + seq * 30,
      kind: "telemetry",
      agent_id: null,
      parent_agent_id: null,
      payload: {},
    });

    // Synthetic alone is retained until real events arrive
    expect(mergeLiveEvents([], [synthetic])).toHaveLength(1);
    expect(mergeLiveEvents([], [synthetic])[0].seq).toBe(0);

    // Merging real catch-up page removes synthetic seq: 0
    const afterCatchUp = mergeLiveEvents([synthetic], [makeReal(1), makeReal(2)]);
    expect(afterCatchUp.map((e) => e.seq)).toEqual([1, 2]);

    // Even if seq: 0 was previously pinned alongside real events, incoming real event strips it
    const cleaned = mergeLiveEvents([synthetic, makeReal(1)], [makeReal(2)]);
    expect(cleaned.map((e) => e.seq)).toEqual([1, 2]);

    // Late synthetic seq: 0 never re-enters once real events exist
    const ignoringLateSynthetic = mergeLiveEvents([makeReal(1), makeReal(2)], [synthetic]);
    expect(ignoringLateSynthetic.map((e) => e.seq)).toEqual([1, 2]);

    // Rolling cap retains the newest tail
    const capped = mergeLiveEvents(
      [makeReal(1), makeReal(2)],
      [makeReal(3), makeReal(4), makeReal(5)],
      3,
    );
    expect(capped.map((e) => e.seq)).toEqual([3, 4, 5]);
  });

  it("downsamples > 200 scrubber markers evenly across the full run while preserving error/control markers", () => {
    const markers: DiscreteEventMarker[] = [];
    for (let seq = 1; seq <= 450; seq += 1) {
      let kind = "agent_action";
      if (seq === 42 || seq === 445) {
        kind = "error";
      } else if (seq === 120 || seq === 380) {
        kind = "control";
      }
      markers.push({
        seq,
        ts_ms: 1000 + seq * 100,
        tick: seq * 10,
        kind,
        agent_id: "eng-1",
        summary: `event ${seq}`,
      });
    }

    const sampled = downsampleMarkers(markers, 200);
    expect(sampled).toHaveLength(200);

    // Preserves chronological order
    for (let i = 1; i < sampled.length; i += 1) {
      expect(sampled[i].seq).toBeGreaterThan(sampled[i - 1].seq);
    }

    // All error and control markers are preserved
    const seqs = new Set(sampled.map((m) => m.seq));
    expect(seqs.has(42)).toBe(true);
    expect(seqs.has(120)).toBe(true);
    expect(seqs.has(380)).toBe(true);
    expect(seqs.has(445)).toBe(true);

    // Spans the entire run including start and end-of-run markers
    expect(sampled[0].seq).toBe(1);
    expect(sampled[sampled.length - 1].seq).toBe(450);

    // When priority markers alone exceed budget, still caps cleanly and spans priority timeline
    const allErrors: DiscreteEventMarker[] = Array.from({ length: 300 }, (_, i) => ({
      seq: i + 1,
      ts_ms: i * 100,
      tick: i * 10,
      kind: "error",
      agent_id: "eng-1",
      summary: `err ${i + 1}`,
    }));
    const sampledErrors = downsampleMarkers(allErrors, 50);
    expect(sampledErrors).toHaveLength(50);
    expect(sampledErrors[0].seq).toBe(1);
    expect(sampledErrors[sampledErrors.length - 1].seq).toBe(300);
  });

  it("renders a visible <circle> for single-sample telemetry and keeps series colors matched when legend items are filtered", () => {
    const singleSample: ProductionSample[] = [
      {
        eventIndex: 0,
        seq: 1,
        ts_ms: 1735400001000,
        tick: 60,
        producedPerMin: { "iron-plate": 40, "copper-plate": 20 },
        consumedPerMin: {},
        productionWatts: 0,
        consumptionWatts: 0,
        networkCount: 0,
      },
    ];

    // Single sample renders <circle> markers with Okabe-Ito colors
    const singleHtml = renderToStaticMarkup(
      createElement(TelemetryCharts, {
        series: singleSample,
        power: null,
        agents: [],
        selectedAgentId: null,
        onSelectAgent: () => {},
      }),
    );
    expect(singleHtml).toContain("<circle");
    expect(singleHtml).toContain(`fill="${OKABE_ITO_PALETTE[0]}"`);
    expect(singleHtml).toContain(`fill="${OKABE_ITO_PALETTE[1]}"`);

    // Hiding the #1 ranked item ("iron-plate") keeps #2 ("copper-plate") on palette[1], not palette[0]
    const twoSamples: ProductionSample[] = [
      singleSample[0],
      {
        ...singleSample[0],
        eventIndex: 1,
        seq: 2,
        ts_ms: 1735400002000,
        tick: 120,
        producedPerMin: { "iron-plate": 50, "copper-plate": 25 },
      },
    ];
    const filteredHtml = renderToStaticMarkup(
      createElement(TelemetryCharts, {
        series: twoSamples,
        power: null,
        agents: [],
        selectedAgentId: null,
        onSelectAgent: () => {},
        initialHiddenItems: { "iron-plate": true },
      }),
    );
    // Only copper-plate polyline is plotted, and its stroke matches its legend dot color (palette[1])
    expect(filteredHtml).toContain(`stroke="${OKABE_ITO_PALETTE[1]}"`);
    expect(filteredHtml).not.toContain(`stroke="${OKABE_ITO_PALETTE[0]}"`);
    expect(filteredHtml).toContain(`background-color:${OKABE_ITO_PALETTE[1]}`);
  });

  it("reconstructs active zone reservations across telemetry and reservation events and renders AgentComparison rollups", () => {
    const baseTs = 1735400100000;
    const events: EventEnvelope[] = [
      {
        seq: 1,
        ts_ms: baseTs,
        tick: 100,
        kind: "telemetry",
        agent_id: null,
        parent_agent_id: null,
        payload: {
          tick: 100,
          ups: 60,
          overlay_enabled: true,
          agents: [
            {
              id: "eng-1",
              parent_agent_id: null,
              role: "coordinator",
              color: "#38BDF8",
              position: { x: 10, y: -4 },
              health: 250,
              max_health: 250,
              paused: false,
              active_task: { kind: "mining", task_id: null, target: null, started_tick: 0, eta_tick: null },
              path_waypoints: [],
              thought_summary: "Iron smelting",
              inventory: {},
              crafting_queue: [],
              stats: { mined: 12, crafted: 2, placed: 3 },
              owned_entities: 3,
              unacknowledged_directives: 0,
            },
            {
              id: "eng-1-scout",
              parent_agent_id: "eng-1",
              role: "scout",
              color: "#FACC15",
              position: { x: 16, y: -8 },
              health: 250,
              max_health: 250,
              paused: false,
              active_task: { kind: "walking", task_id: null, target: null, started_tick: 0, eta_tick: null },
              path_waypoints: [],
              thought_summary: "Scouting",
              inventory: {},
              crafting_queue: [],
              stats: { mined: 4, crafted: 1, placed: 1 },
              owned_entities: 1,
              unacknowledged_directives: 0,
            },
            {
              id: "eng-2",
              parent_agent_id: null,
              role: "engineer",
              color: "#F472B6",
              position: { x: -12, y: 8 },
              health: 250,
              max_health: 250,
              paused: false,
              active_task: { kind: "idle", task_id: null, target: null, started_tick: 0, eta_tick: null },
              path_waypoints: [],
              thought_summary: "Copper smelting",
              inventory: {},
              crafting_queue: [],
              stats: { mined: 8, crafted: 0, placed: 2 },
              owned_entities: 2,
              unacknowledged_directives: 0,
            },
          ],
          landmarks: [],
          reservations: [],
          production: {
            items_produced_total: {},
            items_consumed_total: {},
            items_produced_per_min: {},
            items_consumed_per_min: {},
          },
          power: {
            network_count: 0,
            production_watts: 0,
            consumption_watts: 0,
            produced_joules: 0,
            consumed_joules: 0,
            accumulator_joules: 0,
            networks: [],
          },
          research: { current_research: null, research_progress: 0 },
        },
      },
      {
        seq: 2,
        ts_ms: baseTs + 200,
        tick: 112,
        kind: "reservation",
        agent_id: "eng-1",
        parent_agent_id: null,
        payload: {
          action: "created",
          reservation_id: "res-iron01",
          reservation: {
            reservation_id: "res-iron01",
            agent_id: "eng-1",
            label: "Iron Smelting",
            color: "#38BDF8",
            area: { left_top: { x: 4, y: -12 }, right_bottom: { x: 18, y: 2 } },
            task_key: "smelt-iron",
            strict: true,
            ttl_s: 120,
            created_ts_ms: baseTs + 200,
            expires_ts_ms: baseTs + 120200,
          },
        },
      },
      {
        seq: 3,
        ts_ms: baseTs + 400,
        tick: 124,
        kind: "agent_action",
        agent_id: "eng-1",
        parent_agent_id: null,
        payload: { action: "say", data: { spoken: true } },
      },
      {
        seq: 4,
        ts_ms: baseTs + 500,
        tick: 130,
        kind: "error",
        agent_id: "eng-2",
        parent_agent_id: null,
        payload: { code: "COLLISION", message: "Tile occupied" },
      },
      {
        seq: 5,
        ts_ms: baseTs + 700,
        tick: 142,
        kind: "reservation",
        agent_id: "eng-1",
        parent_agent_id: null,
        payload: {
          action: "released",
          reservation_id: "res-iron01",
        },
      },
    ];

    const timeline = buildReplayTimeline(events);
    expect(describeEvent(events[1])).toBe("zone created: Iron Smelting");

    // At seq 4: reservation res-iron01 is active and eng-2 has 1 error (100% error rate)
    const midState = reconstructStateAtSeq(timeline, 4);
    expect(midState.reservations).toHaveLength(1);
    expect(midState.reservations[0].reservation_id).toBe("res-iron01");
    expect(midState.reservations[0].strict).toBe(true);
    expect(midState.activityByAgent["eng-1"]?.actionCount).toBe(1);
    expect(midState.activityByAgent["eng-1"]?.errorCount).toBe(0);
    expect(midState.activityByAgent["eng-2"]?.errorCount).toBe(1);
    expect(midState.activityByAgent["eng-2"]?.errorRate).toBe(1);

    // At seq 5: reservation res-iron01 was released
    const endState = reconstructStateAtSeq(timeline, 5);
    expect(endState.reservations).toHaveLength(0);

    // Coordinator -> Sub-Agent team rollup sums eng-1 + eng-1-scout accurately
    const agents = midState.snapshot!.agents;
    const rollups = computeTeamRollups(midState.agentTree, midState.reservations, midState.activityByAgent);
    expect(rollups).toHaveLength(1);
    expect(rollups[0].coordinator.id).toBe("eng-1");
    expect(rollups[0].memberCount).toBe(2);
    expect(rollups[0].mined).toBe(16);
    expect(rollups[0].crafted).toBe(3);
    expect(rollups[0].placed).toBe(4);
    expect(rollups[0].ownedEntities).toBe(4);
    expect(rollups[0].activeReservations).toBe(1);

    // Render AgentComparison directly and via TelemetryCharts Tab 2
    const compHtml = renderToStaticMarkup(
      createElement(AgentComparison, {
        agents,
        agentTree: midState.agentTree,
        reservations: midState.reservations,
        activityByAgent: midState.activityByAgent,
        selectedAgentId: "eng-1",
        onSelectAgent: () => {},
      }),
    );
    expect(compHtml).toContain("Team (2: +1 sub)");
    expect(compHtml).toContain("Owned: 4");
    expect(compHtml).toContain("eng-1-scout");
    expect(compHtml).toContain("LOCK");
    expect(compHtml).toContain("1 (100%)");

    const tabHtml = renderToStaticMarkup(
      createElement(TelemetryCharts, {
        series: [],
        power: null,
        agents,
        agentTree: midState.agentTree,
        reservations: midState.reservations,
        activityByAgent: midState.activityByAgent,
        selectedAgentId: "eng-1",
        onSelectAgent: () => {},
        initialTab: "comparison",
      }),
    );
    expect(tabHtml).toContain("Team (2: +1 sub)");
    expect(tabHtml).toContain("Owned");
  });

  it("reconstructs dag_update snapshots across Live/Replay scrubbing and renders DagProgressView crisis and empty states", () => {
    const emptyHtml = renderToStaticMarkup(
      createElement(DagProgressView, {
        dagSnapshot: null,
        selectedAgentId: null,
        onSelectAgent: () => {},
      }),
    );
    expect(emptyHtml).toContain(
      "No Milestone DAG active yet. Start examples/gemini_swarm.py to visualize live DAG progress.",
    );

    const baseTs = 1735400200000;
    const events: EventEnvelope[] = [
      {
        seq: 1,
        ts_ms: baseTs,
        tick: 200,
        kind: "dag_update",
        agent_id: null,
        parent_agent_id: null,
        payload: {
          dag_version: 3,
          goal: "Red science automation",
          coordinator_llm_calls: 1,
          tick: 200,
          updated_ts_ms: baseTs,
          status_counts: { PENDING: 0, READY: 0, RUNNING: 1, DONE: 2, DEGRADED: 0, BLOCKED: 0 },
          nodes: [
            {
              id: "M1_steam_power",
              title: "Steam Power",
              role: "power",
              zone: "power-north",
              priority: 90,
              depends_on: [],
              status: "DONE",
              assigned_agent_id: null,
              degraded_reason: null,
              blocked_by: [],
              invariant_summary: "power 100% (900 kW)",
            },
            {
              id: "M2_iron_smelt",
              title: "Iron Smelting",
              role: "smelter",
              zone: "iron-patch",
              priority: 80,
              depends_on: [],
              status: "DONE",
              assigned_agent_id: null,
              degraded_reason: null,
              blocked_by: [],
              invariant_summary: "iron-plate 30.0/min",
            },
            {
              id: "M4_red_science",
              title: "Red Science",
              role: "science",
              zone: "lab-core",
              priority: 70,
              depends_on: ["M1_steam_power", "M2_iron_smelt"],
              status: "RUNNING",
              assigned_agent_id: "sci-1",
              degraded_reason: null,
              blocked_by: [],
              invariant_summary: "automation-science-pack: 4/10",
            },
          ],
          assignments: { M4_red_science: "sci-1" },
          patch_history: [],
        },
      },
      {
        seq: 2,
        ts_ms: baseTs + 1000,
        tick: 260,
        kind: "dag_update",
        agent_id: null,
        parent_agent_id: null,
        payload: {
          dag_version: 4,
          goal: "Red science automation",
          coordinator_llm_calls: 2,
          tick: 260,
          updated_ts_ms: baseTs + 1000,
          status_counts: { PENDING: 0, READY: 0, RUNNING: 1, DONE: 1, DEGRADED: 1, BLOCKED: 1 },
          nodes: [
            {
              id: "M1a_secure_power",
              title: "Clear Power Biters",
              role: "combat",
              zone: "power-north",
              priority: 100,
              depends_on: [],
              status: "RUNNING",
              assigned_agent_id: "power-1",
              degraded_reason: null,
              blocked_by: [],
              invariant_summary: "zone power-north hostiles=2",
            },
            {
              id: "M1_steam_power",
              title: "Steam Power",
              role: "power",
              zone: "power-north",
              priority: 90,
              depends_on: ["M1a_secure_power"],
              status: "DEGRADED",
              assigned_agent_id: null,
              degraded_reason: "SECTOR_ATTACKED (boiler)",
              blocked_by: [],
              invariant_summary: "SECTOR_ATTACKED (boiler)",
            },
            {
              id: "M2_iron_smelt",
              title: "Iron Smelting",
              role: "smelter",
              zone: "iron-patch",
              priority: 80,
              depends_on: [],
              status: "DONE",
              assigned_agent_id: null,
              degraded_reason: null,
              blocked_by: [],
              invariant_summary: "iron-plate 30.0/min",
            },
            {
              id: "M4_red_science",
              title: "Red Science",
              role: "science",
              zone: "lab-core",
              priority: 70,
              depends_on: ["M1_steam_power", "M2_iron_smelt"],
              status: "BLOCKED",
              assigned_agent_id: null,
              degraded_reason: null,
              blocked_by: ["M1_steam_power"],
              invariant_summary: "blocked by M1_steam_power",
            },
          ],
          assignments: { M1a_secure_power: "power-1" },
          patch_history: [
            {
              dag_version: 4,
              base_dag_version: 3,
              scope: "power-north",
              reason: "Biter raid on steam power",
              author: "coord-1",
              critical_override: true,
              op_count: 2,
              summary: "+M1a_secure_power, M1_steam_power<-M1a_secure_power",
              applied_ts_ms: baseTs + 900,
            },
          ],
        },
      },
    ];

    const timeline = buildReplayTimeline(events);
    expect(describeEvent(events[0])).toBe("DAG v3 (2 DONE)");
    expect(describeEvent(events[1])).toBe("DAG v4 (1 DEGRADED, 1 DONE)");

    const stateAtV3 = reconstructStateAtSeq(timeline, 1);
    expect(stateAtV3.dagSnapshot?.dag_version).toBe(3);
    expect(stateAtV3.dagSnapshot?.nodes.find((n) => n.id === "M1_steam_power")?.status).toBe("DONE");

    const stateAtV4 = reconstructStateAtSeq(timeline, 2);
    expect(stateAtV4.dagSnapshot?.dag_version).toBe(4);
    expect(stateAtV4.dagSnapshot?.coordinator_llm_calls).toBe(2);
    expect(stateAtV4.dagSnapshot?.nodes.find((n) => n.id === "M1_steam_power")?.status).toBe(
      "DEGRADED",
    );
    expect(stateAtV4.dagSnapshot?.nodes.find((n) => n.id === "M4_red_science")?.status).toBe(
      "BLOCKED",
    );
    expect(stateAtV4.dagSnapshot?.nodes.find((n) => n.id === "M2_iron_smelt")?.status).toBe("DONE");

    const dagTabHtml = renderToStaticMarkup(
      createElement(TelemetryCharts, {
        series: [],
        power: null,
        agents: [],
        dagSnapshot: stateAtV4.dagSnapshot,
        selectedAgentId: "power-1",
        onSelectAgent: () => {},
        initialTab: "dag",
      }),
    );
    expect(dagTabHtml).toContain("DAG v4");
    expect(dagTabHtml).toContain("Coordinator LLM calls: 2");
    expect(dagTabHtml).toContain("DEGRADED");
    expect(dagTabHtml).toContain("BLOCKED");
    expect(dagTabHtml).toContain("PENDING: 0");
    expect(dagTabHtml).toContain("SECTOR_ATTACKED (boiler)");
    expect(dagTabHtml).toContain("@power-1");
    expect(dagTabHtml).toContain("v3→v4");
    expect(dagTabHtml).toContain("OVERRIDE");
  });

  it("hydrates Live DAG from GET /api/dag, persists past 2,000 telemetry events, and stays isolated from Replay mode", async () => {
    const dagPayload = {
      dag_version: 5,
      goal: "Smelt iron & copper concurrently",
      coordinator_llm_calls: 1,
      tick: 500,
      updated_ts_ms: 1735400500000,
      status_counts: { PENDING: 1, READY: 0, RUNNING: 1, DONE: 2, DEGRADED: 0, BLOCKED: 0 },
      nodes: [
        {
          id: "M0_recon",
          title: "Recon",
          role: "scout",
          zone: "origin",
          priority: 100,
          depends_on: [],
          status: "DONE",
          assigned_agent_id: null,
          degraded_reason: null,
          blocked_by: [],
          invariant_summary: "complete",
        },
        {
          id: "M3_sync",
          title: "Sync",
          role: "scout",
          zone: "origin",
          priority: 60,
          depends_on: ["M0_recon"],
          status: "PENDING",
          assigned_agent_id: null,
          degraded_reason: null,
          blocked_by: [],
          invariant_summary: "pending",
        },
      ],
      assignments: {},
      patch_history: [],
    };

    // 1. fetchDagSnapshot calls GET /api/dag and handles both populated and null responses
    const mockFetch = vi.fn();
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => dagPayload,
    });
    const hydrated = await fetchDagSnapshot(mockFetch as unknown as typeof fetch);
    expect(mockFetch).toHaveBeenCalledWith(
      "/api/dag",
      expect.objectContaining({ method: "GET" }),
    );
    expect(hydrated?.dag_version).toBe(5);
    expect(hydrated?.status_counts.PENDING).toBe(1);

    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => null,
    });
    expect(await fetchDagSnapshot(mockFetch as unknown as typeof fetch)).toBeNull();

    // 2. Simulate Live stream: dag_update at seq 1 followed by 2,050 telemetry events (exceeding 2,000 cap)
    const dagEvent: EventEnvelope = {
      seq: 1,
      ts_ms: 1735400500000,
      tick: 500,
      kind: "dag_update",
      agent_id: null,
      parent_agent_id: null,
      payload: dagPayload,
    };
    let liveBuffer: EventEnvelope[] = mergeLiveEvents([], [dagEvent], 2000);
    let liveDagSnapshot = extractLatestDagSnapshot(liveBuffer);
    expect(liveDagSnapshot?.dag_version).toBe(5);

    const telemetryBatch: EventEnvelope[] = [];
    for (let seq = 2; seq <= 2051; seq += 1) {
      telemetryBatch.push({
        seq,
        ts_ms: 1735400500000 + seq * 500,
        tick: 500 + seq * 30,
        kind: "telemetry",
        agent_id: null,
        parent_agent_id: null,
        payload: {
          tick: 500 + seq * 30,
          ups: 60,
          overlay_enabled: true,
          agents: [],
          landmarks: [],
          reservations: [],
          production: {
            items_produced_total: {},
            items_consumed_total: {},
            items_produced_per_min: {},
            items_consumed_per_min: {},
          },
          power: {
            network_count: 0,
            production_watts: 0,
            consumption_watts: 0,
            produced_joules: 0,
            consumed_joules: 0,
            accumulator_joules: 0,
            networks: [],
          },
          research: { current_research: null, research_progress: 0 },
        },
      });
    }
    liveBuffer = mergeLiveEvents(liveBuffer, telemetryBatch, 2000);
    expect(liveBuffer).toHaveLength(2000);
    expect(liveBuffer[0].seq).toBe(52); // seq 1 dag_update was evicted from rolling window

    const liveTimeline = buildReplayTimeline(liveBuffer);
    const liveReconstructed = reconstructStateAtIndex(liveTimeline, liveTimeline.events.length - 1);
    expect(liveReconstructed.dagSnapshot).toBeNull();

    // Live mode falls back to persisted liveDagSnapshot cleanly
    const liveEffectiveDag = resolveEffectiveDagSnapshot(
      "live",
      liveReconstructed.dagSnapshot,
      liveDagSnapshot,
    );
    expect(liveEffectiveDag?.dag_version).toBe(5);
    expect(liveEffectiveDag?.goal).toBe("Smelt iron & copper concurrently");

    // Replay mode MUST stay strictly isolated from liveDagSnapshot
    const replayTimeline = buildReplayTimeline([telemetryBatch[0]]);
    const replayReconstructed = reconstructStateAtIndex(replayTimeline, 0);
    expect(replayReconstructed.dagSnapshot).toBeNull();
    const replayEffectiveDag = resolveEffectiveDagSnapshot(
      "replay",
      replayReconstructed.dagSnapshot,
      liveDagSnapshot,
    );
    expect(replayEffectiveDag).toBeNull();
  });

  it("PR-10: filters LiveLogsPanel events with telemetry OFF by default, aggregates LLM summary, and renders Live & Replay views", () => {
    expect(DEFAULT_LOG_KINDS).toContain("comms");
    expect(DEFAULT_LOG_KINDS).toContain("llm_call");
    expect(DEFAULT_LOG_KINDS).not.toContain("telemetry");

    const events: EventEnvelope[] = [
      {
        seq: 1,
        ts_ms: 1735401000000,
        tick: 100,
        kind: "telemetry",
        agent_id: null,
        parent_agent_id: null,
        payload: { tick: 100 },
      },
      {
        seq: 2,
        ts_ms: 1735401001000,
        tick: 130,
        kind: "comms",
        agent_id: "iron-1",
        parent_agent_id: "coord-1",
        payload: {
          comm_kind: "direct",
          from_agent_id: "iron-1",
          to_agent_id: "power-1",
          message: "40 iron-plate at Depot",
          from_position: { x: 10, y: 0 },
          to_position: { x: 0, y: 20 },
        },
      },
      {
        seq: 3,
        ts_ms: 1735401002000,
        tick: 160,
        kind: "llm_call",
        agent_id: "coord-1",
        parent_agent_id: null,
        payload: {
          agent_id: "coord-1",
          role: "coordinator",
          model: "gemini-2.5-flash",
          purpose: "replan",
          latency_ms: 320,
          input_tokens: 500,
          output_tokens: 120,
          cached_tokens: 100,
          est_cost_usd: 0.00015,
          status: "ok",
          digest_summary: "Iron ready",
          decision: "Spawn power-1",
          rationale: "Plates stocked in Depot",
          ts_ms: 1735401002000,
        },
      },
      {
        seq: 4,
        ts_ms: 1735401003000,
        tick: 190,
        kind: "llm_call",
        agent_id: "iron-1",
        parent_agent_id: "coord-1",
        payload: {
          agent_id: "iron-1",
          role: "worker",
          model: "gemini-2.5-flash",
          purpose: "step",
          latency_ms: 180,
          input_tokens: 200,
          output_tokens: 40,
          cached_tokens: 0,
          est_cost_usd: 0.00005,
          status: "rate_limited",
          error_code: "429",
          ts_ms: 1735401003000,
        },
      },
      {
        seq: 5,
        ts_ms: 1735401004000,
        tick: 220,
        kind: "error",
        agent_id: "power-1",
        parent_agent_id: "coord-1",
        payload: { code: "OUT_OF_REACH", message: "Boiler out of reach" },
      },
    ];

    // Default filter excludes telemetry
    const defaultFiltered = filterLogEvents(events, {
      agentFilter: "all",
      selectedAgentId: null,
      enabledKinds: new Set(DEFAULT_LOG_KINDS),
      severity: "all",
      search: "",
    });
    expect(defaultFiltered.map((e) => e.seq)).toEqual([2, 3, 4, 5]);

    // Filtering by recipient power-1 matches both direct comm (to_agent_id) and error
    const powerFiltered = filterLogEvents(events, {
      agentFilter: "selected",
      selectedAgentId: "power-1",
      enabledKinds: new Set(DEFAULT_LOG_KINDS),
      severity: "all",
      search: "",
    });
    expect(powerFiltered.map((e) => e.seq)).toEqual([2, 5]);

    // Severity filter isolates error vs warn
    const onlyWarn = filterLogEvents(events, {
      agentFilter: "all",
      selectedAgentId: null,
      enabledKinds: new Set(DEFAULT_LOG_KINDS),
      severity: "warn",
      search: "",
    });
    expect(onlyWarn.map((e) => e.seq)).toEqual([4]);

    // Search filter matches payload text
    const searchDepot = filterLogEvents(events, {
      agentFilter: "all",
      selectedAgentId: null,
      enabledKinds: new Set(DEFAULT_LOG_KINDS),
      severity: "all",
      search: "depot",
    });
    expect(searchDepot.map((e) => e.seq)).toEqual([2, 3]);

    // LLM summary aggregation
    const summary = aggregateLlmSummary(events);
    expect(summary.total_calls).toBe(2);
    expect(summary.rate_limited_calls).toBe(1);
    expect(summary.total_input_tokens).toBe(700);
    expect(summary.total_output_tokens).toBe(160);
    expect(summary.avg_latency_ms).toBe(250);
    expect(summary.total_est_cost_usd).toBeCloseTo(0.0002, 6);

    // SSR rendering in Replay mode displays LLM summary + Jump #seq buttons + comms summary
    const replayLogsHtml = renderToStaticMarkup(
      createElement(LiveLogsPanel, {
        mode: "replay",
        events,
        agents: [normalizeAgentSummary({ id: "coord-1" }), normalizeAgentSummary({ id: "iron-1" })],
        selectedAgentId: "iron-1",
        onSelectAgent: () => {},
        onSeekSeq: () => {},
      }),
    );
    expect(replayLogsHtml).toContain("40 iron-plate at Depot");
    expect(replayLogsHtml).toContain("Jump #2");
    expect(replayLogsHtml).toContain("LLM Calls");
  });

  it("PR-10: reconstructs 3s comm-line flashes in Replay mode and expires them cleanly past 180 ticks", () => {
    const events: EventEnvelope[] = [
      {
        seq: 1,
        ts_ms: 1735402000000,
        tick: 1000,
        kind: "comms",
        agent_id: "coord-1",
        parent_agent_id: null,
        payload: {
          comm_kind: "direct",
          from_agent_id: "coord-1",
          to_agent_id: "iron-1",
          message: "Expand iron smelting",
          from_position: { x: 0, y: 0 },
          to_position: { x: 12, y: -4 },
        },
      },
      {
        seq: 2,
        ts_ms: 1735402001500,
        tick: 1090,
        kind: "telemetry",
        agent_id: null,
        parent_agent_id: null,
        payload: { tick: 1090, ups: 60, overlay_enabled: true, agents: [] },
      },
      {
        seq: 3,
        ts_ms: 1735402006000,
        tick: 1250,
        kind: "telemetry",
        agent_id: null,
        parent_agent_id: null,
        payload: { tick: 1250, ups: 60, overlay_enabled: true, agents: [] },
      },
    ];

    const timeline = buildReplayTimeline(events);

    // At tick 1090 (90 ticks later), comm-line flash is active
    const duringFlash = reconstructStateAtIndex(timeline, 1);
    expect(duringFlash.activeComms).toHaveLength(1);
    expect(duringFlash.activeComms[0].commKind).toBe("direct");
    expect(duringFlash.activeComms[0].fromAgentId).toBe("coord-1");
    expect(duringFlash.activeComms[0].toAgentId).toBe("iron-1");
    expect(duringFlash.activeComms[0].toPosition).toEqual({ x: 12, y: -4 });

    // At tick 1250 (250 ticks / 6s later), comm-line flash has expired
    const afterFlash = reconstructStateAtIndex(timeline, 2);
    expect(afterFlash.activeComms).toHaveLength(0);
  });

  it("PR-10: enforces ReplayReadOnlyError on every new console mutation API", async () => {
    const mockFetch = vi.fn();
    const f = mockFetch as unknown as typeof fetch;

    await expect(updateGoal("New goal", "steam_power", "replan_tail", "replay", f)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(updateSwarmControl({ llm_frozen: true }, "replay", f)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(enqueueSwarmCommand("force_replan", {}, "replay", f)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(saveCheckpoint("ckpt-1", "replay", f)).rejects.toThrow(ReplayReadOnlyError);
    await expect(triggerDrill("furnace_loss", {}, "replay", f)).rejects.toThrow(ReplayReadOnlyError);
    await expect(spawnAgent({ agent_id: "bot-9" }, "replay", f)).rejects.toThrow(ReplayReadOnlyError);
    await expect(despawnAgent("bot-9", "replay", f)).rejects.toThrow(ReplayReadOnlyError);
    await expect(cancelAgentTask("bot-9", "replay", f)).rejects.toThrow(ReplayReadOnlyError);
    await expect(moveAgentTo("bot-9", 4, 5, "replay", f)).rejects.toThrow(ReplayReadOnlyError);
    await expect(
      createReservation(
        {
          agent_id: "bot-9",
          label: "Zone",
          area: { left_top: { x: 0, y: 0 }, right_bottom: { x: 16, y: 16 } },
        },
        "replay",
        f,
      ),
    ).rejects.toThrow(ReplayReadOnlyError);
    expect(mockFetch).not.toHaveBeenCalled();
  });

  it("PR-10 review: aggregates Replay LlmSummary via timeline.llmCallIndices up to cursor in O(K)", () => {
    const events: EventEnvelope[] = [];
    const baseTs = 1735403000000;
    for (let seq = 1; seq <= 10_000; seq += 1) {
      if (seq === 500 || seq === 2500 || seq === 7500 || seq === 9990) {
        events.push({
          seq,
          ts_ms: baseTs + seq * 100,
          tick: seq * 10,
          kind: "llm_call",
          agent_id: seq === 2500 ? "iron-1" : "coord-1",
          parent_agent_id: null,
          payload: {
            agent_id: seq === 2500 ? "iron-1" : "coord-1",
            role: seq === 2500 ? "worker" : "coordinator",
            model: "gemini-2.5-flash",
            purpose: "step",
            latency_ms: seq === 500 ? 200 : seq === 2500 ? 400 : 300,
            input_tokens: 100,
            output_tokens: 25,
            cached_tokens: 10,
            est_cost_usd: 0.0001,
            status: seq === 7500 ? "error" : "ok",
            decision: `decision-${seq}`,
            ts_ms: baseTs + seq * 100,
          },
        });
      } else {
        events.push({
          seq,
          ts_ms: baseTs + seq * 100,
          tick: seq * 10,
          kind: "telemetry",
          agent_id: null,
          parent_agent_id: null,
          payload: { tick: seq * 10, ups: 60, overlay_enabled: true, agents: [] },
        });
      }
    }

    const timeline = buildReplayTimeline(events);
    expect(timeline.llmCallIndices).toEqual([499, 2499, 7499, 9989]);

    // Cursor before first llm_call -> 0 calls
    const beforeFirst = aggregateLlmSummaryAtIndex(timeline, 100, 30);
    expect(beforeFirst.total_calls).toBe(0);
    expect(beforeFirst.avg_latency_ms).toBe(0);

    // Cursor between seq 2500 and seq 7500 -> exactly first 2 calls
    const mid = aggregateLlmSummaryAtIndex(timeline, 5000, 30);
    const midExpected = aggregateLlmSummary(events.slice(0, 5001), 30);
    expect(mid).toEqual(midExpected);
    expect(mid.total_calls).toBe(2);
    expect(mid.avg_latency_ms).toBe(300);
    expect(mid.total_input_tokens).toBe(200);
    expect(mid.error_calls).toBe(0);

    // Cursor at end -> all 4 calls, fast O(K) aggregation
    const t0 = performance.now();
    const end = aggregateLlmSummaryAtIndex(timeline, 9999, 30);
    const elapsedMs = performance.now() - t0;
    expect(end.total_calls).toBe(4);
    expect(end.error_calls).toBe(1);
    expect(end.total_output_tokens).toBe(100);
    expect(elapsedMs).toBeLessThan(20);
  });

  it("PR-10 review: filterLogEvents search with telemetry enabled over 10,000 events stays under 50 ms", () => {
    const events: EventEnvelope[] = [];
    const baseTs = 1735404000000;
    for (let seq = 1; seq <= 10_000; seq += 1) {
      if (seq === 4242) {
        events.push({
          seq,
          ts_ms: baseTs + seq * 100,
          tick: seq * 30,
          kind: "comms",
          agent_id: "iron-1",
          parent_agent_id: "coord-1",
          payload: {
            comm_kind: "direct",
            from_agent_id: "iron-1",
            to_agent_id: "power-1",
            message: "Deliver 40 plates to BoilerDepot",
          },
        });
      } else {
        events.push({
          seq,
          ts_ms: baseTs + seq * 100,
          tick: seq * 30,
          kind: "telemetry",
          agent_id: null,
          parent_agent_id: null,
          payload: {
            tick: seq * 30,
            ups: 60,
            overlay_enabled: true,
            agents: [
              {
                id: "eng-1",
                position: { x: seq * 0.1, y: -seq * 0.1 },
                inventory: { "iron-plate": seq, "copper-plate": seq, coal: 50 },
                thought_summary: "Smelting plates at BoilerDepot",
              },
            ],
            production: {
              items_produced_total: { "iron-plate": seq, "copper-plate": seq },
              items_consumed_total: { "iron-ore": seq },
              items_produced_per_min: { "iron-plate": 45 },
              items_consumed_per_min: { "iron-ore": 45 },
            },
          },
        });
      }
    }

    const allKinds = new Set<string>(ALL_LOG_KINDS);

    // Search for payload text: matches non-telemetry comms event, skips telemetry JSON.stringify
    const t0 = performance.now();
    const matched = filterLogEvents(events, {
      agentFilter: "all",
      selectedAgentId: null,
      enabledKinds: allKinds,
      severity: "all",
      search: "boilerdepot",
    });
    const elapsedMs = performance.now() - t0;

    expect(matched.map((e) => e.seq)).toEqual([4242]);
    expect(elapsedMs).toBeLessThan(50);

    // Lightweight telemetry fields (tick / kind) still match quickly
    const t1 = performance.now();
    const tickMatch = filterLogEvents(events, {
      agentFilter: "all",
      selectedAgentId: null,
      enabledKinds: allKinds,
      severity: "all",
      search: "300000",
    });
    const elapsedTickMs = performance.now() - t1;
    expect(tickMatch.map((e) => e.seq)).toEqual([10_000]);
    expect(elapsedTickMs).toBeLessThan(50);
  });
});
