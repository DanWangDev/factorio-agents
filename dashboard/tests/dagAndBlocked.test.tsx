// @vitest-environment jsdom
import "@testing-library/jest-dom/vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App } from "../src/App";
import { BlockedQueuePanel } from "../src/components/BlockedQueuePanel";
import { DagGraphView } from "../src/components/DagGraphView";
import type { BlockedItem } from "../src/lib/blocked";
import { normalizeAgentSummary } from "../src/lib/replay";
import type { DagSnapshot } from "../src/types/events";

afterEach(() => {
  cleanup();
});

const SAMPLE_DAG: DagSnapshot = {
  dag_version: 6,
  goal: "Build Green Science",
  preset: "green_science",
  coordinator_llm_calls: 3,
  tick: 1800,
  updated_ts_ms: 1_700_000_000_000,
  status_counts: { DONE: 1, RUNNING: 1, DEGRADED: 1, BLOCKED: 1, READY: 0, PENDING: 0 },
  nodes: [
    {
      id: "M0_recon",
      title: "Recon & Plan",
      role: "scout",
      zone: "origin",
      zone_center: { x: 0, y: 0 },
      priority: 100,
      depends_on: [],
      status: "DONE",
      assigned_agent_id: "coord-1",
      done_rule: { kind: "manual", description: "Layout plan computed" },
      invariant_rule: null,
      degraded_reason: null,
      blocked_by: [],
      invariant_summary: "complete",
    },
    {
      id: "M1_power",
      title: "1.8 MW Steam Power",
      role: "power",
      zone: "water-north",
      zone_center: { x: 10, y: -32 },
      priority: 90,
      depends_on: ["M0_recon"],
      status: "DEGRADED",
      assigned_agent_id: "power-1",
      done_rule: { kind: "power_satisfaction", min_value: 0.9, description: "1.8 MW online" },
      invariant_rule: { kind: "power_satisfaction", min_value: 0.85, description: "Power >= 85%" },
      degraded_reason: "Boiler out of coal",
      blocker: {
        code: "FUEL_STARVED",
        message: "Boiler coal buffer empty",
        agent_id: "power-1",
        since_ts_ms: 1_700_000_000_000,
        retry_count: 1,
      },
      blocked_by: [],
      invariant_summary: "power 20%",
    },
    {
      id: "M2_iron",
      title: "Iron Smelting",
      role: "smelter",
      zone: "iron-west",
      zone_center: { x: -24, y: 8 },
      priority: 85,
      depends_on: ["M0_recon"],
      status: "RUNNING",
      assigned_agent_id: "iron-1",
      done_rule: { kind: "item_produced_total", item: "iron-plate", min_value: 40 },
      invariant_rule: null,
      degraded_reason: null,
      blocked_by: [],
      invariant_summary: "iron-plate: 24/40",
    },
    {
      id: "M3_green_sci",
      title: "Green Science Automation",
      role: "science",
      zone: "lab-core",
      zone_center: { x: 18, y: 14 },
      priority: 70,
      depends_on: ["M1_power", "M2_iron"],
      status: "BLOCKED",
      assigned_agent_id: "sci-1",
      done_rule: { kind: "item_produced_total", item: "logistic-science-pack", min_value: 10 },
      invariant_rule: null,
      degraded_reason: null,
      blocked_by: ["M1_power"],
      invariant_summary: "blocked by M1_power",
    },
  ],
  assignments: { M1_power: "power-1", M2_iron: "iron-1", M3_green_sci: "sci-1" },
  patch_history: [
    {
      dag_version: 6,
      base_dag_version: 5,
      scope: "water-north",
      reason: "Power outage recovery",
      author: "coord-1",
      critical_override: true,
      op_count: 1,
      summary: "prioritize M1_power",
      applied_ts_ms: 1_700_000_000_000,
    },
  ],
};

describe("DagGraphView & BlockedQueuePanel interactive tests", () => {
  it("renders SVG DAG nodes, curved Bezier edges, Node Inspector side-drawer, and Live 1-click actions", async () => {
    const onRetryNode = vi.fn().mockResolvedValue(true);
    const onResetBot = vi.fn().mockResolvedValue(true);
    const onForceReplan = vi.fn().mockResolvedValue(true);
    const onFocusMap = vi.fn();

    const { container } = render(
      <DagGraphView
        mode="live"
        dagSnapshot={SAMPLE_DAG}
        agents={[
          normalizeAgentSummary({ id: "power-1", position: { x: 10, y: -30 } }),
          normalizeAgentSummary({ id: "iron-1", position: { x: -24, y: 8 } }),
        ]}
        selectedAgentId={null}
        onSelectAgent={() => {}}
        onFocusMap={onFocusMap}
        liveMutationsAllowed={true}
        onRetryNode={onRetryNode}
        onResetBot={onResetBot}
        onForceReplan={onForceReplan}
        onSendDirective={vi.fn().mockResolvedValue(true)}
      />,
    );

    const svgNodes = container.querySelectorAll("[data-node-id]");
    const svgEdges = container.querySelectorAll("[data-edge-id]");
    expect(svgNodes.length).toBe(4);
    expect(svgEdges.length).toBe(4);
    expect(container.querySelector('[data-edge-state="blocking"]')).not.toBeNull();
    expect(container.querySelector('[data-edge-state="running"]')).not.toBeNull();

    // Click degraded M1_power node -> opens Node Inspector drawer
    fireEvent.click(container.querySelector('[data-node-id="M1_power"]')!);
    const inspector = screen.getByLabelText("Milestone Node Inspector");
    expect(inspector).toBeInTheDocument();
    expect(within(inspector).getByText(/Boiler coal buffer empty/i)).toBeInTheDocument();
    expect(within(inspector).getByText(/1.8 MW online/i)).toBeInTheDocument();

    // Trigger 1-click actions from Node Inspector
    fireEvent.click(screen.getByRole("button", { name: "Retry Node" }));
    await waitFor(() => expect(onRetryNode).toHaveBeenCalledWith("M1_power"));

    const resetBotBtn = screen.getByRole("button", { name: "Reset Assigned Bot" });
    await waitFor(() => expect(resetBotBtn).not.toBeDisabled());
    fireEvent.click(resetBotBtn);
    await waitFor(() => expect(onResetBot).toHaveBeenCalledWith("power-1"));

    fireEvent.click(screen.getByRole("button", { name: "Focus Map" }));
    expect(onFocusMap).toHaveBeenCalledWith({ x: 10, y: -32 }, "power-1");

    // Toggle collapsible Patch History
    fireEvent.click(screen.getByRole("button", { name: "Patch History (1)" }));
    expect(screen.getByText("prioritize M1_power")).toBeInTheDocument();
  });

  it("attaches non-passive wheel zoom when SVG mounts after initial empty state", () => {
    const { container, rerender } = render(
      <DagGraphView
        mode="live"
        dagSnapshot={null}
        agents={[]}
        selectedAgentId={null}
        onSelectAgent={() => {}}
        onFocusMap={() => {}}
        liveMutationsAllowed={true}
      />,
    );

    expect(container.querySelector("svg.dag-svg")).toBeNull();

    // Now DAG arrives asynchronously and <svg> mounts
    rerender(
      <DagGraphView
        mode="live"
        dagSnapshot={SAMPLE_DAG}
        agents={[]}
        selectedAgentId={null}
        onSelectAgent={() => {}}
        onFocusMap={() => {}}
        liveMutationsAllowed={true}
      />,
    );

    const svg = container.querySelector("svg.dag-svg") as SVGSVGElement | null;
    expect(svg).not.toBeNull();
    const zoomLabel = () =>
      container.querySelector(".dag-workspace-toolbar .panel-subtitle.mono")?.textContent ?? "";
    const before = zoomLabel();

    const wheelEv = new WheelEvent("wheel", { deltaY: -120, cancelable: true, bubbles: true });
    fireEvent(svg!, wheelEv);
    expect(wheelEv.defaultPrevented).toBe(true);
    expect(zoomLabel()).not.toBe(before);
  });

  it("switches top-level workspace mode between 2D Map, DAG Graph, and Split in App", async () => {
    const mockFetch = vi.fn().mockImplementation(async (input: string) => {
      if (input.startsWith("/api/health")) {
        return {
          ok: true,
          json: async () => ({
            bridge_ok: true,
            rcon_ok: true,
            rcon_error: null,
            factorio_version: "2.0.72",
            active_mods: { base: "2.0.72" },
            run_id: "run-ws",
            tick: 1800,
            map_seed: 4242,
            missed_polls: 0,
            overlay_enabled: true,
          }),
        };
      }
      if (input.startsWith("/api/dag")) {
        return { ok: true, json: async () => SAMPLE_DAG };
      }
      if (input.startsWith("/api/swarm/control")) {
        return {
          ok: true,
          json: async () => ({
            goal: "Build Green Science",
            goal_version: 1,
            preset: "green_science",
            policy_mode: "gemini",
            effective_policy_mode: "gemini",
            runner_state: "running",
            llm_frozen: false,
            auto_expand_phases: true,
            budget_cap_usd: 5,
            max_rpm: 30,
            updated_ts_ms: 1,
          }),
        };
      }
      if (input.startsWith("/api/telemetry/llm/summary")) {
        return {
          ok: true,
          json: async () => ({
            total_calls: 1,
            error_calls: 0,
            rate_limited_calls: 0,
            total_input_tokens: 100,
            total_output_tokens: 20,
            total_cached_tokens: 0,
            total_est_cost_usd: 0.001,
            avg_latency_ms: 150,
            calls_last_minute: 1,
            by_agent: {},
            by_model: {},
            recent_calls: [],
          }),
        };
      }
      if (input.startsWith("/api/runs")) {
        return { ok: true, json: async () => [] };
      }
      if (input.startsWith("/api/telemetry")) {
        return {
          ok: true,
          json: async () => ({
            tick: 1800,
            ups: 60,
            map_seed: 4242,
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
          }),
        };
      }
      return { ok: true, json: async () => ({}) };
    });

    const origFetch = globalThis.fetch;
    globalThis.fetch = mockFetch as unknown as typeof fetch;
    try {
      render(<App />);
      expect(screen.getByLabelText("2D Factory World Map")).toBeInTheDocument();
      expect(screen.queryByLabelText("Milestone DAG Graph Workspace")).not.toBeInTheDocument();

      // Switch to DAG Graph
      fireEvent.click(screen.getByRole("button", { name: "DAG Graph" }));
      expect(screen.getByLabelText("Milestone DAG Graph Workspace")).toBeInTheDocument();
      expect(screen.queryByLabelText("2D Factory World Map")).not.toBeInTheDocument();

      // Switch to Split
      fireEvent.click(screen.getByRole("button", { name: "Split" }));
      expect(screen.getByLabelText("2D Factory World Map")).toBeInTheDocument();
      expect(screen.getByLabelText("Milestone DAG Graph Workspace")).toBeInTheDocument();

      // Wait for hydrated DAG nodes to appear
      await waitFor(() => {
        expect(screen.getByText("1/4 DONE")).toBeInTheDocument();
      });
    } finally {
      globalThis.fetch = origFetch;
    }
  });

  it("renders BlockedQueuePanel remediation in Live mode and enforces strict read-only in Replay mode", () => {
    const items: BlockedItem[] = [
      {
        id: "b1",
        category: "DAG_DEGRADED",
        severity: "critical",
        title: "M1_power — Steam Power",
        detail: "[FUEL_STARVED] Boiler out of coal",
        agentId: "power-1",
        nodeId: "M1_power",
        seq: 42,
        tick: 1800,
        position: { x: 10, y: -32 },
      },
      {
        id: "b2",
        category: "AGENT_PAUSED",
        severity: "warning",
        title: "iron-1 is paused",
        detail: "Paused by operator",
        agentId: "iron-1",
        nodeId: null,
        seq: 43,
        tick: 1810,
        position: { x: -24, y: 8 },
      },
      {
        id: "b3",
        category: "LLM_THROTTLED",
        severity: "error",
        title: "LLM Throttled / Errors",
        detail: "2 LLM error call(s)",
        agentId: null,
        nodeId: null,
        seq: 44,
        tick: 1820,
        position: null,
      },
    ];

    const onRetryNode = vi.fn().mockResolvedValue(true);
    const onResumeAgent = vi.fn().mockResolvedValue(true);
    const onSwitchToHeuristic = vi.fn().mockResolvedValue(true);
    const onSeekSeq = vi.fn();

    const { rerender } = render(
      <BlockedQueuePanel
        mode="live"
        items={items}
        liveMutationsAllowed={true}
        onRetryNode={onRetryNode}
        onResumeAgent={onResumeAgent}
        onSwitchToHeuristic={onSwitchToHeuristic}
        onResetBot={vi.fn().mockResolvedValue(true)}
        onCancelTask={vi.fn().mockResolvedValue(true)}
        onForceReplan={vi.fn().mockResolvedValue(true)}
        onSendDirective={vi.fn().mockResolvedValue(true)}
        onFocusMap={vi.fn()}
      />,
    );

    fireEvent.click(screen.getByRole("button", { name: "Retry Node" }));
    expect(onRetryNode).toHaveBeenCalledWith("M1_power");
    fireEvent.click(screen.getByRole("button", { name: "Resume" }));
    expect(onResumeAgent).toHaveBeenCalledWith("iron-1");
    fireEvent.click(screen.getByRole("button", { name: "Switch to Heuristic" }));
    expect(onSwitchToHeuristic).toHaveBeenCalledTimes(1);

    // Replay mode: strictly Jump #seq + Focus Map ONLY; zero mutation buttons rendered!
    rerender(
      <BlockedQueuePanel
        mode="replay"
        items={items}
        liveMutationsAllowed={false}
        onRetryNode={onRetryNode}
        onResumeAgent={onResumeAgent}
        onSwitchToHeuristic={onSwitchToHeuristic}
        onFocusMap={vi.fn()}
        onSeekSeq={onSeekSeq}
      />,
    );

    expect(screen.queryByRole("button", { name: "Retry Node" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Resume" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Switch to Heuristic" })).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Jump #42" }));
    expect(onSeekSeq).toHaveBeenCalledWith(42);
  });
});
