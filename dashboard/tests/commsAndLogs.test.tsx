// @vitest-environment jsdom
import "@testing-library/jest-dom/vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { BotCommsFeed } from "../src/components/BotCommsFeed";
import { LOG_KIND_PILLS, LiveLogsPanel } from "../src/components/LiveLogsPanel";
import {
  DEFAULT_LOG_KINDS,
  classifyEventSeverity,
  describeEvent,
  normalizeAgentSummary,
} from "../src/lib/replay";
import type { EventEnvelope } from "../src/types/events";

afterEach(() => {
  cleanup();
});

const SAMPLE_EVENTS: EventEnvelope[] = [
  {
    seq: 1,
    ts_ms: 1_700_000_001_000,
    tick: 120,
    kind: "comms",
    agent_id: "iron-1",
    parent_agent_id: "coord-1",
    payload: {
      comm_kind: "direct",
      from_agent_id: "iron-1",
      to_agent_id: "power-1",
      message: "Dropped 40 iron-plate at depot",
      from_position: { x: 4, y: 2 },
      to_position: { x: 16, y: -12 },
    },
  },
  {
    seq: 2,
    ts_ms: 1_700_000_002_000,
    tick: 150,
    kind: "control",
    agent_id: "power-1",
    parent_agent_id: null,
    payload: {
      action: "directive_queued",
      text: "Connect steam engines to main grid",
      pause: false,
    },
  },
  {
    seq: 3,
    ts_ms: 1_700_000_003_000,
    tick: 180,
    kind: "world_event",
    agent_id: "power-1",
    parent_agent_id: null,
    payload: {
      subtype: "entity_died",
      entity_name: "boiler",
      message: "Destroyed by biter",
    },
  },
  {
    seq: 4,
    ts_ms: 1_700_000_004_000,
    tick: 210,
    kind: "map_landmark",
    agent_id: "iron-1",
    parent_agent_id: null,
    payload: {
      kind: "resource_patch_discovered",
      name: "iron-ore",
    },
  },
];

describe("BotCommsFeed & LiveLogsPanel QA fixes", () => {
  it("renders merged comms + directive chat bubbles, Reply prefill, Focus Map, and Replay composer lock", () => {
    const onSendDirective = vi.fn().mockResolvedValue(true);
    const onFocusCommOnMap = vi.fn();
    const agents = [
      normalizeAgentSummary({ id: "iron-1", position: { x: 4, y: 2 } }),
      normalizeAgentSummary({ id: "power-1", position: { x: 16, y: -12 } }),
    ];

    const { rerender } = render(
      <BotCommsFeed
        mode="live"
        events={SAMPLE_EVENTS}
        agents={agents}
        clockMs={1_700_000_010_000}
        liveMutationsAllowed={true}
        onSendDirective={onSendDirective}
        onFocusCommOnMap={onFocusCommOnMap}
        onSelectAgent={() => {}}
      />,
    );

    expect(screen.getByText("Dropped 40 iron-plate at depot")).toBeInTheDocument();
    expect(screen.getByText("Connect steam engines to main grid")).toBeInTheDocument();

    // Focus Map emits comm vector
    fireEvent.click(screen.getAllByRole("button", { name: "Focus Map" })[0]);
    expect(onFocusCommOnMap).toHaveBeenCalledWith(
      expect.objectContaining({
        fromAgentId: "iron-1",
        toAgentId: "power-1",
      }),
    );

    // Reply prefills target & submits via form
    fireEvent.click(screen.getAllByRole("button", { name: "Reply" })[0]);
    const input = screen.getByLabelText("Directive message");
    fireEvent.change(input, { target: { value: "Keep smelting iron" } });
    fireEvent.submit(input.closest("form")!);
    expect(onSendDirective).toHaveBeenCalledWith("iron-1", "Keep smelting iron", false);

    // Replay mode strictly locks composer
    rerender(
      <BotCommsFeed
        mode="replay"
        events={SAMPLE_EVENTS}
        agents={agents}
        clockMs={1_700_000_010_000}
        liveMutationsAllowed={false}
        onSendDirective={onSendDirective}
        onFocusCommOnMap={onFocusCommOnMap}
        onSelectAgent={() => {}}
        onSeekSeq={() => {}}
      />,
    );
    expect(screen.getByText(/composer locked/i)).toBeInTheDocument();
    expect(screen.getByLabelText("Directive message")).toBeDisabled();
  });

  it("formats world_event properly, classifies alert/world_event severity, and defaults map_landmark OFF in LiveLogsPanel", () => {
    expect(DEFAULT_LOG_KINDS).not.toContain("telemetry");
    expect(DEFAULT_LOG_KINDS).not.toContain("map_landmark");
    expect(LOG_KIND_PILLS.some((p) => p.kind === "map_landmark")).toBe(true);

    const worldEv = SAMPLE_EVENTS[2];
    expect(describeEvent(worldEv)).toBe("entity_died: boiler — Destroyed by biter");
    expect(classifyEventSeverity(worldEv)).toBe("error");

    const alertEv: EventEnvelope = {
      seq: 9,
      ts_ms: 1_700_000_009_000,
      tick: 240,
      kind: "alert",
      agent_id: null,
      parent_agent_id: null,
      payload: { incident_type: "SECTOR_ATTACKED", entity_name: "boiler" },
    };
    expect(classifyEventSeverity(alertEv)).toBe("error");

    render(
      <LiveLogsPanel
        mode="live"
        runKey="run-1"
        events={SAMPLE_EVENTS}
        agents={[]}
        selectedAgentId={null}
        onSelectAgent={() => {}}
      />,
    );

    // world_event formatted nicely, map_landmark hidden by default
    expect(screen.getByText("entity_died: boiler — Destroyed by biter")).toBeInTheDocument();
    expect(screen.queryByText(/resource_patch_discovered/)).not.toBeInTheDocument();

    // Toggling landmark pill reveals map_landmark rows
    fireEvent.click(screen.getByRole("button", { name: "landmark" }));
    expect(screen.getByText("resource_patch_discovered: iron-ore")).toBeInTheDocument();
  });

  it("excludes node IDs from botTargets, updates stale targetAgentId on run reset, and ignores clicks on @swarm/@broadcast", () => {
    const onSelectAgent = vi.fn();
    const eventsWithNodeAndSwarm: EventEnvelope[] = [
      {
        seq: 10,
        ts_ms: 1_700_000_010_000,
        tick: 300,
        kind: "control",
        agent_id: null,
        parent_agent_id: null,
        payload: {
          action: "swarm_command_queued",
          command: "retry_node",
          node_id: "M1_power",
          note: "Retry power node",
        },
      },
      {
        seq: 11,
        ts_ms: 1_700_000_011_000,
        tick: 310,
        kind: "control",
        agent_id: null,
        parent_agent_id: null,
        payload: {
          action: "swarm_command_acknowledged",
          command: "force_replan",
          note: "Replan complete",
        },
      },
      {
        seq: 12,
        ts_ms: 1_700_000_012_000,
        tick: 320,
        kind: "comms",
        agent_id: "broadcast",
        parent_agent_id: null,
        payload: {
          from_agent_id: "broadcast",
          to_agent_id: null,
          message: "Global alert",
        },
      },
    ];

    const { rerender } = render(
      <BotCommsFeed
        mode="live"
        events={eventsWithNodeAndSwarm}
        agents={[normalizeAgentSummary({ id: "iron-1", position: { x: 0, y: 0 } })]}
        clockMs={1_700_000_020_000}
        liveMutationsAllowed={true}
        onSendDirective={vi.fn().mockResolvedValue(true)}
        onFocusCommOnMap={vi.fn()}
        onSelectAgent={onSelectAgent}
      />,
    );

    const select = screen.getByLabelText("Target bot for directive") as HTMLSelectElement;
    const optionValues = Array.from(select.options).map((o) => o.value);
    expect(optionValues).toEqual(["iron-1"]);
    expect(optionValues).not.toContain("M1_power");
    expect(select.value).toBe("iron-1");

    // Clicking @swarm or @broadcast must NOT call onSelectAgent
    fireEvent.click(screen.getByRole("button", { name: "@swarm" }));
    fireEvent.click(screen.getByRole("button", { name: "@broadcast" }));
    expect(onSelectAgent).not.toHaveBeenCalled();

    // Run reset / switch replaces active bots -> stale "iron-1" updates automatically to "copper-2"
    rerender(
      <BotCommsFeed
        mode="live"
        events={[]}
        agents={[normalizeAgentSummary({ id: "copper-2", position: { x: 5, y: 5 } })]}
        clockMs={1_700_000_030_000}
        liveMutationsAllowed={true}
        onSendDirective={vi.fn().mockResolvedValue(true)}
        onFocusCommOnMap={vi.fn()}
        onSelectAgent={onSelectAgent}
      />,
    );
    expect(screen.getByLabelText("Target bot for directive")).toHaveValue("copper-2");
  });
});
