import { describe, expect, it } from "vitest";
import {
  computeDagLayout,
  computeFitTransform,
  extractNodeProgress,
} from "../src/lib/dagLayout";
import type { MilestoneNode } from "../src/types/events";

function makeNode(
  id: string,
  overrides: Partial<MilestoneNode> = {},
): MilestoneNode {
  return {
    id,
    title: id,
    role: "engineer",
    zone: "origin",
    priority: 50,
    depends_on: [],
    status: "PENDING",
    assigned_agent_id: null,
    degraded_reason: null,
    blocked_by: [],
    invariant_summary: "",
    ...overrides,
  };
}

describe("dagLayout deterministic topological layout", () => {
  it("layers nodes by depends_on via Kahn columns and computes curved Bezier edges with status classes", () => {
    const nodes: MilestoneNode[] = [
      makeNode("M0_recon", { status: "DONE", priority: 100 }),
      makeNode("M1_iron", {
        depends_on: ["M0_recon"],
        status: "DONE",
        priority: 90,
      }),
      makeNode("M2_power", {
        depends_on: ["M0_recon"],
        status: "DEGRADED",
        degraded_reason: "Boiler destroyed",
        priority: 85,
      }),
      makeNode("M3_red_sci", {
        depends_on: ["M1_iron", "M2_power"],
        status: "BLOCKED",
        blocked_by: ["M2_power"],
        priority: 70,
      }),
      makeNode("M4_green_sci", {
        depends_on: ["M1_iron"],
        status: "RUNNING",
        priority: 65,
      }),
    ];

    const layout = computeDagLayout(nodes);
    expect(layout.hasCycle).toBe(false);
    expect(layout.layerCount).toBe(3);
    expect(layout.nodes).toHaveLength(5);
    expect(layout.edges).toHaveLength(5);

    const byId = new Map(layout.nodes.map((n) => [n.node.id, n]));
    expect(byId.get("M0_recon")!.layer).toBe(0);
    expect(byId.get("M1_iron")!.layer).toBe(1);
    expect(byId.get("M2_power")!.layer).toBe(1);
    expect(byId.get("M3_red_sci")!.layer).toBe(2);
    expect(byId.get("M4_green_sci")!.layer).toBe(2);

    // Coordinates strictly advance left-to-right across columns
    expect(byId.get("M1_iron")!.x).toBeGreaterThan(byId.get("M0_recon")!.x);
    expect(byId.get("M3_red_sci")!.x).toBeGreaterThan(byId.get("M1_iron")!.x);

    // Edge states & Bezier paths
    const edgeById = new Map(layout.edges.map((e) => [e.id, e]));
    expect(edgeById.get("M0_recon->M1_iron")!.state).toBe("done");
    expect(edgeById.get("M2_power->M3_red_sci")!.state).toBe("blocking");
    expect(edgeById.get("M1_iron->M4_green_sci")!.state).toBe("running");
    expect(edgeById.get("M0_recon->M1_iron")!.path).toMatch(/^M .+ C .+, .+, .+$/);

    // Deterministic repeatability
    const layout2 = computeDagLayout([...nodes].reverse());
    expect(layout2.nodes.map((n) => ({ id: n.node.id, x: n.x, y: n.y }))).toEqual(
      layout.nodes.map((n) => ({ id: n.node.id, x: n.x, y: n.y })),
    );
  });

  it("safely handles cycles and missing/orphan dependency IDs without throwing or looping", () => {
    const nodes: MilestoneNode[] = [
      makeNode("root", { depends_on: ["nonexistent_dep"], status: "DONE" }),
      makeNode("cyc_a", { depends_on: ["cyc_b", "root"], status: "BLOCKED" }),
      makeNode("cyc_b", { depends_on: ["cyc_a"], status: "BLOCKED" }),
    ];

    const layout = computeDagLayout(nodes);
    expect(layout.hasCycle).toBe(true);
    expect(layout.nodes).toHaveLength(3);
    expect(layout.edges.some((e) => e.isCycleBackEdge)).toBe(true);
    expect(layout.bounds.width).toBeGreaterThan(0);
    expect(layout.bounds.height).toBeGreaterThan(0);
  });

  it("computes bounded Fit Graph transforms and extracts node progress cleanly", () => {
    const empty = computeDagLayout([]);
    expect(empty.nodes).toHaveLength(0);
    expect(computeFitTransform(empty.bounds, 800, 500)).toEqual({ x: 0, y: 0, scale: 1 });

    const nodes = [
      makeNode("a", { status: "DONE", invariant_summary: "complete" }),
      makeNode("b", { depends_on: ["a"], status: "RUNNING", invariant_summary: "iron-plate: 7/10" }),
      makeNode("c", { depends_on: ["b"], status: "RUNNING", invariant_summary: "power 80%" }),
    ];
    const layout = computeDagLayout(nodes);
    const fit = computeFitTransform(layout.bounds, 900, 500);
    expect(fit.scale).toBeGreaterThanOrEqual(0.3);
    expect(fit.scale).toBeLessThanOrEqual(1.35);
    expect(Number.isFinite(fit.x)).toBe(true);
    expect(Number.isFinite(fit.y)).toBe(true);

    expect(extractNodeProgress(nodes[0])).toEqual({ fraction: 1, label: "100%" });
    expect(extractNodeProgress(nodes[1])).toEqual({ fraction: 0.7, label: "70%" });
    expect(extractNodeProgress(nodes[2])).toEqual({ fraction: 0.8, label: "80%" });
  });
});
