import type { MilestoneNode, MilestoneStatus } from "../types/events";

export const DAG_NODE_WIDTH = 244;
export const DAG_NODE_HEIGHT = 108;
export const DAG_COL_GAP = 92;
export const DAG_ROW_GAP = 28;
export const DAG_PADDING = 48;

export type DagEdgeState = "blocking" | "running" | "done" | "ready" | "pending";

export interface PositionedDagNode {
  node: MilestoneNode;
  layer: number;
  row: number;
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface DagEdgeLayout {
  id: string;
  fromId: string;
  toId: string;
  path: string;
  state: DagEdgeState;
  isCycleBackEdge: boolean;
}

export interface DagBounds {
  minX: number;
  minY: number;
  maxX: number;
  maxY: number;
  width: number;
  height: number;
}

export interface DagLayoutResult {
  nodes: PositionedDagNode[];
  edges: DagEdgeLayout[];
  bounds: DagBounds;
  layerCount: number;
  hasCycle: boolean;
}

export interface DagViewportTransform {
  x: number;
  y: number;
  scale: number;
}

function compareNodesDeterministic(a: MilestoneNode, b: MilestoneNode): number {
  if (a.priority !== b.priority) {
    return b.priority - a.priority;
  }
  return a.id.localeCompare(b.id);
}

function classifyEdgeState(parent: MilestoneNode, child: MilestoneNode): DagEdgeState {
  if (
    child.blocked_by.includes(parent.id) ||
    parent.status === "DEGRADED" ||
    (child.status === "BLOCKED" && parent.status !== "DONE")
  ) {
    return "blocking";
  }
  if (child.status === "RUNNING") {
    return "running";
  }
  if (parent.status === "DONE" && child.status === "DONE") {
    return "done";
  }
  if (parent.status === "DONE" && child.status === "READY") {
    return "ready";
  }
  return "pending";
}

function buildCubicBezierPath(
  from: PositionedDagNode,
  to: PositionedDagNode,
  isBackEdge: boolean,
): string {
  const x1 = from.x + from.width;
  const y1 = from.y + from.height / 2;
  const x2 = to.x;
  const y2 = to.y + to.height / 2;

  if (!isBackEdge && x2 >= x1) {
    const dx = Math.max(36, (x2 - x1) * 0.48);
    return `M ${x1.toFixed(1)} ${y1.toFixed(1)} C ${(x1 + dx).toFixed(1)} ${y1.toFixed(1)}, ${(x2 - dx).toFixed(1)} ${y2.toFixed(1)}, ${x2.toFixed(1)} ${y2.toFixed(1)}`;
  }

  // Arched back-edge for safe rendering if a cycle ever appears
  const archOffset = Math.max(60, Math.abs(x1 - x2) * 0.25 + 48);
  const ctrlY = Math.min(y1, y2) - archOffset;
  return `M ${x1.toFixed(1)} ${y1.toFixed(1)} C ${(x1 + 56).toFixed(1)} ${ctrlY.toFixed(1)}, ${(x2 - 56).toFixed(1)} ${ctrlY.toFixed(1)}, ${x2.toFixed(1)} ${y2.toFixed(1)}`;
}

/**
 * Deterministic layered topological layout:
 * 1. Kahn's algorithm assigns columns (layers) from valid `depends_on` edges.
 * 2. Any cyclic nodes are placed safely in an overflow column without infinite loops.
 * 3. Two-pass barycenter crossing reduction orders rows within each column.
 * 4. Computes smooth cubic Bezier edge paths and overall bounding box for Fit Graph.
 */
export function computeDagLayout(nodes: readonly MilestoneNode[]): DagLayoutResult {
  if (nodes.length === 0) {
    return {
      nodes: [],
      edges: [],
      bounds: { minX: 0, minY: 0, maxX: 0, maxY: 0, width: 0, height: 0 },
      layerCount: 0,
      hasCycle: false,
    };
  }

  const byId = new Map<string, MilestoneNode>();
  for (const node of nodes) {
    byId.set(node.id, node);
  }

  const parentsMap = new Map<string, string[]>();
  const childrenMap = new Map<string, string[]>();
  const inDegree = new Map<string, number>();

  for (const node of nodes) {
    parentsMap.set(node.id, []);
    childrenMap.set(node.id, []);
    inDegree.set(node.id, 0);
  }

  for (const node of nodes) {
    const seen = new Set<string>();
    for (const depId of node.depends_on) {
      if (depId === node.id || seen.has(depId) || !byId.has(depId)) {
        continue;
      }
      seen.add(depId);
      parentsMap.get(node.id)!.push(depId);
      childrenMap.get(depId)!.push(node.id);
      inDegree.set(node.id, (inDegree.get(node.id) ?? 0) + 1);
    }
  }

  // Kahn's topological layering
  const layerOf = new Map<string, number>();
  const ready: string[] = [];
  for (const node of [...nodes].sort(compareNodesDeterministic)) {
    if ((inDegree.get(node.id) ?? 0) === 0) {
      ready.push(node.id);
      layerOf.set(node.id, 0);
    }
  }

  const visited = new Set<string>();
  let head = 0;
  while (head < ready.length) {
    const id = ready[head++];
    visited.add(id);
    const curLayer = layerOf.get(id) ?? 0;
    const children = childrenMap.get(id) ?? [];
    const nextReady: string[] = [];
    for (const childId of children) {
      const prevLayer = layerOf.get(childId) ?? 0;
      layerOf.set(childId, Math.max(prevLayer, curLayer + 1));
      const rem = (inDegree.get(childId) ?? 1) - 1;
      inDegree.set(childId, rem);
      if (rem === 0) {
        nextReady.push(childId);
      }
    }
    if (nextReady.length > 0) {
      nextReady.sort((a, b) => compareNodesDeterministic(byId.get(a)!, byId.get(b)!));
      ready.push(...nextReady);
    }
  }

  let maxLayer = 0;
  for (const lvl of layerOf.values()) {
    if (lvl > maxLayer) maxLayer = lvl;
  }

  let hasCycle = false;
  const unvisited = nodes.filter((n) => !visited.has(n.id)).sort(compareNodesDeterministic);
  if (unvisited.length > 0) {
    hasCycle = true;
    const overflowLayer = visited.size > 0 ? maxLayer + 1 : 0;
    for (const node of unvisited) {
      layerOf.set(node.id, overflowLayer);
    }
    maxLayer = overflowLayer;
  }

  const layerCount = maxLayer + 1;
  const columns: string[][] = Array.from({ length: layerCount }, () => []);
  for (const node of [...nodes].sort(compareNodesDeterministic)) {
    const col = layerOf.get(node.id) ?? 0;
    columns[col].push(node.id);
  }

  // Track row positions for barycenter crossing reduction
  const rowIndex = new Map<string, number>();
  const refreshRowIndices = () => {
    for (let col = 0; col < columns.length; col += 1) {
      for (let r = 0; r < columns[col].length; r += 1) {
        rowIndex.set(columns[col][r], r);
      }
    }
  };
  refreshRowIndices();

  const sortColumnByNeighbors = (col: number, neighborLookup: (id: string) => string[]) => {
    const colIds = columns[col];
    if (colIds.length <= 1) return;
    const weights = new Map<string, number>();
    for (const id of colIds) {
      const neighbors = neighborLookup(id).filter((n) => rowIndex.has(n));
      if (neighbors.length === 0) {
        weights.set(id, rowIndex.get(id) ?? 0);
      } else {
        const sum = neighbors.reduce((acc, n) => acc + (rowIndex.get(n) ?? 0), 0);
        weights.set(id, sum / neighbors.length);
      }
    }
    colIds.sort((a, b) => {
      const wa = weights.get(a) ?? 0;
      const wb = weights.get(b) ?? 0;
      if (Math.abs(wa - wb) > 1e-4) {
        return wa - wb;
      }
      return compareNodesDeterministic(byId.get(a)!, byId.get(b)!);
    });
    for (let r = 0; r < colIds.length; r += 1) {
      rowIndex.set(colIds[r], r);
    }
  };

  for (let pass = 0; pass < 2; pass += 1) {
    for (let col = 1; col < layerCount; col += 1) {
      sortColumnByNeighbors(col, (id) => parentsMap.get(id) ?? []);
    }
    for (let col = layerCount - 2; col >= 0; col -= 1) {
      sortColumnByNeighbors(col, (id) => childrenMap.get(id) ?? []);
    }
  }

  const maxColLen = columns.reduce((acc, col) => Math.max(acc, col.length), 1);
  const maxColHeight = maxColLen * DAG_NODE_HEIGHT + Math.max(0, maxColLen - 1) * DAG_ROW_GAP;

  const positionedNodes: PositionedDagNode[] = [];
  const positionedById = new Map<string, PositionedDagNode>();

  for (let col = 0; col < layerCount; col += 1) {
    const colIds = columns[col];
    const colHeight =
      colIds.length * DAG_NODE_HEIGHT + Math.max(0, colIds.length - 1) * DAG_ROW_GAP;
    const yOffset = DAG_PADDING + (maxColHeight - colHeight) / 2;
    const x = DAG_PADDING + col * (DAG_NODE_WIDTH + DAG_COL_GAP);

    for (let r = 0; r < colIds.length; r += 1) {
      const id = colIds[r];
      const y = yOffset + r * (DAG_NODE_HEIGHT + DAG_ROW_GAP);
      const positioned: PositionedDagNode = {
        node: byId.get(id)!,
        layer: col,
        row: r,
        x,
        y,
        width: DAG_NODE_WIDTH,
        height: DAG_NODE_HEIGHT,
      };
      positionedNodes.push(positioned);
      positionedById.set(id, positioned);
    }
  }

  const edges: DagEdgeLayout[] = [];
  for (const childPos of positionedNodes) {
    const parents = parentsMap.get(childPos.node.id) ?? [];
    for (const parentId of parents) {
      const parentPos = positionedById.get(parentId);
      if (!parentPos) continue;
      const isBackEdge = parentPos.layer >= childPos.layer;
      edges.push({
        id: `${parentId}->${childPos.node.id}`,
        fromId: parentId,
        toId: childPos.node.id,
        path: buildCubicBezierPath(parentPos, childPos, isBackEdge),
        state: classifyEdgeState(parentPos.node, childPos.node),
        isCycleBackEdge: isBackEdge,
      });
    }
  }

  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  for (const p of positionedNodes) {
    if (p.x < minX) minX = p.x;
    if (p.y < minY) minY = p.y;
    if (p.x + p.width > maxX) maxX = p.x + p.width;
    if (p.y + p.height > maxY) maxY = p.y + p.height;
  }
  minX = Math.max(0, minX - DAG_PADDING);
  minY = Math.max(0, minY - DAG_PADDING);
  maxX += DAG_PADDING;
  maxY += DAG_PADDING;

  return {
    nodes: positionedNodes,
    edges,
    bounds: {
      minX,
      minY,
      maxX,
      maxY,
      width: Math.max(1, maxX - minX),
      height: Math.max(1, maxY - minY),
    },
    layerCount,
    hasCycle,
  };
}

export function computeFitTransform(
  bounds: DagBounds,
  viewportWidth: number,
  viewportHeight: number,
  margin = 24,
): DagViewportTransform {
  if (bounds.width <= 0 || bounds.height <= 0 || viewportWidth <= 0 || viewportHeight <= 0) {
    return { x: 0, y: 0, scale: 1 };
  }
  const availW = Math.max(80, viewportWidth - margin * 2);
  const availH = Math.max(80, viewportHeight - margin * 2);
  const rawScale = Math.min(availW / bounds.width, availH / bounds.height);
  const scale = Math.max(0.3, Math.min(1.35, rawScale));
  const cx = (bounds.minX + bounds.maxX) / 2;
  const cy = (bounds.minY + bounds.maxY) / 2;
  return {
    x: viewportWidth / 2 - cx * scale,
    y: viewportHeight / 2 - cy * scale,
    scale,
  };
}

export function extractNodeProgress(node: MilestoneNode): {
  fraction: number;
  label: string;
} {
  if (node.status === "DONE") {
    return { fraction: 1, label: "100%" };
  }
  const summary = node.invariant_summary || "";
  const ratioMatch = summary.match(/(\d+(?:\.\d+)?)\s*\/\s*(\d+(?:\.\d+)?)/);
  if (ratioMatch) {
    const num = Number(ratioMatch[1]);
    const den = Number(ratioMatch[2]);
    if (den > 0 && Number.isFinite(num)) {
      const frac = Math.max(0, Math.min(1, num / den));
      return { fraction: frac, label: `${Math.round(frac * 100)}%` };
    }
  }
  const pctMatch = summary.match(/(\d+(?:\.\d+)?)%/);
  if (pctMatch) {
    const pct = Number(pctMatch[1]);
    if (Number.isFinite(pct)) {
      const frac = Math.max(0, Math.min(1, pct / 100));
      return { fraction: frac, label: `${Math.round(frac * 100)}%` };
    }
  }
  const statusDefaults: Record<MilestoneStatus, { fraction: number; label: string }> = {
    DONE: { fraction: 1, label: "100%" },
    RUNNING: { fraction: 0.35, label: "RUN" },
    READY: { fraction: 0.1, label: "READY" },
    DEGRADED: { fraction: 0.25, label: "DEG" },
    BLOCKED: { fraction: 0.05, label: "BLK" },
    PENDING: { fraction: 0, label: "0%" },
  };
  return statusDefaults[node.status];
}
