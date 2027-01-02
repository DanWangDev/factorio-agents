import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  computeDagLayout,
  computeFitTransform,
  extractNodeProgress,
  type DagEdgeState,
  type DagViewportTransform,
} from "../lib/dagLayout";
import type {
  AgentSummary,
  DagSnapshot,
  DashboardMode,
  MilestoneNode,
  MilestoneStatus,
  Position,
} from "../types/events";
import { resolveAgentColor } from "../types/events";

interface DagGraphViewProps {
  mode: DashboardMode;
  dagSnapshot: DagSnapshot | null;
  agents: AgentSummary[];
  selectedAgentId: string | null;
  selectedNodeId?: string | null;
  onSelectNode?: (nodeId: string | null) => void;
  onSelectAgent: (agentId: string) => void;
  onFocusMap: (pos: Position, agentId?: string | null) => void;
  liveMutationsAllowed: boolean;
  onRetryNode?: (nodeId: string) => Promise<boolean>;
  onForceReplan?: (note?: string) => Promise<boolean>;
  onResetBot?: (agentId: string) => Promise<boolean>;
  onSendDirective?: (agentId: string, text: string, pause: boolean) => Promise<boolean>;
}

const STATUS_ORDER: readonly MilestoneStatus[] = [
  "DONE",
  "RUNNING",
  "DEGRADED",
  "BLOCKED",
  "READY",
  "PENDING",
];

function statusColor(status: MilestoneStatus): string {
  switch (status) {
    case "DONE":
      return "#3fb950";
    case "RUNNING":
      return "#e89b2d";
    case "DEGRADED":
      return "#f85149";
    case "BLOCKED":
      return "#d29922";
    case "READY":
      return "#58a6ff";
    default:
      return "#6e7785";
  }
}

function statusClassName(status: MilestoneStatus): string {
  return `dag-status-${status.toLowerCase()}`;
}

function edgeMarkerId(state: DagEdgeState): string {
  switch (state) {
    case "blocking":
      return "url(#dag-arrow-blocking)";
    case "running":
      return "url(#dag-arrow-running)";
    case "done":
      return "url(#dag-arrow-done)";
    case "ready":
      return "url(#dag-arrow-ready)";
    default:
      return "url(#dag-arrow-pending)";
  }
}

function truncateText(text: string, maxLen: number): string {
  if (text.length <= maxLen) return text;
  return `${text.slice(0, Math.max(0, maxLen - 1))}…`;
}

export function DagGraphView({
  mode,
  dagSnapshot,
  agents,
  selectedAgentId,
  selectedNodeId: controlledNodeId,
  onSelectNode,
  onSelectAgent,
  onFocusMap,
  liveMutationsAllowed,
  onRetryNode,
  onForceReplan,
  onResetBot,
  onSendDirective,
}: DagGraphViewProps) {
  const stageRef = useRef<HTMLDivElement | null>(null);
  const svgRef = useRef<SVGSVGElement | null>(null);
  const [viewport, setViewport] = useState({ width: 920, height: 480 });
  const [transform, setTransform] = useState<DagViewportTransform>({ x: 24, y: 24, scale: 1 });
  const [dragging, setDragging] = useState(false);
  const [uncontrolledNodeId, setUncontrolledNodeId] = useState<string | null>(null);
  const [patchesOpen, setPatchesOpen] = useState(false);
  const [directiveDraft, setDirectiveDraft] = useState("");
  const [busyAction, setBusyAction] = useState(false);
  const hasAutoFitRef = useRef(false);

  const dragOriginRef = useRef({
    active: false,
    moved: false,
    startX: 0,
    startY: 0,
    tx: 0,
    ty: 0,
  });

  const selectedNodeId =
    controlledNodeId !== undefined ? controlledNodeId : uncontrolledNodeId;
  const setSelectedNodeId = useCallback(
    (next: string | null) => {
      if (onSelectNode) {
        onSelectNode(next);
      } else {
        setUncontrolledNodeId(next);
      }
    },
    [onSelectNode],
  );

  const layout = useMemo(
    () => computeDagLayout(dagSnapshot?.nodes ?? []),
    [dagSnapshot?.nodes],
  );

  const agentById = useMemo(
    () => new Map<string, AgentSummary>(agents.map((a) => [a.id, a])),
    [agents],
  );

  const selectedNode: MilestoneNode | null = useMemo(() => {
    if (!selectedNodeId || !dagSnapshot) return null;
    return dagSnapshot.nodes.find((n) => n.id === selectedNodeId) ?? null;
  }, [dagSnapshot, selectedNodeId]);

  useEffect(() => {
    const el = stageRef.current;
    if (!el) return;
    const measure = () => {
      const rect = el.getBoundingClientRect();
      if (rect.width > 0 && rect.height > 0) {
        setViewport({ width: Math.floor(rect.width), height: Math.floor(rect.height) });
      }
    };
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(measure);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const fitGraph = useCallback(() => {
    if (layout.nodes.length === 0) return;
    setTransform(computeFitTransform(layout.bounds, viewport.width, viewport.height, 28));
  }, [layout.bounds, layout.nodes.length, viewport.height, viewport.width]);

  // Auto-fit once when DAG nodes first arrive
  useEffect(() => {
    if (layout.nodes.length > 0 && !hasAutoFitRef.current) {
      hasAutoFitRef.current = true;
      fitGraph();
    } else if (layout.nodes.length === 0) {
      hasAutoFitRef.current = false;
    }
  }, [fitGraph, layout.nodes.length]);

  const hasGraph = Boolean(dagSnapshot && layout.nodes.length > 0);

  // Non-passive wheel zoom around pointer
  useEffect(() => {
    const svg = svgRef.current;
    if (!hasGraph || !svg) return;
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      if (e.deltaY === 0) return;
      const rect = svg.getBoundingClientRect();
      const px = e.clientX - rect.left;
      const py = e.clientY - rect.top;
      const factor = e.deltaY < 0 ? 1.12 : 1 / 1.12;
      setTransform((prev) => {
        const nextScale = Math.max(0.25, Math.min(2.2, prev.scale * factor));
        const ratio = nextScale / prev.scale;
        return {
          x: px - (px - prev.x) * ratio,
          y: py - (py - prev.y) * ratio,
          scale: nextScale,
        };
      });
    };
    svg.addEventListener("wheel", onWheel, { passive: false });
    return () => svg.removeEventListener("wheel", onWheel);
  }, [hasGraph]);

  const handlePointerDown = (e: React.MouseEvent<SVGSVGElement>) => {
    if (e.button !== 0) return;
    dragOriginRef.current = {
      active: true,
      moved: false,
      startX: e.clientX,
      startY: e.clientY,
      tx: transform.x,
      ty: transform.y,
    };
    setDragging(true);
  };

  const handlePointerMove = (e: React.MouseEvent<SVGSVGElement>) => {
    if (!dragOriginRef.current.active) return;
    const dx = e.clientX - dragOriginRef.current.startX;
    const dy = e.clientY - dragOriginRef.current.startY;
    if (Math.abs(dx) > 3 || Math.abs(dy) > 3) {
      dragOriginRef.current.moved = true;
    }
    setTransform((prev) => ({
      ...prev,
      x: dragOriginRef.current.tx + dx,
      y: dragOriginRef.current.ty + dy,
    }));
  };

  const handlePointerUp = () => {
    dragOriginRef.current.active = false;
    setDragging(false);
  };

  const zoomBy = (factor: number) => {
    setTransform((prev) => {
      const nextScale = Math.max(0.25, Math.min(2.2, prev.scale * factor));
      const cx = viewport.width / 2;
      const cy = viewport.height / 2;
      const ratio = nextScale / prev.scale;
      return {
        x: cx - (cx - prev.x) * ratio,
        y: cy - (cy - prev.y) * ratio,
        scale: nextScale,
      };
    });
  };

  const isReplay = mode === "replay";
  const canCommand = !isReplay && liveMutationsAllowed;
  const disabledTip = isReplay
    ? "Disabled in Replay mode (read-only)"
    : !liveMutationsAllowed
      ? "Disabled while Factorio or bridge is offline"
      : undefined;

  const runAction = async (fn?: () => Promise<boolean> | undefined) => {
    if (!fn) return;
    setBusyAction(true);
    try {
      await fn();
    } finally {
      setBusyAction(false);
    }
  };

  const recentPatches = useMemo(
    () => (dagSnapshot ? [...dagSnapshot.patch_history].reverse() : []),
    [dagSnapshot],
  );

  const handleFocusNodeMap = (node: MilestoneNode) => {
    const agent = node.assigned_agent_id ? agentById.get(node.assigned_agent_id) : undefined;
    const targetPos = node.zone_center ?? agent?.position ?? { x: 0, y: 0 };
    onFocusMap(targetPos, node.assigned_agent_id);
  };

  return (
    <section className="dag-workspace" aria-label="Milestone DAG Graph Workspace">
      <div className="dag-workspace-toolbar">
        <div className="control-group" style={{ gap: "6px", flexWrap: "wrap" }}>
          <span className="dag-version-pill mono">
            {dagSnapshot ? `DAG v${dagSnapshot.dag_version}` : "DAG Idle"}
          </span>
          {dagSnapshot && (
            <span className="dag-llm-pill mono">
              Coord LLM: {dagSnapshot.coordinator_llm_calls}
            </span>
          )}
          <div className="dag-status-strip mono" aria-label="DAG status summary">
            {STATUS_ORDER.map((status) => {
              const count = dagSnapshot?.status_counts[status] ?? 0;
              return (
                <span
                  key={status}
                  className={`badge ${statusClassName(status)}${count === 0 ? " is-zero" : ""}`}
                >
                  {status}: {count}
                </span>
              );
            })}
          </div>
        </div>

        <div className="control-group" style={{ gap: "4px" }}>
          <button
            type="button"
            className="mono"
            onClick={() => zoomBy(1 / 1.18)}
            title="Zoom out"
            aria-label="Zoom out DAG"
          >
            −
          </button>
          <span className="panel-subtitle mono" style={{ minWidth: "40px", textAlign: "center" }}>
            {Math.round(transform.scale * 100)}%
          </span>
          <button
            type="button"
            className="mono"
            onClick={() => zoomBy(1.18)}
            title="Zoom in"
            aria-label="Zoom in DAG"
          >
            +
          </button>
          <button
            type="button"
            onClick={fitGraph}
            disabled={layout.nodes.length === 0}
            title="Fit entire milestone DAG in viewport"
          >
            Fit Graph
          </button>
          <button
            type="button"
            className={patchesOpen ? "btn-active" : ""}
            aria-expanded={patchesOpen}
            onClick={() => setPatchesOpen((v) => !v)}
          >
            Patch History ({recentPatches.length})
          </button>
        </div>
      </div>

      <div className="dag-workspace-body">
        <div className="dag-canvas-stage" ref={stageRef}>
          {!hasGraph ? (
            <div className="empty-state-box" role="status" style={{ margin: "24px" }}>
              <strong>No Milestone DAG active yet</strong>
              <p style={{ margin: "6px 0 0" }}>
                Open Mission Control to launch a swarm or run the 5-step Reset &amp; Start macro to
                visualize the live layered Milestone DAG here.
              </p>
            </div>
          ) : (
            <svg
              ref={svgRef}
              className={`dag-svg${dragging ? " is-dragging" : ""}`}
              width="100%"
              height="100%"
              role="img"
              aria-label={`Milestone DAG graph with ${layout.nodes.length} nodes and ${layout.edges.length} edges`}
              onMouseDown={handlePointerDown}
              onMouseMove={handlePointerMove}
              onMouseUp={handlePointerUp}
              onMouseLeave={handlePointerUp}
            >
              <defs>
                {(
                  [
                    ["blocking", "#f85149"],
                    ["running", "#e89b2d"],
                    ["done", "#3fb950"],
                    ["ready", "#58a6ff"],
                    ["pending", "#525c6b"],
                  ] as const
                ).map(([key, color]) => (
                  <marker
                    key={key}
                    id={`dag-arrow-${key}`}
                    viewBox="0 0 10 10"
                    refX="9"
                    refY="5"
                    markerWidth="7"
                    markerHeight="7"
                    orient="auto-start-reverse"
                  >
                    <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill={color} />
                  </marker>
                ))}
              </defs>

              <g
                transform={`translate(${transform.x.toFixed(1)}, ${transform.y.toFixed(1)}) scale(${transform.scale.toFixed(3)})`}
              >
                {/* Curved Bezier Dependency Edges */}
                <g className="dag-edges-layer">
                  {layout.edges.map((edge) => {
                    const isConnected =
                      selectedNodeId === edge.fromId || selectedNodeId === edge.toId;
                    return (
                      <path
                        key={edge.id}
                        d={edge.path}
                        fill="none"
                        className={`dag-edge dag-edge-${edge.state}${isConnected ? " is-highlighted" : ""}`}
                        markerEnd={edgeMarkerId(edge.state)}
                        data-edge-id={edge.id}
                        data-edge-state={edge.state}
                      />
                    );
                  })}
                </g>

                {/* Layered Milestone Node Cards */}
                <g className="dag-nodes-layer">
                  {layout.nodes.map((item) => {
                    const { node, x, y, width, height } = item;
                    const accent = statusColor(node.status);
                    const progress = extractNodeProgress(node);
                    const isSelected = selectedNodeId === node.id;
                    const assignedAgent = node.assigned_agent_id
                      ? agentById.get(node.assigned_agent_id)
                      : undefined;
                    const botColor = node.assigned_agent_id
                      ? (assignedAgent?.color ?? resolveAgentColor({ id: node.assigned_agent_id }))
                      : null;
                    const hasBlocker =
                      node.status === "DEGRADED" ||
                      node.status === "BLOCKED" ||
                      Boolean(node.blocker);
                    const readout =
                      node.blocker?.message ||
                      node.degraded_reason ||
                      node.invariant_summary ||
                      node.done_rule?.description ||
                      node.zone;

                    return (
                      <g
                        key={node.id}
                        className={`dag-svg-node ${statusClassName(node.status)}${isSelected ? " is-selected" : ""}`}
                        transform={`translate(${x.toFixed(1)}, ${y.toFixed(1)})`}
                        data-node-id={node.id}
                        data-node-status={node.status}
                        role="button"
                        tabIndex={0}
                        aria-label={`Milestone node ${node.id}: ${node.title || node.id} (${node.status})`}
                        onClick={(e) => {
                          e.stopPropagation();
                          if (dragOriginRef.current.moved) return;
                          setSelectedNodeId(node.id);
                        }}
                        onKeyDown={(e) => {
                          if (e.key === "Enter" || e.key === " ") {
                            e.preventDefault();
                            setSelectedNodeId(node.id);
                          }
                        }}
                      >
                        {/* Outer selection halo */}
                        {isSelected && (
                          <rect
                            x={-3}
                            y={-3}
                            width={width + 6}
                            height={height + 6}
                            rx={8}
                            fill="none"
                            stroke="#e89b2d"
                            strokeWidth={2}
                          />
                        )}

                        {/* Card background */}
                        <rect
                          x={0}
                          y={0}
                          width={width}
                          height={height}
                          rx={6}
                          fill={node.status === "DEGRADED" ? "#29181b" : "#1d2026"}
                          stroke={isSelected ? "#e89b2d" : hasBlocker ? accent : "#3a4250"}
                          strokeWidth={hasBlocker ? 1.8 : 1.2}
                        />

                        {/* Left status stripe */}
                        <rect x={0} y={0} width={5} height={height} rx={2} fill={accent} />

                        {/* Header: ID + Status pill */}
                        <text
                          x={14}
                          y={20}
                          fill="#e6edf3"
                          fontSize={11}
                          fontWeight={700}
                          fontFamily="JetBrains Mono, Consolas, monospace"
                        >
                          {truncateText(node.id, 21)}
                        </text>
                        <rect
                          x={width - 70}
                          y={8}
                          width={60}
                          height={16}
                          rx={3}
                          fill="rgba(20, 22, 25, 0.9)"
                          stroke={accent}
                          strokeWidth={1}
                        />
                        <text
                          x={width - 40}
                          y={19.5}
                          textAnchor="middle"
                          fill={accent}
                          fontSize={9}
                          fontWeight={700}
                          fontFamily="JetBrains Mono, Consolas, monospace"
                        >
                          {node.status}
                        </text>

                        {/* Title */}
                        <text
                          x={14}
                          y={37}
                          fill="#9aa4b2"
                          fontSize={11}
                          fontFamily="Inter, Segoe UI, sans-serif"
                        >
                          {truncateText(node.title || node.role, 30)}
                        </text>

                        {/* Role / Zone / Assigned Bot badge */}
                        <text
                          x={14}
                          y={54}
                          fill="#6e7785"
                          fontSize={10}
                          fontFamily="JetBrains Mono, Consolas, monospace"
                        >
                          {truncateText(`${node.role} · ${node.zone}`, 18)}
                        </text>
                        {node.assigned_agent_id && (
                          <g transform={`translate(${width - 92}, 43)`}>
                            <rect
                              x={0}
                              y={0}
                              width={82}
                              height={16}
                              rx={3}
                              fill="rgba(88, 166, 255, 0.14)"
                              stroke={
                                selectedAgentId === node.assigned_agent_id
                                  ? "#e89b2d"
                                  : (botColor ?? "#58a6ff")
                              }
                              strokeWidth={1}
                            />
                            <circle cx={8} cy={8} r={3} fill={botColor ?? "#58a6ff"} />
                            <text
                              x={15}
                              y={11.5}
                              fill="#e6edf3"
                              fontSize={9.5}
                              fontFamily="JetBrains Mono, Consolas, monospace"
                            >
                              {truncateText(`@${node.assigned_agent_id}`, 10)}
                            </text>
                          </g>
                        )}

                        {/* Progress bar */}
                        <rect
                          x={14}
                          y={65}
                          width={width - 62}
                          height={6}
                          rx={3}
                          fill="#111316"
                          stroke="#2a2f38"
                          strokeWidth={1}
                        />
                        <rect
                          x={14}
                          y={65}
                          width={Math.max(0, (width - 62) * progress.fraction)}
                          height={6}
                          rx={3}
                          fill={accent}
                        />
                        <text
                          x={width - 12}
                          y={71}
                          textAnchor="end"
                          fill="#9aa4b2"
                          fontSize={9.5}
                          fontFamily="JetBrains Mono, Consolas, monospace"
                        >
                          {progress.label}
                        </text>

                        {/* Invariant / blocker indicator dot + readout */}
                        <circle
                          cx={18}
                          cy={90}
                          r={3.5}
                          fill={
                            node.status === "DEGRADED"
                              ? "#f85149"
                              : node.status === "BLOCKED"
                                ? "#d29922"
                                : node.status === "DONE"
                                  ? "#3fb950"
                                  : "#58a6ff"
                          }
                        />
                        <text
                          x={27}
                          y={93}
                          fill={hasBlocker ? "#ff9c97" : "#9aa4b2"}
                          fontSize={9.5}
                          fontFamily="JetBrains Mono, Consolas, monospace"
                        >
                          {truncateText(readout, 31)}
                        </text>
                      </g>
                    );
                  })}
                </g>
              </g>
            </svg>
          )}

          {/* Collapsible Patch History Overlay Drawer */}
          {patchesOpen && (
            <div className="dag-patch-drawer" role="region" aria-label="DAG Patch History">
              <div className="dag-drawer-head">
                <strong>Patch History ({recentPatches.length})</strong>
                <button
                  type="button"
                  className="chevron-btn"
                  onClick={() => setPatchesOpen(false)}
                  aria-label="Close Patch History"
                >
                  ✕
                </button>
              </div>
              {recentPatches.length === 0 ? (
                <div className="dag-patch-empty">No patches applied yet</div>
              ) : (
                <ul className="dag-patch-list mono">
                  {recentPatches.map((patch) => (
                    <li
                      key={`${patch.dag_version}-${patch.applied_ts_ms}`}
                      className="dag-patch-row"
                    >
                      <div className="dag-patch-row-head">
                        <span className="dag-patch-ver">
                          v{patch.base_dag_version}→v{patch.dag_version}
                        </span>
                        <span className="badge">{patch.scope}</span>
                        <span className="panel-subtitle">{patch.author}</span>
                        {patch.critical_override && (
                          <span className="badge dag-status-degraded">OVERRIDE</span>
                        )}
                      </div>
                      <div className="dag-patch-summary">{patch.summary || patch.reason}</div>
                    </li>
                  ))}
                </ul>
              )}
            </div>
          )}
        </div>

        {/* Clickable Node Inspector Side-Drawer */}
        {selectedNode && (
          <aside className="dag-inspector-drawer" aria-label="Milestone Node Inspector">
            <div className="dag-drawer-head">
              <div style={{ minWidth: 0 }}>
                <div className="mono" style={{ fontWeight: 700, fontSize: "12px" }}>
                  {selectedNode.id}
                </div>
                {selectedNode.title && (
                  <div className="panel-subtitle">{selectedNode.title}</div>
                )}
              </div>
              <div className="control-group" style={{ gap: "4px" }}>
                <span className={`badge ${statusClassName(selectedNode.status)}`}>
                  {selectedNode.status}
                </span>
                <button
                  type="button"
                  className="chevron-btn"
                  onClick={() => setSelectedNodeId(null)}
                  aria-label="Close Node Inspector"
                >
                  ✕
                </button>
              </div>
            </div>

            <div className="dag-inspector-body">
              <div className="agent-meta-grid mono">
                <div className="meta-cell">
                  <div className="meta-cell-label">Role / Zone</div>
                  <div>
                    {selectedNode.role} · {selectedNode.zone}
                  </div>
                </div>
                <div className="meta-cell">
                  <div className="meta-cell-label">Assigned Bot</div>
                  <div>
                    {selectedNode.assigned_agent_id ? (
                      <button
                        type="button"
                        className="dag-agent-btn mono"
                        onClick={() => onSelectAgent(selectedNode.assigned_agent_id!)}
                      >
                        @{selectedNode.assigned_agent_id}
                      </button>
                    ) : (
                      <span className="panel-subtitle">Unassigned</span>
                    )}
                  </div>
                </div>
              </div>

              {(selectedNode.degraded_reason ||
                selectedNode.blocked_by.length > 0 ||
                selectedNode.blocker) && (
                <div className="dag-inspector-alert mono">
                  <div className="meta-cell-label" style={{ color: "#ff9c97" }}>
                    Blocking / Degraded Reason
                  </div>
                  {selectedNode.blocker && (
                    <div>
                      [{selectedNode.blocker.code}] {selectedNode.blocker.message}
                      {selectedNode.blocker.retry_count > 0
                        ? ` (retries: ${selectedNode.blocker.retry_count})`
                        : ""}
                    </div>
                  )}
                  {selectedNode.degraded_reason && <div>{selectedNode.degraded_reason}</div>}
                  {selectedNode.blocked_by.length > 0 && (
                    <div>Blocked by: {selectedNode.blocked_by.join(", ")}</div>
                  )}
                </div>
              )}

              <div className="meta-cell">
                <div className="meta-cell-label">Done Rule</div>
                <div className="mono" style={{ fontSize: "11px" }}>
                  {selectedNode.done_rule ? (
                    <>
                      <strong>{selectedNode.done_rule.kind}</strong>
                      {selectedNode.done_rule.item ? ` · ${selectedNode.done_rule.item}` : ""}
                      {selectedNode.done_rule.min_value !== undefined
                        ? ` >= ${selectedNode.done_rule.min_value}`
                        : ""}
                      {selectedNode.done_rule.technology
                        ? ` · tech:${selectedNode.done_rule.technology}`
                        : ""}
                      {selectedNode.done_rule.description && (
                        <div className="panel-subtitle">{selectedNode.done_rule.description}</div>
                      )}
                    </>
                  ) : (
                    <span className="panel-subtitle">No done_rule metadata</span>
                  )}
                </div>
              </div>

              <div className="meta-cell">
                <div className="meta-cell-label">Invariant Rule &amp; Status</div>
                <div className="mono" style={{ fontSize: "11px" }}>
                  {selectedNode.invariant_rule ? (
                    <div>
                      <strong>{selectedNode.invariant_rule.kind}</strong>
                      {selectedNode.invariant_rule.description
                        ? ` — ${selectedNode.invariant_rule.description}`
                        : ""}
                    </div>
                  ) : (
                    <div className="panel-subtitle">No ongoing invariant</div>
                  )}
                  {selectedNode.invariant_summary && (
                    <div style={{ color: "var(--accent-amber)", marginTop: "2px" }}>
                      {selectedNode.invariant_summary}
                    </div>
                  )}
                </div>
              </div>

              <div className="meta-cell">
                <div className="meta-cell-label">Dependencies ({selectedNode.depends_on.length})</div>
                {selectedNode.depends_on.length === 0 ? (
                  <div className="panel-subtitle">Root milestone (no upstream deps)</div>
                ) : (
                  <div className="dag-deps-row mono" style={{ marginTop: "4px" }}>
                    {selectedNode.depends_on.map((depId) => {
                      const isBlocking = selectedNode.blocked_by.includes(depId);
                      return (
                        <button
                          key={depId}
                          type="button"
                          className={`dag-dep-pill${isBlocking ? " is-blocking" : ""}`}
                          onClick={() => setSelectedNodeId(depId)}
                        >
                          {depId}
                        </button>
                      );
                    })}
                  </div>
                )}
              </div>

              {/* 1-Click Remediation Actions */}
              <div className="dag-inspector-actions">
                <div className="meta-cell-label">
                  Operator Actions {isReplay ? "(Read-Only Replay)" : "(Live)"}
                </div>
                <div className="mission-chips-row">
                  <button
                    type="button"
                    className="btn-info"
                    onClick={() => handleFocusNodeMap(selectedNode)}
                  >
                    Focus Map
                  </button>
                  <button
                    type="button"
                    className="btn-accent"
                    disabled={!canCommand || busyAction || !onRetryNode}
                    title={disabledTip || `Enqueue retry_node for ${selectedNode.id}`}
                    onClick={() =>
                      void runAction(() => onRetryNode?.(selectedNode.id))
                    }
                  >
                    Retry Node
                  </button>
                  <button
                    type="button"
                    className="btn-info"
                    disabled={!canCommand || busyAction || !onForceReplan}
                    title={disabledTip || "Trigger coordinator replan"}
                    onClick={() =>
                      void runAction(() =>
                        onForceReplan?.(`Replan requested from DAG node ${selectedNode.id}`),
                      )
                    }
                  >
                    Force Replan
                  </button>
                  <button
                    type="button"
                    className="btn-danger"
                    disabled={
                      !canCommand ||
                      busyAction ||
                      !selectedNode.assigned_agent_id ||
                      !onResetBot
                    }
                    title={
                      disabledTip ||
                      (selectedNode.assigned_agent_id
                        ? `Enqueue reset_bot for ${selectedNode.assigned_agent_id}`
                        : "No bot assigned to this node")
                    }
                    onClick={() =>
                      selectedNode.assigned_agent_id &&
                      void runAction(() => onResetBot?.(selectedNode.assigned_agent_id!))
                    }
                  >
                    Reset Assigned Bot
                  </button>
                </div>

                {/* Inline quick directive */}
                <div className="mission-inline-row" style={{ marginTop: "4px" }}>
                  <input
                    type="text"
                    className="filter-input"
                    style={{ flex: 1, width: "auto" }}
                    placeholder={
                      isReplay
                        ? "Locked in Replay mode"
                        : selectedNode.assigned_agent_id
                          ? `Directive to @${selectedNode.assigned_agent_id}...`
                          : "No assigned bot"
                    }
                    aria-label="Quick node directive"
                    value={directiveDraft}
                    disabled={!canCommand || busyAction || !selectedNode.assigned_agent_id}
                    onChange={(e) => setDirectiveDraft(e.target.value)}
                    onKeyDown={(e) => {
                      if (
                        e.key === "Enter" &&
                        canCommand &&
                        selectedNode.assigned_agent_id &&
                        directiveDraft.trim().length > 0
                      ) {
                        e.preventDefault();
                        const text = directiveDraft.trim();
                        setDirectiveDraft("");
                        void runAction(() =>
                          onSendDirective?.(selectedNode.assigned_agent_id!, text, false),
                        );
                      }
                    }}
                  />
                  <button
                    type="button"
                    className="btn-accent"
                    disabled={
                      !canCommand ||
                      busyAction ||
                      !selectedNode.assigned_agent_id ||
                      directiveDraft.trim().length === 0
                    }
                    onClick={() => {
                      if (!selectedNode.assigned_agent_id || !directiveDraft.trim()) return;
                      const text = directiveDraft.trim();
                      setDirectiveDraft("");
                      void runAction(() =>
                        onSendDirective?.(selectedNode.assigned_agent_id!, text, false),
                      );
                    }}
                  >
                    Send
                  </button>
                </div>
              </div>
            </div>
          </aside>
        )}
      </div>
    </section>
  );
}
