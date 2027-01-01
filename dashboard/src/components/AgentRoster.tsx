import { useEffect, useMemo, useRef, useState } from "react";
import { describeEvent, flattenAgentTree } from "../lib/replay";
import { OKABE_ITO_PALETTE } from "../types/events";
import type {
  AgentDirectiveSummary,
  AgentSummary,
  AgentTreeNode,
  DashboardMode,
  EventEnvelope,
  Position,
  SpawnAgentPayload,
} from "../types/events";

interface AgentRosterProps {
  mode: DashboardMode;
  agentTree: AgentTreeNode[];
  currentTick?: number;
  selectedAgentId: string | null;
  onSelectAgent: (agentId: string) => void;
  recentEventsByAgent: Record<string, EventEnvelope[]>;
  directivesByAgent: Record<string, AgentDirectiveSummary>;
  latestThoughtByAgent: Record<string, string>;
  liveMutationsAllowed: boolean;
  onPauseAgent: (agentId: string) => Promise<boolean>;
  onResumeAgent: (agentId: string) => Promise<boolean>;
  onSendDirective: (agentId: string, text: string, pause: boolean) => Promise<boolean>;
  onSpawnAgent?: (payload: SpawnAgentPayload) => Promise<boolean>;
  onDespawnAgent?: (agentId: string) => Promise<boolean>;
  onCancelAgentTask?: (agentId: string) => Promise<boolean>;
  onCenterOnPosition?: (pos: Position) => void;
}

const QUICK_DIRECTIVES: readonly { label: string; text: string }[] = [
  { label: "Mine Coal", text: "Mine coal nearby and refuel furnaces" },
  { label: "Return Origin", text: "Return to origin (0, 0) and await orders" },
  { label: "Hold Position", text: "Hold current position and stay alert" },
  { label: "Repair Nearby", text: "Scan and repair any damaged nearby structures" },
];

const STUCK_THRESHOLD_MS = 20_000;
const INVENTORY_SLOT_CAP = 80;

function eventKindClass(kind: string): string {
  switch (kind) {
    case "error":
      return "kind-error";
    case "control":
      return "kind-control";
    case "agent_action":
      return "kind-agent_action";
    case "agent_thought":
      return "kind-agent_thought";
    case "map_landmark":
      return "kind-map_landmark";
    default:
      return "kind-other";
  }
}

function computeInventorySlots(inventory: Record<string, number>): number {
  let slots = 0;
  for (const count of Object.values(inventory)) {
    if (count > 0) {
      slots += Math.ceil(count / 50);
    }
  }
  return slots;
}

export function AgentRoster({
  mode,
  agentTree,
  currentTick = 0,
  selectedAgentId,
  onSelectAgent,
  recentEventsByAgent,
  directivesByAgent,
  latestThoughtByAgent,
  liveMutationsAllowed,
  onPauseAgent,
  onResumeAgent,
  onSendDirective,
  onSpawnAgent,
  onDespawnAgent,
  onCancelAgentTask,
  onCenterOnPosition,
}: AgentRosterProps) {
  const [expandedCards, setExpandedCards] = useState<Record<string, boolean>>({});
  const [collapsedBranches, setCollapsedBranches] = useState<Record<string, boolean>>({});
  const [draftDirectives, setDraftDirectives] = useState<Record<string, string>>({});
  const [busyAgentId, setBusyAgentId] = useState<string | null>(null);
  const [confirmDespawnId, setConfirmDespawnId] = useState<string | null>(null);

  // + Spawn inline form state
  const [spawnOpen, setSpawnOpen] = useState(false);
  const [spawnId, setSpawnId] = useState("");
  const [spawnParent, setSpawnParent] = useState("");
  const [spawnRole, setSpawnRole] = useState("engineer");
  const [spawnKit, setSpawnKit] = useState<"freeplay" | "empty">("freeplay");
  const [spawnColor, setSpawnColor] = useState<string>(OKABE_ITO_PALETTE[0]);
  const [spawning, setSpawning] = useState(false);

  // Client-side STUCK detection (busy with unchanged position/task > 20s)
  const stuckTrackRef = useRef<Record<string, { sig: string; sinceMs: number }>>({});
  const [stuckAgents, setStuckAgents] = useState<Record<string, boolean>>({});

  const flatAgents = useMemo<AgentSummary[]>(() => flattenAgentTree(agentTree), [agentTree]);
  const flatAgentsRef = useRef<AgentSummary[]>(flatAgents);
  flatAgentsRef.current = flatAgents;

  useEffect(() => {
    if (mode !== "live") {
      stuckTrackRef.current = {};
      setStuckAgents((prev) => (Object.keys(prev).length === 0 ? prev : {}));
      return;
    }

    const updateStuck = () => {
      const now = Date.now();
      const nextStuck: Record<string, boolean> = {};
      const activeIds = new Set<string>();
      for (const agent of flatAgentsRef.current) {
        activeIds.add(agent.id);
        const taskKind = agent.active_task?.kind || "idle";
        const isBusy = !agent.paused && taskKind !== "idle";
        if (!isBusy) {
          delete stuckTrackRef.current[agent.id];
          continue;
        }
        const sig = `${agent.position.x.toFixed(1)},${agent.position.y.toFixed(1)}|${taskKind}|${agent.active_task?.task_id ?? ""}|${agent.active_task?.progress ?? ""}`;
        const prev = stuckTrackRef.current[agent.id];
        if (!prev || prev.sig !== sig) {
          stuckTrackRef.current[agent.id] = { sig, sinceMs: now };
        } else if (now - prev.sinceMs > STUCK_THRESHOLD_MS) {
          nextStuck[agent.id] = true;
        }
      }
      for (const id of Object.keys(stuckTrackRef.current)) {
        if (!activeIds.has(id)) {
          delete stuckTrackRef.current[id];
        }
      }
      setStuckAgents((prev) => {
        const prevKeys = Object.keys(prev);
        const nextKeys = Object.keys(nextStuck);
        if (
          prevKeys.length === nextKeys.length &&
          nextKeys.every((id) => prev[id] === nextStuck[id])
        ) {
          return prev;
        }
        return nextStuck;
      });
    };

    updateStuck();
    const timer = window.setInterval(updateStuck, 2000);
    return () => window.clearInterval(timer);
  }, [mode]);

  // Auto-reset 2-click despawn confirmation after 4s
  useEffect(() => {
    if (!confirmDespawnId) return;
    const timer = window.setTimeout(() => setConfirmDespawnId(null), 4000);
    return () => window.clearTimeout(timer);
  }, [confirmDespawnId]);

  const isReplay = mode === "replay";
  const disabledTip = isReplay
    ? "Disabled in Replay mode (read-only)"
    : !liveMutationsAllowed
      ? "Disabled while Factorio or bridge is offline"
      : undefined;

  const totalCount = countTreeNodes(agentTree);

  const toggleCard = (agentId: string) => {
    onSelectAgent(agentId);
    setExpandedCards((prev) => ({
      ...prev,
      [agentId]: !(prev[agentId] ?? selectedAgentId === agentId),
    }));
  };

  const toggleBranch = (agentId: string) => {
    setCollapsedBranches((prev) => ({ ...prev, [agentId]: !prev[agentId] }));
  };

  const handleDirectiveSubmit = async (agentId: string, pause: boolean) => {
    const text = (draftDirectives[agentId] || "").trim();
    if (!text) return;
    setBusyAgentId(agentId);
    try {
      const ok = await onSendDirective(agentId, text, pause);
      if (ok) {
        setDraftDirectives((prev) => ({ ...prev, [agentId]: "" }));
      }
    } finally {
      setBusyAgentId(null);
    }
  };

  const handleSpawnSubmit = async () => {
    const cleanedId = spawnId.trim();
    if (!cleanedId || !onSpawnAgent) return;
    setSpawning(true);
    try {
      const ok = await onSpawnAgent({
        agent_id: cleanedId,
        parent_agent_id: spawnParent.trim() || null,
        role: spawnRole.trim() || "engineer",
        starter_kit: spawnKit,
        color: spawnColor,
      });
      if (ok) {
        setSpawnId("");
        setSpawnOpen(false);
      }
    } finally {
      setSpawning(false);
    }
  };

  const handleDespawnClick = async (agentId: string) => {
    if (!onDespawnAgent) return;
    if (confirmDespawnId !== agentId) {
      setConfirmDespawnId(agentId);
      return;
    }
    setConfirmDespawnId(null);
    setBusyAgentId(agentId);
    try {
      await onDespawnAgent(agentId);
    } finally {
      setBusyAgentId(null);
    }
  };

  const renderNode = (node: AgentTreeNode) => {
    const { agent, children, subagentCount } = node;
    const isSelected = selectedAgentId === agent.id;
    const isExpanded = Boolean(expandedCards[agent.id] ?? isSelected);
    const isBranchCollapsed = Boolean(collapsedBranches[agent.id]);
    const healthPct = Math.max(
      0,
      Math.min(100, (agent.health / Math.max(1, agent.max_health)) * 100),
    );
    const healthClass = healthPct < 35 ? "is-low" : healthPct < 70 ? "is-mid" : "";

    const taskKind = agent.paused ? "PAUSED" : (agent.active_task?.kind || "idle").toUpperCase();
    const stateBadgeClass = agent.paused
      ? "badge badge-state-paused"
      : taskKind === "IDLE"
        ? "badge badge-state-idle"
        : "badge badge-state-active";

    const thought =
      agent.thought_summary || latestThoughtByAgent[agent.id] || "Awaiting next thought...";
    const dirSummary = directivesByAgent[agent.id];
    const recentEvents = recentEventsByAgent[agent.id] ?? [];

    const topInventory = Object.entries(agent.inventory)
      .filter(([, count]) => count > 0)
      .sort((a, b) => b[1] - a[1])
      .slice(0, 8);

    const draft = draftDirectives[agent.id] ?? "";
    const isBusy = busyAgentId === agent.id;
    const isStuck = mode === "live" && Boolean(stuckAgents[agent.id]);
    const isActiveTask = !agent.paused && (agent.active_task?.kind || "idle") !== "idle";
    const taskProgress =
      typeof agent.active_task?.progress === "number"
        ? Math.max(0, Math.min(100, agent.active_task.progress * 100))
        : null;
    const etaTicks =
      typeof agent.active_task?.eta_tick === "number" && currentTick > 0
        ? Math.max(0, agent.active_task.eta_tick - currentTick)
        : null;
    const etaSeconds = etaTicks !== null ? Math.ceil(etaTicks / 60) : null;
    const usedSlots = computeInventorySlots(agent.inventory);
    const slotPct = Math.min(100, (usedSlots / INVENTORY_SLOT_CAP) * 100);
    const isConfirmDespawn = confirmDespawnId === agent.id;

    return (
      <div key={agent.id} className="agent-tree-branch" data-agent-id={agent.id}>
        <article
          className={`agent-card${isSelected ? " is-selected" : ""}${agent.paused ? " is-paused" : ""}`}
          aria-label={`Agent ${agent.id}`}
        >
          {/* L1: Swatch, callsign, role badge, sub-agent count, state, quick Pause/Resume */}
          <div className="agent-l1">
            <div className="agent-identity" onClick={() => toggleCard(agent.id)}>
              {children.length > 0 && (
                <button
                  type="button"
                  className="chevron-btn"
                  aria-label={isBranchCollapsed ? `Expand sub-agents of ${agent.id}` : `Collapse sub-agents of ${agent.id}`}
                  aria-expanded={!isBranchCollapsed}
                  onClick={(e) => {
                    e.stopPropagation();
                    toggleBranch(agent.id);
                  }}
                >
                  {isBranchCollapsed ? "▸" : "▾"}
                </button>
              )}
              <span
                className="agent-swatch"
                style={{ backgroundColor: agent.color }}
                aria-hidden="true"
              />
              <span className="agent-callsign mono">{agent.id}</span>
              <span className="badge badge-role">{agent.role}</span>
              {subagentCount > 0 && (
                <span className="badge badge-subcount" title={`${subagentCount} delegated sub-agent(s)`}>
                  {subagentCount} sub
                </span>
              )}
            </div>

            <div className="control-group" style={{ gap: "4px" }}>
              {isStuck && (
                <span
                  className="badge badge-stuck"
                  title="Position and task progress unchanged for >20s while active"
                >
                  STUCK
                </span>
              )}
              <span className={stateBadgeClass}>{taskKind}</span>
              <button
                type="button"
                className={agent.paused ? "btn-accent" : "btn-danger"}
                disabled={!liveMutationsAllowed || isBusy}
                title={disabledTip || (agent.paused ? `Resume ${agent.id}` : `Pause ${agent.id}`)}
                onClick={async () => {
                  setBusyAgentId(agent.id);
                  try {
                    if (agent.paused) {
                      await onResumeAgent(agent.id);
                    } else {
                      await onPauseAgent(agent.id);
                    }
                  } finally {
                    setBusyAgentId(null);
                  }
                }}
              >
                {agent.paused ? "Resume" : "Pause"}
              </button>
            </div>
          </div>

          {/* Health bar */}
          <div className="health-bar-wrap mono" style={{ fontSize: "11px" }}>
            <div className="health-bar-track" aria-label={`Health ${agent.health} of ${agent.max_health}`}>
              <div className={`health-bar-fill ${healthClass}`} style={{ width: `${healthPct}%` }} />
            </div>
            <span style={{ color: "var(--text-secondary)" }}>
              {Math.round(agent.health)}/{Math.round(agent.max_health)}
            </span>
          </div>

          {/* Active task progress bar + ETA countdown */}
          {isActiveTask && (taskProgress !== null || etaSeconds !== null) && (
            <div className="task-progress-wrap mono" aria-label="Active task progress">
              <div className="task-progress-track">
                <div
                  className="task-progress-fill"
                  style={{ width: `${taskProgress ?? 35}%` }}
                />
              </div>
              <span className="task-eta-text">
                {taskProgress !== null ? `${Math.round(taskProgress)}%` : taskKind}
                {etaSeconds !== null ? ` · ETA ${etaSeconds}s` : ""}
              </span>
            </div>
          )}

          {/* L2: 2-line latest thought + directive status pill */}
          <div className="agent-l2" onClick={() => toggleCard(agent.id)} style={{ cursor: "pointer" }}>
            <p className="agent-thought" title={thought}>
              {thought}
            </p>
            <div style={{ display: "flex", flexDirection: "column", alignItems: "flex-end", gap: "3px" }}>
              {renderDirectivePill(agent.unacknowledged_directives, dirSummary)}
              <button
                type="button"
                className="chevron-btn"
                aria-expanded={isExpanded}
                onClick={(e) => {
                  e.stopPropagation();
                  toggleCard(agent.id);
                }}
              >
                {isExpanded ? "Hide" : "Inspect"}
              </button>
            </div>
          </div>

          {/* L3: Coords, inventory, crafting queue, last 10 events, per-agent directive */}
          {isExpanded && (
            <div className="agent-l3">
              <div className="agent-l3-actions">
                {onCenterOnPosition && (
                  <button
                    type="button"
                    onClick={() => onCenterOnPosition(agent.position)}
                    title={`Center map on ${agent.id}`}
                  >
                    Center Map
                  </button>
                )}
                {onCancelAgentTask && (
                  <button
                    type="button"
                    className="btn-info"
                    disabled={!liveMutationsAllowed || isBusy || !isActiveTask}
                    title={disabledTip || `Cancel active task for ${agent.id}`}
                    onClick={async () => {
                      setBusyAgentId(agent.id);
                      try {
                        await onCancelAgentTask(agent.id);
                      } finally {
                        setBusyAgentId(null);
                      }
                    }}
                  >
                    Cancel Task
                  </button>
                )}
                {onDespawnAgent && (
                  <button
                    type="button"
                    className="btn-danger"
                    disabled={!liveMutationsAllowed || isBusy}
                    title={
                      disabledTip ||
                      (isConfirmDespawn
                        ? `Click again to permanently despawn ${agent.id}`
                        : `Despawn ${agent.id} (2-click confirm)`)
                    }
                    onClick={() => void handleDespawnClick(agent.id)}
                  >
                    {isConfirmDespawn ? "Confirm Despawn?" : "Despawn"}
                  </button>
                )}
              </div>

              <div className="agent-meta-grid mono">
                <div className="meta-cell">
                  <div className="meta-cell-label">Coords</div>
                  <div>
                    ({agent.position.x.toFixed(1)}, {agent.position.y.toFixed(1)})
                  </div>
                </div>
                <div className="meta-cell">
                  <div className="meta-cell-label">Actions (M / C / P)</div>
                  <div>
                    {agent.stats.mined} / {agent.stats.crafted} / {agent.stats.placed}
                  </div>
                </div>
              </div>

              <div>
                <div
                  className="meta-cell-label mono"
                  style={{
                    marginBottom: "4px",
                    display: "flex",
                    justifyContent: "space-between",
                  }}
                >
                  <span>Top Inventory ({topInventory.length})</span>
                  <span>
                    Slots ~{usedSlots}/{INVENTORY_SLOT_CAP}
                  </span>
                </div>
                <div
                  className="inv-load-track"
                  aria-label={`Inventory slot load ${usedSlots} of ${INVENTORY_SLOT_CAP}`}
                >
                  <div
                    className={`inv-load-fill${slotPct >= 85 ? " is-high" : ""}`}
                    style={{ width: `${slotPct}%` }}
                  />
                </div>
                {topInventory.length === 0 ? (
                  <div className="panel-subtitle">Inventory empty</div>
                ) : (
                  <div className="inventory-chips mono">
                    {topInventory.map(([name, count]) => (
                      <span key={name} className="inv-chip">
                        <span>{name}</span>
                        <strong style={{ color: "var(--accent-amber)" }}>×{count}</strong>
                      </span>
                    ))}
                  </div>
                )}
              </div>

              {agent.crafting_queue.length > 0 && (
                <div>
                  <div className="meta-cell-label" style={{ marginBottom: "4px" }}>
                    Crafting Queue
                  </div>
                  <div className="inventory-chips mono">
                    {agent.crafting_queue.map((item, idx) => (
                      <span key={`${item.recipe}-${idx}`} className="inv-chip">
                        <span>{item.recipe}</span>
                        <strong>×{item.count}</strong>
                      </span>
                    ))}
                  </div>
                </div>
              )}

              <div>
                <div className="meta-cell-label" style={{ marginBottom: "4px" }}>
                  Recent Events ({recentEvents.length}/10)
                </div>
                {recentEvents.length === 0 ? (
                  <div className="panel-subtitle">No discrete events recorded yet</div>
                ) : (
                  <ul className="event-feed-list">
                    {recentEvents.map((ev) => (
                      <li key={ev.seq} className="event-feed-row">
                        <span className="mono" style={{ color: "var(--text-muted)" }}>
                          #{ev.seq}
                        </span>
                        <span className={`event-feed-kind ${eventKindClass(ev.kind)}`}>
                          {ev.kind}
                        </span>
                        <span style={{ overflow: "hidden", textOverflow: "ellipsis" }}>
                          {describeEvent(ev)}
                        </span>
                      </li>
                    ))}
                  </ul>
                )}
              </div>

              <div className="directive-form">
                <label className="meta-cell-label" htmlFor={`dir-${agent.id}`}>
                  Operator Directive
                </label>
                <div className="quick-directive-chips" role="group" aria-label="Quick directives">
                  {QUICK_DIRECTIVES.map((qd) => (
                    <button
                      key={qd.label}
                      type="button"
                      className="preset-chip"
                      disabled={!liveMutationsAllowed || isBusy}
                      title={disabledTip || qd.text}
                      onClick={async () => {
                        setBusyAgentId(agent.id);
                        try {
                          await onSendDirective(agent.id, qd.text, false);
                        } finally {
                          setBusyAgentId(null);
                        }
                      }}
                    >
                      {qd.label}
                    </button>
                  ))}
                </div>
                <textarea
                  id={`dir-${agent.id}`}
                  className="directive-textarea"
                  placeholder={
                    isReplay
                      ? "Read-only Replay mode — return to Live to send directives"
                      : `Send instruction to ${agent.id}...`
                  }
                  value={draft}
                  disabled={!liveMutationsAllowed || isBusy}
                  onChange={(e) =>
                    setDraftDirectives((prev) => ({ ...prev, [agent.id]: e.target.value }))
                  }
                />
                <div className="directive-actions">
                  <button
                    type="button"
                    disabled={!liveMutationsAllowed || isBusy || draft.trim().length === 0}
                    title={disabledTip || `Queue directive for ${agent.id}`}
                    onClick={() => void handleDirectiveSubmit(agent.id, false)}
                  >
                    Send
                  </button>
                  <button
                    type="button"
                    className="btn-accent"
                    disabled={!liveMutationsAllowed || isBusy || draft.trim().length === 0}
                    title={disabledTip || `Atomically queue directive and pause ${agent.id}`}
                    onClick={() => void handleDirectiveSubmit(agent.id, true)}
                  >
                    Send &amp; Pause
                  </button>
                </div>
              </div>
            </div>
          )}
        </article>

        {children.length > 0 && !isBranchCollapsed && (
          <div className="agent-tree-children" role="group" aria-label={`Sub-agents of ${agent.id}`}>
            {children.map((child) => renderNode(child))}
          </div>
        )}
      </div>
    );
  };

  return (
    <aside className="workspace-right" aria-label="Agent Roster">
      <div className="panel-header">
        <div className="control-group" style={{ gap: "6px" }}>
          <h2 className="panel-title">Agent Roster</h2>
          <span className="panel-subtitle mono">
            {totalCount} active {isReplay ? "(replay)" : ""}
          </span>
        </div>
        {onSpawnAgent && (
          <button
            type="button"
            className={spawnOpen ? "btn-active" : "btn-accent"}
            disabled={!liveMutationsAllowed}
            title={disabledTip || "Spawn a new Factorio agent"}
            onClick={() => setSpawnOpen((v) => !v)}
          >
            {spawnOpen ? "Close" : "+ Spawn"}
          </button>
        )}
      </div>

      {spawnOpen && onSpawnAgent && (
        <div className="spawn-inline-form" aria-label="Spawn Agent Form">
          <div className="spawn-form-grid">
            <input
              type="text"
              className="filter-input mono"
              placeholder="agent_id (e.g. bot-1)"
              aria-label="New agent ID"
              value={spawnId}
              disabled={!liveMutationsAllowed || spawning}
              onChange={(e) => setSpawnId(e.target.value)}
            />
            <input
              type="text"
              className="filter-input mono"
              placeholder="role (engineer)"
              aria-label="New agent role"
              value={spawnRole}
              disabled={!liveMutationsAllowed || spawning}
              onChange={(e) => setSpawnRole(e.target.value)}
            />
            <select
              className="logs-select mono"
              aria-label="Parent agent"
              value={spawnParent}
              disabled={!liveMutationsAllowed || spawning}
              onChange={(e) => setSpawnParent(e.target.value)}
            >
              <option value="">No parent (root)</option>
              {flatAgents.map((a) => (
                <option key={a.id} value={a.id}>
                  Parent: {a.id}
                </option>
              ))}
            </select>
            <select
              className="logs-select mono"
              aria-label="Starter kit"
              value={spawnKit}
              disabled={!liveMutationsAllowed || spawning}
              onChange={(e) => setSpawnKit(e.target.value as "freeplay" | "empty")}
            >
              <option value="freeplay">Kit: freeplay</option>
              <option value="empty">Kit: empty</option>
            </select>
          </div>
          <div className="spawn-form-footer">
            <div className="color-swatches" role="group" aria-label="Agent color preset">
              {OKABE_ITO_PALETTE.map((hex) => (
                <button
                  key={hex}
                  type="button"
                  className={`color-swatch-btn${spawnColor === hex ? " is-selected" : ""}`}
                  style={{ backgroundColor: hex }}
                  aria-label={`Select color ${hex}`}
                  aria-pressed={spawnColor === hex}
                  disabled={!liveMutationsAllowed || spawning}
                  onClick={() => setSpawnColor(hex)}
                />
              ))}
            </div>
            <button
              type="button"
              className="btn-accent"
              disabled={
                !liveMutationsAllowed ||
                spawning ||
                !/^[A-Za-z0-9_-]{1,64}$/.test(spawnId.trim())
              }
              onClick={() => void handleSpawnSubmit()}
            >
              {spawning ? "Spawning..." : "Spawn Bot"}
            </button>
          </div>
        </div>
      )}

      <div className="roster-list">
        {agentTree.length === 0 ? (
          <div className="roster-empty" role="status">
            <strong>No agents spawned yet</strong>
            <p style={{ margin: "6px 0 0" }}>
              Spawn an agent with the Python SDK, MCP server, or REST API to see live thoughts,
              sub-agent hierarchy, and controls here.
            </p>
            <code>python examples/hello_bot.py</code>
          </div>
        ) : (
          agentTree.map((node) => renderNode(node))
        )}
      </div>
    </aside>
  );
}

function renderDirectivePill(
  unackCount: number,
  summary: AgentDirectiveSummary | undefined,
) {
  if (unackCount > 0 || summary?.latestStatus === "queued") {
    const count = Math.max(unackCount, summary?.queuedCount ?? 1);
    return (
      <span className="badge badge-dir-queued" title="Unacknowledged operator directive">
        Queued ({count})
      </span>
    );
  }
  if (summary?.latestStatus === "failed") {
    return (
      <span className="badge badge-dir-failed" title="Latest directive failed">
        Failed
      </span>
    );
  }
  if (summary?.latestStatus === "acknowledged") {
    return (
      <span className="badge badge-dir-ack" title="Latest directive acknowledged">
        Acknowledged
      </span>
    );
  }
  return null;
}

function countTreeNodes(nodes: AgentTreeNode[]): number {
  let total = 0;
  for (const node of nodes) {
    total += 1 + countTreeNodes(node.children);
  }
  return total;
}
