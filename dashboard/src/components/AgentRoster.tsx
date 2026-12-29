import { useState } from "react";
import { describeEvent } from "../lib/replay";
import type {
  AgentDirectiveSummary,
  AgentTreeNode,
  DashboardMode,
  EventEnvelope,
} from "../types/events";

interface AgentRosterProps {
  mode: DashboardMode;
  agentTree: AgentTreeNode[];
  selectedAgentId: string | null;
  onSelectAgent: (agentId: string) => void;
  recentEventsByAgent: Record<string, EventEnvelope[]>;
  directivesByAgent: Record<string, AgentDirectiveSummary>;
  latestThoughtByAgent: Record<string, string>;
  liveMutationsAllowed: boolean;
  onPauseAgent: (agentId: string) => Promise<boolean>;
  onResumeAgent: (agentId: string) => Promise<boolean>;
  onSendDirective: (agentId: string, text: string, pause: boolean) => Promise<boolean>;
}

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

export function AgentRoster({
  mode,
  agentTree,
  selectedAgentId,
  onSelectAgent,
  recentEventsByAgent,
  directivesByAgent,
  latestThoughtByAgent,
  liveMutationsAllowed,
  onPauseAgent,
  onResumeAgent,
  onSendDirective,
}: AgentRosterProps) {
  const [expandedCards, setExpandedCards] = useState<Record<string, boolean>>({});
  const [collapsedBranches, setCollapsedBranches] = useState<Record<string, boolean>>({});
  const [draftDirectives, setDraftDirectives] = useState<Record<string, string>>({});
  const [busyAgentId, setBusyAgentId] = useState<string | null>(null);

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
                <div className="meta-cell-label" style={{ marginBottom: "4px" }}>
                  Top Inventory ({topInventory.length})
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
        <h2 className="panel-title">Agent Roster</h2>
        <span className="panel-subtitle mono">
          {totalCount} active {isReplay ? "(replay)" : ""}
        </span>
      </div>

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
