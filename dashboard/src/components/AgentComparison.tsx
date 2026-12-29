import { useMemo, useState } from "react";
import type {
  AgentActivityMetrics,
  AgentSummary,
  AgentTreeNode,
  ReservationRecord,
} from "../types/events";

type SortColumn =
  | "id"
  | "mined"
  | "crafted"
  | "placed"
  | "owned_entities"
  | "errors"
  | "reservations"
  | "state";

type SortDirection = "asc" | "desc";

export interface TeamRollup {
  coordinator: AgentSummary;
  memberCount: number;
  subagentIds: string[];
  mined: number;
  crafted: number;
  placed: number;
  ownedEntities: number;
  errorCount: number;
  activeReservations: number;
}

export interface AgentComparisonProps {
  agents: AgentSummary[];
  agentTree: AgentTreeNode[];
  reservations: ReservationRecord[];
  activityByAgent: Record<string, AgentActivityMetrics>;
  selectedAgentId: string | null;
  onSelectAgent: (agentId: string) => void;
}

function collectSubtreeAgents(node: AgentTreeNode): AgentSummary[] {
  const members: AgentSummary[] = [node.agent];
  for (const child of node.children) {
    members.push(...collectSubtreeAgents(child));
  }
  return members;
}

export function computeTeamRollups(
  agentTree: AgentTreeNode[],
  reservations: ReservationRecord[],
  activityByAgent: Record<string, AgentActivityMetrics>,
): TeamRollup[] {
  const resCountByAgent = new Map<string, number>();
  for (const res of reservations) {
    resCountByAgent.set(res.agent_id, (resCountByAgent.get(res.agent_id) ?? 0) + 1);
  }

  const rollups: TeamRollup[] = [];
  for (const root of agentTree) {
    if (root.subagentCount <= 0) {
      continue;
    }
    const members = collectSubtreeAgents(root);
    let mined = 0;
    let crafted = 0;
    let placed = 0;
    let ownedEntities = 0;
    let errorCount = 0;
    let activeReservations = 0;
    const subagentIds: string[] = [];

    for (const member of members) {
      mined += member.stats.mined;
      crafted += member.stats.crafted;
      placed += member.stats.placed;
      ownedEntities += member.owned_entities;
      errorCount += activityByAgent[member.id]?.errorCount ?? 0;
      activeReservations += resCountByAgent.get(member.id) ?? 0;
      if (member.id !== root.agent.id) {
        subagentIds.push(member.id);
      }
    }

    rollups.push({
      coordinator: root.agent,
      memberCount: members.length,
      subagentIds,
      mined,
      crafted,
      placed,
      ownedEntities,
      errorCount,
      activeReservations,
    });
  }
  return rollups;
}

function formatStateLabel(agent: AgentSummary): string {
  if (agent.paused) return "paused";
  return agent.active_task.kind || "idle";
}

function stateBadgeClass(agent: AgentSummary): string {
  if (agent.paused) return "badge badge-state-paused";
  if ((agent.active_task.kind || "idle") === "idle") return "badge badge-state-idle";
  return "badge badge-state-active";
}

export function AgentComparison({
  agents,
  agentTree,
  reservations,
  activityByAgent,
  selectedAgentId,
  onSelectAgent,
}: AgentComparisonProps) {
  const [sortColumn, setSortColumn] = useState<SortColumn>("placed");
  const [sortDirection, setSortDirection] = useState<SortDirection>("desc");

  const reservationsByAgent = useMemo(() => {
    const map = new Map<string, ReservationRecord[]>();
    for (const res of reservations) {
      const list = map.get(res.agent_id);
      if (list) {
        list.push(res);
      } else {
        map.set(res.agent_id, [res]);
      }
    }
    return map;
  }, [reservations]);

  const teamRollups = useMemo(
    () => computeTeamRollups(agentTree, reservations, activityByAgent),
    [agentTree, reservations, activityByAgent],
  );

  const maxima = useMemo(() => {
    let mined = 1;
    let crafted = 1;
    let placed = 1;
    let owned = 1;
    for (const agent of agents) {
      if (agent.stats.mined > mined) mined = agent.stats.mined;
      if (agent.stats.crafted > crafted) crafted = agent.stats.crafted;
      if (agent.stats.placed > placed) placed = agent.stats.placed;
      if (agent.owned_entities > owned) owned = agent.owned_entities;
    }
    return { mined, crafted, placed, owned };
  }, [agents]);

  const sortedAgents = useMemo(() => {
    const dir = sortDirection === "asc" ? 1 : -1;
    return [...agents].sort((a, b) => {
      let cmp = 0;
      switch (sortColumn) {
        case "id":
          cmp = a.id.localeCompare(b.id);
          break;
        case "mined":
          cmp = a.stats.mined - b.stats.mined;
          break;
        case "crafted":
          cmp = a.stats.crafted - b.stats.crafted;
          break;
        case "placed":
          cmp = a.stats.placed - b.stats.placed;
          break;
        case "owned_entities":
          cmp = a.owned_entities - b.owned_entities;
          break;
        case "errors": {
          const ea = activityByAgent[a.id]?.errorCount ?? 0;
          const eb = activityByAgent[b.id]?.errorCount ?? 0;
          cmp = ea - eb;
          break;
        }
        case "reservations": {
          const ra = reservationsByAgent.get(a.id)?.length ?? 0;
          const rb = reservationsByAgent.get(b.id)?.length ?? 0;
          cmp = ra - rb;
          break;
        }
        case "state":
          cmp = formatStateLabel(a).localeCompare(formatStateLabel(b));
          break;
      }
      if (cmp === 0) {
        return a.id.localeCompare(b.id);
      }
      return cmp * dir;
    });
  }, [activityByAgent, agents, reservationsByAgent, sortColumn, sortDirection]);

  const handleSort = (column: SortColumn) => {
    if (sortColumn === column) {
      setSortDirection((prev) => (prev === "asc" ? "desc" : "asc"));
    } else {
      setSortColumn(column);
      setSortDirection(column === "id" || column === "state" ? "asc" : "desc");
    }
  };

  const renderSortHeader = (column: SortColumn, label: string) => {
    const active = sortColumn === column;
    const ariaSort = active ? (sortDirection === "asc" ? "ascending" : "descending") : "none";
    const arrow = active ? (sortDirection === "asc" ? " ▲" : " ▼") : "";
    return (
      <th aria-sort={ariaSort}>
        <button
          type="button"
          className={`sort-header-btn${active ? " is-active" : ""}`}
          onClick={() => handleSort(column)}
        >
          {label}
          {arrow}
        </button>
      </th>
    );
  };

  const renderBarCell = (value: number, max: number, color: string) => {
    const pct = value > 0 ? Math.max(4, Math.min(100, (value / max) * 100)) : 0;
    return (
      <div className="metric-bar-cell">
        <span className="metric-bar-value">{value}</span>
        <div className="metric-bar-track" aria-hidden="true">
          <div
            className="metric-bar-fill"
            style={{ width: `${pct}%`, backgroundColor: color }}
          />
        </div>
      </div>
    );
  };

  if (agents.length === 0) {
    return (
      <div className="comparison-panel" role="tabpanel" aria-label="Agent comparison">
        <div className="empty-state-box">
          Spawn agents to compare mined/crafted/placed counters, server-attributed owned entities,
          error rates, and active zone reservations.
        </div>
      </div>
    );
  }

  return (
    <div className="comparison-panel" role="tabpanel" aria-label="Agent comparison">
      {teamRollups.length > 0 && (
        <div className="team-rollup-strip" aria-label="Coordinator team rollups">
          {teamRollups.map((team) => {
            const isSelected = selectedAgentId === team.coordinator.id;
            return (
              <button
                key={team.coordinator.id}
                type="button"
                className={`team-rollup-card mono${isSelected ? " is-selected" : ""}`}
                onClick={() => onSelectAgent(team.coordinator.id)}
              >
                <div className="team-rollup-head">
                  <span
                    className="agent-swatch"
                    style={{ backgroundColor: team.coordinator.color }}
                  />
                  <strong>{team.coordinator.id}</strong>
                  <span className="badge badge-subcount">
                    Team ({team.memberCount}: +{team.subagentIds.length} sub)
                  </span>
                </div>
                <div className="team-rollup-metrics">
                  <span>Mined: {team.mined}</span>
                  <span>Crafted: {team.crafted}</span>
                  <span>Placed: {team.placed}</span>
                  <span>Owned: {team.ownedEntities}</span>
                  <span>Zones: {team.activeReservations}</span>
                </div>
              </button>
            );
          })}
        </div>
      )}

      <div className="comparison-table-wrap">
        <table className="comparison-table mono">
          <thead>
            <tr>
              {renderSortHeader("id", "Agent")}
              {renderSortHeader("state", "State")}
              {renderSortHeader("mined", "Mined")}
              {renderSortHeader("crafted", "Crafted")}
              {renderSortHeader("placed", "Placed")}
              {renderSortHeader("owned_entities", "Owned")}
              {renderSortHeader("errors", "Errors")}
              {renderSortHeader("reservations", "Zones")}
            </tr>
          </thead>
          <tbody>
            {sortedAgents.map((agent) => {
              const activity = activityByAgent[agent.id] ?? {
                actionCount: 0,
                errorCount: 0,
                errorRate: 0,
              };
              const agentRes = reservationsByAgent.get(agent.id) ?? [];
              const strictCount = agentRes.filter((r) => r.strict).length;
              const isSelected = selectedAgentId === agent.id;
              const stateLabel = formatStateLabel(agent);
              const errPct = `${(activity.errorRate * 100).toFixed(0)}%`;

              return (
                <tr
                  key={agent.id}
                  className={isSelected ? "is-selected" : ""}
                  tabIndex={0}
                  aria-selected={isSelected}
                  onClick={() => onSelectAgent(agent.id)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" || e.key === " ") {
                      e.preventDefault();
                      onSelectAgent(agent.id);
                    }
                  }}
                  style={{ cursor: "pointer" }}
                >
                  <td>
                    <div className="comparison-agent-cell">
                      <span
                        className="agent-swatch"
                        style={{ backgroundColor: agent.color }}
                      />
                      <span>{agent.id}</span>
                      <span className="badge badge-role">{agent.role}</span>
                      {agent.parent_agent_id && (
                        <span className="panel-subtitle">← {agent.parent_agent_id}</span>
                      )}
                    </div>
                  </td>
                  <td>
                    <span className={stateBadgeClass(agent)}>{stateLabel}</span>
                  </td>
                  <td>{renderBarCell(agent.stats.mined, maxima.mined, agent.color)}</td>
                  <td>{renderBarCell(agent.stats.crafted, maxima.crafted, agent.color)}</td>
                  <td>{renderBarCell(agent.stats.placed, maxima.placed, agent.color)}</td>
                  <td>{renderBarCell(agent.owned_entities, maxima.owned, "#E89B2D")}</td>
                  <td>
                    <span
                      style={{
                        color:
                          activity.errorCount > 0
                            ? "var(--status-error)"
                            : "var(--text-secondary)",
                      }}
                    >
                      {activity.errorCount} ({errPct})
                    </span>
                  </td>
                  <td>
                    {agentRes.length > 0 ? (
                      <span className="comparison-zone-cell">
                        <span>{agentRes.length}</span>
                        {strictCount > 0 && (
                          <span className="badge badge-strict" title="Strict zone lock active">
                            LOCK
                          </span>
                        )}
                      </span>
                    ) : (
                      <span style={{ color: "var(--text-muted)" }}>0</span>
                    )}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}
