import type { DagSnapshot, MilestoneStatus } from "../types/events";

interface DagProgressViewProps {
  dagSnapshot: DagSnapshot | null;
  selectedAgentId: string | null;
  onSelectAgent: (agentId: string) => void;
}

const STATUS_ORDER: readonly MilestoneStatus[] = [
  "DONE",
  "RUNNING",
  "DEGRADED",
  "BLOCKED",
  "READY",
  "PENDING",
];

function statusClassName(status: MilestoneStatus): string {
  switch (status) {
    case "DONE":
      return "dag-status-done";
    case "RUNNING":
      return "dag-status-running";
    case "DEGRADED":
      return "dag-status-degraded";
    case "BLOCKED":
      return "dag-status-blocked";
    case "READY":
      return "dag-status-ready";
    default:
      return "dag-status-pending";
  }
}

export function DagProgressView({
  dagSnapshot,
  selectedAgentId,
  onSelectAgent,
}: DagProgressViewProps) {
  if (!dagSnapshot || dagSnapshot.nodes.length === 0) {
    return (
      <div className="dag-panel" role="tabpanel" aria-label="Milestone DAG">
        <div className="empty-state-box" role="status">
          No Milestone DAG active yet. Start examples/gemini_swarm.py to visualize live DAG progress.
        </div>
      </div>
    );
  }

  const recentPatches = [...dagSnapshot.patch_history].reverse().slice(0, 6);

  return (
    <div className="dag-panel" role="tabpanel" aria-label="Milestone DAG">
      <div className="dag-header">
        <div className="dag-header-meta">
          <span className="dag-version-pill mono">DAG v{dagSnapshot.dag_version}</span>
          <span className="dag-llm-pill mono">
            Coordinator LLM calls: {dagSnapshot.coordinator_llm_calls}
          </span>
          {dagSnapshot.goal && (
            <span className="dag-goal-text" title={dagSnapshot.goal}>
              {dagSnapshot.goal}
            </span>
          )}
        </div>

        <div className="dag-status-strip mono" aria-label="Milestone status counts">
          {STATUS_ORDER.map((status) => {
            const count = dagSnapshot.status_counts[status] ?? 0;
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

      <div className="dag-content-split">
        <div className="dag-cards-grid" aria-label="Milestone nodes">
          {dagSnapshot.nodes.map((node) => {
            const isAssignedSelected =
              Boolean(node.assigned_agent_id) && node.assigned_agent_id === selectedAgentId;
            const readout =
              node.status === "DEGRADED" && node.degraded_reason
                ? node.degraded_reason
                : node.invariant_summary || node.done_rule?.description || "";

            return (
              <article
                key={node.id}
                className={`dag-card ${statusClassName(node.status)}`}
                aria-label={`Milestone ${node.id} (${node.status})`}
              >
                <div className="dag-card-head">
                  <div className="dag-card-title-wrap">
                    <strong className="dag-node-id mono">{node.id}</strong>
                    {node.title && <span className="dag-node-title">{node.title}</span>}
                  </div>
                  <span className={`badge ${statusClassName(node.status)}`}>{node.status}</span>
                </div>

                <div className="dag-card-meta mono">
                  <span className="badge badge-role">{node.role}</span>
                  <span className="badge">{node.zone}</span>
                  {node.assigned_agent_id && (
                    <button
                      type="button"
                      className={`dag-agent-btn mono${isAssignedSelected ? " is-selected" : ""}`}
                      onClick={() => onSelectAgent(node.assigned_agent_id!)}
                      title={`Select agent ${node.assigned_agent_id}`}
                    >
                      @{node.assigned_agent_id}
                    </button>
                  )}
                </div>

                {node.depends_on.length > 0 && (
                  <div className="dag-deps-row mono">
                    <span className="dag-deps-label">deps:</span>
                    {node.depends_on.map((dep) => {
                      const isBlocking = node.blocked_by.includes(dep);
                      return (
                        <span
                          key={dep}
                          className={`dag-dep-pill${isBlocking ? " is-blocking" : ""}`}
                        >
                          {dep}
                        </span>
                      );
                    })}
                  </div>
                )}

                {readout && (
                  <div
                    className={`dag-readout mono${
                      node.status === "DEGRADED" ? " is-degraded" : ""
                    }`}
                  >
                    {readout}
                  </div>
                )}
              </article>
            );
          })}
        </div>

        <aside className="dag-patch-log" aria-label="Recent DAG patches">
          <div className="dag-patch-title">Recent Patches ({dagSnapshot.patch_history.length})</div>
          {recentPatches.length === 0 ? (
            <div className="dag-patch-empty">No patches applied yet</div>
          ) : (
            <ul className="dag-patch-list mono">
              {recentPatches.map((patch) => (
                <li key={`${patch.dag_version}-${patch.applied_ts_ms}`} className="dag-patch-row">
                  <div className="dag-patch-row-head">
                    <span className="dag-patch-ver">
                      v{patch.base_dag_version}→v{patch.dag_version}
                    </span>
                    <span className="badge">{patch.scope}</span>
                    {patch.critical_override && (
                      <span className="badge dag-status-degraded">OVERRIDE</span>
                    )}
                  </div>
                  <div className="dag-patch-summary">{patch.summary || patch.reason}</div>
                </li>
              ))}
            </ul>
          )}
        </aside>
      </div>
    </div>
  );
}
