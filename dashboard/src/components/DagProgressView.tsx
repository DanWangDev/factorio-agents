import { useEffect, useState } from "react";
import type {
  DagSnapshot,
  DashboardMode,
  DrillKind,
  MilestoneStatus,
  SwarmControlState,
  SwarmControlUpdatePayload,
} from "../types/events";
import { PRESET_GOALS } from "./ControlBar";

interface DagProgressViewProps {
  mode?: DashboardMode;
  dagSnapshot: DagSnapshot | null;
  selectedAgentId: string | null;
  onSelectAgent: (agentId: string) => void;
  swarmControl?: SwarmControlState | null;
  liveMutationsAllowed?: boolean;
  onUpdateGoal?: (goal: string, preset?: string) => Promise<boolean>;
  onUpdateSwarmControl?: (patch: SwarmControlUpdatePayload) => Promise<boolean>;
  onForceReplan?: () => Promise<boolean>;
  onSaveCheckpoint?: (name: string) => Promise<boolean>;
  onTriggerDrill?: (kind: DrillKind) => Promise<boolean>;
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
  mode = "live",
  dagSnapshot,
  selectedAgentId,
  onSelectAgent,
  swarmControl = null,
  liveMutationsAllowed = false,
  onUpdateGoal,
  onUpdateSwarmControl,
  onForceReplan,
  onSaveCheckpoint,
  onTriggerDrill,
}: DagProgressViewProps) {
  const currentGoal = swarmControl?.goal || dagSnapshot?.goal || "";
  const [goalInput, setGoalInput] = useState(currentGoal);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    setGoalInput(currentGoal);
  }, [currentGoal]);

  const isReplay = mode === "replay";
  const canCommand = !isReplay && liveMutationsAllowed;
  const disabledTip = isReplay
    ? "Disabled in Replay mode (read-only)"
    : !liveMutationsAllowed
      ? "Disabled while Factorio or bridge is offline"
      : undefined;

  const llmFrozen = Boolean(swarmControl?.llm_frozen);
  const policyMode = swarmControl?.policy_mode ?? "heuristic";

  const runCmd = async (fn: () => Promise<boolean> | undefined) => {
    if (!fn) return;
    setBusy(true);
    try {
      await fn();
    } finally {
      setBusy(false);
    }
  };

  const commandBar = (onUpdateGoal || onForceReplan || onTriggerDrill) && (
    <div className="dag-command-bar" aria-label="Mission Command Bar">
      <div className="dag-command-row">
        <input
          type="text"
          className="filter-input"
          style={{ flex: 1, minWidth: "160px", width: "auto" }}
          placeholder="Live mission goal..."
          aria-label="Live mission goal"
          value={goalInput}
          disabled={!canCommand || busy}
          onChange={(e) => setGoalInput(e.target.value)}
        />
        <button
          type="button"
          className="btn-accent"
          disabled={!canCommand || busy || goalInput.trim().length === 0}
          title={disabledTip || "Update live goal"}
          onClick={() => void runCmd(() => onUpdateGoal?.(goalInput.trim()))}
        >
          Set Goal
        </button>
        <button
          type="button"
          className={llmFrozen ? "btn-accent" : "btn-danger"}
          disabled={!canCommand || busy}
          title={disabledTip || "Freeze LLM and fall back to heuristic"}
          onClick={() =>
            void runCmd(() =>
              onUpdateSwarmControl?.({
                llm_frozen: !llmFrozen,
                policy_mode: !llmFrozen ? "heuristic" : policyMode,
              }),
            )
          }
        >
          {llmFrozen ? "Unfreeze LLM" : "Freeze LLM"}
        </button>
        <button
          type="button"
          className="btn-info"
          disabled={!canCommand || busy}
          title={disabledTip || "Force coordinator replan"}
          onClick={() => void runCmd(() => onForceReplan?.())}
        >
          Force Replan
        </button>
        <button
          type="button"
          disabled={!canCommand || busy}
          title={disabledTip || "Save Factorio checkpoint"}
          onClick={() =>
            void runCmd(() =>
              onSaveCheckpoint?.(`dag-v${dagSnapshot?.dag_version ?? 1}`),
            )
          }
        >
          Checkpoint
        </button>
        <button
          type="button"
          className="btn-danger"
          disabled={!canCommand || busy}
          title={disabledTip || "Trigger furnace_loss drill"}
          onClick={() => void runCmd(() => onTriggerDrill?.("furnace_loss"))}
        >
          Furnace Drill
        </button>
        <button
          type="button"
          className="btn-danger"
          disabled={!canCommand || busy}
          title={disabledTip || "Trigger power_outage drill"}
          onClick={() => void runCmd(() => onTriggerDrill?.("power_outage"))}
        >
          Power Drill
        </button>
      </div>
      <div className="dag-preset-row">
        {PRESET_GOALS.map((item) => (
          <button
            key={item.preset}
            type="button"
            className={`preset-chip${
              swarmControl?.preset === item.preset ? " is-active" : ""
            }`}
            disabled={!canCommand || busy}
            title={disabledTip || item.goal}
            onClick={() => {
              setGoalInput(item.goal);
              void runCmd(() => onUpdateGoal?.(item.goal, item.preset));
            }}
          >
            {item.label}
          </button>
        ))}
      </div>
    </div>
  );

  if (!dagSnapshot || dagSnapshot.nodes.length === 0) {
    return (
      <div className="dag-panel" role="tabpanel" aria-label="Milestone DAG">
        {commandBar}
        <div className="empty-state-box" role="status">
          No Milestone DAG active yet. Start examples/gemini_swarm.py to visualize live DAG progress.
        </div>
      </div>
    );
  }

  const recentPatches = [...dagSnapshot.patch_history].reverse().slice(0, 6);

  return (
    <div className="dag-panel" role="tabpanel" aria-label="Milestone DAG">
      {commandBar}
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
