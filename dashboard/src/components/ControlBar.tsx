import { useEffect, useState } from "react";
import type {
  ConnectionHealthInfo,
  DashboardMode,
  DrillKind,
  ResearchStats,
  RunSummary,
  SwarmControlState,
  SwarmControlUpdatePayload,
} from "../types/events";

export const PRESET_GOALS: readonly { preset: string; label: string; goal: string }[] = [
  {
    preset: "smelting",
    label: "Iron + Copper Smelting",
    goal: "Smelt 10 iron-plate and 10 copper-plate concurrently",
  },
  {
    preset: "steam_power",
    label: "Steam Power",
    goal: "Bootstrap iron/copper smelting, shared depot, and connected steam power",
  },
  {
    preset: "red_science",
    label: "Red Science",
    goal: "Build steam power, lab, and produce 10 automation-science-pack",
  },
  {
    preset: "automation",
    label: "Research Automation",
    goal: "Reach Automation technology from fresh spawn via multi-agent swarm",
  },
];

interface ControlBarProps {
  mode: DashboardMode;
  runs: RunSummary[];
  selectedRunId: string;
  onSelectRun: (runId: string) => void;
  onRefreshRuns: () => void;
  onEnterReplay: () => void;
  onReturnToLive: () => void;
  connectionHealth: ConnectionHealthInfo;
  reconnectAttempt: number;
  onRetryConnection: () => void;
  tick: number;
  ups: number;
  research: ResearchStats | null;
  overlayEnabled: boolean;
  agentCount: number;
  anyPaused: boolean;
  allPaused: boolean;
  liveMutationsAllowed: boolean;
  onPauseAll: () => void;
  onResumeAll: () => void;
  onToggleOverlay: (enabled: boolean) => void;
  // PR-10 Mission Pill & Swarm Command Popover
  swarmControl?: SwarmControlState | null;
  activeGoalText?: string;
  onUpdateGoal?: (goal: string, preset?: string) => Promise<boolean>;
  onUpdateSwarmControl?: (patch: SwarmControlUpdatePayload) => Promise<boolean>;
  onForceReplan?: () => Promise<boolean>;
  onSaveCheckpoint?: (name: string) => Promise<boolean>;
  onTriggerDrill?: (kind: DrillKind) => Promise<boolean>;
  onOpenShortcuts?: () => void;
  missionPopoverOpen?: boolean;
  onToggleMissionPopover?: (open: boolean) => void;
}

function healthClassName(state: ConnectionHealthInfo["state"]): string {
  switch (state) {
    case "LIVE":
      return "health-pill health-live";
    case "STALE":
      return "health-pill health-stale";
    case "FACTORIO OFFLINE":
      return "health-pill health-offline";
    case "BRIDGE DISCONNECTED":
      return "health-pill health-disconnected";
  }
}

export function ControlBar({
  mode,
  runs,
  selectedRunId,
  onSelectRun,
  onRefreshRuns,
  onEnterReplay,
  onReturnToLive,
  connectionHealth,
  reconnectAttempt,
  onRetryConnection,
  tick,
  ups,
  research,
  overlayEnabled,
  agentCount,
  anyPaused,
  allPaused,
  liveMutationsAllowed,
  onPauseAll,
  onResumeAll,
  onToggleOverlay,
  swarmControl = null,
  activeGoalText = "",
  onUpdateGoal,
  onUpdateSwarmControl,
  onForceReplan,
  onSaveCheckpoint,
  onTriggerDrill,
  onOpenShortcuts,
  missionPopoverOpen: controlledPopoverOpen,
  onToggleMissionPopover,
}: ControlBarProps) {
  const [uncontrolledOpen, setUncontrolledOpen] = useState(false);
  const popoverOpen =
    controlledPopoverOpen !== undefined ? controlledPopoverOpen : uncontrolledOpen;
  const setPopoverOpen = (next: boolean) => {
    if (onToggleMissionPopover) {
      onToggleMissionPopover(next);
    } else {
      setUncontrolledOpen(next);
    }
  };

  const resolvedGoal = swarmControl?.goal || activeGoalText || "Smelting / Freeplay";
  const [goalDraft, setGoalDraft] = useState(resolvedGoal);
  const [checkpointDraft, setCheckpointDraft] = useState("ops-checkpoint");
  const [busyAction, setBusyAction] = useState(false);

  useEffect(() => {
    setGoalDraft(resolvedGoal);
  }, [resolvedGoal]);

  const isReplay = mode === "replay";
  const disabledReason = isReplay
    ? "Disabled in Replay mode (read-only)"
    : !liveMutationsAllowed
      ? "Disabled while Factorio or bridge is offline"
      : undefined;

  const researchText = research?.current_research
    ? `${research.current_research} ${Math.round(research.research_progress * 100)}%`
    : "Idle";

  const llmFrozen = Boolean(swarmControl?.llm_frozen);
  const policyMode = swarmControl?.policy_mode ?? "heuristic";
  const llmStatusLabel = llmFrozen
    ? "LLM FROZEN"
    : policyMode === "gemini"
      ? "Gemini"
      : "Heuristic";
  const llmBadgeClass = llmFrozen
    ? "llm-status-badge is-frozen"
    : policyMode === "gemini"
      ? "llm-status-badge is-gemini"
      : "llm-status-badge is-heuristic";

  const runPopAction = async (fn: () => Promise<boolean> | undefined) => {
    if (!fn) return;
    setBusyAction(true);
    try {
      await fn();
    } finally {
      setBusyAction(false);
    }
  };

  return (
    <header
      className={`control-bar${isReplay ? " is-replay" : ""}`}
      role="banner"
      aria-label="Factorio Observability Command Bar"
    >
      <div className="control-group">
        <span className="brand-mark">
          <span className="brand-gear" aria-hidden="true" />
          Factorio Ops
        </span>

        <div className="mode-switch" role="group" aria-label="Dashboard mode">
          <button
            type="button"
            className={!isReplay ? "mode-live-active" : ""}
            aria-pressed={!isReplay}
            onClick={onReturnToLive}
          >
            LIVE
          </button>
          <button
            type="button"
            className={isReplay ? "mode-replay-active" : ""}
            aria-pressed={isReplay}
            onClick={onEnterReplay}
          >
            REPLAY
          </button>
        </div>

        <select
          className="run-picker mono"
          aria-label="Select run log for replay"
          value={selectedRunId}
          onChange={(e) => onSelectRun(e.target.value)}
        >
          {runs.length === 0 ? (
            <option value="">No runs logged</option>
          ) : (
            runs.map((run) => (
              <option key={run.run_id} value={run.run_id}>
                {run.active ? `● ${run.run_id}` : run.run_id}
              </option>
            ))
          )}
        </select>

        <button
          type="button"
          onClick={onRefreshRuns}
          title="Refresh recorded runs list"
          aria-label="Refresh recorded runs list"
        >
          ↻
        </button>

        {isReplay && (
          <>
            <span className="replay-readonly-tag" role="status">
              READ-ONLY REPLAY
            </span>
            <button type="button" className="btn-info" onClick={onReturnToLive}>
              Return to Live
            </button>
          </>
        )}
      </div>

      <div className="control-group">
        <span
          className={healthClassName(connectionHealth.state)}
          title={connectionHealth.detail}
          role="status"
          aria-live="polite"
        >
          <span className="health-dot" aria-hidden="true" />
          {connectionHealth.state}
          {connectionHealth.state === "STALE" && connectionHealth.staleSeconds
            ? ` (${connectionHealth.staleSeconds}s)`
            : ""}
          {connectionHealth.state === "BRIDGE DISCONNECTED" && reconnectAttempt > 0
            ? ` #${reconnectAttempt}`
            : ""}
        </span>

        {(connectionHealth.state === "BRIDGE DISCONNECTED" ||
          connectionHealth.state === "FACTORIO OFFLINE") && (
          <button type="button" onClick={onRetryConnection}>
            Retry
          </button>
        )}

        <div className="readout-strip mono" aria-label="Simulation telemetry readout">
          <span className="readout-item">
            <span className="readout-label">Tick</span>
            <span className="readout-value">{tick.toLocaleString()}</span>
          </span>
          <span className="readout-item">
            <span className="readout-label">UPS</span>
            <span className="readout-value">{ups.toFixed(1)}</span>
          </span>
          <span className="readout-item">
            <span className="readout-label">Research</span>
            <span className="readout-value">{researchText}</span>
          </span>
        </div>
      </div>

      <div className="control-group" style={{ position: "relative" }}>
        <button
          type="button"
          className={`mission-pill${popoverOpen ? " btn-active" : ""}`}
          aria-expanded={popoverOpen}
          aria-label="Open Swarm Mission & Command Popover"
          title={`Mission: ${resolvedGoal} (${llmStatusLabel})`}
          onClick={() => setPopoverOpen(!popoverOpen)}
        >
          <span className={llmBadgeClass}>{llmStatusLabel}</span>
          <span className="mission-pill-goal">{resolvedGoal}</span>
          <span aria-hidden="true">{popoverOpen ? "▴" : "▾"}</span>
        </button>

        {popoverOpen && (
          <div
            className="mission-popover"
            role="dialog"
            aria-label="Swarm Command Popover"
          >
            <div className="mission-popover-head">
              <strong>Swarm Mission &amp; Controls</strong>
              <button
                type="button"
                className="chevron-btn"
                onClick={() => setPopoverOpen(false)}
                aria-label="Close Swarm Command Popover"
              >
                ✕
              </button>
            </div>

            {isReplay && (
              <div className="mission-readonly-note">
                Read-only Replay mode — live swarm commands are disabled.
              </div>
            )}

            <div className="mission-section">
              <label className="meta-cell-label" htmlFor="popover-goal-input">
                Active Goal (v{swarmControl?.goal_version ?? 1})
              </label>
              <div className="mission-inline-row">
                <input
                  id="popover-goal-input"
                  type="text"
                  className="filter-input"
                  style={{ flex: 1, width: "auto" }}
                  value={goalDraft}
                  disabled={!liveMutationsAllowed || busyAction}
                  onChange={(e) => setGoalDraft(e.target.value)}
                />
                <button
                  type="button"
                  className="btn-accent"
                  disabled={
                    !liveMutationsAllowed || busyAction || goalDraft.trim().length === 0
                  }
                  title={disabledReason || "Apply live goal update"}
                  onClick={() =>
                    void runPopAction(() => onUpdateGoal?.(goalDraft.trim()))
                  }
                >
                  Apply
                </button>
              </div>
              <div className="mission-chips-row">
                {PRESET_GOALS.map((item) => (
                  <button
                    key={item.preset}
                    type="button"
                    className={`preset-chip${
                      swarmControl?.preset === item.preset ? " is-active" : ""
                    }`}
                    disabled={!liveMutationsAllowed || busyAction}
                    title={disabledReason || item.goal}
                    onClick={() => {
                      setGoalDraft(item.goal);
                      void runPopAction(() => onUpdateGoal?.(item.goal, item.preset));
                    }}
                  >
                    {item.label}
                  </button>
                ))}
              </div>
            </div>

            <div className="mission-section">
              <div className="meta-cell-label">Policy Mode &amp; LLM Circuit Breaker</div>
              <div className="mission-inline-row">
                <div className="window-pills" role="group" aria-label="Policy mode">
                  <button
                    type="button"
                    className={policyMode === "gemini" ? "is-active" : ""}
                    disabled={!liveMutationsAllowed || busyAction}
                    title={disabledReason || "Use Gemini LLM policy"}
                    onClick={() =>
                      void runPopAction(() =>
                        onUpdateSwarmControl?.({ policy_mode: "gemini", llm_frozen: false }),
                      )
                    }
                  >
                    Gemini
                  </button>
                  <button
                    type="button"
                    className={policyMode === "heuristic" ? "is-active" : ""}
                    disabled={!liveMutationsAllowed || busyAction}
                    title={disabledReason || "Use deterministic Heuristic policy"}
                    onClick={() =>
                      void runPopAction(() =>
                        onUpdateSwarmControl?.({ policy_mode: "heuristic" }),
                      )
                    }
                  >
                    Heuristic
                  </button>
                </div>

                <button
                  type="button"
                  className={llmFrozen ? "btn-accent" : "btn-danger"}
                  disabled={!liveMutationsAllowed || busyAction}
                  title={
                    disabledReason ||
                    (llmFrozen
                      ? "Unfreeze LLM calls"
                      : "Circuit breaker: freeze LLM calls and fall back to heuristic")
                  }
                  onClick={() =>
                    void runPopAction(() =>
                      onUpdateSwarmControl?.({
                        llm_frozen: !llmFrozen,
                        policy_mode: !llmFrozen ? "heuristic" : policyMode,
                      }),
                    )
                  }
                >
                  {llmFrozen ? "Unfreeze LLM" : "Freeze LLM → Heuristic Fallback"}
                </button>
              </div>
            </div>

            <div className="mission-section">
              <div className="meta-cell-label">Coordinator &amp; Checkpoint</div>
              <div className="mission-inline-row">
                <button
                  type="button"
                  className="btn-info"
                  disabled={!liveMutationsAllowed || busyAction}
                  title={disabledReason || "Enqueue force_replan command"}
                  onClick={() => void runPopAction(() => onForceReplan?.())}
                >
                  Force Replan
                </button>
                <input
                  type="text"
                  className="filter-input mono"
                  style={{ flex: 1, width: "auto" }}
                  aria-label="Checkpoint name"
                  value={checkpointDraft}
                  disabled={!liveMutationsAllowed || busyAction}
                  onChange={(e) => setCheckpointDraft(e.target.value)}
                />
                <button
                  type="button"
                  disabled={
                    !liveMutationsAllowed ||
                    busyAction ||
                    !/^[A-Za-z0-9_-]{1,48}$/.test(checkpointDraft.trim())
                  }
                  title={disabledReason || "Save Factorio server checkpoint"}
                  onClick={() =>
                    void runPopAction(() => onSaveCheckpoint?.(checkpointDraft.trim()))
                  }
                >
                  Save Checkpoint
                </button>
              </div>
            </div>

            <div className="mission-section">
              <div className="meta-cell-label">Crisis Drills (Sandboxed)</div>
              <div className="mission-chips-row">
                <button
                  type="button"
                  className="btn-danger"
                  disabled={!liveMutationsAllowed || busyAction}
                  title={disabledReason || "Trigger power_outage drill"}
                  onClick={() => void runPopAction(() => onTriggerDrill?.("power_outage"))}
                >
                  Power Outage
                </button>
                <button
                  type="button"
                  className="btn-danger"
                  disabled={!liveMutationsAllowed || busyAction}
                  title={disabledReason || "Trigger furnace_loss drill"}
                  onClick={() => void runPopAction(() => onTriggerDrill?.("furnace_loss"))}
                >
                  Furnace Loss
                </button>
                <button
                  type="button"
                  className="btn-danger"
                  disabled={!liveMutationsAllowed || busyAction}
                  title={disabledReason || "Trigger defense_drill biter wave"}
                  onClick={() => void runPopAction(() => onTriggerDrill?.("defense_drill"))}
                >
                  Biter Defense Drill
                </button>
              </div>
            </div>
          </div>
        )}

        <button
          type="button"
          className="btn-danger"
          disabled={!liveMutationsAllowed || agentCount === 0 || allPaused}
          title={disabledReason || "Pause all active agents"}
          onClick={onPauseAll}
        >
          Pause All
        </button>
        <button
          type="button"
          className="btn-accent"
          disabled={!liveMutationsAllowed || agentCount === 0 || !anyPaused}
          title={disabledReason || "Resume all paused agents"}
          onClick={onResumeAll}
        >
          Resume All
        </button>
        <button
          type="button"
          className={overlayEnabled ? "btn-active" : ""}
          aria-pressed={overlayEnabled}
          disabled={!liveMutationsAllowed}
          title={
            disabledReason ||
            `Toggle in-game LuaRendering world overlay (currently ${overlayEnabled ? "ON" : "OFF"})`
          }
          onClick={() => onToggleOverlay(!overlayEnabled)}
        >
          Overlay: {overlayEnabled ? "ON" : "OFF"}
        </button>
        {onOpenShortcuts && (
          <button
            type="button"
            className="mono"
            title="Keyboard shortcuts (?)"
            aria-label="Show keyboard shortcuts"
            onClick={onOpenShortcuts}
          >
            ?
          </button>
        )}
      </div>
    </header>
  );
}
