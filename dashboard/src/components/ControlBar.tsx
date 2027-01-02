import type {
  ConnectionHealthInfo,
  DashboardMode,
  ResearchStats,
  RunSummary,
} from "../types/events";
export { PRESET_GOALS } from "./MissionControlModal";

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
  onOpenMissionControl?: () => void;
  missionModalOpen?: boolean;
  onOpenShortcuts?: () => void;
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
  onOpenMissionControl,
  missionModalOpen = false,
  onOpenShortcuts,
}: ControlBarProps) {
  const isReplay = mode === "replay";
  const disabledReason = isReplay
    ? "Disabled in Replay mode (read-only)"
    : !liveMutationsAllowed
      ? "Disabled while Factorio or bridge is offline"
      : undefined;

  const researchText = research?.current_research
    ? `${research.current_research} ${Math.round(research.research_progress * 100)}%`
    : "Idle";

  const showHealthPill =
    !isReplay ||
    connectionHealth.state === "BRIDGE DISCONNECTED" ||
    connectionHealth.state === "FACTORIO OFFLINE";

  return (
    <header
      className={`control-bar${isReplay ? " is-replay" : ""}`}
      role="banner"
      aria-label="Factorio Observability Command Bar"
    >
      <div className="control-group control-group-left">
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
            <span
              className="replay-readonly-tag"
              role="status"
              title="Disabled in Replay mode (read-only)"
            >
              READ-ONLY REPLAY
            </span>
            <button type="button" className="btn-info" onClick={onReturnToLive}>
              Return to Live
            </button>
          </>
        )}
      </div>

      <div className="control-group control-group-center">
        {showHealthPill && (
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
        )}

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
          <span className="readout-item readout-research">
            <span className="readout-label">Res</span>
            <span className="readout-value">{researchText}</span>
          </span>
        </div>
      </div>

      <div className="control-group control-group-right">
        {onOpenMissionControl && (
          <button
            type="button"
            className={missionModalOpen ? "btn-active" : "btn-accent"}
            aria-haspopup="dialog"
            aria-expanded={missionModalOpen}
            onClick={onOpenMissionControl}
          >
            Mission Control
          </button>
        )}

        {/* Hide live-only mutation controls in Replay mode to prevent clutter and header overlap */}
        {!isReplay && (
          <>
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
          </>
        )}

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
