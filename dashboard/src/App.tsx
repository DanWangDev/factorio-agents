import { useCallback, useEffect, useRef, useState } from "react";
import { AgentRoster } from "./components/AgentRoster";
import { AnomalyStrip } from "./components/AnomalyStrip";
import { ControlBar } from "./components/ControlBar";
import { LiveMapCanvas } from "./components/LiveMapCanvas";
import { TelemetryCharts } from "./components/TelemetryCharts";
import { useEventStream } from "./hooks/useEventStream";
import { isTypingTarget } from "./lib/replay";
import type { AnalyticsTab, AnomalyItem, Position } from "./types/events";

type CompactPane = "map" | "roster";

const TAB_BY_KEY: Record<string, AnalyticsTab> = {
  "1": "telemetry",
  "2": "comparison",
  "3": "dag",
  "4": "logs",
};

export function App() {
  const stream = useEventStream();
  const [selectedAgentId, setSelectedAgentId] = useState<string | null>(null);
  const [compactPane, setCompactPane] = useState<CompactPane>("map");
  const [activeTab, setActiveTab] = useState<AnalyticsTab>("telemetry");
  const [fitSignal, setFitSignal] = useState(0);
  const [centerTarget, setCenterTarget] = useState<{ x: number; y: number; seq: number } | null>(
    null,
  );
  const [missionPopoverOpen, setMissionPopoverOpen] = useState(false);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);

  const filterInputRef = useRef<HTMLInputElement | null>(null);
  const logSearchRef = useRef<HTMLInputElement | null>(null);

  const {
    mode,
    enterReplay,
    seekToSeq,
    setReplayPlaying,
    stepPrevEvent,
    stepNextEvent,
  } = stream;

  const snapshot = stream.state.snapshot;
  const agents = snapshot?.agents ?? [];
  const anyPaused = agents.some((a) => a.paused);
  const allPaused = agents.length > 0 && agents.every((a) => a.paused);
  const overlayEnabled = snapshot?.overlay_enabled ?? stream.health?.overlay_enabled ?? true;

  const handleSelectRun = useCallback(
    (runId: string) => {
      if (!runId) return;
      void enterReplay(runId);
    },
    [enterReplay],
  );

  const handleJumpAnomaly = useCallback(
    (anomaly: AnomalyItem) => {
      if (anomaly.agentId) {
        setSelectedAgentId(anomaly.agentId);
      }
      if (mode === "replay" && anomaly.seq !== null) {
        seekToSeq(anomaly.seq);
      }
    },
    [mode, seekToSeq],
  );

  const handleCenterOnPosition = useCallback((pos: Position) => {
    setCenterTarget((prev) => ({
      x: pos.x,
      y: pos.y,
      seq: (prev?.seq ?? 0) + 1,
    }));
  }, []);

  // Input-gated global keyboard shortcuts (?, 1-4 tabs, / log search, Space, Arrows, f, Esc)
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.metaKey || event.ctrlKey || event.altKey) {
        return;
      }

      if (event.key === "Escape") {
        if (shortcutsOpen) {
          setShortcutsOpen(false);
          return;
        }
        if (missionPopoverOpen) {
          setMissionPopoverOpen(false);
          return;
        }
        if (document.activeElement instanceof HTMLElement) {
          document.activeElement.blur();
        }
        setSelectedAgentId(null);
        return;
      }

      if (isTypingTarget(event.target)) {
        return;
      }

      if (event.key === "?") {
        event.preventDefault();
        setShortcutsOpen((v) => !v);
        return;
      }

      if (event.key in TAB_BY_KEY) {
        event.preventDefault();
        setActiveTab(TAB_BY_KEY[event.key]);
        return;
      }

      if (event.key === " " && mode === "replay") {
        if (
          event.defaultPrevented ||
          (event.target as HTMLElement | null)?.closest?.("button, a, summary, tr[tabindex]")
        ) {
          return;
        }
        event.preventDefault();
        setReplayPlaying((p) => !p);
        return;
      }
      if (event.key === "ArrowLeft" && mode === "replay") {
        event.preventDefault();
        stepPrevEvent();
        return;
      }
      if (event.key === "ArrowRight" && mode === "replay") {
        event.preventDefault();
        stepNextEvent();
        return;
      }
      if (event.key === "f" || event.key === "F") {
        event.preventDefault();
        setFitSignal((n) => n + 1);
        return;
      }
      if (event.key === "/") {
        event.preventDefault();
        if (activeTab === "logs") {
          logSearchRef.current?.focus();
        } else {
          setActiveTab("logs");
          window.setTimeout(() => logSearchRef.current?.focus(), 0);
        }
      }
    };

    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [
    activeTab,
    missionPopoverOpen,
    mode,
    setReplayPlaying,
    shortcutsOpen,
    stepNextEvent,
    stepPrevEvent,
  ]);

  return (
    <div className="app-shell">
      <ControlBar
        mode={stream.mode}
        runs={stream.runs}
        selectedRunId={stream.selectedRunId}
        onSelectRun={handleSelectRun}
        onRefreshRuns={() => void stream.refreshRuns()}
        onEnterReplay={() => void stream.enterReplay()}
        onReturnToLive={stream.returnToLive}
        connectionHealth={stream.connectionHealth}
        reconnectAttempt={stream.reconnectAttempt}
        onRetryConnection={stream.retryConnection}
        tick={stream.state.currentTick}
        ups={snapshot?.ups ?? 0}
        research={snapshot?.research ?? null}
        overlayEnabled={overlayEnabled}
        agentCount={agents.length}
        anyPaused={anyPaused}
        allPaused={allPaused}
        liveMutationsAllowed={stream.liveMutationsAllowed}
        onPauseAll={() => void stream.onPauseAll()}
        onResumeAll={() => void stream.onResumeAll()}
        onToggleOverlay={(next) => void stream.onToggleOverlay(next)}
        swarmControl={stream.swarmControl}
        activeGoalText={stream.state.dagSnapshot?.goal ?? ""}
        onUpdateGoal={stream.onUpdateGoal}
        onUpdateSwarmControl={stream.onUpdateSwarmControl}
        onForceReplan={stream.onForceReplan}
        onSaveCheckpoint={stream.onSaveCheckpoint}
        onTriggerDrill={stream.onTriggerDrill}
        onOpenShortcuts={() => setShortcutsOpen((v) => !v)}
        missionPopoverOpen={missionPopoverOpen}
        onToggleMissionPopover={setMissionPopoverOpen}
      />

      <AnomalyStrip
        anomalies={stream.anomalies}
        mode={stream.mode}
        onJump={handleJumpAnomaly}
      />

      {stream.actionError && (
        <div className="action-banner" role="alert">
          <span>{stream.actionError}</span>
          <button type="button" onClick={stream.clearActionError}>
            Dismiss
          </button>
        </div>
      )}

      <nav className="compact-nav" aria-label="Compact layout switcher">
        <button
          type="button"
          className={compactPane === "map" ? "btn-active" : ""}
          onClick={() => setCompactPane("map")}
        >
          Map &amp; Telemetry
        </button>
        <button
          type="button"
          className={compactPane === "roster" ? "btn-active" : ""}
          onClick={() => setCompactPane("roster")}
        >
          Agent Roster ({agents.length})
        </button>
      </nav>

      <main className={`workspace compact-view-${compactPane}`}>
        <div className="workspace-left">
          <LiveMapCanvas
            mode={stream.mode}
            agents={agents}
            landmarks={snapshot?.landmarks ?? []}
            reservations={stream.state.reservations}
            activeComms={stream.state.activeComms}
            trails={stream.state.trails}
            selectedAgentId={selectedAgentId}
            onSelectAgent={setSelectedAgentId}
            fitSignal={fitSignal}
            centerTarget={centerTarget}
            liveMutationsAllowed={stream.liveMutationsAllowed}
            onMoveAgentTo={stream.onMoveAgentTo}
            onSendDirective={stream.onSendDirective}
            onReserveZone={stream.onReserveZone}
            replayIndex={stream.replayIndex}
            replayCursorIndex={stream.replayCursorIndex}
            replayTotalEvents={stream.replayTotalEvents}
            replayPlaying={stream.replayPlaying}
            replaySpeed={stream.replaySpeed}
            replayLoading={stream.replayLoading}
            replayError={stream.replayError}
            replayStride={stream.replayStride}
            currentTick={stream.state.currentTick}
            currentSeq={stream.state.currentSeq}
            markers={stream.state.markers}
            onSeekIndex={(idx) => {
              stream.setReplayPlaying(false);
              stream.setReplayCursorIndex(idx);
            }}
            onSeekSeq={stream.seekToSeq}
            onTogglePlay={() => stream.setReplayPlaying((p) => !p)}
            onChangeSpeed={stream.setReplaySpeed}
            onChangeStride={stream.setReplayStride}
            onPrevEvent={stream.stepPrevEvent}
            onNextEvent={stream.stepNextEvent}
          />

          <TelemetryCharts
            ref={filterInputRef}
            mode={stream.mode}
            series={stream.state.series}
            power={snapshot?.power ?? null}
            agents={agents}
            agentTree={stream.state.agentTree}
            reservations={stream.state.reservations}
            activityByAgent={stream.state.activityByAgent}
            dagSnapshot={stream.state.dagSnapshot}
            events={stream.state.eventsUpToCursor}
            llmSummary={stream.llmSummary}
            swarmControl={stream.swarmControl}
            liveMutationsAllowed={stream.liveMutationsAllowed}
            onUpdateGoal={stream.onUpdateGoal}
            onUpdateSwarmControl={stream.onUpdateSwarmControl}
            onForceReplan={stream.onForceReplan}
            onSaveCheckpoint={stream.onSaveCheckpoint}
            onTriggerDrill={stream.onTriggerDrill}
            onSeekSeq={stream.seekToSeq}
            logSearchRef={logSearchRef}
            activeTab={activeTab}
            onTabChange={setActiveTab}
            selectedAgentId={selectedAgentId}
            onSelectAgent={setSelectedAgentId}
          />
        </div>

        <AgentRoster
          mode={stream.mode}
          agentTree={stream.state.agentTree}
          currentTick={stream.state.currentTick}
          selectedAgentId={selectedAgentId}
          onSelectAgent={setSelectedAgentId}
          recentEventsByAgent={stream.state.recentEventsByAgent}
          directivesByAgent={stream.state.directivesByAgent}
          latestThoughtByAgent={stream.state.latestThoughtByAgent}
          liveMutationsAllowed={stream.liveMutationsAllowed}
          onPauseAgent={stream.onPauseAgent}
          onResumeAgent={stream.onResumeAgent}
          onSendDirective={stream.onSendDirective}
          onSpawnAgent={stream.onSpawnAgent}
          onDespawnAgent={stream.onDespawnAgent}
          onCancelAgentTask={stream.onCancelAgentTask}
          onCenterOnPosition={handleCenterOnPosition}
        />
      </main>

      {shortcutsOpen && (
        <div
          className="modal-backdrop"
          role="dialog"
          aria-modal="true"
          aria-label="Keyboard Shortcuts"
          onClick={() => setShortcutsOpen(false)}
        >
          <div className="shortcuts-modal" onClick={(e) => e.stopPropagation()}>
            <div className="mission-popover-head">
              <strong>Keyboard Shortcuts</strong>
              <button
                type="button"
                className="chevron-btn"
                onClick={() => setShortcutsOpen(false)}
                aria-label="Close Keyboard Shortcuts"
              >
                ✕
              </button>
            </div>
            <dl className="shortcuts-list mono">
              <div className="shortcut-row">
                <dt>?</dt>
                <dd>Toggle this keyboard shortcuts cheat-sheet</dd>
              </div>
              <div className="shortcut-row">
                <dt>1 – 4</dt>
                <dd>Switch Analytics Dock tabs (Telemetry / Comparison / DAG / Live Logs)</dd>
              </div>
              <div className="shortcut-row">
                <dt>/</dt>
                <dd>Focus Live Logs search bar</dd>
              </div>
              <div className="shortcut-row">
                <dt>Space</dt>
                <dd>Play / Pause Replay scrubber</dd>
              </div>
              <div className="shortcut-row">
                <dt>← / →</dt>
                <dd>Step to previous / next discrete event in Replay</dd>
              </div>
              <div className="shortcut-row">
                <dt>f</dt>
                <dd>Fit map camera to all agents and landmarks</dd>
              </div>
              <div className="shortcut-row">
                <dt>Right-click / Shift+Click</dt>
                <dd>Open tile direct-control context menu on 2D map</dd>
              </div>
              <div className="shortcut-row">
                <dt>Esc</dt>
                <dd>Close modals, popovers, context menus, or clear selection</dd>
              </div>
            </dl>
          </div>
        </div>
      )}
    </div>
  );
}

export default App;
