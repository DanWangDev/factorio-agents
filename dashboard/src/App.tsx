import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { AgentRoster } from "./components/AgentRoster";
import { AnomalyStrip } from "./components/AnomalyStrip";
import { ControlBar } from "./components/ControlBar";
import { LiveMapCanvas } from "./components/LiveMapCanvas";
import { TelemetryCharts } from "./components/TelemetryCharts";
import { useEventStream } from "./hooks/useEventStream";
import { flattenAgentTree, isTypingTarget } from "./lib/replay";
import type { AnomalyItem } from "./types/events";

type CompactPane = "map" | "roster";

export function App() {
  const stream = useEventStream();
  const [selectedAgentId, setSelectedAgentId] = useState<string | null>(null);
  const [compactPane, setCompactPane] = useState<CompactPane>("map");
  const [fitSignal, setFitSignal] = useState(0);
  const filterInputRef = useRef<HTMLInputElement | null>(null);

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
  const flatAgents = useMemo(() => flattenAgentTree(stream.state.agentTree), [stream.state.agentTree]);
  const flatAgentsRef = useRef(flatAgents);
  flatAgentsRef.current = flatAgents;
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

  // Input-gated global keyboard shortcuts (Space, Arrows, 1-9, f, /, Esc)
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.metaKey || event.ctrlKey || event.altKey) {
        return;
      }

      if (event.key === "Escape") {
        if (document.activeElement instanceof HTMLElement) {
          document.activeElement.blur();
        }
        setSelectedAgentId(null);
        return;
      }

      if (isTypingTarget(event.target)) {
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
        filterInputRef.current?.focus();
        return;
      }
      if (event.key >= "1" && event.key <= "9") {
        const idx = Number(event.key) - 1;
        const currentAgents = flatAgentsRef.current;
        if (idx < currentAgents.length) {
          event.preventDefault();
          setSelectedAgentId(currentAgents[idx].id);
        }
      }
    };

    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [mode, setReplayPlaying, stepNextEvent, stepPrevEvent]);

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
            trails={stream.state.trails}
            selectedAgentId={selectedAgentId}
            onSelectAgent={setSelectedAgentId}
            fitSignal={fitSignal}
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
            series={stream.state.series}
            power={snapshot?.power ?? null}
            agents={agents}
            agentTree={stream.state.agentTree}
            reservations={stream.state.reservations}
            activityByAgent={stream.state.activityByAgent}
            dagSnapshot={stream.state.dagSnapshot}
            selectedAgentId={selectedAgentId}
            onSelectAgent={setSelectedAgentId}
          />
        </div>

        <AgentRoster
          mode={stream.mode}
          agentTree={stream.state.agentTree}
          selectedAgentId={selectedAgentId}
          onSelectAgent={setSelectedAgentId}
          recentEventsByAgent={stream.state.recentEventsByAgent}
          directivesByAgent={stream.state.directivesByAgent}
          latestThoughtByAgent={stream.state.latestThoughtByAgent}
          liveMutationsAllowed={stream.liveMutationsAllowed}
          onPauseAgent={stream.onPauseAgent}
          onResumeAgent={stream.onResumeAgent}
          onSendDirective={stream.onSendDirective}
        />
      </main>
    </div>
  );
}

export default App;
