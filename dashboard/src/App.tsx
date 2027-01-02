import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { AgentRoster } from "./components/AgentRoster";
import { AnomalyStrip } from "./components/AnomalyStrip";
import { BotCommsFeed, extractCommsFeedItems } from "./components/BotCommsFeed";
import { ControlBar } from "./components/ControlBar";
import { DagGraphView } from "./components/DagGraphView";
import { LiveMapCanvas } from "./components/LiveMapCanvas";
import {
  MissionControlModal,
  deriveEffectiveModeDisplay,
} from "./components/MissionControlModal";
import { TelemetryCharts } from "./components/TelemetryCharts";
import { useEventStream } from "./hooks/useEventStream";
import { isTypingTarget } from "./lib/replay";
import type {
  AnalyticsTab,
  AnomalyItem,
  CommEventFlash,
  Position,
  RightRailTab,
  WorkspaceMode,
} from "./types/events";

type CompactPane = "map" | "roster";

const TAB_BY_KEY: Record<string, AnalyticsTab> = {
  "1": "telemetry",
  "2": "comparison",
  "3": "blocked",
  "4": "logs",
};

export function App() {
  const stream = useEventStream();
  const [selectedAgentId, setSelectedAgentId] = useState<string | null>(null);
  const [selectedDagNodeId, setSelectedDagNodeId] = useState<string | null>(null);
  const [compactPane, setCompactPane] = useState<CompactPane>("map");
  const [workspaceMode, setWorkspaceMode] = useState<WorkspaceMode>("map");
  const [rightRailTab, setRightRailTab] = useState<RightRailTab>("roster");
  const [activeTab, setActiveTab] = useState<AnalyticsTab>("telemetry");
  const [dockHeightPx, setDockHeightPx] = useState<number>(244);
  const [dockExpanded, setDockExpanded] = useState<boolean>(false);
  const [fitSignal, setFitSignal] = useState(0);
  const [centerTarget, setCenterTarget] = useState<{ x: number; y: number; seq: number } | null>(
    null,
  );
  const [focusedComm, setFocusedComm] = useState<CommEventFlash | null>(null);
  const [missionModalOpen, setMissionModalOpen] = useState(false);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);

  // Unread comms badge tracking when viewing Roster
  const [lastReadCommSeq, setLastReadCommSeq] = useState<number>(0);

  const logSearchRef = useRef<HTMLInputElement | null>(null);
  const resizeDragRef = useRef<{ active: boolean; startY: number; startHeight: number }>({
    active: false,
    startY: 0,
    startHeight: 244,
  });

  const {
    mode,
    enterReplay,
    seekToSeq,
    setReplayPlaying,
    stepPrevEvent,
    stepNextEvent,
  } = stream;

  const snapshot = stream.state.snapshot;
  const dagSnapshot = stream.state.dagSnapshot;
  const agents = snapshot?.agents ?? [];
  const anyPaused = agents.some((a) => a.paused);
  const allPaused = agents.length > 0 && agents.every((a) => a.paused);
  const overlayEnabled = snapshot?.overlay_enabled ?? stream.health?.overlay_enabled ?? true;

  const commsFeedItems = useMemo(
    () => extractCommsFeedItems(stream.state.eventsUpToCursor, agents),
    [agents, stream.state.eventsUpToCursor],
  );
  const latestCommSeq =
    commsFeedItems.length > 0 ? commsFeedItems[commsFeedItems.length - 1].seq : 0;

  useEffect(() => {
    if (rightRailTab === "comms") {
      setLastReadCommSeq(latestCommSeq);
    }
  }, [latestCommSeq, rightRailTab]);

  // Reset unread watermark on run/mode switch
  useEffect(() => {
    setLastReadCommSeq(0);
    setFocusedComm(null);
  }, [mode, stream.activeRunId]);

  const unreadCommsCount = useMemo(() => {
    if (rightRailTab === "comms") return 0;
    return commsFeedItems.filter((item) => item.seq > lastReadCommSeq).length;
  }, [commsFeedItems, lastReadCommSeq, rightRailTab]);

  const stuckAgentIds = useMemo(() => {
    const set = new Set<string>();
    for (const item of stream.blockedItems) {
      if (item.category === "AGENT_STUCK" && item.agentId) {
        set.add(item.agentId);
      }
    }
    return set;
  }, [stream.blockedItems]);

  // Clear focused comm highlight after 5s
  useEffect(() => {
    if (!focusedComm) return;
    const t = window.setTimeout(() => setFocusedComm(null), 5000);
    return () => window.clearTimeout(t);
  }, [focusedComm]);

  // Dock vertical drag-resize listeners
  useEffect(() => {
    const onMove = (e: MouseEvent) => {
      if (!resizeDragRef.current.active) return;
      const dy = resizeDragRef.current.startY - e.clientY;
      const next = Math.max(170, Math.min(480, resizeDragRef.current.startHeight + dy));
      setDockHeightPx(next);
      setDockExpanded(next >= 340);
    };
    const onUp = () => {
      resizeDragRef.current.active = false;
    };
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
    return () => {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
  }, []);

  const handleToggleDockExpanded = useCallback(() => {
    setDockExpanded((prev) => {
      const next = !prev;
      setDockHeightPx(next ? 380 : 244);
      return next;
    });
  }, []);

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
        setRightRailTab("roster");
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

  const handleFocusMap = useCallback(
    (pos: Position, agentId?: string | null) => {
      if (workspaceMode === "dag") {
        setWorkspaceMode("split");
      }
      setCompactPane("map");
      if (agentId) {
        setSelectedAgentId(agentId);
      }
      handleCenterOnPosition(pos);
    },
    [handleCenterOnPosition, workspaceMode],
  );

  const handleFocusCommOnMap = useCallback(
    (comm: CommEventFlash) => {
      setFocusedComm(comm);
      const from = comm.fromPosition;
      const to = comm.toPosition;
      const mid =
        from && to
          ? { x: (from.x + to.x) / 2, y: (from.y + to.y) / 2 }
          : (from ?? to ?? { x: 0, y: 0 });
      handleFocusMap(mid, comm.fromAgentId !== "operator" ? comm.fromAgentId : comm.toAgentId);
    },
    [handleFocusMap],
  );

  const handleInspectNode = useCallback((nodeId: string) => {
    setSelectedDagNodeId(nodeId);
    setWorkspaceMode((prev) => (prev === "map" ? "dag" : prev));
  }, []);

  // Input-gated global keyboard shortcuts (?, 1-4 tabs, / log search, Space, Arrows, f, Esc)
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.metaKey || event.ctrlKey || event.altKey) {
        return;
      }

      if (event.key === "Escape") {
        if (event.defaultPrevented) {
          return;
        }
        if (shortcutsOpen) {
          setShortcutsOpen(false);
          return;
        }
        if (missionModalOpen) {
          setMissionModalOpen(false);
          return;
        }
        if (document.activeElement instanceof HTMLElement) {
          document.activeElement.blur();
        }
        setSelectedAgentId(null);
        setSelectedDagNodeId(null);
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
    missionModalOpen,
    mode,
    setReplayPlaying,
    shortcutsOpen,
    stepNextEvent,
    stepPrevEvent,
  ]);

  // Honest Mission Context Strip values (NEVER fake "Smelting / Freeplay" when empty!)
  const honestGoal =
    (mode === "live" ? stream.swarmControl?.goal : "") ||
    dagSnapshot?.goal ||
    stream.runMetadata?.goal ||
    "";
  const activePreset =
    (mode === "live" ? stream.swarmControl?.preset : "") ||
    dagSnapshot?.preset ||
    "";
  const effectiveMode = deriveEffectiveModeDisplay(
    mode === "live" ? stream.swarmControl : null,
    stream.llmSummary,
    dagSnapshot?.mode || stream.runMetadata?.mode || null,
  );
  const activeMapSeed =
    snapshot?.map_seed ??
    dagSnapshot?.map_seed ??
    (mode === "live" ? stream.health?.map_seed : null) ??
    null;
  const runnerStatus = (
    (mode === "live" ? stream.swarmRunner?.state : null) ??
    (mode === "live" ? stream.swarmControl?.runner_state : null) ??
    dagSnapshot?.runner_state ??
    "idle"
  ).toUpperCase();
  const totalDagNodes = dagSnapshot?.nodes.length ?? 0;
  const doneDagNodes = dagSnapshot
    ? dagSnapshot.nodes.filter((n) => n.status === "DONE").length
    : 0;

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
        onOpenMissionControl={() => setMissionModalOpen(true)}
        missionModalOpen={missionModalOpen}
        onOpenShortcuts={() => setShortcutsOpen((v) => !v)}
      />

      {/* Always-Visible Compact Mission Context Strip + Top-Level Workspace Mode Switcher */}
      <section className="mission-strip" aria-label="Mission Context Strip">
        <div
          className="workspace-mode-switch"
          role="group"
          aria-label="Primary workspace view"
        >
          {(
            [
              ["map", "2D Map"],
              ["dag", "DAG Graph"],
              ["split", "Split"],
            ] as const
          ).map(([key, label]) => (
            <button
              key={key}
              type="button"
              className={workspaceMode === key ? "is-active" : ""}
              aria-pressed={workspaceMode === key}
              onClick={() => setWorkspaceMode(key)}
            >
              {label}
            </button>
          ))}
        </div>

        <div className="mission-strip-meta">
          {activePreset && <span className="badge badge-role mono">{activePreset}</span>}
          <span className={effectiveMode.badgeClass}>{effectiveMode.label}</span>
          <span
            className={`mission-strip-goal${honestGoal ? "" : " is-empty"}`}
            title={honestGoal || "No active mission goal set"}
          >
            {honestGoal || "No active mission goal set"}
          </span>
        </div>

        <div className="mission-strip-stats mono">
          <span className="mission-stat-chip">
            Seed: <strong>{activeMapSeed !== null ? activeMapSeed : "—"}</strong>
          </span>
          <span
            className={`badge ${
              runnerStatus === "RUNNING"
                ? "badge-state-active"
                : runnerStatus === "FAILED"
                  ? "badge-dir-failed"
                  : runnerStatus === "COMPLETED"
                    ? "badge-role"
                    : "badge-state-idle"
            }`}
          >
            {runnerStatus}
          </span>
          <span className="mission-stat-chip" aria-label="Milestone completion progress">
            <strong>
              {doneDagNodes}/{totalDagNodes} DONE
            </strong>
          </span>
        </div>
      </section>

      <AnomalyStrip
        anomalies={stream.anomalies}
        blockedCount={stream.blockedItems.length}
        mode={stream.mode}
        onJump={handleJumpAnomaly}
        onFocusBlockedQueue={() => {
          setActiveTab("blocked");
          setCompactPane("map");
        }}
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
          Workspace &amp; Telemetry
        </button>
        <button
          type="button"
          className={compactPane === "roster" ? "btn-active" : ""}
          onClick={() => setCompactPane("roster")}
        >
          Roster &amp; Comms ({agents.length})
        </button>
      </nav>

      <main className={`workspace compact-view-${compactPane}`}>
        <div
          className="workspace-left"
          style={{
            gridTemplateRows: `minmax(240px, 1fr) 5px ${dockHeightPx}px`,
          }}
        >
          {/* Dedicated Top-Level Stage: 2D Map | DAG Graph | Split */}
          <div className={`primary-stage mode-${workspaceMode}`}>
            {(workspaceMode === "map" || workspaceMode === "split") && (
              <LiveMapCanvas
                mode={stream.mode}
                agents={agents}
                landmarks={snapshot?.landmarks ?? []}
                reservations={stream.state.reservations}
                activeComms={stream.state.activeComms}
                focusedComm={focusedComm}
                trails={stream.state.trails}
                selectedAgentId={selectedAgentId}
                onSelectAgent={(id) => {
                  setSelectedAgentId(id);
                  if (id) setRightRailTab("roster");
                }}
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
            )}

            {(workspaceMode === "dag" || workspaceMode === "split") && (
              <DagGraphView
                mode={stream.mode}
                dagSnapshot={dagSnapshot}
                agents={agents}
                selectedAgentId={selectedAgentId}
                selectedNodeId={selectedDagNodeId}
                onSelectNode={setSelectedDagNodeId}
                onSelectAgent={(id) => {
                  setSelectedAgentId(id);
                  setRightRailTab("roster");
                }}
                onFocusMap={handleFocusMap}
                liveMutationsAllowed={stream.liveMutationsAllowed}
                onRetryNode={stream.onRetryDagNode}
                onForceReplan={stream.onForceReplan}
                onResetBot={stream.onResetBot}
                onSendDirective={stream.onSendDirective}
              />
            )}
          </div>

          {/* Drag-Resize Handle for Bottom Analytics Dock */}
          <div
            className="dock-resize-handle"
            role="separator"
            aria-orientation="horizontal"
            aria-label="Resize Analytics Dock"
            onMouseDown={(e) => {
              e.preventDefault();
              resizeDragRef.current = {
                active: true,
                startY: e.clientY,
                startHeight: dockHeightPx,
              };
            }}
          />

          <TelemetryCharts
            mode={stream.mode}
            runKey={stream.activeRunId}
            series={stream.state.series}
            power={snapshot?.power ?? null}
            agents={agents}
            agentTree={stream.state.agentTree}
            reservations={stream.state.reservations}
            activityByAgent={stream.state.activityByAgent}
            dagSnapshot={dagSnapshot}
            blockedItems={stream.blockedItems}
            events={stream.state.eventsUpToCursor}
            llmSummary={stream.llmSummary}
            liveMutationsAllowed={stream.liveMutationsAllowed}
            onRetryNode={stream.onRetryDagNode}
            onCancelTask={stream.onCancelAgentTask}
            onResetBot={stream.onResetBot}
            onResumeAgent={stream.onResumeAgent}
            onSwitchToHeuristic={() =>
              stream.onUpdateSwarmControl({ policy_mode: "heuristic", llm_frozen: false })
            }
            onForceReplan={stream.onForceReplan}
            onSendDirective={stream.onSendDirective}
            onFocusMap={handleFocusMap}
            onInspectNode={handleInspectNode}
            onSeekSeq={stream.seekToSeq}
            logSearchRef={logSearchRef}
            activeTab={activeTab}
            onTabChange={setActiveTab}
            dockExpanded={dockExpanded}
            onToggleDockExpanded={handleToggleDockExpanded}
            selectedAgentId={selectedAgentId}
            onSelectAgent={(id) => {
              setSelectedAgentId(id);
              setRightRailTab("roster");
            }}
          />
        </div>

        {/* Dedicated Right Rail: Roster | Comms Tab Switcher */}
        <aside className="workspace-right" aria-label="Agent Roster and Bot Comms">
          <div className="right-rail-tabs" role="tablist" aria-label="Right rail views">
            <button
              type="button"
              role="tab"
              aria-selected={rightRailTab === "roster"}
              className={`right-rail-tab-btn${rightRailTab === "roster" ? " is-active" : ""}`}
              onClick={() => setRightRailTab("roster")}
            >
              Roster ({agents.length})
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={rightRailTab === "comms"}
              className={`right-rail-tab-btn${rightRailTab === "comms" ? " is-active" : ""}`}
              onClick={() => {
                setRightRailTab("comms");
                setLastReadCommSeq(latestCommSeq);
              }}
            >
              Comms
              {unreadCommsCount > 0 && (
                <span className="unread-badge mono" aria-label={`${unreadCommsCount} unread comms`}>
                  {unreadCommsCount}
                </span>
              )}
            </button>
          </div>

          {rightRailTab === "roster" ? (
            <AgentRoster
              embedded
              mode={stream.mode}
              agentTree={stream.state.agentTree}
              currentTick={stream.state.currentTick}
              selectedAgentId={selectedAgentId}
              onSelectAgent={setSelectedAgentId}
              recentEventsByAgent={stream.state.recentEventsByAgent}
              directivesByAgent={stream.state.directivesByAgent}
              latestThoughtByAgent={stream.state.latestThoughtByAgent}
              stuckAgentIds={stuckAgentIds}
              liveMutationsAllowed={stream.liveMutationsAllowed}
              onPauseAgent={stream.onPauseAgent}
              onResumeAgent={stream.onResumeAgent}
              onSendDirective={stream.onSendDirective}
              onSpawnAgent={stream.onSpawnAgent}
              onDespawnAgent={stream.onDespawnAgent}
              onCancelAgentTask={stream.onCancelAgentTask}
              onCenterOnPosition={handleCenterOnPosition}
            />
          ) : (
            <BotCommsFeed
              mode={stream.mode}
              events={stream.state.eventsUpToCursor}
              agents={agents}
              clockMs={stream.clockMs}
              liveMutationsAllowed={stream.liveMutationsAllowed}
              onSendDirective={stream.onSendDirective}
              onFocusCommOnMap={handleFocusCommOnMap}
              onSelectAgent={(id) => {
                setSelectedAgentId(id);
                setRightRailTab("roster");
              }}
              onSeekSeq={stream.seekToSeq}
            />
          )}
        </aside>
      </main>

      <MissionControlModal
        open={missionModalOpen}
        onClose={() => setMissionModalOpen(false)}
        mode={stream.mode}
        liveMutationsAllowed={stream.liveMutationsAllowed}
        activeRunId={stream.activeRunId}
        activeMapSeed={activeMapSeed}
        swarmControl={mode === "live" ? stream.swarmControl : null}
        swarmRunner={mode === "live" ? stream.swarmRunner : null}
        activeMacro={mode === "live" ? stream.activeMacro : null}
        llmSummary={stream.llmSummary}
        runMetadata={stream.runMetadata}
        dagSnapshot={dagSnapshot}
        activeGoalText={honestGoal}
        preFreezePolicyMode={stream.preFreezePolicyMode}
        onUpdateGoal={stream.onUpdateGoal}
        onUpdateSwarmControl={stream.onUpdateSwarmControl}
        onToggleFreezeLlm={stream.onToggleFreezeLlm}
        onForceReplan={stream.onForceReplan}
        onSaveCheckpoint={stream.onSaveCheckpoint}
        onTriggerDrill={stream.onTriggerDrill}
        onResetWorld={stream.onResetWorld}
        onLaunchSwarm={stream.onLaunchSwarm}
        onStopSwarm={stream.onStopSwarm}
        onStartResetAndRunMacro={stream.onStartResetAndRunMacro}
        onUpdateRunMetadata={stream.onUpdateRunMetadata}
      />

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
                <dd>Switch Analytics Dock tabs (Telemetry / Comparison / Blocked / Live Logs)</dd>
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
                <dd>Close modals, context menus, or clear selection</dd>
              </div>
            </dl>
          </div>
        </div>
      )}
    </div>
  );
}

export default App;
