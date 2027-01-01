import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  fetchDagSnapshot,
  fetchHealth,
  fetchRunEvents,
  fetchRunIndex,
  fetchRuns,
  fetchTelemetry,
  pauseAgent,
  pauseAll,
  resumeAgent,
  resumeAll,
  sendDirective,
  toggleOverlay,
} from "../lib/api";
import {
  buildReplayTimeline,
  canMutateLiveServer,
  computeBackoffMs,
  deriveConnectionHealth,
  extractLatestDagSnapshot,
  mergeEventsBySeq,
  mergeLiveEvents,
  normalizeDagSnapshot,
  reconstructStateAtIndex,
  resolveEffectiveDagSnapshot,
} from "../lib/replay";
import type {
  ConnectionHealthInfo,
  DagSnapshot,
  DashboardMode,
  EventEnvelope,
  HealthStatus,
  RunIndex,
  RunSummary,
} from "../types/events";

const LIVE_EVENT_BUFFER_CAP = 2000;
const REPLAY_PAGE_LIMIT = 500;

function resolveWsUrl(): string {
  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  return `${protocol}//${window.location.host}/ws/events`;
}

export function useEventStream() {
  const [mode, setMode] = useState<DashboardMode>("live");
  const modeRef = useRef<DashboardMode>("live");
  modeRef.current = mode;
  const [health, setHealth] = useState<HealthStatus | null>(null);
  const [wsConnected, setWsConnected] = useState(false);
  const [reconnectAttempt, setReconnectAttempt] = useState(0);
  const [lastTelemetryAtMs, setLastTelemetryAtMs] = useState<number | null>(null);
  const [clockMs, setClockMs] = useState(() => Date.now());
  const [actionError, setActionError] = useState<string | null>(null);

  // Live state (completely isolated from replay state)
  const [liveEvents, setLiveEvents] = useState<EventEnvelope[]>([]);
  const [liveDagSnapshot, setLiveDagSnapshot] = useState<DagSnapshot | null>(null);
  const liveRunIdRef = useRef<string>("");
  const lastLiveSeqRef = useRef<number>(0);

  // Replay state (never mutated by live WebSocket messages)
  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string>("");
  const [replayEvents, setReplayEvents] = useState<EventEnvelope[]>([]);
  const [replayIndex, setReplayIndex] = useState<RunIndex | null>(null);
  const [replayCursorIndex, setReplayCursorIndex] = useState<number>(0);
  const [replayLoading, setReplayLoading] = useState(false);
  const [replayError, setReplayError] = useState<string | null>(null);
  const [replayPlaying, setReplayPlaying] = useState(false);
  const [replaySpeed, setReplaySpeed] = useState<number>(1);
  const [replayStride, setReplayStride] = useState<number>(1);
  const replayLoadTokenRef = useRef<number>(0);

  // Manual reconnect trigger counter
  const [wsGeneration, setWsGeneration] = useState(0);

  const refreshRuns = useCallback(async () => {
    try {
      const list = await fetchRuns();
      setRuns(list);
      setSelectedRunId((prev) => prev || list[0]?.run_id || "");
    } catch {
      // Keep existing run list if broker is temporarily offline
    }
  }, []);

  const hydrateLiveDag = useCallback(async () => {
    if (modeRef.current !== "live") {
      return;
    }
    try {
      const dag = await fetchDagSnapshot();
      if (modeRef.current !== "live") {
        return;
      }
      if (dag) {
        setLiveDagSnapshot(dag);
      }
    } catch {
      // Best-effort hydration; WS dag_update events also keep liveDagSnapshot current
    }
  }, []);

  const catchUpLiveRun = useCallback(async (runId: string) => {
    if (!runId || modeRef.current !== "live") {
      return;
    }
    try {
      let cursor = lastLiveSeqRef.current;
      let hasMore = true;
      let sawTelemetry = false;
      let latestDag: DagSnapshot | null = null;
      let collected: EventEnvelope[] = [];

      while (hasMore && liveRunIdRef.current === runId && modeRef.current === "live") {
        const page = await fetchRunEvents(runId, {
          afterSeq: cursor,
          limit: REPLAY_PAGE_LIMIT,
          stride: 1,
        });
        if (liveRunIdRef.current !== runId || modeRef.current !== "live") {
          return;
        }
        if (page.events.length > 0) {
          const pageDag = extractLatestDagSnapshot(page.events);
          if (pageDag) {
            latestDag = pageDag;
          }
          collected = mergeLiveEvents(collected, page.events, LIVE_EVENT_BUFFER_CAP);
          if (page.events.some((ev) => ev.kind === "telemetry")) {
            sawTelemetry = true;
          }
        }
        hasMore = page.has_more && page.next_seq > cursor;
        if (page.next_seq > cursor) {
          cursor = page.next_seq;
        }
      }

      if (liveRunIdRef.current === runId && modeRef.current === "live") {
        if (latestDag) {
          setLiveDagSnapshot(latestDag);
        }
        if (collected.length > 0) {
          lastLiveSeqRef.current = Math.max(lastLiveSeqRef.current, cursor);
          setLiveEvents((prev) => mergeLiveEvents(prev, collected, LIVE_EVENT_BUFFER_CAP));
          if (sawTelemetry) {
            setLastTelemetryAtMs(Date.now());
          }
        }
      }
    } catch {
      // Catch-up is best effort; WS stream continues delivering new frames
    }
  }, []);

  // Poll /api/health & refresh runs list periodically
  useEffect(() => {
    let active = true;
    const poll = async () => {
      try {
        const nextHealth = await fetchHealth();
        if (!active) return;
        setHealth(nextHealth);
        if (nextHealth.run_id && nextHealth.run_id !== liveRunIdRef.current) {
          liveRunIdRef.current = nextHealth.run_id;
          lastLiveSeqRef.current = 0;
          setLiveEvents([]);
          setLiveDagSnapshot(null);
          if (modeRef.current === "live") {
            await catchUpLiveRun(nextHealth.run_id);
            await hydrateLiveDag();
          }
        }
        if (nextHealth.rcon_ok && lastLiveSeqRef.current === 0 && modeRef.current === "live") {
          try {
            const snap = await fetchTelemetry(false);
            if (!active || modeRef.current !== "live") return;
            setLastTelemetryAtMs(Date.now());
            setLiveEvents((prev) => {
              if (prev.length > 0) return prev;
              return [
                {
                  seq: 0,
                  ts_ms: Date.now(),
                  tick: snap.tick,
                  kind: "telemetry",
                  agent_id: null,
                  parent_agent_id: null,
                  payload: snap as unknown as Record<string, unknown>,
                },
              ];
            });
          } catch {
            // Telemetry will arrive via WS
          }
        }
      } catch {
        if (!active) return;
        setHealth(null);
      }
    };

    void poll();
    void refreshRuns();
    const healthTimer = window.setInterval(() => void poll(), 3000);
    const clockTimer = window.setInterval(() => setClockMs(Date.now()), 1000);
    return () => {
      active = false;
      window.clearInterval(healthTimer);
      window.clearInterval(clockTimer);
    };
  }, [catchUpLiveRun, hydrateLiveDag, refreshRuns]);

  // Live WebSocket stream with exponential backoff reconnect + after_seq catch-up
  useEffect(() => {
    let disposed = false;
    let ws: WebSocket | null = null;
    let retryTimer: number | null = null;
    let attempt = 0;

    const connect = () => {
      if (disposed) return;
      try {
        ws = new WebSocket(resolveWsUrl());
      } catch {
        scheduleReconnect();
        return;
      }

      ws.onopen = () => {
        if (disposed) return;
        attempt = 0;
        setReconnectAttempt(0);
        setWsConnected(true);
        if (modeRef.current === "live") {
          if (liveRunIdRef.current) {
            void catchUpLiveRun(liveRunIdRef.current);
          }
          void hydrateLiveDag();
        }
      };

      ws.onmessage = (msg) => {
        if (disposed || modeRef.current === "replay") return;
        try {
          const ev = JSON.parse(String(msg.data)) as EventEnvelope;
          if (!ev || typeof ev.seq !== "number" || typeof ev.kind !== "string") {
            return;
          }
          if (ev.seq < lastLiveSeqRef.current && ev.seq <= 2) {
            // Run rotated on broker reset
            lastLiveSeqRef.current = ev.seq;
            setLiveEvents([ev]);
            setLiveDagSnapshot(ev.kind === "dag_update" ? normalizeDagSnapshot(ev.payload) : null);
          } else {
            lastLiveSeqRef.current = Math.max(lastLiveSeqRef.current, ev.seq);
            setLiveEvents((prev) => mergeLiveEvents(prev, [ev], LIVE_EVENT_BUFFER_CAP));
            if (ev.kind === "dag_update") {
              const nextDag = normalizeDagSnapshot(ev.payload);
              if (nextDag) {
                setLiveDagSnapshot(nextDag);
              }
            }
          }
          if (ev.kind === "telemetry") {
            setLastTelemetryAtMs(Date.now());
          }
        } catch {
          // Ignore malformed frame
        }
      };

      ws.onerror = () => {
        ws?.close();
      };

      ws.onclose = () => {
        if (disposed) return;
        setWsConnected(false);
        scheduleReconnect();
      };
    };

    const scheduleReconnect = () => {
      if (disposed) return;
      const delay = computeBackoffMs(attempt);
      attempt += 1;
      setReconnectAttempt(attempt);
      retryTimer = window.setTimeout(connect, delay);
    };

    connect();
    return () => {
      disposed = true;
      if (retryTimer !== null) {
        window.clearTimeout(retryTimer);
      }
      if (ws && ws.readyState <= WebSocket.OPEN) {
        ws.close();
      }
    };
  }, [catchUpLiveRun, hydrateLiveDag, wsGeneration]);

  const retryConnection = useCallback(() => {
    setReconnectAttempt(0);
    setWsGeneration((g) => g + 1);
  }, []);

  // Load a run in Replay mode using /index + paged /events?after_seq=...
  const loadReplayRun = useCallback(async (runId: string, stride = 1) => {
    if (!runId) {
      return;
    }
    const token = ++replayLoadTokenRef.current;
    setSelectedRunId(runId);
    setReplayPlaying(false);
    setReplayLoading(true);
    setReplayError(null);

    try {
      const idx = await fetchRunIndex(runId);
      if (replayLoadTokenRef.current !== token) return;
      setReplayIndex(idx);

      let collected: EventEnvelope[] = [];
      let afterSeq = 0;
      let hasMore = true;
      let firstPageApplied = false;

      while (hasMore && replayLoadTokenRef.current === token) {
        const page = await fetchRunEvents(runId, {
          afterSeq,
          limit: REPLAY_PAGE_LIMIT,
          stride,
        });
        if (replayLoadTokenRef.current !== token) return;

        collected = mergeEventsBySeq(collected, page.events);
        setReplayEvents(collected);
        if (!firstPageApplied) {
          setReplayCursorIndex(collected.length > 0 ? 0 : -1);
          firstPageApplied = true;
        }
        hasMore = page.has_more && page.next_seq > afterSeq;
        afterSeq = page.next_seq;
      }

      if (replayLoadTokenRef.current === token && !firstPageApplied) {
        setReplayEvents([]);
        setReplayCursorIndex(-1);
      }
    } catch (err) {
      if (replayLoadTokenRef.current !== token) return;
      setReplayError(err instanceof Error ? err.message : "Failed to load replay run");
    } finally {
      if (replayLoadTokenRef.current === token) {
        setReplayLoading(false);
      }
    }
  }, []);

  const enterReplay = useCallback(
    async (runId?: string) => {
      modeRef.current = "replay";
      setMode("replay");
      setReplayPlaying(false);
      const targetId = runId || selectedRunId || runs[0]?.run_id || health?.run_id || "";
      if (targetId) {
        await loadReplayRun(targetId, replayStride);
      } else {
        await refreshRuns();
      }
    },
    [health?.run_id, loadReplayRun, refreshRuns, replayStride, runs, selectedRunId],
  );

  const returnToLive = useCallback(() => {
    setReplayPlaying(false);
    setLastTelemetryAtMs(Date.now());
    modeRef.current = "live";
    setMode("live");
    if (liveRunIdRef.current) {
      void catchUpLiveRun(liveRunIdRef.current);
    }
    void hydrateLiveDag();
  }, [catchUpLiveRun, hydrateLiveDag]);

  const handleChangeStride = useCallback(
    (nextStride: number) => {
      setReplayStride(nextStride);
      if (mode === "replay" && selectedRunId) {
        void loadReplayRun(selectedRunId, nextStride);
      }
    },
    [loadReplayRun, mode, selectedRunId],
  );

  const activeEvents = mode === "live" ? liveEvents : replayEvents;
  const activeTimeline = useMemo(() => buildReplayTimeline(activeEvents), [activeEvents]);
  const activeTimelineRef = useRef(activeTimeline);
  activeTimelineRef.current = activeTimeline;

  const activeCursorIndex =
    mode === "live" ? activeTimeline.events.length - 1 : replayCursorIndex;

  const activeState = useMemo(() => {
    const reconstructed = reconstructStateAtIndex(activeTimeline, activeCursorIndex);
    const effectiveDagSnapshot = resolveEffectiveDagSnapshot(
      mode,
      reconstructed.dagSnapshot,
      liveDagSnapshot,
    );
    if (effectiveDagSnapshot === reconstructed.dagSnapshot) {
      return reconstructed;
    }
    return { ...reconstructed, dagSnapshot: effectiveDagSnapshot };
  }, [activeTimeline, activeCursorIndex, mode, liveDagSnapshot]);

  // Replay playback timer
  useEffect(() => {
    if (mode !== "replay" || !replayPlaying) {
      return;
    }
    const maxIndex = activeTimeline.events.length - 1;
    if (maxIndex <= 0) {
      setReplayPlaying(false);
      return;
    }
    const intervalMs = Math.max(40, Math.round(250 / replaySpeed));
    const timer = window.setInterval(() => {
      setReplayCursorIndex((prev) => {
        if (prev >= maxIndex) {
          setReplayPlaying(false);
          return maxIndex;
        }
        return prev + 1;
      });
    }, intervalMs);
    return () => window.clearInterval(timer);
  }, [mode, replayPlaying, replaySpeed, activeTimeline.events.length]);

  const stepPrevEvent = useCallback(() => {
    if (mode !== "replay") return;
    setReplayPlaying(false);
    setReplayCursorIndex((prev) => {
      const discrete = activeTimelineRef.current.discreteIndices;
      for (let i = discrete.length - 1; i >= 0; i -= 1) {
        if (discrete[i] < prev) {
          return discrete[i];
        }
      }
      return Math.max(0, prev - 1);
    });
  }, [mode]);

  const stepNextEvent = useCallback(() => {
    if (mode !== "replay") return;
    setReplayPlaying(false);
    const timeline = activeTimelineRef.current;
    const maxIdx = Math.max(0, timeline.events.length - 1);
    setReplayCursorIndex((prev) => {
      const discrete = timeline.discreteIndices;
      for (let i = 0; i < discrete.length; i += 1) {
        if (discrete[i] > prev) {
          return discrete[i];
        }
      }
      return Math.min(maxIdx, prev + 1);
    });
  }, [mode]);

  const seekToSeq = useCallback(
    (seq: number) => {
      if (mode !== "replay") return;
      setReplayPlaying(false);
      const timeline = activeTimelineRef.current;
      const exact = timeline.eventIndexBySeq.get(seq);
      if (exact !== undefined) {
        setReplayCursorIndex(exact);
        return;
      }
      for (let i = timeline.events.length - 1; i >= 0; i -= 1) {
        if (timeline.events[i].seq <= seq) {
          setReplayCursorIndex(i);
          return;
        }
      }
    },
    [mode],
  );

  const connectionHealth: ConnectionHealthInfo = useMemo(
    () =>
      deriveConnectionHealth({
        wsConnected,
        health,
        lastTelemetryAtMs: mode === "replay" ? null : lastTelemetryAtMs,
        nowMs: clockMs,
      }),
    [wsConnected, health, mode, lastTelemetryAtMs, clockMs],
  );

  const liveMutationsAllowed = canMutateLiveServer(mode, connectionHealth.state);

  const runLiveAction = useCallback(
    async (fn: () => Promise<unknown>) => {
      if (!canMutateLiveServer(mode, connectionHealth.state)) {
        setActionError(
          mode === "replay"
            ? "Live controls are locked in read-only Replay mode."
            : "Live controls are disabled while Factorio or bridge is offline.",
        );
        return false;
      }
      setActionError(null);
      try {
        await fn();
        return true;
      } catch (err) {
        setActionError(err instanceof Error ? err.message : "Action failed");
        return false;
      }
    },
    [connectionHealth.state, mode],
  );

  const onPauseAgent = useCallback(
    (agentId: string) => runLiveAction(() => pauseAgent(agentId, mode)),
    [mode, runLiveAction],
  );

  const onResumeAgent = useCallback(
    (agentId: string) => runLiveAction(() => resumeAgent(agentId, mode)),
    [mode, runLiveAction],
  );

  const onPauseAll = useCallback(
    () =>
      runLiveAction(() => {
        const ids = (activeState.snapshot?.agents ?? []).map((a) => a.id);
        return pauseAll(ids, mode);
      }),
    [activeState.snapshot?.agents, mode, runLiveAction],
  );

  const onResumeAll = useCallback(
    () =>
      runLiveAction(() => {
        const ids = (activeState.snapshot?.agents ?? []).map((a) => a.id);
        return resumeAll(ids, mode);
      }),
    [activeState.snapshot?.agents, mode, runLiveAction],
  );

  const onSendDirective = useCallback(
    (agentId: string, text: string, pause: boolean) =>
      runLiveAction(() => sendDirective(agentId, text, pause, mode)),
    [mode, runLiveAction],
  );

  const onToggleOverlay = useCallback(
    (enabled: boolean) => runLiveAction(() => toggleOverlay(enabled, mode)),
    [mode, runLiveAction],
  );

  const combinedAnomalies = useMemo(() => {
    const items = [...activeState.anomalies];
    if (mode === "live" && connectionHealth.state === "FACTORIO OFFLINE") {
      items.unshift({
        id: "conn-factorio-offline",
        severity: "error",
        agentId: null,
        seq: null,
        tick: activeState.currentTick,
        code: "FACTORIO_OFFLINE",
        message: connectionHealth.detail,
      });
    } else if (mode === "live" && connectionHealth.state === "STALE") {
      items.unshift({
        id: "conn-stale",
        severity: "warning",
        agentId: null,
        seq: null,
        tick: activeState.currentTick,
        code: "STALE",
        message: connectionHealth.detail,
      });
    }
    return items;
  }, [activeState.anomalies, activeState.currentTick, connectionHealth, mode]);

  return {
    mode,
    enterReplay,
    returnToLive,
    health,
    connectionHealth,
    reconnectAttempt,
    retryConnection,
    runs,
    refreshRuns,
    selectedRunId,
    loadReplayRun,
    replayIndex,
    replayLoading,
    replayError,
    replayStride,
    setReplayStride: handleChangeStride,
    replayCursorIndex,
    setReplayCursorIndex,
    replayPlaying,
    setReplayPlaying,
    replaySpeed,
    setReplaySpeed,
    replayTotalEvents: replayEvents.length,
    stepPrevEvent,
    stepNextEvent,
    seekToSeq,
    state: activeState,
    anomalies: combinedAnomalies,
    liveMutationsAllowed,
    actionError,
    clearActionError: () => setActionError(null),
    onPauseAgent,
    onResumeAgent,
    onPauseAll,
    onResumeAll,
    onSendDirective,
    onToggleOverlay,
  };
}
