import { useEffect, useMemo, useRef, useState } from "react";
import {
  DEFAULT_LOG_KINDS,
  aggregateLlmSummary,
  classifyEventSeverity,
  describeEvent,
  filterLogEvents,
} from "../lib/replay";
import type {
  AgentSummary,
  DashboardMode,
  EventEnvelope,
  LlmSummary,
  LogSeverityFilter,
} from "../types/events";

interface LiveLogsPanelProps {
  mode: DashboardMode;
  runKey?: string;
  events: EventEnvelope[];
  agents: AgentSummary[];
  selectedAgentId: string | null;
  llmSummary?: LlmSummary | null;
  onSelectAgent: (agentId: string) => void;
  onSeekSeq?: (seq: number) => void;
  searchInputRef?: React.RefObject<HTMLInputElement | null>;
}

interface KindPillSpec {
  kind: string;
  label: string;
}

export const LOG_KIND_PILLS: readonly KindPillSpec[] = [
  { kind: "comms", label: "comms" },
  { kind: "llm_call", label: "llm_call" },
  { kind: "agent_action", label: "action" },
  { kind: "error", label: "error" },
  { kind: "world_event", label: "world_event" },
  { kind: "alert", label: "alert" },
  { kind: "dag_update", label: "dag_update" },
  { kind: "control", label: "control" },
  { kind: "reservation", label: "reservation" },
  { kind: "agent_thought", label: "thought" },
  { kind: "map_landmark", label: "landmark" },
  { kind: "telemetry", label: "telemetry" },
];

const MAX_RENDERED_ROWS = 400;

function formatTime(tsMs: number): string {
  if (!tsMs || tsMs <= 0) return "--:--:--";
  const d = new Date(tsMs);
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}

function logKindClass(kind: string): string {
  switch (kind) {
    case "comms":
      return "log-kind-comms";
    case "llm_call":
      return "log-kind-llm";
    case "error":
      return "log-kind-error";
    case "alert":
    case "world_event":
      return "log-kind-warn";
    case "control":
    case "dag_update":
      return "log-kind-control";
    case "agent_action":
      return "log-kind-action";
    default:
      return "log-kind-muted";
  }
}

export function LiveLogsPanel({
  mode,
  runKey = "",
  events,
  agents,
  selectedAgentId,
  llmSummary,
  onSelectAgent,
  onSeekSeq,
  searchInputRef,
}: LiveLogsPanelProps) {
  const [agentFilter, setAgentFilter] = useState<string>("all");
  const [enabledKinds, setEnabledKinds] = useState<Set<string>>(
    () => new Set<string>(DEFAULT_LOG_KINDS),
  );
  const [severity, setSeverity] = useState<LogSeverityFilter>("all");
  const [search, setSearch] = useState("");
  const [expandedSeqs, setExpandedSeqs] = useState<Record<number, boolean>>({});

  // Reset expanded row disclosures on run or mode change
  useEffect(() => {
    setExpandedSeqs({});
  }, [mode, runKey]);

  // Smart auto-scroll state
  const listRef = useRef<HTMLDivElement | null>(null);
  const [scrollPaused, setScrollPaused] = useState(false);
  const [pausedNewCount, setPausedNewCount] = useState(0);
  const lastSeenSeqRef = useRef<number | null>(null);
  const prevFilterRef = useRef<{
    agentFilter: string;
    effectiveSelectedAgent: string | null;
    enabledKinds: Set<string>;
    severity: LogSeverityFilter;
    search: string;
    mode: DashboardMode;
  } | null>(null);

  const summary = useMemo<LlmSummary>(() => {
    if (llmSummary) {
      return llmSummary;
    }
    return aggregateLlmSummary(events, 30);
  }, [events, llmSummary]);

  const filteredEvents = useMemo(
    () =>
      filterLogEvents(events, {
        agentFilter,
        selectedAgentId,
        enabledKinds,
        severity,
        search,
      }),
    [agentFilter, enabledKinds, events, search, selectedAgentId, severity],
  );

  const visibleEvents = useMemo(() => {
    if (filteredEvents.length <= MAX_RENDERED_ROWS) {
      return filteredEvents;
    }
    return filteredEvents.slice(filteredEvents.length - MAX_RENDERED_ROWS);
  }, [filteredEvents]);

  const tailSeq =
    filteredEvents.length > 0 ? filteredEvents[filteredEvents.length - 1].seq : 0;
  const effectiveSelectedAgent = agentFilter === "selected" ? selectedAgentId : null;

  useEffect(() => {
    const prevFilter = prevFilterRef.current;
    const filterChanged =
      prevFilter === null ||
      prevFilter.agentFilter !== agentFilter ||
      prevFilter.effectiveSelectedAgent !== effectiveSelectedAgent ||
      prevFilter.enabledKinds !== enabledKinds ||
      prevFilter.severity !== severity ||
      prevFilter.search !== search ||
      prevFilter.mode !== mode;

    prevFilterRef.current = {
      agentFilter,
      effectiveSelectedAgent,
      enabledKinds,
      severity,
      search,
      mode,
    };

    if (filterChanged) {
      lastSeenSeqRef.current = tailSeq;
      setPausedNewCount(0);
      if (!scrollPaused && listRef.current) {
        listRef.current.scrollTop = listRef.current.scrollHeight;
      }
      return;
    }

    const prevSeq = lastSeenSeqRef.current ?? 0;

    // Reset tracking cleanly on run rotation or backward replay scrub
    if (tailSeq < prevSeq) {
      lastSeenSeqRef.current = tailSeq;
      setPausedNewCount(0);
      if (!scrollPaused && listRef.current) {
        listRef.current.scrollTop = listRef.current.scrollHeight;
      }
      return;
    }

    if (tailSeq === prevSeq) {
      return;
    }

    let newlyArrived = 0;
    for (let i = filteredEvents.length - 1; i >= 0; i -= 1) {
      if (filteredEvents[i].seq > prevSeq) {
        newlyArrived += 1;
      } else {
        break;
      }
    }
    lastSeenSeqRef.current = tailSeq;

    if (scrollPaused) {
      if (newlyArrived > 0) {
        setPausedNewCount((n) => n + newlyArrived);
      }
      return;
    }

    const el = listRef.current;
    if (el) {
      el.scrollTop = el.scrollHeight;
    }
  }, [
    agentFilter,
    effectiveSelectedAgent,
    enabledKinds,
    filteredEvents,
    mode,
    scrollPaused,
    search,
    severity,
    tailSeq,
  ]);

  const handleScroll = () => {
    const el = listRef.current;
    if (!el) return;
    const distFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    if (distFromBottom > 28) {
      if (!scrollPaused) {
        setScrollPaused(true);
      }
    } else if (scrollPaused) {
      setScrollPaused(false);
      setPausedNewCount(0);
    }
  };

  const jumpToBottom = () => {
    const el = listRef.current;
    if (el) {
      el.scrollTop = el.scrollHeight;
    }
    setScrollPaused(false);
    setPausedNewCount(0);
  };

  const toggleKind = (kind: string) => {
    setEnabledKinds((prev) => {
      const next = new Set(prev);
      if (next.has(kind)) {
        next.delete(kind);
      } else {
        next.add(kind);
      }
      return next;
    });
  };

  const toggleExpand = (seq: number) => {
    setExpandedSeqs((prev) => ({ ...prev, [seq]: !prev[seq] }));
  };

  const knownAgentIds = useMemo(() => {
    const set = new Set<string>();
    for (const a of agents) set.add(a.id);
    for (const ev of events) {
      if (ev.agent_id) set.add(ev.agent_id);
    }
    return Array.from(set).sort();
  }, [agents, events]);

  return (
    <div className="logs-panel" role="tabpanel" aria-label="Live Logs and LLM Inspector">
      {/* Rolling LLM Summary Header Bar */}
      <div className="llm-summary-bar mono" aria-label="LLM telemetry summary">
        <span className="llm-stat">
          <span className="llm-stat-label">LLM Calls</span>
          <strong>{summary.total_calls}</strong>
          <span className="llm-stat-muted">({summary.calls_last_minute}/m)</span>
        </span>
        <span className="llm-stat">
          <span className="llm-stat-label">Avg Lat</span>
          <strong>{summary.avg_latency_ms.toFixed(0)}ms</strong>
        </span>
        <span className="llm-stat">
          <span className="llm-stat-label">Tokens</span>
          <strong>
            {summary.total_input_tokens.toLocaleString()} in /{" "}
            {summary.total_output_tokens.toLocaleString()} out
          </strong>
        </span>
        <span className="llm-stat">
          <span className="llm-stat-label">Est Cost</span>
          <strong style={{ color: "var(--accent-amber)" }}>
            ${summary.total_est_cost_usd.toFixed(4)}
          </strong>
        </span>
        {(summary.error_calls > 0 || summary.rate_limited_calls > 0) && (
          <span className="llm-stat" style={{ color: "var(--status-error)" }}>
            Err: {summary.error_calls} / 429: {summary.rate_limited_calls}
          </span>
        )}
        <span className="llm-stat-muted" style={{ marginLeft: "auto" }}>
          Showing {visibleEvents.length}/{filteredEvents.length} events
          {mode === "replay" ? " (Replay)" : ""}
        </span>
      </div>

      {/* Single-row Filter Bar */}
      <div className="logs-filter-bar">
        <select
          className="logs-select mono"
          aria-label="Filter logs by agent"
          value={agentFilter}
          onChange={(e) => setAgentFilter(e.target.value)}
        >
          <option value="all">All Agents</option>
          {selectedAgentId && (
            <option value="selected">Selected ({selectedAgentId})</option>
          )}
          {knownAgentIds.map((id) => (
            <option key={id} value={id}>
              {id}
            </option>
          ))}
        </select>

        <div className="logs-kind-pills" role="group" aria-label="Event kind filters">
          {LOG_KIND_PILLS.map(({ kind, label }) => {
            const active = enabledKinds.has(kind);
            return (
              <button
                key={kind}
                type="button"
                className={`kind-pill${active ? " is-active" : ""}`}
                aria-pressed={active}
                onClick={() => toggleKind(kind)}
              >
                {label}
              </button>
            );
          })}
        </div>

        <select
          className="logs-select mono"
          aria-label="Filter logs by severity"
          value={severity}
          onChange={(e) => setSeverity(e.target.value as LogSeverityFilter)}
        >
          <option value="all">All Sev</option>
          <option value="error">Error</option>
          <option value="warn">Warn</option>
          <option value="info">Info</option>
        </select>

        <input
          ref={searchInputRef}
          type="search"
          className="filter-input logs-search-input"
          placeholder="Search logs (/)..."
          aria-label="Search log events"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
      </div>

      {/* Scrollable Log Feed */}
      <div className="logs-list-wrap">
        <div
          ref={listRef}
          className="logs-list mono"
          onScroll={handleScroll}
          role="log"
          aria-live={mode === "live" && !scrollPaused ? "polite" : "off"}
        >
          {visibleEvents.length === 0 ? (
            <div className="empty-state-box">
              No matching events (telemetry is hidden by default — toggle pill above to inspect).
            </div>
          ) : (
            visibleEvents.map((ev) => {
              const expanded = Boolean(expandedSeqs[ev.seq]);
              const sev = classifyEventSeverity(ev);
              const isLlm = ev.kind === "llm_call";
              const payload = ev.payload ?? {};

              return (
                <div
                  key={ev.seq}
                  className={`log-row sev-${sev}${expanded ? " is-expanded" : ""}`}
                >
                  <div className="log-row-main" onClick={() => toggleExpand(ev.seq)}>
                    <span className="log-seq">#{ev.seq}</span>
                    <span className="log-ts">{formatTime(ev.ts_ms)}</span>
                    <span className="log-tick">t{ev.tick}</span>
                    <span className={`log-kind-badge ${logKindClass(ev.kind)}`}>
                      {ev.kind}
                    </span>
                    {ev.agent_id && (
                      <span className="log-agent-chip">@{ev.agent_id}</span>
                    )}
                    <span className="log-summary">{describeEvent(ev)}</span>

                    <div
                      className="log-row-actions"
                      onClick={(e) => e.stopPropagation()}
                    >
                      {ev.agent_id && (
                        <button
                          type="button"
                          className="log-mini-btn"
                          onClick={() => onSelectAgent(ev.agent_id!)}
                          title={`Select agent ${ev.agent_id}`}
                        >
                          Select
                        </button>
                      )}
                      {mode === "replay" && onSeekSeq && (
                        <button
                          type="button"
                          className="log-mini-btn btn-info"
                          onClick={() => onSeekSeq(ev.seq)}
                          title={`Jump replay cursor to seq #${ev.seq}`}
                        >
                          Jump #{ev.seq}
                        </button>
                      )}
                      <button
                        type="button"
                        className="log-mini-btn"
                        aria-expanded={expanded}
                        onClick={() => toggleExpand(ev.seq)}
                      >
                        {expanded ? "▾" : "▸"}
                      </button>
                    </div>
                  </div>

                  {expanded && (
                    <div className="log-row-detail">
                      {isLlm ? (
                        <div className="llm-inspector-card" aria-label="LLM Decision Inspector">
                          <div className="llm-inspector-grid">
                            <div>
                              <span className="meta-cell-label">Role</span>
                              <div>{String(payload.role ?? "worker")}</div>
                            </div>
                            <div>
                              <span className="meta-cell-label">Model</span>
                              <div>{String(payload.model ?? "unknown")}</div>
                            </div>
                            <div>
                              <span className="meta-cell-label">Latency</span>
                              <div>
                                {typeof payload.latency_ms === "number"
                                  ? `${payload.latency_ms.toFixed(1)} ms`
                                  : "—"}
                              </div>
                            </div>
                            <div>
                              <span className="meta-cell-label">Tokens (In / Out)</span>
                              <div>
                                {Number(payload.input_tokens ?? 0).toLocaleString()} /{" "}
                                {Number(payload.output_tokens ?? 0).toLocaleString()}
                              </div>
                            </div>
                            <div>
                              <span className="meta-cell-label">Est Cost</span>
                              <div style={{ color: "var(--accent-amber)" }}>
                                ${Number(payload.est_cost_usd ?? 0).toFixed(5)}
                              </div>
                            </div>
                            <div>
                              <span className="meta-cell-label">Status</span>
                              <div>{String(payload.status ?? "ok")}</div>
                            </div>
                          </div>
                          {typeof payload.digest_summary === "string" && payload.digest_summary && (
                            <div className="llm-inspector-field">
                              <span className="meta-cell-label">Digest Summary</span>
                              <p>{payload.digest_summary}</p>
                            </div>
                          )}
                          {typeof payload.decision === "string" && payload.decision && (
                            <div className="llm-inspector-field">
                              <span className="meta-cell-label">Decision</span>
                              <p style={{ color: "var(--text-primary)" }}>{payload.decision}</p>
                            </div>
                          )}
                          {typeof payload.rationale === "string" && payload.rationale && (
                            <div className="llm-inspector-field">
                              <span className="meta-cell-label">Rationale</span>
                              <p>{payload.rationale}</p>
                            </div>
                          )}
                          <details className="llm-raw-json">
                            <summary>Raw JSON</summary>
                            <pre>{JSON.stringify(payload, null, 2)}</pre>
                          </details>
                        </div>
                      ) : (
                        <pre className="log-json-pre">{JSON.stringify(payload, null, 2)}</pre>
                      )}
                    </div>
                  )}
                </div>
              );
            })
          )}
        </div>

        {scrollPaused && (
          <button
            type="button"
            className="scroll-paused-pill btn-accent mono"
            onClick={jumpToBottom}
          >
            Scroll Paused{pausedNewCount > 0 ? ` (${pausedNewCount} new)` : ""} ↓
          </button>
        )}
      </div>
    </div>
  );
}
