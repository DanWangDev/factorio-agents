import { useEffect, useMemo, useRef, useState } from "react";
import type {
  AgentSummary,
  CommEventFlash,
  DashboardMode,
  EventEnvelope,
  Position,
} from "../types/events";
import { resolveAgentColor } from "../types/events";

const NON_BOT_ACTORS = new Set(["operator", "swarm", "broadcast", "all"]);

export interface CommsFeedItem {
  id: string;
  seq: number;
  ts_ms: number;
  tick: number;
  kind: "comms" | "directive" | "command";
  senderId: string;
  recipientId: string | null;
  recipientKind: "agent" | "node" | "broadcast";
  message: string;
  statusTag?: string;
  color: string;
  fromPosition: Position | null;
  toPosition: Position | null;
}

function parsePosition(raw: unknown): Position | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const obj = raw as Record<string, unknown>;
  if (typeof obj.x === "number" && typeof obj.y === "number") {
    return { x: obj.x, y: obj.y };
  }
  return null;
}

export function extractCommsFeedItems(
  events: EventEnvelope[],
  agents: AgentSummary[],
): CommsFeedItem[] {
  const agentById = new Map<string, AgentSummary>(agents.map((a) => [a.id, a]));
  const items: CommsFeedItem[] = [];

  for (let i = 0; i < events.length; i += 1) {
    const ev = events[i];
    const payload = ev.payload ?? {};

    if (ev.kind === "comms") {
      const fromId =
        typeof payload.from_agent_id === "string" && payload.from_agent_id
          ? payload.from_agent_id
          : ev.agent_id || "agent";
      const toId =
        typeof payload.to_agent_id === "string" && payload.to_agent_id
          ? payload.to_agent_id
          : null;
      const message = typeof payload.message === "string" ? payload.message : "";
      const sender = agentById.get(fromId);
      const recipient = toId ? agentById.get(toId) : undefined;
      const isBroadcast = !toId || NON_BOT_ACTORS.has(toId);
      items.push({
        id: `comm-feed-${ev.seq}`,
        seq: ev.seq,
        ts_ms: ev.ts_ms,
        tick: ev.tick,
        kind: "comms",
        senderId: fromId,
        recipientId: toId,
        recipientKind: isBroadcast ? "broadcast" : "agent",
        message: message || "(broadcast)",
        color: sender?.color ?? resolveAgentColor({ id: fromId }),
        fromPosition: parsePosition(payload.from_position) ?? sender?.position ?? null,
        toPosition: parsePosition(payload.to_position) ?? recipient?.position ?? null,
      });
    } else if (ev.kind === "control") {
      const action = typeof payload.action === "string" ? payload.action : "";
      if (action === "directive_queued") {
        const target = ev.agent_id || (typeof payload.agent_id === "string" ? payload.agent_id : null);
        const text = typeof payload.text === "string" ? payload.text : "";
        items.push({
          id: `dir-q-${ev.seq}`,
          seq: ev.seq,
          ts_ms: ev.ts_ms,
          tick: ev.tick,
          kind: "directive",
          senderId: "operator",
          recipientId: target,
          recipientKind: target && !NON_BOT_ACTORS.has(target) ? "agent" : "broadcast",
          message: text || "Directive queued",
          statusTag: payload.pause ? "QUEUED + PAUSE" : "QUEUED",
          color: "#E89B2D",
          fromPosition: null,
          toPosition: target ? (agentById.get(target)?.position ?? null) : null,
        });
      } else if (action === "directive_acknowledged" || action === "directive_failed") {
        const aid = ev.agent_id || "agent";
        const note = typeof payload.note === "string" ? payload.note : "";
        const failed = action === "directive_failed" || payload.status === "failed";
        items.push({
          id: `dir-ack-${ev.seq}`,
          seq: ev.seq,
          ts_ms: ev.ts_ms,
          tick: ev.tick,
          kind: "directive",
          senderId: aid,
          recipientId: "operator",
          recipientKind: "agent",
          message: note || (failed ? "Directive failed" : "Directive acknowledged"),
          statusTag: failed ? "FAILED" : "ACK",
          color: agentById.get(aid)?.color ?? resolveAgentColor({ id: aid }),
          fromPosition: agentById.get(aid)?.position ?? null,
          toPosition: null,
        });
      } else if (
        action === "command_queued" ||
        action === "swarm_command_queued" ||
        action === "command_completed" ||
        action === "swarm_command_acknowledged" ||
        action === "swarm_command_failed"
      ) {
        const cmd = typeof payload.command === "string" ? payload.command : "command";
        const targetAgent =
          (typeof payload.agent_id === "string" && payload.agent_id) || ev.agent_id || null;
        const targetNode = typeof payload.node_id === "string" ? payload.node_id : null;
        const note = typeof payload.note === "string" ? payload.note : "";
        const isQueued = action === "command_queued" || action === "swarm_command_queued";
        const isFailed = action === "swarm_command_failed" || payload.status === "failed";
        const recipientId = isQueued ? targetAgent || targetNode || "swarm" : "operator";
        const recipientKind: CommsFeedItem["recipientKind"] = isQueued
          ? targetAgent && !NON_BOT_ACTORS.has(targetAgent)
            ? "agent"
            : targetNode
              ? "node"
              : "broadcast"
          : "agent";
        items.push({
          id: `cmd-${ev.seq}`,
          seq: ev.seq,
          ts_ms: ev.ts_ms,
          tick: ev.tick,
          kind: "command",
          senderId: isQueued ? "operator" : targetAgent || "swarm",
          recipientId,
          recipientKind,
          message: [cmd, targetNode ? `[${targetNode}]` : "", note].filter(Boolean).join(" "),
          statusTag: isQueued ? "QUEUED" : isFailed ? "FAILED" : "DONE",
          color: isQueued ? "#E89B2D" : "#58A6FF",
          fromPosition: targetAgent ? (agentById.get(targetAgent)?.position ?? null) : null,
          toPosition: targetAgent ? (agentById.get(targetAgent)?.position ?? null) : null,
        });
      }
    }
  }

  return items;
}

interface BotCommsFeedProps {
  mode: DashboardMode;
  events: EventEnvelope[];
  agents: AgentSummary[];
  clockMs: number;
  liveMutationsAllowed: boolean;
  onSendDirective: (agentId: string, text: string, pause: boolean) => Promise<boolean>;
  onFocusCommOnMap: (comm: CommEventFlash) => void;
  onSelectAgent: (agentId: string) => void;
  onSeekSeq?: (seq: number) => void;
}

function formatElapsed(tsMs: number, nowMs: number): string {
  if (!tsMs || tsMs <= 0) return "";
  const diffSec = Math.max(0, Math.floor((nowMs - tsMs) / 1000));
  if (diffSec < 5) return "just now";
  if (diffSec < 60) return `${diffSec}s ago`;
  const mins = Math.floor(diffSec / 60);
  if (mins < 60) return `${mins}m ago`;
  return `${Math.floor(mins / 60)}h ago`;
}

export function BotCommsFeed({
  mode,
  events,
  agents,
  clockMs,
  liveMutationsAllowed,
  onSendDirective,
  onFocusCommOnMap,
  onSelectAgent,
  onSeekSeq,
}: BotCommsFeedProps) {
  const [participantFilter, setParticipantFilter] = useState<string>("all");
  const [targetAgentId, setTargetAgentId] = useState<string>("");
  const [draft, setDraft] = useState("");
  const [pauseOnSend, setPauseOnSend] = useState(false);
  const [sending, setSending] = useState(false);

  const listRef = useRef<HTMLDivElement | null>(null);
  const composerInputRef = useRef<HTMLInputElement | null>(null);

  const feedItems = useMemo(
    () => extractCommsFeedItems(events, agents),
    [agents, events],
  );

  const participants = useMemo(() => {
    const set = new Set<string>();
    for (const a of agents) set.add(a.id);
    for (const item of feedItems) {
      if (item.senderId && item.senderId !== "swarm" && item.senderId !== "broadcast") {
        set.add(item.senderId);
      }
      if (
        item.recipientKind === "agent" &&
        item.recipientId &&
        item.recipientId !== "swarm" &&
        item.recipientId !== "broadcast"
      ) {
        set.add(item.recipientId);
      }
    }
    return Array.from(set).sort((a, b) => {
      if (a === "operator") return -1;
      if (b === "operator") return 1;
      return a.localeCompare(b);
    });
  }, [agents, feedItems]);

  const botTargets = useMemo(() => {
    const ids = new Set<string>();
    for (const a of agents) ids.add(a.id);
    for (const item of feedItems) {
      if (item.senderId && !NON_BOT_ACTORS.has(item.senderId)) {
        ids.add(item.senderId);
      }
      if (
        item.recipientKind === "agent" &&
        item.recipientId &&
        !NON_BOT_ACTORS.has(item.recipientId)
      ) {
        ids.add(item.recipientId);
      }
    }
    return Array.from(ids).sort();
  }, [agents, feedItems]);

  useEffect(() => {
    if (botTargets.length === 0) {
      if (targetAgentId !== "") {
        setTargetAgentId("");
      }
      return;
    }
    if (!targetAgentId || !botTargets.includes(targetAgentId)) {
      setTargetAgentId(botTargets[0]);
    }
  }, [botTargets, targetAgentId]);

  const filteredItems = useMemo(() => {
    if (participantFilter === "all") return feedItems;
    return feedItems.filter(
      (item) =>
        item.senderId === participantFilter || item.recipientId === participantFilter,
    );
  }, [feedItems, participantFilter]);

  useEffect(() => {
    const el = listRef.current;
    if (el) {
      el.scrollTop = el.scrollHeight;
    }
  }, [filteredItems.length]);

  const isReplay = mode === "replay";
  const canSend = !isReplay && liveMutationsAllowed && !sending;

  const handleSubmit = async () => {
    const text = draft.trim();
    const target = targetAgentId || botTargets[0] || "";
    if (!text || !target || !canSend) return;
    setSending(true);
    try {
      const ok = await onSendDirective(target, text, pauseOnSend);
      if (ok) {
        setDraft("");
      }
    } finally {
      setSending(false);
    }
  };

  const handleReply = (item: CommsFeedItem) => {
    const replyTarget =
      item.senderId && !NON_BOT_ACTORS.has(item.senderId)
        ? item.senderId
        : item.recipientKind === "agent" &&
            item.recipientId &&
            !NON_BOT_ACTORS.has(item.recipientId)
          ? item.recipientId
          : botTargets[0] || "";
    if (replyTarget) {
      setTargetAgentId(replyTarget);
    }
    composerInputRef.current?.focus();
  };

  const handleFocus = (item: CommsFeedItem) => {
    onFocusCommOnMap({
      id: item.id,
      seq: item.seq,
      tick: item.tick,
      ts_ms: item.ts_ms,
      commKind: item.recipientId ? "direct" : "broadcast",
      fromAgentId: item.senderId,
      toAgentId: item.recipientId,
      message: item.message,
      fromPosition: item.fromPosition,
      toPosition: item.toPosition,
      color: item.color,
    });
  };

  return (
    <div className="comms-feed-panel" aria-label="Bot Communications Feed">
      <div className="comms-filter-strip" role="group" aria-label="Filter comms by participant">
        <button
          type="button"
          className={`kind-pill${participantFilter === "all" ? " is-active" : ""}`}
          aria-pressed={participantFilter === "all"}
          onClick={() => setParticipantFilter("all")}
        >
          All ({feedItems.length})
        </button>
        {participants.map((p) => (
          <button
            key={p}
            type="button"
            className={`kind-pill mono${participantFilter === p ? " is-active" : ""}`}
            aria-pressed={participantFilter === p}
            onClick={() => setParticipantFilter(p)}
          >
            @{p}
          </button>
        ))}
      </div>

      <div className="comms-feed-list" ref={listRef} role="log" aria-label="Bot Comms Messages">
        {filteredItems.length === 0 ? (
          <div className="empty-state-box" style={{ margin: "12px" }}>
            No bot comms or operator directives recorded yet.
          </div>
        ) : (
          filteredItems.map((item) => {
            const isOperator = item.senderId === "operator";
            return (
              <article
                key={item.id}
                className={`comms-bubble${isOperator ? " is-operator" : ""}`}
                style={{ borderLeftColor: item.color }}
                data-comm-kind={item.kind}
              >
                <div className="comms-bubble-head mono">
                  <span className="comms-route">
                    <button
                      type="button"
                      className="comms-actor-btn"
                      style={{
                        color: item.color,
                        cursor: NON_BOT_ACTORS.has(item.senderId) ? "default" : undefined,
                      }}
                      onClick={() => {
                        if (!NON_BOT_ACTORS.has(item.senderId)) {
                          onSelectAgent(item.senderId);
                        }
                      }}
                    >
                      @{item.senderId}
                    </button>
                    <span className="comms-arrow">→</span>
                    <span className="comms-recipient">
                      {item.recipientId ? `@${item.recipientId}` : "ALL"}
                    </span>
                  </span>
                  <span className="comms-meta">
                    {item.statusTag && (
                      <span
                        className={`badge ${
                          item.statusTag === "FAILED"
                            ? "badge-dir-failed"
                            : item.statusTag === "ACK" || item.statusTag === "DONE"
                              ? "badge-dir-ack"
                              : "badge-dir-queued"
                        }`}
                      >
                        {item.statusTag}
                      </span>
                    )}
                    <span>t{item.tick}</span>
                    {mode === "live" && item.ts_ms > 0 && (
                      <span>{formatElapsed(item.ts_ms, clockMs)}</span>
                    )}
                  </span>
                </div>

                <div className="comms-bubble-body">{item.message}</div>

                <div className="comms-bubble-actions">
                  {(item.fromPosition || item.toPosition) && (
                    <button
                      type="button"
                      className="log-mini-btn"
                      onClick={() => handleFocus(item)}
                    >
                      Focus Map
                    </button>
                  )}
                  {!isReplay && (
                    <button
                      type="button"
                      className="log-mini-btn"
                      onClick={() => handleReply(item)}
                    >
                      Reply
                    </button>
                  )}
                  {isReplay && onSeekSeq && (
                    <button
                      type="button"
                      className="log-mini-btn btn-info"
                      onClick={() => onSeekSeq(item.seq)}
                    >
                      Jump #{item.seq}
                    </button>
                  )}
                </div>
              </article>
            );
          })
        )}
      </div>

      {/* Pinned Directive / Say Composer */}
      <form
        className="comms-composer"
        aria-label="Operator Directive Composer"
        onSubmit={(e) => {
          e.preventDefault();
          void handleSubmit();
        }}
      >
        {isReplay && (
          <div className="mission-readonly-note">
            Read-only Replay mode — composer locked.
          </div>
        )}
        <div className="comms-composer-top">
          <select
            className="logs-select mono"
            aria-label="Target bot for directive"
            value={targetAgentId}
            disabled={!canSend || botTargets.length === 0}
            onChange={(e) => setTargetAgentId(e.target.value)}
          >
            {botTargets.length === 0 ? (
              <option value="">No bots available</option>
            ) : (
              botTargets.map((id) => (
                <option key={id} value={id}>
                  @{id}
                </option>
              ))
            )}
          </select>
          <label className="comms-pause-check mono">
            <input
              type="checkbox"
              checked={pauseOnSend}
              disabled={!canSend}
              onChange={(e) => setPauseOnSend(e.target.checked)}
            />
            Pause bot
          </label>
        </div>
        <div className="comms-composer-row">
          <input
            ref={composerInputRef}
            type="text"
            className="filter-input"
            style={{ flex: 1, width: "auto" }}
            placeholder={
              isReplay
                ? "Locked in Replay mode"
                : targetAgentId
                  ? `Send directive to @${targetAgentId} (Enter)...`
                  : "Spawn a bot to send directives..."
            }
            aria-label="Directive message"
            value={draft}
            disabled={!canSend || botTargets.length === 0}
            onChange={(e) => setDraft(e.target.value)}
          />
          <button
            type="submit"
            className="btn-accent"
            disabled={!canSend || !targetAgentId || draft.trim().length === 0}
          >
            {sending ? "..." : "Send"}
          </button>
        </div>
      </form>
    </div>
  );
}
