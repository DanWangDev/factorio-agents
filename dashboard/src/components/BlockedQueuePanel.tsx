import { useMemo, useState } from "react";
import type { BlockedItem, BlockerCategory } from "../lib/blocked";
import type { DashboardMode, Position } from "../types/events";

interface BlockedQueuePanelProps {
  mode: DashboardMode;
  items: BlockedItem[];
  liveMutationsAllowed: boolean;
  onRetryNode?: (nodeId: string) => Promise<boolean>;
  onCancelTask?: (agentId: string) => Promise<boolean>;
  onResetBot?: (agentId: string) => Promise<boolean>;
  onResumeAgent?: (agentId: string) => Promise<boolean>;
  onSwitchToHeuristic?: () => Promise<boolean>;
  onForceReplan?: (note?: string) => Promise<boolean>;
  onSendDirective?: (agentId: string, text: string, pause: boolean) => Promise<boolean>;
  onFocusMap?: (pos: Position, agentId?: string | null) => void;
  onSeekSeq?: (seq: number) => void;
  onSelectAgent?: (agentId: string) => void;
  onInspectNode?: (nodeId: string) => void;
}

type FilterGroup = "all" | "dag" | "stuck" | "errors" | "paused" | "alerts";

function matchesGroup(cat: BlockerCategory, group: FilterGroup): boolean {
  switch (group) {
    case "all":
      return true;
    case "dag":
      return cat === "DAG_DEGRADED" || cat === "DAG_BLOCKED";
    case "stuck":
      return cat === "AGENT_STUCK";
    case "errors":
      return cat === "PATH_OR_TASK_ERROR";
    case "paused":
      return cat === "AGENT_PAUSED";
    case "alerts":
      return cat === "CRISIS_ALERT" || cat === "LLM_THROTTLED";
  }
}

function categoryBadgeLabel(cat: BlockerCategory): string {
  switch (cat) {
    case "DAG_DEGRADED":
      return "DAG DEGRADED";
    case "DAG_BLOCKED":
      return "DAG BLOCKED";
    case "AGENT_STUCK":
      return "STUCK";
    case "PATH_OR_TASK_ERROR":
      return "TASK ERROR";
    case "AGENT_PAUSED":
      return "PAUSED";
    case "CRISIS_ALERT":
      return "CRISIS";
    case "LLM_THROTTLED":
      return "LLM";
  }
}

export function BlockedQueuePanel({
  mode,
  items,
  liveMutationsAllowed,
  onRetryNode,
  onCancelTask,
  onResetBot,
  onResumeAgent,
  onSwitchToHeuristic,
  onForceReplan,
  onSendDirective,
  onFocusMap,
  onSeekSeq,
  onSelectAgent,
  onInspectNode,
}: BlockedQueuePanelProps) {
  const [group, setGroup] = useState<FilterGroup>("all");
  const [busyId, setBusyId] = useState<string | null>(null);
  const [directiveItemId, setDirectiveItemId] = useState<string | null>(null);
  const [directiveText, setDirectiveText] = useState("");

  const isReplay = mode === "replay";
  const canMutate = !isReplay && liveMutationsAllowed;

  const filtered = useMemo(
    () => items.filter((item) => matchesGroup(item.category, group)),
    [group, items],
  );

  const counts = useMemo(
    () => ({
      all: items.length,
      dag: items.filter((i) => matchesGroup(i.category, "dag")).length,
      stuck: items.filter((i) => matchesGroup(i.category, "stuck")).length,
      errors: items.filter((i) => matchesGroup(i.category, "errors")).length,
      paused: items.filter((i) => matchesGroup(i.category, "paused")).length,
      alerts: items.filter((i) => matchesGroup(i.category, "alerts")).length,
    }),
    [items],
  );

  const runRemediation = async (id: string, fn?: () => Promise<boolean>) => {
    if (!fn || !canMutate) return;
    setBusyId(id);
    try {
      await fn();
    } finally {
      setBusyId(null);
    }
  };

  return (
    <div className="blocked-panel" role="tabpanel" aria-label="Blocked Tasks and Remediation Queue">
      <div className="blocked-toolbar">
        <div className="logs-kind-pills" role="group" aria-label="Filter blockers by category">
          {(
            [
              ["all", `All (${counts.all})`],
              ["dag", `DAG (${counts.dag})`],
              ["stuck", `Stuck (${counts.stuck})`],
              ["errors", `Errors (${counts.errors})`],
              ["paused", `Paused (${counts.paused})`],
              ["alerts", `Alerts/LLM (${counts.alerts})`],
            ] as const
          ).map(([key, label]) => (
            <button
              key={key}
              type="button"
              className={`kind-pill${group === key ? " is-active" : ""}`}
              aria-pressed={group === key}
              onClick={() => setGroup(key)}
            >
              {label}
            </button>
          ))}
        </div>

        <span className="panel-subtitle mono">
          {isReplay
            ? "Read-only Replay (Jump #seq + Focus Map)"
            : liveMutationsAllowed
              ? "Live 1-click remediation enabled"
              : "Offline — live remediation disabled"}
        </span>
      </div>

      <div className="blocked-list">
        {filtered.length === 0 ? (
          <div className="empty-state-box" role="status">
            {items.length === 0
              ? "All clear — no blocked milestones, stuck bots, or active alerts."
              : "No blockers in this category."}
          </div>
        ) : (
          filtered.map((item) => {
            const isBusy = busyId === item.id;
            const showDirectiveComposer = !isReplay && directiveItemId === item.id;
            return (
              <article
                key={item.id}
                className={`blocked-row sev-${item.severity}`}
                data-blocker-category={item.category}
              >
                <div className="blocked-row-main">
                  <div className="blocked-row-info">
                    <div className="blocked-row-head">
                      <span className={`badge blocker-cat-${item.category.toLowerCase()}`}>
                        {categoryBadgeLabel(item.category)}
                      </span>
                      <strong className="mono">{item.title}</strong>
                      {item.nodeId && onInspectNode && (
                        <button
                          type="button"
                          className="log-mini-btn mono"
                          onClick={() => onInspectNode(item.nodeId!)}
                        >
                          Node: {item.nodeId}
                        </button>
                      )}
                      {item.agentId && onSelectAgent && (
                        <button
                          type="button"
                          className="log-mini-btn mono"
                          onClick={() => onSelectAgent(item.agentId!)}
                        >
                          @{item.agentId}
                        </button>
                      )}
                      <span className="panel-subtitle mono">t{item.tick}</span>
                    </div>
                    <div className="blocked-row-detail">{item.detail}</div>
                  </div>

                  <div className="blocked-row-actions">
                    {/* Replay mode: STRICTLY read-only Jump #seq + Focus Map */}
                    {isReplay ? (
                      <>
                        {item.seq !== null && onSeekSeq && (
                          <button
                            type="button"
                            className="btn-info"
                            onClick={() => onSeekSeq(item.seq!)}
                          >
                            Jump #{item.seq}
                          </button>
                        )}
                        {(item.position || item.agentId) && onFocusMap && (
                          <button
                            type="button"
                            onClick={() =>
                              onFocusMap(item.position ?? { x: 0, y: 0 }, item.agentId)
                            }
                          >
                            Focus Map
                          </button>
                        )}
                      </>
                    ) : (
                      <>
                        {(item.position || item.agentId) && onFocusMap && (
                          <button
                            type="button"
                            onClick={() =>
                              onFocusMap(item.position ?? { x: 0, y: 0 }, item.agentId)
                            }
                          >
                            Focus Map
                          </button>
                        )}

                        {(item.category === "DAG_DEGRADED" || item.category === "DAG_BLOCKED") &&
                          item.nodeId &&
                          onRetryNode && (
                            <button
                              type="button"
                              className="btn-accent"
                              disabled={!canMutate || isBusy}
                              onClick={() =>
                                void runRemediation(item.id, () => onRetryNode(item.nodeId!))
                              }
                            >
                              Retry Node
                            </button>
                          )}

                        {(item.category === "AGENT_STUCK" ||
                          item.category === "PATH_OR_TASK_ERROR") &&
                          item.agentId &&
                          onCancelTask && (
                            <button
                              type="button"
                              className="btn-info"
                              disabled={!canMutate || isBusy}
                              onClick={() =>
                                void runRemediation(item.id, () => onCancelTask(item.agentId!))
                              }
                            >
                              Cancel Task
                            </button>
                          )}

                        {item.agentId &&
                          (item.category === "AGENT_STUCK" ||
                            item.category === "PATH_OR_TASK_ERROR" ||
                            item.category === "DAG_DEGRADED" ||
                            item.category === "DAG_BLOCKED") &&
                          onResetBot && (
                            <button
                              type="button"
                              className="btn-danger"
                              disabled={!canMutate || isBusy}
                              onClick={() =>
                                void runRemediation(item.id, () => onResetBot(item.agentId!))
                              }
                            >
                              Reset Bot
                            </button>
                          )}

                        {item.category === "AGENT_PAUSED" && item.agentId && onResumeAgent && (
                          <button
                            type="button"
                            className="btn-accent"
                            disabled={!canMutate || isBusy}
                            onClick={() =>
                              void runRemediation(item.id, () => onResumeAgent(item.agentId!))
                            }
                          >
                            Resume
                          </button>
                        )}

                        {item.category === "LLM_THROTTLED" && onSwitchToHeuristic && (
                          <button
                            type="button"
                            className="btn-accent"
                            disabled={!canMutate || isBusy}
                            onClick={() =>
                              void runRemediation(item.id, () => onSwitchToHeuristic())
                            }
                          >
                            Switch to Heuristic
                          </button>
                        )}

                        {(item.category === "CRISIS_ALERT" || item.category === "DAG_DEGRADED") &&
                          onForceReplan && (
                            <button
                              type="button"
                              className="btn-info"
                              disabled={!canMutate || isBusy}
                              onClick={() =>
                                void runRemediation(item.id, () =>
                                  onForceReplan(`Unblock ${item.title}`),
                                )
                              }
                            >
                              Force Replan
                            </button>
                          )}

                        {item.agentId && onSendDirective && (
                          <button
                            type="button"
                            disabled={!canMutate || isBusy}
                            onClick={() => {
                              if (directiveItemId === item.id) {
                                setDirectiveItemId(null);
                              } else {
                                setDirectiveItemId(item.id);
                                setDirectiveText(
                                  `Unblock ${item.nodeId ?? item.code ?? "current task"}: clear obstacle and retry`,
                                );
                              }
                            }}
                          >
                            Send Unblock Directive
                          </button>
                        )}
                      </>
                    )}
                  </div>
                </div>

                {showDirectiveComposer && item.agentId && onSendDirective && (
                  <div className="blocked-directive-bar">
                    <input
                      type="text"
                      className="filter-input"
                      style={{ flex: 1, width: "auto" }}
                      aria-label={`Unblock directive for ${item.agentId}`}
                      value={directiveText}
                      onChange={(e) => setDirectiveText(e.target.value)}
                      onKeyDown={(e) => {
                        if (e.key === "Enter" && directiveText.trim()) {
                          e.preventDefault();
                          const msg = directiveText.trim();
                          setDirectiveItemId(null);
                          void runRemediation(item.id, () =>
                            onSendDirective(item.agentId!, msg, false),
                          );
                        }
                      }}
                    />
                    <button
                      type="button"
                      className="btn-accent"
                      disabled={!canMutate || !directiveText.trim()}
                      onClick={() => {
                        const msg = directiveText.trim();
                        if (!msg) return;
                        setDirectiveItemId(null);
                        void runRemediation(item.id, () =>
                          onSendDirective(item.agentId!, msg, false),
                        );
                      }}
                    >
                      Send
                    </button>
                  </div>
                )}
              </article>
            );
          })
        )}
      </div>
    </div>
  );
}
