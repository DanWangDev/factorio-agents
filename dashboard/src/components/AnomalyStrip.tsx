import type { AnomalyItem, DashboardMode } from "../types/events";

interface AnomalyStripProps {
  anomalies: AnomalyItem[];
  blockedCount?: number;
  mode: DashboardMode;
  onJump: (anomaly: AnomalyItem) => void;
  onFocusBlockedQueue?: () => void;
}

export function AnomalyStrip({
  anomalies,
  blockedCount = 0,
  mode,
  onJump,
  onFocusBlockedQueue,
}: AnomalyStripProps) {
  if (anomalies.length === 0 && blockedCount === 0) {
    return null;
  }

  const hasError = anomalies.some((item) => item.severity === "error") || blockedCount > 0;

  return (
    <section
      className={`anomaly-strip${hasError ? " has-error" : ""}`}
      role="region"
      aria-label="Active anomalies and alerts"
    >
      {blockedCount > 0 && (
        <button
          type="button"
          className="blocked-attention-pill mono"
          onClick={onFocusBlockedQueue}
          aria-label={`Open Blocked Queue with ${blockedCount} active blockers`}
        >
          ● {blockedCount} Blocked
        </button>
      )}

      {anomalies.length > 0 && (
        <span className="anomaly-title">
          {hasError ? "Alerts" : "Notices"} ({anomalies.length})
        </span>
      )}

      {anomalies.map((item) => (
        <div key={item.id} className={`anomaly-chip sev-${item.severity}`}>
          <strong className="mono">{item.code}</strong>
          {item.agentId && <span className="badge">{item.agentId}</span>}
          <span>{item.message}</span>
          {(item.agentId || (mode === "replay" && item.seq !== null)) && (
            <button
              type="button"
              className="anomaly-jump btn-accent"
              onClick={() => onJump(item)}
              aria-label={`Jump to ${item.agentId ?? item.code}`}
            >
              Jump
            </button>
          )}
        </div>
      ))}
    </section>
  );
}
