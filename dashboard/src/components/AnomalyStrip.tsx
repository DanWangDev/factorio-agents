import type { AnomalyItem, DashboardMode } from "../types/events";

interface AnomalyStripProps {
  anomalies: AnomalyItem[];
  mode: DashboardMode;
  onJump: (anomaly: AnomalyItem) => void;
}

export function AnomalyStrip({ anomalies, mode, onJump }: AnomalyStripProps) {
  if (anomalies.length === 0) {
    return null;
  }

  const hasError = anomalies.some((item) => item.severity === "error");

  return (
    <section
      className={`anomaly-strip${hasError ? " has-error" : ""}`}
      role="region"
      aria-label="Active anomalies and alerts"
    >
      <span className="anomaly-title">
        {hasError ? "Alerts" : "Notices"} ({anomalies.length})
      </span>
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
