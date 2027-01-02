import { useMemo, useState } from "react";
import type { BlockedItem } from "../lib/blocked";
import { OKABE_ITO_PALETTE } from "../types/events";
import type {
  AgentActivityMetrics,
  AgentSummary,
  AgentTreeNode,
  AnalyticsTab,
  DagSnapshot,
  DashboardMode,
  EventEnvelope,
  LlmSummary,
  Position,
  PowerStats,
  ProductionSample,
  ReservationRecord,
} from "../types/events";
import { AgentComparison } from "./AgentComparison";
import { BlockedQueuePanel } from "./BlockedQueuePanel";
import { DagProgressView } from "./DagProgressView";
import { LiveLogsPanel } from "./LiveLogsPanel";

type RateMetric = "produced" | "consumed";
type TimeWindow = "1m" | "5m" | "15m" | "all";

interface RankedTelemetryItem {
  name: string;
  color: string;
}

interface TelemetryChartsProps {
  mode?: DashboardMode;
  runKey?: string;
  series: ProductionSample[];
  power: PowerStats | null;
  agents: AgentSummary[];
  agentTree?: AgentTreeNode[];
  reservations?: ReservationRecord[];
  activityByAgent?: Record<string, AgentActivityMetrics>;
  dagSnapshot?: DagSnapshot | null;
  blockedItems?: BlockedItem[];
  events?: EventEnvelope[];
  llmSummary?: LlmSummary | null;
  liveMutationsAllowed?: boolean;
  onRetryNode?: (nodeId: string) => Promise<boolean>;
  onCancelTask?: (agentId: string) => Promise<boolean>;
  onResetBot?: (agentId: string) => Promise<boolean>;
  onResumeAgent?: (agentId: string) => Promise<boolean>;
  onSwitchToHeuristic?: () => Promise<boolean>;
  onForceReplan?: (note?: string) => Promise<boolean>;
  onSendDirective?: (agentId: string, text: string, pause: boolean) => Promise<boolean>;
  onFocusMap?: (pos: Position, agentId?: string | null) => void;
  onInspectNode?: (nodeId: string) => void;
  onSeekSeq?: (seq: number) => void;
  logSearchRef?: React.RefObject<HTMLInputElement | null>;
  activeTab?: AnalyticsTab;
  onTabChange?: (tab: AnalyticsTab) => void;
  dockExpanded?: boolean;
  onToggleDockExpanded?: () => void;
  selectedAgentId: string | null;
  onSelectAgent: (agentId: string) => void;
  initialHiddenItems?: Record<string, boolean>;
  initialTab?: AnalyticsTab;
}

const WINDOW_MS: Record<TimeWindow, number | null> = {
  "1m": 60_000,
  "5m": 300_000,
  "15m": 900_000,
  all: null,
};

function formatWatts(watts: number): string {
  const abs = Math.abs(watts);
  if (abs >= 1_000_000) return `${(watts / 1_000_000).toFixed(2)} MW`;
  if (abs >= 1_000) return `${(watts / 1_000).toFixed(1)} kW`;
  return `${Math.round(watts)} W`;
}

function formatJoules(joules: number): string {
  const abs = Math.abs(joules);
  if (abs >= 1_000_000) return `${(joules / 1_000_000).toFixed(2)} MJ`;
  if (abs >= 1_000) return `${(joules / 1_000).toFixed(1)} kJ`;
  return `${Math.round(joules)} J`;
}

export function TelemetryCharts({
  mode = "live",
  runKey = "",
  series,
  power,
  agents,
  agentTree = [],
  reservations = [],
  activityByAgent = {},
  dagSnapshot = null,
  blockedItems = [],
  events = [],
  llmSummary = null,
  liveMutationsAllowed = false,
  onRetryNode,
  onCancelTask,
  onResetBot,
  onResumeAgent,
  onSwitchToHeuristic,
  onForceReplan,
  onSendDirective,
  onFocusMap,
  onInspectNode,
  onSeekSeq,
  logSearchRef,
  activeTab: controlledTab,
  onTabChange,
  dockExpanded = false,
  onToggleDockExpanded,
  selectedAgentId,
  onSelectAgent,
  initialHiddenItems,
  initialTab = "telemetry",
}: TelemetryChartsProps) {
  const [uncontrolledTab, setUncontrolledTab] = useState<AnalyticsTab>(initialTab);
  const activeTab = controlledTab ?? uncontrolledTab;
  const setActiveTab = (next: AnalyticsTab) => {
    if (onTabChange) {
      onTabChange(next);
    } else {
      setUncontrolledTab(next);
    }
  };
  const [metric, setMetric] = useState<RateMetric>("produced");
  const [timeWindow, setTimeWindow] = useState<TimeWindow>("5m");
  const [itemFilter, setItemFilter] = useState("");
  const [hiddenItems, setHiddenItems] = useState<Record<string, boolean>>(
    () => initialHiddenItems ?? {},
  );

  const filteredSeries = useMemo(() => {
    if (series.length === 0) return [];
    const span = WINDOW_MS[timeWindow];
    if (span === null) return series;
    const latestTs = series[series.length - 1].ts_ms;
    return series.filter((sample) => latestTs - sample.ts_ms <= span);
  }, [series, timeWindow]);

  const rankedItems = useMemo<RankedTelemetryItem[]>(() => {
    const latestScore = new Map<string, number>();
    for (const sample of filteredSeries) {
      const rates = metric === "produced" ? sample.producedPerMin : sample.consumedPerMin;
      for (const [name, value] of Object.entries(rates)) {
        const prev = latestScore.get(name) ?? 0;
        latestScore.set(name, Math.max(prev, Number(value) || 0));
      }
    }
    const query = itemFilter.trim().toLowerCase();
    return Array.from(latestScore.entries())
      .filter(([name]) => !query || name.toLowerCase().includes(query))
      .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
      .slice(0, 5)
      .map(([name], idx) => ({
        name,
        color: OKABE_ITO_PALETTE[idx % OKABE_ITO_PALETTE.length],
      }));
  }, [filteredSeries, itemFilter, metric]);

  const visibleItems = useMemo(
    () => rankedItems.filter((item) => !hiddenItems[item.name]),
    [rankedItems, hiddenItems],
  );

  const chartGeometry = useMemo(() => {
    const svgW = 560;
    const svgH = 128;
    const padL = 42;
    const padR = 12;
    const padT = 10;
    const padB = 20;
    const plotW = svgW - padL - padR;
    const plotH = svgH - padT - padB;

    let maxVal = 0;
    for (const sample of filteredSeries) {
      const rates = metric === "produced" ? sample.producedPerMin : sample.consumedPerMin;
      for (const { name } of visibleItems) {
        const val = Number(rates[name]) || 0;
        if (val > maxVal) maxVal = val;
      }
    }
    const yMax = maxVal > 0 ? Math.ceil(maxVal * 1.15) : 10;

    const paths = visibleItems.map(({ name, color }) => {
      const coords = filteredSeries.map((sample, sIdx) => {
        const x =
          filteredSeries.length <= 1
            ? padL + plotW / 2
            : padL + (sIdx / (filteredSeries.length - 1)) * plotW;
        const rates = metric === "produced" ? sample.producedPerMin : sample.consumedPerMin;
        const val = Number(rates[name]) || 0;
        const y = padT + plotH - (val / yMax) * plotH;
        return { x, y };
      });
      return {
        name,
        color,
        points: coords.map((c) => `${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(" "),
        singlePoint: coords.length === 1 ? coords[0] : null,
        latest:
          filteredSeries.length > 0
            ? Number(
                (metric === "produced"
                  ? filteredSeries[filteredSeries.length - 1].producedPerMin
                  : filteredSeries[filteredSeries.length - 1].consumedPerMin)[name],
              ) || 0
            : 0,
      };
    });

    return { svgW, svgH, padL, padR, padT, padB, plotW, plotH, yMax, paths };
  }, [filteredSeries, metric, visibleItems]);

  const hasElectricNetwork =
    power !== null && (power.network_count > 0 || power.networks.length > 0);
  const utilizationPct =
    hasElectricNetwork && power && power.production_watts > 0
      ? Math.min(100, (power.consumption_watts / power.production_watts) * 100)
      : 0;
  const meterClass =
    utilizationPct >= 95 ? "is-over" : utilizationPct >= 80 ? "is-warn" : "";

  return (
    <section className="analytics-dock" aria-label="Analytics Dock">
      <div className="dock-tabs">
        <div className="dock-tab-list" role="tablist" aria-label="Analytics views">
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "telemetry"}
            className={`dock-tab-btn${activeTab === "telemetry" ? " is-active" : ""}`}
            onClick={() => setActiveTab("telemetry")}
          >
            Telemetry
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "comparison"}
            className={`dock-tab-btn${activeTab === "comparison" ? " is-active" : ""}`}
            onClick={() => setActiveTab("comparison")}
          >
            Agent Comparison
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "blocked"}
            className={`dock-tab-btn${activeTab === "blocked" ? " is-active" : ""}${
              blockedItems.length > 0 ? " has-blockers" : ""
            }`}
            onClick={() => setActiveTab("blocked")}
          >
            Blocked
            {blockedItems.length > 0 && (
              <span className="dock-count-badge mono">{blockedItems.length}</span>
            )}
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "logs"}
            className={`dock-tab-btn${activeTab === "logs" ? " is-active" : ""}`}
            onClick={() => setActiveTab("logs")}
          >
            Live Logs
          </button>
        </div>
        <div className="control-group" style={{ gap: "8px" }}>
          <span className="panel-subtitle mono">
            {series.length} sample{series.length === 1 ? "" : "s"}
          </span>
          {onToggleDockExpanded && (
            <button
              type="button"
              className="chevron-btn mono"
              onClick={onToggleDockExpanded}
              title={dockExpanded ? "Compact analytics dock" : "Expand analytics dock"}
              aria-label={dockExpanded ? "Compact analytics dock" : "Expand analytics dock"}
            >
              {dockExpanded ? "▾ Compact" : "▴ Expand"}
            </button>
          )}
        </div>
      </div>

      {activeTab === "telemetry" ? (
        <div className="telemetry-body" role="tabpanel" aria-label="Telemetry charts">
          <div className="chart-section">
            <div className="chart-toolbar">
              <div className="control-group" style={{ gap: "6px" }}>
                <span className="panel-title">Items / min (Top 5)</span>
                <div className="window-pills" role="group" aria-label="Production or consumption metric">
                  <button
                    type="button"
                    className={metric === "produced" ? "is-active" : ""}
                    onClick={() => setMetric("produced")}
                  >
                    Prod
                  </button>
                  <button
                    type="button"
                    className={metric === "consumed" ? "is-active" : ""}
                    onClick={() => setMetric("consumed")}
                  >
                    Cons
                  </button>
                </div>
              </div>

              <div className="control-group" style={{ gap: "6px" }}>
                <input
                  type="search"
                  className="filter-input"
                  placeholder="Filter items..."
                  aria-label="Filter items in telemetry chart"
                  value={itemFilter}
                  onChange={(e) => setItemFilter(e.target.value)}
                />
                <div className="window-pills" role="group" aria-label="Telemetry time window">
                  {(["1m", "5m", "15m", "all"] as const).map((win) => (
                    <button
                      key={win}
                      type="button"
                      className={timeWindow === win ? "is-active" : ""}
                      onClick={() => setTimeWindow(win)}
                    >
                      {win === "all" ? "All" : win}
                    </button>
                  ))}
                </div>
              </div>
            </div>

            <div className="chart-canvas-wrap">
              {rankedItems.length === 0 ? (
                <div className="empty-state-box">
                  {itemFilter.trim()
                    ? `No items matching "${itemFilter.trim()}"`
                    : "No items produced yet"}
                </div>
              ) : (
                <svg
                  className="chart-svg"
                  viewBox={`0 0 ${chartGeometry.svgW} ${chartGeometry.svgH}`}
                  preserveAspectRatio="none"
                  role="img"
                  aria-label={`Item ${metric} per minute chart`}
                >
                  {[0, 0.5, 1].map((frac) => {
                    const y = chartGeometry.padT + chartGeometry.plotH * (1 - frac);
                    const labelVal = Math.round(chartGeometry.yMax * frac);
                    return (
                      <g key={frac}>
                        <line
                          x1={chartGeometry.padL}
                          y1={y}
                          x2={chartGeometry.svgW - chartGeometry.padR}
                          y2={y}
                          stroke="#2A2F38"
                          strokeWidth="1"
                        />
                        <text
                          x={chartGeometry.padL - 6}
                          y={y + 3}
                          textAnchor="end"
                          fill="#6E7785"
                          fontSize="9"
                          fontFamily="JetBrains Mono, Consolas, monospace"
                        >
                          {labelVal}
                        </text>
                      </g>
                    );
                  })}
                  {chartGeometry.paths.map((seriesLine) =>
                    seriesLine.singlePoint ? (
                      <circle
                        key={seriesLine.name}
                        cx={seriesLine.singlePoint.x.toFixed(1)}
                        cy={seriesLine.singlePoint.y.toFixed(1)}
                        r={3}
                        fill={seriesLine.color}
                      />
                    ) : (
                      <polyline
                        key={seriesLine.name}
                        fill="none"
                        stroke={seriesLine.color}
                        strokeWidth="2"
                        strokeLinejoin="round"
                        points={seriesLine.points}
                      />
                    ),
                  )}
                </svg>
              )}
            </div>

            {rankedItems.length > 0 && (
              <div className="chart-legend mono">
                {rankedItems.map(({ name, color }) => {
                  const isHidden = Boolean(hiddenItems[name]);
                  const latestRate =
                    filteredSeries.length > 0
                      ? Number(
                          (metric === "produced"
                            ? filteredSeries[filteredSeries.length - 1].producedPerMin
                            : filteredSeries[filteredSeries.length - 1].consumedPerMin)[name],
                        ) || 0
                      : 0;
                  return (
                    <button
                      key={name}
                      type="button"
                      className={`legend-pill${isHidden ? " is-muted" : ""}`}
                      onClick={() =>
                        setHiddenItems((prev) => ({ ...prev, [name]: !prev[name] }))
                      }
                    >
                      <span className="legend-dot" style={{ backgroundColor: color }} />
                      <span>{name}</span>
                      <strong style={{ color: "var(--text-primary)" }}>
                        {latestRate.toFixed(1)}/m
                      </strong>
                    </button>
                  );
                })}
              </div>
            )}
          </div>

          <div className="power-section" aria-label="Electric network status">
            <div className="chart-toolbar">
              <span className="panel-title">Electric Network</span>
              {hasElectricNetwork && power && (
                <span className="panel-subtitle mono">
                  {power.network_count} grid{power.network_count === 1 ? "" : "s"}
                </span>
              )}
            </div>

            {!hasElectricNetwork || !power ? (
              <div className="empty-state-box" role="status">
                No electric network detected yet
              </div>
            ) : (
              <div style={{ display: "flex", flexDirection: "column", gap: "8px" }}>
                <div className="power-meter-track" aria-label={`Power load ${Math.round(utilizationPct)}%`}>
                  <div
                    className={`power-meter-fill ${meterClass}`}
                    style={{ width: `${utilizationPct}%` }}
                  />
                </div>
                <div className="agent-meta-grid mono">
                  <div className="meta-cell">
                    <div className="meta-cell-label">Production</div>
                    <div style={{ color: "var(--status-active)" }}>
                      {formatWatts(power.production_watts)}
                    </div>
                  </div>
                  <div className="meta-cell">
                    <div className="meta-cell-label">Consumption</div>
                    <div style={{ color: "var(--accent-amber)" }}>
                      {formatWatts(power.consumption_watts)}
                    </div>
                  </div>
                  <div className="meta-cell">
                    <div className="meta-cell-label">Load</div>
                    <div>{utilizationPct.toFixed(0)}%</div>
                  </div>
                  <div className="meta-cell">
                    <div className="meta-cell-label">Accumulators</div>
                    <div>{formatJoules(power.accumulator_joules)}</div>
                  </div>
                </div>
              </div>
            )}
          </div>
        </div>
      ) : activeTab === "comparison" ? (
        <AgentComparison
          agents={agents}
          agentTree={agentTree}
          reservations={reservations}
          activityByAgent={activityByAgent}
          selectedAgentId={selectedAgentId}
          onSelectAgent={onSelectAgent}
        />
      ) : activeTab === "blocked" ? (
        <BlockedQueuePanel
          mode={mode}
          items={blockedItems}
          liveMutationsAllowed={liveMutationsAllowed}
          onRetryNode={onRetryNode}
          onCancelTask={onCancelTask}
          onResetBot={onResetBot}
          onResumeAgent={onResumeAgent}
          onSwitchToHeuristic={onSwitchToHeuristic}
          onForceReplan={onForceReplan}
          onSendDirective={onSendDirective}
          onFocusMap={onFocusMap}
          onSeekSeq={onSeekSeq}
          onSelectAgent={onSelectAgent}
          onInspectNode={onInspectNode}
        />
      ) : activeTab === "dag" ? (
        <DagProgressView
          dagSnapshot={dagSnapshot}
          selectedAgentId={selectedAgentId}
          onSelectAgent={onSelectAgent}
        />
      ) : (
        <LiveLogsPanel
          mode={mode}
          runKey={runKey}
          events={events}
          agents={agents}
          selectedAgentId={selectedAgentId}
          llmSummary={llmSummary}
          onSelectAgent={onSelectAgent}
          onSeekSeq={onSeekSeq}
          searchInputRef={logSearchRef}
        />
      )}
    </section>
  );
}
