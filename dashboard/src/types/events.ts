/**
 * Data contracts aligned with bridge/src/factorio_bridge/models.py and dag.py.
 *
 * EventEnvelope.kind is intentionally extensible so additive Phase 2/3 event
 * kinds render gracefully without runtime errors.
 */

export type KnownEventKind =
  | "telemetry"
  | "agent_action"
  | "agent_thought"
  | "control"
  | "error"
  | "map_landmark"
  | "reservation"
  | "world_event"
  | "alert"
  | "dag_update"
  | "llm_call"
  | "comms";

export type AnalyticsTab = "telemetry" | "comparison" | "blocked" | "logs" | "dag";

export type WorkspaceMode = "map" | "dag" | "split";

export type RightRailTab = "roster" | "comms";

export type MilestoneStatus =
  | "PENDING"
  | "READY"
  | "RUNNING"
  | "DONE"
  | "DEGRADED"
  | "BLOCKED";

export type EventKind = KnownEventKind | (string & {});

export type DashboardMode = "live" | "replay";

export type ConnectionHealthState =
  | "LIVE"
  | "STALE"
  | "FACTORIO OFFLINE"
  | "BRIDGE DISCONNECTED";

export type DirectiveStatus = "queued" | "acknowledged" | "failed";

export type SwarmMode = "auto" | "gemini" | "heuristic";

export type SwarmPreset =
  | "green_science"
  | "smelting"
  | "steam_power"
  | "red_science"
  | "automation";

export type SwarmRunnerStateKind =
  | "idle"
  | "starting"
  | "running"
  | "stopping"
  | "completed"
  | "failed";

export const OKABE_ITO_PALETTE = [
  "#E69F00",
  "#56B4E9",
  "#009E73",
  "#F0E442",
  "#0072B2",
  "#D55E00",
  "#CC79A7",
] as const;

export interface ErrorDetail {
  code: string;
  message: string;
  details: Record<string, unknown>;
  hint: string;
}

export interface Position {
  x: number;
  y: number;
}

export interface ActiveTask {
  task_id: string | null;
  kind: string;
  status?: string;
  target: unknown;
  started_tick: number;
  eta_tick: number | null;
  progress?: number | null;
  path_state?: string | null;
  craft_mode?: string | null;
}

export interface CraftingQueueItem {
  recipe: string;
  count: number;
}

export interface AgentStats {
  mined: number;
  crafted: number;
  placed: number;
}

export interface AgentSummary {
  id: string;
  parent_agent_id: string | null;
  role: string;
  color: string;
  unit_number: number | null;
  position: Position;
  health: number;
  max_health: number;
  paused: boolean;
  active_task: ActiveTask;
  path_waypoints: Position[];
  thought_summary: string;
  inventory: Record<string, number>;
  crafting_queue: CraftingQueueItem[];
  stats: AgentStats;
  owned_entities: number;
  unacknowledged_directives: number;
}

export interface ReservationArea {
  left_top: Position;
  right_bottom: Position;
}

export interface ReservationRecord {
  reservation_id: string;
  agent_id: string;
  label: string;
  color: string;
  area: ReservationArea | null;
  task_key: string | null;
  strict: boolean;
  ttl_s: number;
  created_ts_ms: number;
  expires_ts_ms: number;
}

export interface AgentActivityMetrics {
  actionCount: number;
  errorCount: number;
  errorRate: number;
}

export interface Landmark {
  kind: string;
  name: string;
  x: number;
  y: number;
  agent_id: string | null;
  tick: number;
}

export interface ProductionStats {
  items_produced_total: Record<string, number>;
  items_consumed_total: Record<string, number>;
  items_produced_per_min: Record<string, number>;
  items_consumed_per_min: Record<string, number>;
}

export interface ElectricNetworkSummary {
  network_id: number;
  production_watts: number;
  consumption_watts: number;
  produced_joules: number;
  consumed_joules: number;
}

export interface PowerStats {
  network_count: number;
  production_watts: number;
  consumption_watts: number;
  produced_joules: number;
  consumed_joules: number;
  accumulator_joules: number;
  networks: ElectricNetworkSummary[];
}

export interface ResearchStats {
  current_research: string | null;
  research_progress: number;
  completed_technologies?: string[];
}

export interface TelemetrySnapshot {
  tick: number;
  ups: number;
  map_seed?: number | null;
  overlay_enabled: boolean;
  agents: AgentSummary[];
  landmarks: Landmark[];
  reservations: ReservationRecord[];
  production: ProductionStats;
  power: PowerStats;
  research: ResearchStats;
}

export interface EventEnvelope {
  seq: number;
  ts_ms: number;
  tick: number;
  kind: EventKind;
  agent_id: string | null;
  parent_agent_id: string | null;
  payload: Record<string, unknown>;
}

export interface DirectiveRecord {
  directive_id: string;
  agent_id: string;
  text: string;
  status: DirectiveStatus;
  created_ts_ms: number;
  updated_ts_ms: number;
  ack_note: string | null;
}

export interface DiscreteEventMarker {
  seq: number;
  ts_ms: number;
  tick: number;
  kind: EventKind;
  agent_id: string | null;
  summary: string;
}

export interface RunSummary {
  run_id: string;
  active: boolean;
  size_bytes: number;
  modified_ts_ms: number;
}

export interface RunIndex {
  run_id: string;
  event_count: number;
  first_seq: number | null;
  last_seq: number | null;
  first_tick: number | null;
  last_tick: number | null;
  first_ts_ms: number | null;
  last_ts_ms: number | null;
  duration_ms: number;
  agents: string[];
  markers: DiscreteEventMarker[];
}

export interface RunEventsPage {
  run_id: string;
  events: EventEnvelope[];
  next_seq: number;
  has_more: boolean;
}

export interface HealthStatus {
  bridge_ok: boolean;
  rcon_ok: boolean;
  rcon_error: ErrorDetail | null;
  factorio_version: string | null;
  active_mods: Record<string, string>;
  run_id: string;
  tick: number;
  map_seed?: number | null;
  missed_polls: number;
  overlay_enabled: boolean;
  maintenance_mode?: boolean;
}

export interface AgentTreeNode {
  agent: AgentSummary;
  children: AgentTreeNode[];
  subagentCount: number;
  depth: number;
}

export interface AgentDirectiveSummary {
  latestStatus: DirectiveStatus | null;
  latestText: string | null;
  queuedCount: number;
  acknowledgedCount: number;
  failedCount: number;
}

export interface AnomalyItem {
  id: string;
  severity: "error" | "warning" | "info";
  agentId: string | null;
  seq: number | null;
  tick: number;
  code: string;
  message: string;
}

export interface ProductionSample {
  eventIndex: number;
  seq: number;
  ts_ms: number;
  tick: number;
  producedPerMin: Record<string, number>;
  consumedPerMin: Record<string, number>;
  productionWatts: number;
  consumptionWatts: number;
  networkCount: number;
}

export interface DoneRuleSummary {
  kind: string;
  item?: string | null;
  min_value?: number;
  technology?: string | null;
  agent_id?: string | null;
  zone?: string | null;
  description?: string;
}

export interface InvariantRuleSummary {
  kind: string;
  item?: string | null;
  min_value?: number;
  agent_id?: string | null;
  zone?: string | null;
  degrade_after_s?: number;
  description?: string;
}

export interface RuntimeBlocker {
  code: string;
  message: string;
  agent_id: string | null;
  since_ts_ms: number;
  retry_count: number;
}

export interface MilestoneNode {
  id: string;
  title: string;
  role: string;
  zone: string;
  zone_center?: Position | null;
  priority: number;
  depends_on: string[];
  status: MilestoneStatus;
  assigned_agent_id: string | null;
  done_rule?: DoneRuleSummary | null;
  invariant_rule?: InvariantRuleSummary | null;
  degraded_reason: string | null;
  blocker?: RuntimeBlocker | null;
  blocked_by: string[];
  invariant_summary: string;
}

export interface DagPatchRecord {
  dag_version: number;
  base_dag_version: number;
  scope: string;
  reason: string;
  author: string;
  critical_override: boolean;
  op_count: number;
  summary: string;
  applied_ts_ms: number;
}

export interface DagSnapshot {
  dag_version: number;
  goal: string;
  preset?: string | null;
  mode?: string | null;
  runner_state?: string | null;
  map_seed?: number | null;
  coordinator_llm_calls: number;
  tick: number;
  updated_ts_ms: number;
  status_counts: Record<string, number>;
  nodes: MilestoneNode[];
  assignments: Record<string, string>;
  patch_history: DagPatchRecord[];
}

export interface ConnectionHealthInfo {
  state: ConnectionHealthState;
  detail: string;
  staleSeconds?: number;
}

export interface SwarmControlState {
  goal: string;
  goal_version: number;
  preset: string;
  mode?: string | null;
  policy_mode: "gemini" | "heuristic";
  effective_policy_mode?: string | null;
  runner_state?: string | null;
  llm_frozen: boolean;
  auto_expand_phases: boolean;
  budget_cap_usd: number;
  max_rpm: number;
  updated_ts_ms: number;
}

export interface SwarmControlUpdatePayload {
  goal?: string;
  preset?: string;
  mode?: string;
  policy_mode?: "gemini" | "heuristic";
  effective_policy_mode?: string;
  runner_state?: SwarmRunnerStateKind;
  llm_frozen?: boolean;
  auto_expand_phases?: boolean;
  budget_cap_usd?: number;
  max_rpm?: number;
}

export type SwarmCommandKind =
  | "reset_bot"
  | "retry_node"
  | "force_replan"
  | "inject_fault"
  | "save_checkpoint"
  | "stop_swarm";

export type DrillKind = "furnace_loss" | "power_outage" | "defense_drill";

export interface WorldResetRequest {
  seed?: number | null;
  peaceful_mode?: boolean | null;
  timeout_s?: number;
  stop_swarm?: boolean;
}

export interface WorldResetResponse {
  ok: boolean;
  run_id: string;
  tick: number;
  map_seed: number | null;
  peaceful_mode: boolean | null;
  active_mods: Record<string, string>;
  swarm_stopped: boolean;
}

export interface SwarmLaunchRequest {
  mode?: SwarmMode;
  preset?: SwarmPreset;
  goal?: string | null;
  model?: string;
  coordinator_model?: string;
  duration_s?: number;
  inject_fault?: boolean;
  skip_cleanup?: boolean;
  budget_cap_usd?: number | null;
  max_rpm?: number | null;
  broker_url?: string | null;
}

export interface SwarmStopRequest {
  timeout_s?: number;
  cleanup_agents?: boolean;
}

export interface MacroStepStatus {
  step: string;
  status: "pending" | "running" | "completed" | "failed" | "skipped";
  started_ts_ms?: number | null;
  ended_ts_ms?: number | null;
  detail: string;
  error?: string | null;
}

export interface MacroStatus {
  macro_id: string;
  kind: string;
  status: "running" | "completed" | "failed";
  current_step?: string | null;
  started_ts_ms: number;
  ended_ts_ms?: number | null;
  steps: MacroStepStatus[];
  result?: Record<string, unknown> | null;
  error?: ErrorDetail | null;
}

export interface SwarmRunnerStatus {
  state: SwarmRunnerStateKind;
  pid: number | null;
  started_ts_ms: number | null;
  ended_ts_ms: number | null;
  exit_code: number | null;
  config: Record<string, unknown> | null;
  gemini_key_available: boolean;
  active_macro: MacroStatus | null;
  recent_logs: string[];
}

export interface ResetAndRunMacroRequest {
  seed?: number | null;
  peaceful_mode?: boolean | null;
  reset_timeout_s?: number;
  mode?: SwarmMode;
  preset?: SwarmPreset;
  goal?: string | null;
  model?: string;
  coordinator_model?: string;
  duration_s?: number;
  inject_fault?: boolean;
  skip_cleanup?: boolean;
  budget_cap_usd?: number | null;
  max_rpm?: number | null;
  llm_frozen?: boolean;
  auto_expand_phases?: boolean;
  broker_url?: string | null;
}

export interface RunMetadataRequest {
  goal?: string | null;
  mode?: string | null;
  worker_model?: string | null;
  coordinator_model?: string | null;
  checkpoint_name?: string | null;
  tags?: string[] | null;
  notes?: string | null;
}

export interface RunMetadataRecord {
  run_id: string;
  started_ts_ms: number;
  goal: string;
  mode: string;
  worker_model: string;
  coordinator_model: string;
  checkpoint_name: string;
  tags: string[];
  notes: string;
  updated_ts_ms: number;
}

export interface LlmCallRecord {
  agent_id: string;
  role: string;
  model: string;
  purpose: string;
  latency_ms: number;
  input_tokens: number;
  output_tokens: number;
  cached_tokens: number;
  est_cost_usd: number;
  status: "ok" | "error" | "rate_limited" | "fallback";
  digest_summary?: string | null;
  decision?: string | null;
  rationale?: string | null;
  error_code?: string | null;
  ts_ms: number;
}

export interface LlmSummary {
  total_calls: number;
  error_calls: number;
  rate_limited_calls: number;
  total_input_tokens: number;
  total_output_tokens: number;
  total_cached_tokens: number;
  total_est_cost_usd: number;
  avg_latency_ms: number;
  calls_last_minute: number;
  by_agent: Record<string, number>;
  by_model: Record<string, number>;
  recent_calls: LlmCallRecord[];
}

export interface CommEventFlash {
  id: string;
  seq: number;
  tick: number;
  ts_ms: number;
  commKind: "direct" | "broadcast";
  fromAgentId: string;
  toAgentId: string | null;
  message: string;
  fromPosition: Position | null;
  toPosition: Position | null;
  color: string;
}

export interface SpawnAgentPayload {
  agent_id: string;
  parent_agent_id?: string | null;
  role?: string;
  color?: string | null;
  starter_kit?: "freeplay" | "empty";
  position?: Position;
}

export type LogSeverityFilter = "all" | "error" | "warn" | "info";

export interface LogFilterOptions {
  agentFilter: string; // "all" | "selected" | specific agent_id
  selectedAgentId: string | null;
  enabledKinds: ReadonlySet<string>;
  severity: LogSeverityFilter;
  search: string;
}

const HEX_COLOR_RE = /^#[0-9A-Fa-f]{6}$/;

export function resolveAgentColor(
  agent: { id: string; color?: string | null },
  fallbackIndex = 0,
): string {
  if (agent.color && HEX_COLOR_RE.test(agent.color)) {
    return agent.color;
  }
  let hash = fallbackIndex;
  for (let i = 0; i < agent.id.length; i += 1) {
    hash = (hash * 31 + agent.id.charCodeAt(i)) >>> 0;
  }
  return OKABE_ITO_PALETTE[hash % OKABE_ITO_PALETTE.length];
}
