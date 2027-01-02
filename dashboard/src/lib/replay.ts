import type {
  AgentActivityMetrics,
  AgentDirectiveSummary,
  AgentSummary,
  AgentTreeNode,
  AnomalyItem,
  CommEventFlash,
  ConnectionHealthInfo,
  ConnectionHealthState,
  DagPatchRecord,
  DagSnapshot,
  DashboardMode,
  DirectiveStatus,
  DiscreteEventMarker,
  EventEnvelope,
  HealthStatus,
  LlmCallRecord,
  LlmSummary,
  LogFilterOptions,
  MilestoneNode,
  MilestoneStatus,
  Position,
  ProductionSample,
  ReservationArea,
  ReservationRecord,
  TelemetrySnapshot,
} from "../types/events";
import { resolveAgentColor } from "../types/events";

export const MAX_TRAIL_STEPS = 60;
export const MAX_AGENT_RECENT_EVENTS = 10;
export const COMM_FLASH_WINDOW_TICKS = 180;
export const COMM_FLASH_WINDOW_MS = 3500;

export const ALL_LOG_KINDS = [
  "comms",
  "llm_call",
  "agent_action",
  "error",
  "world_event",
  "alert",
  "dag_update",
  "control",
  "reservation",
  "agent_thought",
  "map_landmark",
  "telemetry",
] as const;

export const DEFAULT_LOG_KINDS: readonly string[] = ALL_LOG_KINDS.filter(
  (kind) => kind !== "telemetry" && kind !== "map_landmark",
);

export interface ParsedJsonlResult {
  events: EventEnvelope[];
  malformedCount: number;
}

export interface ReplayTimeline {
  events: EventEnvelope[];
  telemetryIndices: number[];
  dagIndices: number[];
  commsIndices: number[];
  llmCallIndices: number[];
  discreteIndices: number[];
  markers: DiscreteEventMarker[];
  productionSamples: ProductionSample[];
  eventIndexBySeq: Map<number, number>;
}

export interface ReconstructedState {
  cursorIndex: number;
  currentSeq: number | null;
  currentTick: number;
  currentTsMs: number | null;
  snapshot: TelemetrySnapshot | null;
  dagSnapshot: DagSnapshot | null;
  agentTree: AgentTreeNode[];
  trails: Record<string, Position[]>;
  reservations: ReservationRecord[];
  activeComms: CommEventFlash[];
  eventsUpToCursor: EventEnvelope[];
  activityByAgent: Record<string, AgentActivityMetrics>;
  series: ProductionSample[];
  markers: DiscreteEventMarker[];
  anomalies: AnomalyItem[];
  recentEventsByAgent: Record<string, EventEnvelope[]>;
  recentGlobalEvents: EventEnvelope[];
  directivesByAgent: Record<string, AgentDirectiveSummary>;
  latestThoughtByAgent: Record<string, string>;
}

export function createEmptyTelemetrySnapshot(): TelemetrySnapshot {
  return {
    tick: 0,
    ups: 0,
    overlay_enabled: true,
    agents: [],
    landmarks: [],
    reservations: [],
    production: {
      items_produced_total: {},
      items_consumed_total: {},
      items_produced_per_min: {},
      items_consumed_per_min: {},
    },
    power: {
      network_count: 0,
      production_watts: 0,
      consumption_watts: 0,
      produced_joules: 0,
      consumed_joules: 0,
      accumulator_joules: 0,
      networks: [],
    },
    research: {
      current_research: null,
      research_progress: 0,
    },
  };
}

export function normalizeAgentSummary(raw: Partial<AgentSummary>, idx = 0): AgentSummary {
  const id = typeof raw.id === "string" ? raw.id : `agent-${idx}`;
  return {
    id,
    parent_agent_id: typeof raw.parent_agent_id === "string" && raw.parent_agent_id.length > 0
      ? raw.parent_agent_id
      : null,
    role: typeof raw.role === "string" && raw.role.length > 0 ? raw.role : "engineer",
    color: resolveAgentColor({ id, color: raw.color }, idx),
    unit_number: typeof raw.unit_number === "number" ? raw.unit_number : null,
    position: {
      x: typeof raw.position?.x === "number" ? raw.position.x : 0,
      y: typeof raw.position?.y === "number" ? raw.position.y : 0,
    },
    health: typeof raw.health === "number" ? raw.health : 0,
    max_health: typeof raw.max_health === "number" && raw.max_health > 0 ? raw.max_health : 250,
    paused: Boolean(raw.paused),
    active_task: raw.active_task
      ? {
          task_id: raw.active_task.task_id ?? null,
          kind: raw.active_task.kind || "idle",
          status: raw.active_task.status,
          target: raw.active_task.target ?? null,
          started_tick: raw.active_task.started_tick ?? 0,
          eta_tick: raw.active_task.eta_tick ?? null,
          progress: raw.active_task.progress ?? null,
          path_state: raw.active_task.path_state ?? null,
          craft_mode: raw.active_task.craft_mode ?? null,
        }
      : {
          task_id: null,
          kind: "idle",
          target: null,
          started_tick: 0,
          eta_tick: null,
        },
    path_waypoints: Array.isArray(raw.path_waypoints) ? raw.path_waypoints : [],
    thought_summary: typeof raw.thought_summary === "string" ? raw.thought_summary : "",
    inventory: raw.inventory && typeof raw.inventory === "object" && !Array.isArray(raw.inventory)
      ? raw.inventory
      : {},
    crafting_queue: Array.isArray(raw.crafting_queue) ? raw.crafting_queue : [],
    stats: {
      mined: raw.stats?.mined ?? 0,
      crafted: raw.stats?.crafted ?? 0,
      placed: raw.stats?.placed ?? 0,
    },
    owned_entities: typeof raw.owned_entities === "number" ? raw.owned_entities : 0,
    unacknowledged_directives: typeof raw.unacknowledged_directives === "number"
      ? raw.unacknowledged_directives
      : 0,
  };
}

export function normalizeReservationRecord(raw: unknown): ReservationRecord | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return null;
  }
  const obj = raw as Record<string, unknown>;
  if (typeof obj.reservation_id !== "string" || typeof obj.agent_id !== "string") {
    return null;
  }
  let area: ReservationArea | null = null;
  if (obj.area && typeof obj.area === "object" && !Array.isArray(obj.area)) {
    const a = obj.area as Record<string, unknown>;
    const lt = a.left_top as Record<string, unknown> | undefined;
    const rb = a.right_bottom as Record<string, unknown> | undefined;
    if (
      lt &&
      rb &&
      typeof lt.x === "number" &&
      typeof lt.y === "number" &&
      typeof rb.x === "number" &&
      typeof rb.y === "number"
    ) {
      area = {
        left_top: { x: Math.min(lt.x, rb.x), y: Math.min(lt.y, rb.y) },
        right_bottom: { x: Math.max(lt.x, rb.x), y: Math.max(lt.y, rb.y) },
      };
    }
  }
  return {
    reservation_id: obj.reservation_id,
    agent_id: obj.agent_id,
    label: typeof obj.label === "string" && obj.label.length > 0 ? obj.label : "zone",
    color: resolveAgentColor({
      id: obj.agent_id,
      color: typeof obj.color === "string" ? obj.color : null,
    }),
    area,
    task_key: typeof obj.task_key === "string" && obj.task_key.length > 0 ? obj.task_key : null,
    strict: Boolean(obj.strict),
    ttl_s: typeof obj.ttl_s === "number" ? obj.ttl_s : 120,
    created_ts_ms: typeof obj.created_ts_ms === "number" ? obj.created_ts_ms : 0,
    expires_ts_ms: typeof obj.expires_ts_ms === "number" ? obj.expires_ts_ms : 0,
  };
}

const VALID_MILESTONE_STATUSES = new Set<MilestoneStatus>([
  "PENDING",
  "READY",
  "RUNNING",
  "DONE",
  "DEGRADED",
  "BLOCKED",
]);

export function normalizeDagSnapshot(raw: unknown): DagSnapshot | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return null;
  }
  const obj = raw as Record<string, unknown>;
  const rawNodes = Array.isArray(obj.nodes) ? obj.nodes : [];
  const nodes: MilestoneNode[] = [];
  const computedCounts: Record<string, number> = {
    PENDING: 0,
    READY: 0,
    RUNNING: 0,
    DONE: 0,
    DEGRADED: 0,
    BLOCKED: 0,
  };
  for (const item of rawNodes) {
    if (!item || typeof item !== "object" || Array.isArray(item)) {
      continue;
    }
    const n = item as Record<string, unknown>;
    if (typeof n.id !== "string" || n.id.length === 0) {
      continue;
    }
    const rawStatus = typeof n.status === "string" ? n.status.toUpperCase() : "PENDING";
    const status: MilestoneStatus = VALID_MILESTONE_STATUSES.has(rawStatus as MilestoneStatus)
      ? (rawStatus as MilestoneStatus)
      : "PENDING";
    computedCounts[status] = (computedCounts[status] ?? 0) + 1;

    nodes.push({
      id: n.id,
      title: typeof n.title === "string" ? n.title : "",
      role: typeof n.role === "string" && n.role.length > 0 ? n.role : "engineer",
      zone: typeof n.zone === "string" && n.zone.length > 0 ? n.zone : "origin",
      zone_center:
        n.zone_center && typeof n.zone_center === "object" && !Array.isArray(n.zone_center)
          ? {
              x: Number((n.zone_center as Record<string, unknown>).x) || 0,
              y: Number((n.zone_center as Record<string, unknown>).y) || 0,
            }
          : null,
      priority: typeof n.priority === "number" ? n.priority : 50,
      depends_on: Array.isArray(n.depends_on)
        ? n.depends_on.filter((d): d is string => typeof d === "string")
        : [],
      status,
      assigned_agent_id:
        typeof n.assigned_agent_id === "string" && n.assigned_agent_id.length > 0
          ? n.assigned_agent_id
          : null,
      done_rule:
        n.done_rule && typeof n.done_rule === "object" && !Array.isArray(n.done_rule)
          ? (n.done_rule as MilestoneNode["done_rule"])
          : null,
      invariant_rule:
        n.invariant_rule && typeof n.invariant_rule === "object" && !Array.isArray(n.invariant_rule)
          ? (n.invariant_rule as MilestoneNode["invariant_rule"])
          : null,
      degraded_reason:
        typeof n.degraded_reason === "string" && n.degraded_reason.length > 0
          ? n.degraded_reason
          : null,
      blocker:
        n.blocker && typeof n.blocker === "object" && !Array.isArray(n.blocker)
          ? {
              code:
                typeof (n.blocker as Record<string, unknown>).code === "string"
                  ? String((n.blocker as Record<string, unknown>).code)
                  : "BLOCKER",
              message:
                typeof (n.blocker as Record<string, unknown>).message === "string"
                  ? String((n.blocker as Record<string, unknown>).message)
                  : "",
              agent_id:
                typeof (n.blocker as Record<string, unknown>).agent_id === "string"
                  ? String((n.blocker as Record<string, unknown>).agent_id)
                  : null,
              since_ts_ms:
                typeof (n.blocker as Record<string, unknown>).since_ts_ms === "number"
                  ? Number((n.blocker as Record<string, unknown>).since_ts_ms)
                  : 0,
              retry_count:
                typeof (n.blocker as Record<string, unknown>).retry_count === "number"
                  ? Number((n.blocker as Record<string, unknown>).retry_count)
                  : 0,
            }
          : null,
      blocked_by: Array.isArray(n.blocked_by)
        ? n.blocked_by.filter((b): b is string => typeof b === "string")
        : [],
      invariant_summary: typeof n.invariant_summary === "string" ? n.invariant_summary : "",
    });
  }

  const rawHistory = Array.isArray(obj.patch_history) ? obj.patch_history : [];
  const patchHistory: DagPatchRecord[] = [];
  for (const item of rawHistory) {
    if (!item || typeof item !== "object" || Array.isArray(item)) {
      continue;
    }
    const p = item as Record<string, unknown>;
    patchHistory.push({
      dag_version: typeof p.dag_version === "number" ? p.dag_version : 1,
      base_dag_version: typeof p.base_dag_version === "number" ? p.base_dag_version : 0,
      scope: typeof p.scope === "string" ? p.scope : "global",
      reason: typeof p.reason === "string" ? p.reason : "",
      author: typeof p.author === "string" ? p.author : "coord-1",
      critical_override: Boolean(p.critical_override),
      op_count: typeof p.op_count === "number" ? p.op_count : 0,
      summary: typeof p.summary === "string" ? p.summary : "",
      applied_ts_ms: typeof p.applied_ts_ms === "number" ? p.applied_ts_ms : 0,
    });
  }

  const assignments: Record<string, string> = {};
  if (obj.assignments && typeof obj.assignments === "object" && !Array.isArray(obj.assignments)) {
    for (const [k, v] of Object.entries(obj.assignments as Record<string, unknown>)) {
      if (typeof v === "string" && v.length > 0) {
        assignments[k] = v;
      }
    }
  } else {
    for (const node of nodes) {
      if (node.assigned_agent_id) {
        assignments[node.id] = node.assigned_agent_id;
      }
    }
  }

  const rawCounts =
    obj.status_counts && typeof obj.status_counts === "object" && !Array.isArray(obj.status_counts)
      ? (obj.status_counts as Record<string, unknown>)
      : null;
  const statusCounts: Record<string, number> = { ...computedCounts };
  if (rawCounts) {
    for (const [k, v] of Object.entries(rawCounts)) {
      if (typeof v === "number") {
        statusCounts[k] = v;
      }
    }
  }

  return {
    dag_version: typeof obj.dag_version === "number" ? obj.dag_version : 1,
    goal: typeof obj.goal === "string" ? obj.goal : "",
    preset: typeof obj.preset === "string" && obj.preset.length > 0 ? obj.preset : null,
    mode: typeof obj.mode === "string" && obj.mode.length > 0 ? obj.mode : null,
    runner_state:
      typeof obj.runner_state === "string" && obj.runner_state.length > 0
        ? obj.runner_state
        : null,
    map_seed: typeof obj.map_seed === "number" ? obj.map_seed : null,
    coordinator_llm_calls:
      typeof obj.coordinator_llm_calls === "number" ? obj.coordinator_llm_calls : 0,
    tick: typeof obj.tick === "number" ? obj.tick : 0,
    updated_ts_ms: typeof obj.updated_ts_ms === "number" ? obj.updated_ts_ms : 0,
    status_counts: statusCounts,
    nodes,
    assignments,
    patch_history: patchHistory,
  };
}

export function extractLatestDagSnapshot(events: EventEnvelope[]): DagSnapshot | null {
  for (let i = events.length - 1; i >= 0; i -= 1) {
    if (events[i].kind === "dag_update") {
      const normalized = normalizeDagSnapshot(events[i].payload);
      if (normalized) {
        return normalized;
      }
    }
  }
  return null;
}

export function resolveEffectiveDagSnapshot(
  mode: DashboardMode,
  reconstructedDagSnapshot: DagSnapshot | null,
  liveDagSnapshot: DagSnapshot | null,
): DagSnapshot | null {
  if (mode === "replay") {
    return reconstructedDagSnapshot;
  }
  return reconstructedDagSnapshot ?? liveDagSnapshot;
}

export function extractTelemetrySnapshot(payload: Record<string, unknown>, fallbackTick = 0): TelemetrySnapshot {
  const rawAgents = Array.isArray(payload.agents) ? payload.agents : [];
  const agents = rawAgents.map((item, idx) =>
    normalizeAgentSummary((item ?? {}) as Partial<AgentSummary>, idx),
  );
  const rawLandmarks = Array.isArray(payload.landmarks) ? payload.landmarks : [];
  const rawReservations = Array.isArray(payload.reservations) ? payload.reservations : [];
  const reservations: ReservationRecord[] = [];
  for (const item of rawReservations) {
    const norm = normalizeReservationRecord(item);
    if (norm) {
      reservations.push(norm);
    }
  }
  const rawProd = (payload.production ?? {}) as Partial<TelemetrySnapshot["production"]>;
  const rawPower = (payload.power ?? {}) as Partial<TelemetrySnapshot["power"]>;
  const rawResearch = (payload.research ?? {}) as Partial<TelemetrySnapshot["research"]>;
  const networks = Array.isArray(rawPower.networks) ? rawPower.networks : [];

  return {
    tick: typeof payload.tick === "number" ? payload.tick : fallbackTick,
    ups: typeof payload.ups === "number" ? payload.ups : 60,
    map_seed: typeof payload.map_seed === "number" ? payload.map_seed : null,
    overlay_enabled: typeof payload.overlay_enabled === "boolean" ? payload.overlay_enabled : true,
    agents,
    landmarks: rawLandmarks as TelemetrySnapshot["landmarks"],
    reservations,
    production: {
      items_produced_total: rawProd.items_produced_total ?? {},
      items_consumed_total: rawProd.items_consumed_total ?? {},
      items_produced_per_min: rawProd.items_produced_per_min ?? {},
      items_consumed_per_min: rawProd.items_consumed_per_min ?? {},
    },
    power: {
      network_count: typeof rawPower.network_count === "number" ? rawPower.network_count : networks.length,
      production_watts: typeof rawPower.production_watts === "number" ? rawPower.production_watts : 0,
      consumption_watts: typeof rawPower.consumption_watts === "number" ? rawPower.consumption_watts : 0,
      produced_joules: typeof rawPower.produced_joules === "number" ? rawPower.produced_joules : 0,
      consumed_joules: typeof rawPower.consumed_joules === "number" ? rawPower.consumed_joules : 0,
      accumulator_joules: typeof rawPower.accumulator_joules === "number" ? rawPower.accumulator_joules : 0,
      networks,
    },
    research: {
      current_research: typeof rawResearch.current_research === "string" ? rawResearch.current_research : null,
      research_progress: typeof rawResearch.research_progress === "number" ? rawResearch.research_progress : 0,
      completed_technologies: Array.isArray(rawResearch.completed_technologies)
        ? rawResearch.completed_technologies.filter((t): t is string => typeof t === "string")
        : [],
    },
  };
}

export function describeEvent(event: EventEnvelope): string {
  const payload = event.payload ?? {};
  switch (event.kind) {
    case "agent_action": {
      const action = typeof payload.action === "string" ? payload.action : "action";
      const data = payload.data as Record<string, unknown> | undefined;
      const status = data && typeof data.status === "string" ? ` (${data.status})` : "";
      return `${action}${status}`;
    }
    case "agent_thought": {
      const thought = typeof payload.thought === "string" ? payload.thought : "";
      return thought || "thought";
    }
    case "control": {
      const action = typeof payload.action === "string" ? payload.action : "control";
      if (action === "directive_queued" && typeof payload.text === "string") {
        return `directive: ${payload.text}`;
      }
      if (
        (action === "directive_acknowledged" || action === "directive_failed") &&
        typeof payload.status === "string"
      ) {
        return `directive ${payload.status}`;
      }
      if (action === "swarm_command_queued" || action === "command_queued") {
        const cmd = typeof payload.command === "string" ? payload.command : "command";
        const target =
          (typeof payload.node_id === "string" && payload.node_id) ||
          (typeof payload.agent_id === "string" && payload.agent_id) ||
          "";
        const note = typeof payload.note === "string" && payload.note ? ` — ${payload.note}` : "";
        return target ? `${cmd} (${target})${note}` : `${cmd}${note}`;
      }
      if (
        action === "swarm_command_acknowledged" ||
        action === "swarm_command_failed" ||
        action === "command_completed"
      ) {
        const cmd = typeof payload.command === "string" ? payload.command : "command";
        const status = typeof payload.status === "string" ? payload.status : "completed";
        const note = typeof payload.note === "string" && payload.note ? ` — ${payload.note}` : "";
        return `${cmd} ${status}${note}`;
      }
      if (action === "macro_progress") {
        const step = typeof payload.step === "string" ? payload.step : "macro";
        const status = typeof payload.step_status === "string" ? payload.step_status : "running";
        return `macro ${step}: ${status}`;
      }
      if (action === "goal_updated" && typeof payload.goal === "string") {
        return `goal updated: ${payload.goal}`;
      }
      if (action === "overlay" && typeof payload.enabled === "boolean") {
        return `overlay ${payload.enabled ? "on" : "off"}`;
      }
      return action;
    }
    case "world_event": {
      const subtype = typeof payload.subtype === "string" && payload.subtype ? payload.subtype : null;
      if (subtype) {
        const entity =
          typeof payload.entity_name === "string" && payload.entity_name ? payload.entity_name : "";
        const msg = typeof payload.message === "string" && payload.message ? payload.message : "";
        const code = typeof payload.code === "string" && payload.code ? payload.code : "";
        const detail = [entity, msg || code].filter(Boolean).join(" — ");
        return detail ? `${subtype}: ${detail}` : subtype;
      }
      const fallback =
        (typeof payload.event === "string" && payload.event) ||
        (typeof payload.type === "string" && payload.type) ||
        (typeof payload.code === "string" && payload.code) ||
        (typeof payload.message === "string" && payload.message) ||
        (typeof payload.name === "string" && payload.name) ||
        "";
      return fallback ? `world_event: ${fallback}` : "world_event (event)";
    }
    case "error": {
      const code = typeof payload.code === "string" ? payload.code : "ERROR";
      const msg = typeof payload.message === "string" ? payload.message : "";
      return msg ? `${code}: ${msg}` : code;
    }
    case "map_landmark": {
      const kind = typeof payload.kind === "string" ? payload.kind : "landmark";
      const name = typeof payload.name === "string" ? payload.name : "";
      return name ? `${kind}: ${name}` : kind;
    }
    case "reservation": {
      const action = typeof payload.action === "string" ? payload.action : "updated";
      const resObj = payload.reservation as Record<string, unknown> | undefined;
      const label = resObj && typeof resObj.label === "string" ? resObj.label : "";
      return label ? `zone ${action}: ${label}` : `zone ${action}`;
    }
    case "dag_update": {
      const version = typeof payload.dag_version === "number" ? payload.dag_version : 1;
      const counts = payload.status_counts as Record<string, unknown> | undefined;
      const degraded = counts && typeof counts.DEGRADED === "number" ? counts.DEGRADED : 0;
      const done = counts && typeof counts.DONE === "number" ? counts.DONE : 0;
      return degraded > 0
        ? `DAG v${version} (${degraded} DEGRADED, ${done} DONE)`
        : `DAG v${version} (${done} DONE)`;
    }
    case "alert": {
      const itype = typeof payload.incident_type === "string" ? payload.incident_type : "ALERT";
      const entity = typeof payload.entity_name === "string" ? payload.entity_name : "";
      return entity ? `${itype}: ${entity}` : itype;
    }
    case "comms": {
      const toId = typeof payload.to_agent_id === "string" ? payload.to_agent_id : null;
      const msg = typeof payload.message === "string" ? payload.message : "";
      return toId ? `→ ${toId}: ${msg}` : msg || "broadcast";
    }
    case "llm_call": {
      const model = typeof payload.model === "string" ? payload.model : "llm";
      const role = typeof payload.role === "string" ? payload.role : "worker";
      const status = typeof payload.status === "string" ? payload.status : "ok";
      const latency =
        typeof payload.latency_ms === "number" ? `${Math.round(payload.latency_ms)}ms` : "";
      const decision = typeof payload.decision === "string" ? payload.decision : "";
      const prefix = `[${role}/${model}${latency ? ` ${latency}` : ""}${status !== "ok" ? ` ${status}` : ""}]`;
      return decision ? `${prefix} ${decision}` : prefix;
    }
    case "telemetry":
      return `telemetry @ tick ${event.tick}`;
    default: {
      // Graceful rendering for additive Phase 2 event kinds (e.g., "world_event")
      const label =
        (typeof payload.event === "string" && payload.event) ||
        (typeof payload.type === "string" && payload.type) ||
        (typeof payload.code === "string" && payload.code) ||
        (typeof payload.message === "string" && payload.message) ||
        (typeof payload.name === "string" && payload.name) ||
        String(event.kind);
      return label === event.kind ? String(event.kind) : `${event.kind}: ${label}`;
    }
  }
}

export function parseJsonlEvents(rawText: string): ParsedJsonlResult {
  const events: EventEnvelope[] = [];
  let malformedCount = 0;
  const len = rawText.length;
  let start = 0;

  while (start < len) {
    let end = rawText.indexOf("\n", start);
    if (end === -1) {
      end = len;
    }
    let lineEnd = end;
    if (lineEnd > start && rawText.charCodeAt(lineEnd - 1) === 13) {
      lineEnd -= 1;
    }

    if (lineEnd > start) {
      const line = rawText.slice(start, lineEnd).trim();
      if (line.length > 0) {
        try {
          const parsed = JSON.parse(line) as Record<string, unknown>;
          if (
            parsed &&
            typeof parsed === "object" &&
            !Array.isArray(parsed) &&
            typeof parsed.seq === "number" &&
            typeof parsed.kind === "string"
          ) {
            events.push({
              seq: parsed.seq,
              ts_ms: typeof parsed.ts_ms === "number" ? parsed.ts_ms : 0,
              tick: typeof parsed.tick === "number" ? parsed.tick : 0,
              kind: parsed.kind,
              agent_id: typeof parsed.agent_id === "string" ? parsed.agent_id : null,
              parent_agent_id:
                typeof parsed.parent_agent_id === "string" ? parsed.parent_agent_id : null,
              payload:
                parsed.payload && typeof parsed.payload === "object" && !Array.isArray(parsed.payload)
                  ? (parsed.payload as Record<string, unknown>)
                  : {},
            });
          } else {
            malformedCount += 1;
          }
        } catch {
          malformedCount += 1;
        }
      }
    }

    start = end + 1;
  }

  return { events, malformedCount };
}

export function mergeEventsBySeq(
  existing: EventEnvelope[],
  incoming: EventEnvelope[],
): EventEnvelope[] {
  if (incoming.length === 0) {
    return existing;
  }
  if (existing.length === 0) {
    return ensureSortedBySeq(incoming);
  }
  const lastExistingSeq = existing[existing.length - 1].seq;
  let fastAppend = true;
  let prev = lastExistingSeq;
  for (let i = 0; i < incoming.length; i += 1) {
    const s = incoming[i].seq;
    if (s <= prev) {
      fastAppend = false;
      break;
    }
    prev = s;
  }
  if (fastAppend) {
    return existing.concat(incoming);
  }

  const bySeq = new Map<number, EventEnvelope>();
  for (let i = 0; i < existing.length; i += 1) {
    bySeq.set(existing[i].seq, existing[i]);
  }
  for (let i = 0; i < incoming.length; i += 1) {
    bySeq.set(incoming[i].seq, incoming[i]);
  }
  return Array.from(bySeq.values()).sort((a, b) => a.seq - b.seq);
}

/**
 * Merge live events by sequence number, stripping any synthetic bootstrap
 * `seq === 0` snapshot as soon as real broker events (`seq > 0`) exist, and
 * optionally capping the retained tail to `cap` entries.
 */
export function mergeLiveEvents(
  existing: EventEnvelope[],
  incoming: EventEnvelope[],
  cap?: number,
): EventEnvelope[] {
  const hasRealExisting = existing.some((ev) => ev.seq > 0);
  const hasRealIncoming = incoming.some((ev) => ev.seq > 0);
  const hasReal = hasRealExisting || hasRealIncoming;

  const base = hasReal ? existing.filter((ev) => ev.seq !== 0) : existing;
  const next = hasReal ? incoming.filter((ev) => ev.seq !== 0) : incoming;
  const merged = mergeEventsBySeq(base, next);

  if (typeof cap === "number" && cap > 0 && merged.length > cap) {
    return merged.slice(merged.length - cap);
  }
  return merged;
}

function sampleIndicesEvenly(indices: number[], count: number): number[] {
  if (count <= 0 || indices.length === 0) {
    return [];
  }
  if (count >= indices.length) {
    return indices;
  }
  if (count === 1) {
    return [indices[0]];
  }
  const sampled: number[] = [];
  const last = indices.length - 1;
  const denom = count - 1;
  for (let i = 0; i < count; i += 1) {
    sampled.push(indices[Math.round((i * last) / denom)]);
  }
  return sampled;
}

/**
 * Downsample discrete scrubber markers to at most `maxCount` while spanning
 * the entire run. Preserves `"error"` and `"control"` markers first (up to
 * budget), then evenly samples remaining markers across the full timeline.
 */
export function downsampleMarkers(
  markers: DiscreteEventMarker[],
  maxCount = 200,
): DiscreteEventMarker[] {
  if (maxCount <= 0) {
    return [];
  }
  if (markers.length <= maxCount) {
    return markers;
  }

  const priorityIndices: number[] = [];
  const otherIndices: number[] = [];
  for (let i = 0; i < markers.length; i += 1) {
    const kind = markers[i].kind;
    if (kind === "error" || kind === "control") {
      priorityIndices.push(i);
    } else {
      otherIndices.push(i);
    }
  }

  if (priorityIndices.length >= maxCount) {
    return sampleIndicesEvenly(priorityIndices, maxCount).map((idx) => markers[idx]);
  }

  const remainingBudget = maxCount - priorityIndices.length;
  const selectedIndices = priorityIndices
    .concat(sampleIndicesEvenly(otherIndices, remainingBudget))
    .sort((a, b) => a - b);

  return selectedIndices.map((idx) => markers[idx]);
}

function ensureSortedBySeq(events: EventEnvelope[]): EventEnvelope[] {
  let sorted = true;
  for (let i = 1; i < events.length; i += 1) {
    if (events[i].seq < events[i - 1].seq) {
      sorted = false;
      break;
    }
  }
  if (sorted) {
    return events;
  }
  return [...events].sort((a, b) => a.seq - b.seq);
}

export function buildReplayTimeline(rawEvents: EventEnvelope[]): ReplayTimeline {
  const events = ensureSortedBySeq(rawEvents);
  const telemetryIndices: number[] = [];
  const dagIndices: number[] = [];
  const commsIndices: number[] = [];
  const llmCallIndices: number[] = [];
  const discreteIndices: number[] = [];
  const markers: DiscreteEventMarker[] = [];
  const productionSamples: ProductionSample[] = [];
  const eventIndexBySeq = new Map<number, number>();

  for (let i = 0; i < events.length; i += 1) {
    const ev = events[i];
    eventIndexBySeq.set(ev.seq, i);
    if (ev.kind === "telemetry") {
      telemetryIndices.push(i);
      const payload = ev.payload ?? {};
      const prod = (payload.production ?? {}) as Partial<TelemetrySnapshot["production"]>;
      const power = (payload.power ?? {}) as Partial<TelemetrySnapshot["power"]>;
      productionSamples.push({
        eventIndex: i,
        seq: ev.seq,
        ts_ms: ev.ts_ms,
        tick: typeof payload.tick === "number" ? payload.tick : ev.tick,
        producedPerMin: prod.items_produced_per_min ?? {},
        consumedPerMin: prod.items_consumed_per_min ?? {},
        productionWatts: typeof power.production_watts === "number" ? power.production_watts : 0,
        consumptionWatts: typeof power.consumption_watts === "number" ? power.consumption_watts : 0,
        networkCount: typeof power.network_count === "number" ? power.network_count : 0,
      });
    } else {
      if (ev.kind === "dag_update") {
        dagIndices.push(i);
      } else if (ev.kind === "comms") {
        commsIndices.push(i);
      } else if (ev.kind === "llm_call") {
        llmCallIndices.push(i);
      }
      discreteIndices.push(i);
      markers.push({
        seq: ev.seq,
        ts_ms: ev.ts_ms,
        tick: ev.tick,
        kind: ev.kind,
        agent_id: ev.agent_id,
        summary: describeEvent(ev).slice(0, 80),
      });
    }
  }

  return {
    events,
    telemetryIndices,
    dagIndices,
    commsIndices,
    llmCallIndices,
    discreteIndices,
    markers,
    productionSamples,
    eventIndexBySeq,
  };
}

/** Upper-bound binary search: returns last array position where arr[pos] <= target, or -1. */
function findLastLe(arr: number[], target: number): number {
  let lo = 0;
  let hi = arr.length - 1;
  let ans = -1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid] <= target) {
      ans = mid;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return ans;
}

export function buildAgentTree(agents: AgentSummary[]): AgentTreeNode[] {
  if (agents.length === 0) {
    return [];
  }
  const byId = new Map<string, AgentSummary>();
  for (const agent of agents) {
    byId.set(agent.id, agent);
  }

  const childrenMap = new Map<string, AgentSummary[]>();
  const roots: AgentSummary[] = [];

  const sortedAgents = [...agents].sort((a, b) => a.id.localeCompare(b.id));
  for (const agent of sortedAgents) {
    const parentId = agent.parent_agent_id;
    if (parentId && parentId !== agent.id && byId.has(parentId)) {
      const siblings = childrenMap.get(parentId);
      if (siblings) {
        siblings.push(agent);
      } else {
        childrenMap.set(parentId, [agent]);
      }
    } else {
      roots.push(agent);
    }
  }

  const visited = new Set<string>();

  const buildNode = (agent: AgentSummary, depth: number): AgentTreeNode => {
    visited.add(agent.id);
    const directChildren = childrenMap.get(agent.id) ?? [];
    const childNodes: AgentTreeNode[] = [];
    let subagentCount = 0;
    for (const child of directChildren) {
      if (visited.has(child.id)) {
        continue;
      }
      const node = buildNode(child, depth + 1);
      childNodes.push(node);
      subagentCount += 1 + node.subagentCount;
    }
    return {
      agent,
      children: childNodes,
      subagentCount,
      depth,
    };
  };

  const result: AgentTreeNode[] = roots.map((root) => buildNode(root, 0));

  // Break any mutual parent cycles by promoting unvisited nodes as roots.
  for (const agent of sortedAgents) {
    if (!visited.has(agent.id)) {
      result.push(buildNode(agent, 0));
    }
  }

  return result;
}

export function flattenAgentTree(nodes: AgentTreeNode[]): AgentSummary[] {
  const out: AgentSummary[] = [];
  const visit = (list: AgentTreeNode[]) => {
    for (const node of list) {
      out.push(node.agent);
      if (node.children.length > 0) {
        visit(node.children);
      }
    }
  };
  visit(nodes);
  return out;
}

export function reconstructStateAtIndex(
  timeline: ReplayTimeline,
  targetIndex: number,
  liveNowMs?: number,
): ReconstructedState {
  const total = timeline.events.length;
  if (total === 0 || targetIndex < 0) {
    return {
      cursorIndex: -1,
      currentSeq: null,
      currentTick: 0,
      currentTsMs: null,
      snapshot: null,
      dagSnapshot: null,
      agentTree: [],
      trails: {},
      reservations: [],
      activeComms: [],
      eventsUpToCursor: [],
      activityByAgent: {},
      series: [],
      markers: timeline.markers,
      anomalies: [],
      recentEventsByAgent: {},
      recentGlobalEvents: [],
      directivesByAgent: {},
      latestThoughtByAgent: {},
    };
  }

  const clampedIdx = Math.min(total - 1, Math.max(0, targetIndex));
  const cursorEvent = timeline.events[clampedIdx];

  const telPos = findLastLe(timeline.telemetryIndices, clampedIdx);
  const snapEventIdx = telPos >= 0 ? timeline.telemetryIndices[telPos] : -1;
  let snapshot: TelemetrySnapshot | null = null;
  const trails: Record<string, Position[]> = {};

  const dagPos = findLastLe(timeline.dagIndices, clampedIdx);
  const dagSnapshot: DagSnapshot | null =
    dagPos >= 0
      ? normalizeDagSnapshot(timeline.events[timeline.dagIndices[dagPos]].payload)
      : null;

  if (telPos >= 0) {
    const snapEvent = timeline.events[snapEventIdx];
    snapshot = extractTelemetrySnapshot(snapEvent.payload, snapEvent.tick);

    const trailStartPos = Math.max(0, telPos - MAX_TRAIL_STEPS + 1);
    for (let t = trailStartPos; t <= telPos; t += 1) {
      const ev = timeline.events[timeline.telemetryIndices[t]];
      const rawAgents = ev.payload?.agents;
      if (!Array.isArray(rawAgents)) {
        continue;
      }
      for (let a = 0; a < rawAgents.length; a += 1) {
        const entry = rawAgents[a] as { id?: unknown; position?: { x?: unknown; y?: unknown } };
        if (
          entry &&
          typeof entry.id === "string" &&
          entry.position &&
          typeof entry.position.x === "number" &&
          typeof entry.position.y === "number"
        ) {
          let list = trails[entry.id];
          if (!list) {
            list = [];
            trails[entry.id] = list;
          }
          list.push({ x: entry.position.x, y: entry.position.y });
        }
      }
    }
  }

  const series = telPos >= 0 ? timeline.productionSamples.slice(0, telPos + 1) : [];

  const recentEventsByAgent: Record<string, EventEnvelope[]> = {};
  const recentGlobalEvents: EventEnvelope[] = [];
  const directivesByAgent: Record<string, AgentDirectiveSummary> = {};
  const latestThoughtByAgent: Record<string, string> = {};
  const anomalies: AnomalyItem[] = [];
  const activityCounts: Record<string, { actions: number; errors: number }> = {};

  const reservationMap = new Map<string, ReservationRecord>();
  if (snapshot) {
    for (const res of snapshot.reservations) {
      reservationMap.set(res.reservation_id, res);
    }
  }

  const discretePos = findLastLe(timeline.discreteIndices, clampedIdx);
  const scanStart = Math.max(0, discretePos - 500);

  // Accumulate per-agent action/error counts and replay reservation events cleanly.
  for (let d = 0; d <= discretePos; d += 1) {
    const evIdx = timeline.discreteIndices[d];
    const ev = timeline.events[evIdx];
    if (ev.agent_id && (ev.kind === "agent_action" || ev.kind === "error")) {
      let counts = activityCounts[ev.agent_id];
      if (!counts) {
        counts = { actions: 0, errors: 0 };
        activityCounts[ev.agent_id] = counts;
      }
      if (ev.kind === "agent_action") {
        counts.actions += 1;
      } else {
        counts.errors += 1;
      }
    }

    if (ev.kind === "reservation" && (snapEventIdx < 0 || evIdx > snapEventIdx)) {
      const action = typeof ev.payload.action === "string" ? ev.payload.action : "";
      if (action === "created" || action === "renewed") {
        const norm = normalizeReservationRecord(ev.payload.reservation);
        if (norm) {
          reservationMap.set(norm.reservation_id, norm);
        }
      } else if (action === "released" || action === "expired") {
        const rid =
          typeof ev.payload.reservation_id === "string"
            ? ev.payload.reservation_id
            : (ev.payload.reservation &&
                typeof (ev.payload.reservation as Record<string, unknown>).reservation_id === "string"
                ? ((ev.payload.reservation as Record<string, unknown>).reservation_id as string)
                : null);
        if (rid) {
          reservationMap.delete(rid);
        }
      }
    }
  }

  const activityByAgent: Record<string, AgentActivityMetrics> = {};
  for (const [aid, counts] of Object.entries(activityCounts)) {
    const totalOps = counts.actions + counts.errors;
    activityByAgent[aid] = {
      actionCount: counts.actions,
      errorCount: counts.errors,
      errorRate: totalOps > 0 ? counts.errors / totalOps : 0,
    };
  }

  const reservations = Array.from(reservationMap.values()).sort(
    (a, b) => a.created_ts_ms - b.created_ts_ms || a.reservation_id.localeCompare(b.reservation_id),
  );

  for (let d = scanStart; d <= discretePos; d += 1) {
    const ev = timeline.events[timeline.discreteIndices[d]];
    const aid = ev.agent_id;

    if (aid) {
      if (ev.kind === "agent_thought" && typeof ev.payload.thought === "string") {
        latestThoughtByAgent[aid] = ev.payload.thought;
      } else if (ev.kind === "control") {
        const action = ev.payload.action;
        if (action === "directive_queued") {
          const summary = ensureDirectiveSummary(directivesByAgent, aid);
          summary.queuedCount += 1;
          summary.latestStatus = "queued";
          summary.latestText = typeof ev.payload.text === "string" ? ev.payload.text : summary.latestText;
        } else if (action === "directive_acknowledged" || action === "directive_failed") {
          const summary = ensureDirectiveSummary(directivesByAgent, aid);
          const status = (
            action === "directive_failed" || ev.payload.status === "failed"
              ? "failed"
              : "acknowledged"
          ) as DirectiveStatus;
          summary.queuedCount = Math.max(0, summary.queuedCount - 1);
          if (status === "failed") {
            summary.failedCount += 1;
          } else {
            summary.acknowledgedCount += 1;
          }
          summary.latestStatus = status;
        }
      }
    }
  }

  // Collect last 10 discrete events per agent & recent anomalies in reverse chronological order.
  const seenErrorKeys = new Set<string>();
  for (let d = discretePos; d >= scanStart; d -= 1) {
    const ev = timeline.events[timeline.discreteIndices[d]];
    if (recentGlobalEvents.length < 30) {
      recentGlobalEvents.push(ev);
    }
    if (ev.agent_id) {
      let list = recentEventsByAgent[ev.agent_id];
      if (!list) {
        list = [];
        recentEventsByAgent[ev.agent_id] = list;
      }
      if (list.length < MAX_AGENT_RECENT_EVENTS) {
        list.push(ev);
      }
    }

    if (ev.kind === "error" && anomalies.length < 6) {
      const code = typeof ev.payload.code === "string" ? ev.payload.code : "ERROR";
      const key = `${ev.agent_id ?? "global"}:${code}`;
      if (!seenErrorKeys.has(key)) {
        seenErrorKeys.add(key);
        anomalies.push({
          id: `err-${ev.seq}`,
          severity: "error",
          agentId: ev.agent_id,
          seq: ev.seq,
          tick: ev.tick,
          code,
          message:
            typeof ev.payload.message === "string" && ev.payload.message.length > 0
              ? ev.payload.message
              : describeEvent(ev),
        });
      }
    } else if (
      ev.kind !== "telemetry" &&
      ev.kind !== "agent_action" &&
      ev.kind !== "agent_thought" &&
      ev.kind !== "control" &&
      ev.kind !== "map_landmark" &&
      ev.kind !== "reservation" &&
      ev.kind !== "dag_update" &&
      ev.kind !== "comms" &&
      ev.kind !== "llm_call" &&
      anomalies.length < 6
    ) {
      const classified = classifyEventSeverity(ev);
      const anomalySev: AnomalyItem["severity"] =
        classified === "error" ? "error" : classified === "warn" ? "warning" : "info";
      anomalies.push({
        id: `ext-${ev.seq}`,
        severity: anomalySev,
        agentId: ev.agent_id,
        seq: ev.seq,
        tick: ev.tick,
        code: String(ev.kind).toUpperCase(),
        message: describeEvent(ev),
      });
    }
  }

  // Merge paused agents from current snapshot into anomalies and sync queued count.
  if (snapshot) {
    for (const agent of snapshot.agents) {
      if (agent.unacknowledged_directives > 0) {
        const summary = ensureDirectiveSummary(directivesByAgent, agent.id);
        summary.queuedCount = Math.max(summary.queuedCount, agent.unacknowledged_directives);
        if (summary.latestStatus === null) {
          summary.latestStatus = "queued";
        }
      }
      if (agent.paused && anomalies.length < 8) {
        anomalies.push({
          id: `paused-${agent.id}`,
          severity: "warning",
          agentId: agent.id,
          seq: cursorEvent.seq,
          tick: snapshot.tick,
          code: "PAUSED",
          message: `${agent.id} is paused`,
        });
      }
    }
  }

  const agentTree = snapshot ? buildAgentTree(snapshot.agents) : [];
  const currentTick = snapshot ? Math.max(snapshot.tick, cursorEvent.tick) : cursorEvent.tick;
  const activeComms = extractActiveComms(
    timeline,
    clampedIdx,
    snapshot,
    currentTick,
    liveNowMs !== undefined ? liveNowMs : cursorEvent.ts_ms,
    liveNowMs !== undefined,
  );
  const eventsUpToCursor =
    clampedIdx === total - 1 ? timeline.events : timeline.events.slice(0, clampedIdx + 1);

  return {
    cursorIndex: clampedIdx,
    currentSeq: cursorEvent.seq,
    currentTick,
    currentTsMs: cursorEvent.ts_ms,
    snapshot,
    dagSnapshot,
    agentTree,
    trails,
    reservations,
    activeComms,
    eventsUpToCursor,
    activityByAgent,
    series,
    markers: timeline.markers,
    anomalies,
    recentEventsByAgent,
    recentGlobalEvents,
    directivesByAgent,
    latestThoughtByAgent,
  };
}

function parsePosition(raw: unknown): Position | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return null;
  }
  const p = raw as Record<string, unknown>;
  if (typeof p.x === "number" && typeof p.y === "number") {
    return { x: p.x, y: p.y };
  }
  return null;
}

export function extractActiveComms(
  timeline: ReplayTimeline,
  clampedIdx: number,
  snapshot: TelemetrySnapshot | null,
  currentTick: number,
  currentTsMs: number,
  strictWallClockExpiry = false,
): CommEventFlash[] {
  if (timeline.commsIndices.length === 0) {
    return [];
  }
  const lastPos = findLastLe(timeline.commsIndices, clampedIdx);
  if (lastPos < 0) {
    return [];
  }

  const agentMap = new Map<string, AgentSummary>();
  if (snapshot) {
    for (const a of snapshot.agents) {
      agentMap.set(a.id, a);
    }
  }

  const flashes: CommEventFlash[] = [];
  for (let i = lastPos; i >= 0 && flashes.length < 16; i -= 1) {
    const ev = timeline.events[timeline.commsIndices[i]];
    const tickDelta = currentTick - ev.tick;
    const msDelta = currentTsMs - ev.ts_ms;
    const withinTick = ev.tick > 0 && currentTick >= ev.tick && tickDelta <= COMM_FLASH_WINDOW_TICKS;
    const withinMs = ev.ts_ms > 0 && currentTsMs >= ev.ts_ms && msDelta <= COMM_FLASH_WINDOW_MS;
    if (strictWallClockExpiry && ev.ts_ms > 0) {
      // In Live mode, expire flashes by live clockMs even when simulation ticks are paused!
      if (msDelta > COMM_FLASH_WINDOW_MS) {
        break;
      }
    } else if (!withinTick && !withinMs) {
      if (tickDelta > COMM_FLASH_WINDOW_TICKS && msDelta > COMM_FLASH_WINDOW_MS) {
        break;
      }
      continue;
    }

    const payload = ev.payload ?? {};
    const fromAgentId =
      typeof payload.from_agent_id === "string"
        ? payload.from_agent_id
        : ev.agent_id || "agent";
    const toAgentId =
      typeof payload.to_agent_id === "string" && payload.to_agent_id.length > 0
        ? payload.to_agent_id
        : null;
    const commKind: "direct" | "broadcast" =
      payload.comm_kind === "direct" || toAgentId !== null ? "direct" : "broadcast";
    const message = typeof payload.message === "string" ? payload.message : "";
    const sender = agentMap.get(fromAgentId);
    const recipient = toAgentId ? agentMap.get(toAgentId) : undefined;
    const fromPosition = parsePosition(payload.from_position) ?? sender?.position ?? null;
    const toPosition = parsePosition(payload.to_position) ?? recipient?.position ?? null;
    const color = sender?.color ?? resolveAgentColor({ id: fromAgentId });

    flashes.push({
      id: `comm-${ev.seq}`,
      seq: ev.seq,
      tick: ev.tick,
      ts_ms: ev.ts_ms,
      commKind,
      fromAgentId,
      toAgentId,
      message,
      fromPosition,
      toPosition,
      color,
    });
  }

  return flashes.reverse();
}

export function classifyEventSeverity(event: EventEnvelope): "error" | "warn" | "info" {
  if (event.kind === "error") {
    return "error";
  }
  if (event.kind === "llm_call") {
    const status = typeof event.payload.status === "string" ? event.payload.status : "ok";
    if (status === "error") return "error";
    if (status === "rate_limited" || status === "fallback") return "warn";
    return "info";
  }
  if (event.kind === "alert") {
    const sev = typeof event.payload.severity === "string" ? event.payload.severity.toLowerCase() : "";
    const itype =
      typeof event.payload.incident_type === "string" ? event.payload.incident_type : "";
    if (
      sev === "critical" ||
      sev === "error" ||
      itype === "SECTOR_ATTACKED" ||
      itype === "ENTITY_LOST" ||
      itype === "POWER_OUTAGE"
    ) {
      return "error";
    }
    return "warn";
  }
  if (event.kind === "world_event") {
    const sev = typeof event.payload.severity === "string" ? event.payload.severity.toLowerCase() : "";
    if (sev === "critical" || sev === "error") return "error";
    if (sev === "warn" || sev === "warning") return "warn";
    const sub = typeof event.payload.subtype === "string" ? event.payload.subtype : "";
    if (sub === "entity_died" || sub === "task_failed" || sub === "agent_died" || sub === "path_failed") {
      return "error";
    }
    if (sub === "entity_damaged" || sub === "reflex_retreat" || sub === "stuck") {
      return "warn";
    }
  }
  return "info";
}

export function findFirstActiveEventIndex(events: EventEnvelope[]): number {
  if (events.length === 0) return -1;
  for (let i = 0; i < events.length; i += 1) {
    const ev = events[i];
    if (ev.kind === "dag_update" || ev.kind === "agent_action" || ev.kind === "comms") {
      return i;
    }
    if (ev.kind === "telemetry" && Array.isArray(ev.payload?.agents) && ev.payload.agents.length > 0) {
      return i;
    }
  }
  return 0;
}

export function filterLogEvents(
  events: EventEnvelope[],
  options: LogFilterOptions,
): EventEnvelope[] {
  const query = options.search.trim().toLowerCase();
  const targetAgent =
    options.agentFilter === "all"
      ? null
      : options.agentFilter === "selected"
        ? options.selectedAgentId
        : options.agentFilter;

  const out: EventEnvelope[] = [];
  for (let i = 0; i < events.length; i += 1) {
    const ev = events[i];
    if (!options.enabledKinds.has(ev.kind)) {
      continue;
    }
    if (targetAgent !== null) {
      const toId = typeof ev.payload.to_agent_id === "string" ? ev.payload.to_agent_id : null;
      if (ev.agent_id !== targetAgent && toId !== targetAgent) {
        continue;
      }
    }
    if (options.severity !== "all" && classifyEventSeverity(ev) !== options.severity) {
      continue;
    }
    if (query.length > 0) {
      const summary = describeEvent(ev).toLowerCase();
      const hayAgent = (ev.agent_id || "").toLowerCase();
      const hayKind = ev.kind.toLowerCase();
      const matchedLight =
        summary.includes(query) ||
        hayAgent.includes(query) ||
        hayKind.includes(query) ||
        String(ev.tick).includes(query);
      if (!matchedLight) {
        // Avoid expensive per-event JSON.stringify on high-frequency telemetry frames
        if (ev.kind === "telemetry") {
          continue;
        }
        if (!JSON.stringify(ev.payload).toLowerCase().includes(query)) {
          continue;
        }
      }
    }
    out.push(ev);
  }
  return out;
}

function computeLlmSummary(
  events: EventEnvelope[],
  indices: number[] | null,
  endExclusive: number,
  recentLimit = 20,
): LlmSummary {
  let totalCalls = 0;
  let errorCalls = 0;
  let rateLimitedCalls = 0;
  let totalInput = 0;
  let totalOutput = 0;
  let totalCached = 0;
  let totalCost = 0;
  let latencySum = 0;
  const byAgent: Record<string, number> = {};
  const byModel: Record<string, number> = {};
  const calls: LlmCallRecord[] = [];
  let latestTs = 0;

  for (let i = 0; i < endExclusive; i += 1) {
    const ev = indices ? events[indices[i]] : events[i];
    if (!ev || ev.kind !== "llm_call") continue;
    const p = ev.payload ?? {};
    const statusRaw = typeof p.status === "string" ? p.status : "ok";
    const status: LlmCallRecord["status"] =
      statusRaw === "error" || statusRaw === "rate_limited" || statusRaw === "fallback"
        ? statusRaw
        : "ok";
    const agentId = typeof p.agent_id === "string" ? p.agent_id : ev.agent_id || "agent";
    const model = typeof p.model === "string" ? p.model : "unknown";
    const latencyMs = typeof p.latency_ms === "number" ? p.latency_ms : 0;
    const inTok = typeof p.input_tokens === "number" ? p.input_tokens : 0;
    const outTok = typeof p.output_tokens === "number" ? p.output_tokens : 0;
    const cachedTok = typeof p.cached_tokens === "number" ? p.cached_tokens : 0;
    const estCost = typeof p.est_cost_usd === "number" ? p.est_cost_usd : 0;
    const tsMs = typeof p.ts_ms === "number" && p.ts_ms > 0 ? p.ts_ms : ev.ts_ms;
    if (tsMs > latestTs) latestTs = tsMs;

    totalCalls += 1;
    if (status === "error") errorCalls += 1;
    if (status === "rate_limited") rateLimitedCalls += 1;
    totalInput += inTok;
    totalOutput += outTok;
    totalCached += cachedTok;
    totalCost += estCost;
    latencySum += latencyMs;
    byAgent[agentId] = (byAgent[agentId] ?? 0) + 1;
    byModel[model] = (byModel[model] ?? 0) + 1;

    calls.push({
      agent_id: agentId,
      role: typeof p.role === "string" ? p.role : "worker",
      model,
      purpose: typeof p.purpose === "string" ? p.purpose : "step",
      latency_ms: latencyMs,
      input_tokens: inTok,
      output_tokens: outTok,
      cached_tokens: cachedTok,
      est_cost_usd: estCost,
      status,
      digest_summary: typeof p.digest_summary === "string" ? p.digest_summary : null,
      decision: typeof p.decision === "string" ? p.decision : null,
      rationale: typeof p.rationale === "string" ? p.rationale : null,
      error_code: typeof p.error_code === "string" ? p.error_code : null,
      ts_ms: tsMs,
    });
  }

  const cutoff = latestTs - 60_000;
  const callsLastMin = calls.filter((c) => c.ts_ms >= cutoff).length;
  const recent = calls.slice(-Math.max(1, recentLimit)).reverse();

  return {
    total_calls: totalCalls,
    error_calls: errorCalls,
    rate_limited_calls: rateLimitedCalls,
    total_input_tokens: totalInput,
    total_output_tokens: totalOutput,
    total_cached_tokens: totalCached,
    total_est_cost_usd: Math.round(totalCost * 1_000_000) / 1_000_000,
    avg_latency_ms: totalCalls > 0 ? Math.round((latencySum / totalCalls) * 100) / 100 : 0,
    calls_last_minute: callsLastMin,
    by_agent: byAgent,
    by_model: byModel,
    recent_calls: recent,
  };
}

export function aggregateLlmSummary(
  events: EventEnvelope[],
  recentLimit = 20,
): LlmSummary {
  return computeLlmSummary(events, null, events.length, recentLimit);
}

export function aggregateLlmSummaryAtIndex(
  timeline: ReplayTimeline,
  cursorIndex: number,
  recentLimit = 20,
): LlmSummary {
  if (
    timeline.llmCallIndices.length === 0 ||
    timeline.events.length === 0 ||
    cursorIndex < 0
  ) {
    return computeLlmSummary(timeline.events, timeline.llmCallIndices, 0, recentLimit);
  }
  const clampedIdx = Math.min(timeline.events.length - 1, cursorIndex);
  const lastLlmPos = findLastLe(timeline.llmCallIndices, clampedIdx);
  return computeLlmSummary(
    timeline.events,
    timeline.llmCallIndices,
    lastLlmPos + 1,
    recentLimit,
  );
}

export function reconstructStateAtSeq(
  timeline: ReplayTimeline,
  seq: number,
): ReconstructedState {
  const exact = timeline.eventIndexBySeq.get(seq);
  if (exact !== undefined) {
    return reconstructStateAtIndex(timeline, exact);
  }
  // Binary search for last event with event.seq <= seq
  let lo = 0;
  let hi = timeline.events.length - 1;
  let ans = -1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (timeline.events[mid].seq <= seq) {
      ans = mid;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return reconstructStateAtIndex(timeline, ans);
}

function ensureDirectiveSummary(
  map: Record<string, AgentDirectiveSummary>,
  agentId: string,
): AgentDirectiveSummary {
  let summary = map[agentId];
  if (!summary) {
    summary = {
      latestStatus: null,
      latestText: null,
      queuedCount: 0,
      acknowledgedCount: 0,
      failedCount: 0,
    };
    map[agentId] = summary;
  }
  return summary;
}

export function deriveConnectionHealth(params: {
  wsConnected: boolean;
  health: HealthStatus | null;
  lastTelemetryAtMs: number | null;
  nowMs: number;
  staleThresholdMs?: number;
}): ConnectionHealthInfo {
  const staleThreshold = params.staleThresholdMs ?? 5000;
  const { wsConnected, health, lastTelemetryAtMs, nowMs } = params;

  if (!wsConnected && (!health || !health.bridge_ok)) {
    return {
      state: "BRIDGE DISCONNECTED",
      detail: "Cannot reach FastAPI bridge broker",
    };
  }

  if (health && !health.rcon_ok) {
    return {
      state: "FACTORIO OFFLINE",
      detail: health.rcon_error?.message || "Factorio RCON is unreachable",
    };
  }

  if (!wsConnected) {
    return {
      state: "BRIDGE DISCONNECTED",
      detail: "WebSocket stream disconnected; reconnecting with backoff",
    };
  }

  const elapsedMs =
    lastTelemetryAtMs !== null ? Math.max(0, nowMs - lastTelemetryAtMs) : 0;

  if ((health && health.missed_polls >= 3) || (lastTelemetryAtMs !== null && elapsedMs >= staleThreshold)) {
    const staleSeconds = Math.max(1, Math.round(elapsedMs / 1000));
    return {
      state: "STALE",
      detail:
        health && health.missed_polls >= 3
          ? `Missed ${health.missed_polls} telemetry polls`
          : `No telemetry for ${staleSeconds}s`,
      staleSeconds,
    };
  }

  return {
    state: "LIVE",
    detail: "Streaming live telemetry",
  };
}

export function computeBackoffMs(attempt: number): number {
  const safeAttempt = Math.max(0, Math.floor(attempt));
  return Math.min(10_000, 1000 * 2 ** safeAttempt);
}

export function canMutateLiveServer(
  mode: DashboardMode,
  connectionState?: ConnectionHealthState,
): boolean {
  if (mode !== "live") {
    return false;
  }
  if (
    connectionState === "BRIDGE DISCONNECTED" ||
    connectionState === "FACTORIO OFFLINE"
  ) {
    return false;
  }
  return true;
}

export function isTypingTarget(target: EventTarget | null): boolean {
  if (!target || typeof target !== "object") {
    return false;
  }
  const el = target as { tagName?: string; isContentEditable?: boolean };
  const tag = (el.tagName || "").toUpperCase();
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") {
    return true;
  }
  return Boolean(el.isContentEditable);
}
