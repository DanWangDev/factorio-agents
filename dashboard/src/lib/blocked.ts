import type {
  AgentSummary,
  DagSnapshot,
  EventEnvelope,
  LlmSummary,
  Position,
  SwarmControlState,
  TelemetrySnapshot,
} from "../types/events";
import { describeEvent } from "./replay";

export type BlockerCategory =
  | "DAG_DEGRADED"
  | "DAG_BLOCKED"
  | "AGENT_STUCK"
  | "PATH_OR_TASK_ERROR"
  | "AGENT_PAUSED"
  | "CRISIS_ALERT"
  | "LLM_THROTTLED";

export type BlockerSeverity = "critical" | "error" | "warning";

export interface BlockedItem {
  id: string;
  category: BlockerCategory;
  severity: BlockerSeverity;
  title: string;
  detail: string;
  agentId: string | null;
  nodeId: string | null;
  seq: number | null;
  tick: number;
  position: Position | null;
  sinceTick?: number;
  retryCount?: number;
  code?: string;
}

export interface ComputeBlockedQueueInput {
  snapshot: TelemetrySnapshot | null;
  dagSnapshot: DagSnapshot | null;
  events: EventEnvelope[];
  currentTick: number;
  llmSummary: LlmSummary | null;
  swarmControl: SwarmControlState | null;
  stuckThresholdTicks?: number;
  alertWindowTicks?: number;
}

export const DEFAULT_STUCK_THRESHOLD_TICKS = 1200; // 20 game-seconds @ 60 UPS
export const DEFAULT_ALERT_WINDOW_TICKS = 1800; // 30 game-seconds @ 60 UPS

const SEVERITY_RANK: Record<BlockerSeverity, number> = {
  critical: 0,
  error: 1,
  warning: 2,
};

const CATEGORY_RANK: Record<BlockerCategory, number> = {
  DAG_DEGRADED: 0,
  CRISIS_ALERT: 1,
  DAG_BLOCKED: 2,
  AGENT_STUCK: 3,
  PATH_OR_TASK_ERROR: 4,
  LLM_THROTTLED: 5,
  AGENT_PAUSED: 6,
};

interface AgentProgressPoint {
  tick: number;
  ups: number;
  x: number;
  y: number;
  paused: boolean;
  taskKind: string;
  taskId: string;
  progress: number | null;
  statsSum: number;
}

function extractAgentPointFromPayload(
  rawAgent: Record<string, unknown>,
  tick: number,
  ups: number,
): AgentProgressPoint | null {
  const pos = rawAgent.position as Record<string, unknown> | undefined;
  const x = typeof pos?.x === "number" ? pos.x : 0;
  const y = typeof pos?.y === "number" ? pos.y : 0;
  const task = rawAgent.active_task as Record<string, unknown> | undefined;
  const taskKind = typeof task?.kind === "string" && task.kind ? task.kind : "idle";
  const taskId = typeof task?.task_id === "string" ? task.task_id : "";
  const progress = typeof task?.progress === "number" ? task.progress : null;
  const stats = rawAgent.stats as Record<string, unknown> | undefined;
  const mined = typeof stats?.mined === "number" ? stats.mined : 0;
  const crafted = typeof stats?.crafted === "number" ? stats.crafted : 0;
  const placed = typeof stats?.placed === "number" ? stats.placed : 0;
  return {
    tick,
    ups,
    x,
    y,
    paused: Boolean(rawAgent.paused),
    taskKind,
    taskId,
    progress,
    statsSum: mined + crafted + placed,
  };
}

function sameAgentWorkState(a: AgentProgressPoint, b: AgentProgressPoint): boolean {
  const dist = Math.hypot(a.x - b.x, a.y - b.y);
  if (dist > 0.5) return false;
  if (a.statsSum !== b.statsSum) return false;
  if (a.taskKind !== b.taskKind) return false;
  if (a.taskId !== b.taskId) return false;
  if (a.progress !== null && b.progress !== null && Math.abs(a.progress - b.progress) > 0.01) {
    return false;
  }
  return true;
}

function parsePosition(raw: unknown): Position | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const obj = raw as Record<string, unknown>;
  if (typeof obj.x === "number" && typeof obj.y === "number") {
    return { x: obj.x, y: obj.y };
  }
  return null;
}

/**
 * Aggregates all 6 unified blocker categories cleanly for both Live & Replay modes:
 * 1. DAG_DEGRADED (including broker runtime_blockers)
 * 2. DAG_BLOCKED
 * 3. AGENT_STUCK (tick-based, immune to paused state or UPS === 0)
 * 4. PATH_OR_TASK_ERROR (auto-clears once the agent makes subsequent progress/success)
 * 5. AGENT_PAUSED
 * 6. CRISIS_ALERT & LLM_THROTTLED
 */
export function computeBlockedQueue(input: ComputeBlockedQueueInput): BlockedItem[] {
  const {
    snapshot,
    dagSnapshot,
    events,
    currentTick,
    llmSummary,
    swarmControl,
    stuckThresholdTicks = DEFAULT_STUCK_THRESHOLD_TICKS,
    alertWindowTicks = DEFAULT_ALERT_WINDOW_TICKS,
  } = input;

  const items: BlockedItem[] = [];
  const agents = snapshot?.agents ?? [];
  const agentById = new Map<string, AgentSummary>(agents.map((a) => [a.id, a]));
  const latestSeq = events.length > 0 ? events[events.length - 1].seq : null;

  // 1 & 2. DAG_DEGRADED and DAG_BLOCKED (+ node RuntimeBlocker)
  const seenNodeBlockerIds = new Set<string>();
  if (dagSnapshot) {
    for (const node of dagSnapshot.nodes) {
      const assignedAgent = node.assigned_agent_id
        ? agentById.get(node.assigned_agent_id)
        : undefined;
      const pos = node.zone_center ?? assignedAgent?.position ?? null;

      if (node.status === "DEGRADED") {
        seenNodeBlockerIds.add(node.id);
        const blockerDetail =
          node.blocker?.message ||
          node.degraded_reason ||
          node.invariant_summary ||
          "Invariant breached";
        items.push({
          id: `dag-degraded-${node.id}`,
          category: "DAG_DEGRADED",
          severity: "critical",
          title: `${node.id}${node.title ? ` — ${node.title}` : ""}`,
          detail: node.blocker?.code ? `[${node.blocker.code}] ${blockerDetail}` : blockerDetail,
          agentId: node.blocker?.agent_id ?? node.assigned_agent_id,
          nodeId: node.id,
          seq: latestSeq,
          tick: dagSnapshot.tick || currentTick,
          position: pos,
          retryCount: node.blocker?.retry_count,
          code: node.blocker?.code ?? "DEGRADED",
        });
      } else if (node.status === "BLOCKED") {
        seenNodeBlockerIds.add(node.id);
        const depsText =
          node.blocked_by.length > 0 ? `Blocked by ${node.blocked_by.join(", ")}` : "";
        const blockerText = node.blocker?.message
          ? `[${node.blocker.code}] ${node.blocker.message}`
          : "";
        const detail = [blockerText, depsText, node.invariant_summary]
          .filter(Boolean)
          .join(" · ") || "Milestone blocked";
        items.push({
          id: `dag-blocked-${node.id}`,
          category: "DAG_BLOCKED",
          severity: "error",
          title: `${node.id}${node.title ? ` — ${node.title}` : ""}`,
          detail,
          agentId: node.blocker?.agent_id ?? node.assigned_agent_id,
          nodeId: node.id,
          seq: latestSeq,
          tick: dagSnapshot.tick || currentTick,
          position: pos,
          retryCount: node.blocker?.retry_count,
          code: node.blocker?.code ?? "BLOCKED",
        });
      } else if (node.status !== "DONE" && node.blocker) {
        // Active broker runtime_blocker attached to a RUNNING/READY/PENDING node
        seenNodeBlockerIds.add(node.id);
        items.push({
          id: `dag-runtime-blocker-${node.id}`,
          category: "DAG_DEGRADED",
          severity: "error",
          title: `${node.id} runtime blocker`,
          detail: `[${node.blocker.code}] ${node.blocker.message || node.invariant_summary}`,
          agentId: node.blocker.agent_id ?? node.assigned_agent_id,
          nodeId: node.id,
          seq: latestSeq,
          tick: dagSnapshot.tick || currentTick,
          position: pos,
          retryCount: node.blocker.retry_count,
          code: node.blocker.code,
        });
      }
    }
  }

  // Also inspect any explicit broker `runtime_blockers` array on the latest dag_update/telemetry event
  for (let i = events.length - 1; i >= Math.max(0, events.length - 40); i -= 1) {
    const ev = events[i];
    if (ev.kind !== "dag_update" && ev.kind !== "telemetry") continue;
    const rawBlockers = ev.payload?.runtime_blockers;
    if (!Array.isArray(rawBlockers)) continue;
    for (let idx = 0; idx < rawBlockers.length; idx += 1) {
      const rb = rawBlockers[idx] as Record<string, unknown> | null;
      if (!rb || typeof rb !== "object") continue;
      const nodeId = typeof rb.node_id === "string" ? rb.node_id : null;
      if (nodeId && seenNodeBlockerIds.has(nodeId)) continue;
      const code = typeof rb.code === "string" ? rb.code : "RUNTIME_BLOCKER";
      const message = typeof rb.message === "string" ? rb.message : "Runtime blocker reported";
      const agentId = typeof rb.agent_id === "string" ? rb.agent_id : null;
      items.push({
        id: `runtime-blocker-${nodeId ?? agentId ?? idx}-${code}`,
        category: "DAG_DEGRADED",
        severity: "error",
        title: nodeId ? `${nodeId} (${code})` : code,
        detail: message,
        agentId,
        nodeId,
        seq: ev.seq,
        tick: ev.tick,
        position: agentId ? (agentById.get(agentId)?.position ?? null) : null,
        retryCount: typeof rb.retry_count === "number" ? rb.retry_count : undefined,
        code,
      });
    }
    break;
  }

  // 3. Tick-based AGENT_STUCK (strictly immune to agent.paused or snapshot.ups <= 0)
  if (snapshot && snapshot.ups > 0 && agents.length > 0) {
    const activeBusyAgents = agents.filter(
      (a) => !a.paused && (a.active_task?.kind || "idle") !== "idle",
    );

    if (activeBusyAgents.length > 0) {
      const curPoints = new Map<string, AgentProgressPoint>();
      for (const agent of activeBusyAgents) {
        curPoints.set(agent.id, {
          tick: currentTick,
          ups: snapshot.ups,
          x: agent.position.x,
          y: agent.position.y,
          paused: agent.paused,
          taskKind: agent.active_task?.kind || "idle",
          taskId: agent.active_task?.task_id ?? "",
          progress:
            typeof agent.active_task?.progress === "number"
              ? agent.active_task.progress
              : null,
          statsSum: agent.stats.mined + agent.stats.crafted + agent.stats.placed,
        });
      }

      const earliestSameTick = new Map<string, number>();
      const broken = new Set<string>();
      for (const agent of activeBusyAgents) {
        earliestSameTick.set(agent.id, currentTick);
      }

      // Walk backward through telemetry events to measure continuous stagnant simulation ticks
      for (let i = events.length - 1; i >= 0; i -= 1) {
        if (broken.size >= activeBusyAgents.length) break;
        const ev = events[i];
        if (ev.kind !== "telemetry") continue;
        const evTick = typeof ev.payload?.tick === "number" ? ev.payload.tick : ev.tick;
        const evUps = typeof ev.payload?.ups === "number" ? ev.payload.ups : 60;
        if (evUps <= 0) {
          // Simulation paused at this frame — do not accumulate stuck time across pause!
          break;
        }
        const rawAgents = Array.isArray(ev.payload?.agents)
          ? (ev.payload.agents as Record<string, unknown>[])
          : [];
        const frameById = new Map<string, Record<string, unknown>>();
        for (const ra of rawAgents) {
          if (ra && typeof ra.id === "string") {
            frameById.set(ra.id, ra);
          }
        }

        for (const agent of activeBusyAgents) {
          if (broken.has(agent.id)) continue;
          const raw = frameById.get(agent.id);
          if (!raw) {
            broken.add(agent.id);
            continue;
          }
          const pt = extractAgentPointFromPayload(raw, evTick, evUps);
          const cur = curPoints.get(agent.id)!;
          if (!pt || pt.paused || pt.taskKind === "idle" || !sameAgentWorkState(cur, pt)) {
            broken.add(agent.id);
          } else {
            earliestSameTick.set(agent.id, Math.min(earliestSameTick.get(agent.id)!, evTick));
          }
        }
      }

      for (const agent of activeBusyAgents) {
        const sinceTick = earliestSameTick.get(agent.id) ?? currentTick;
        const stagnantTicks = currentTick - sinceTick;
        if (stagnantTicks >= stuckThresholdTicks) {
          const secs = Math.round(stagnantTicks / 60);
          items.push({
            id: `agent-stuck-${agent.id}`,
            category: "AGENT_STUCK",
            severity: "error",
            title: `${agent.id} stuck on ${agent.active_task.kind}`,
            detail: `No movement or progress for ${stagnantTicks.toLocaleString()} ticks (~${secs}s) at (${agent.position.x.toFixed(1)}, ${agent.position.y.toFixed(1)})`,
            agentId: agent.id,
            nodeId: null,
            seq: latestSeq,
            tick: currentTick,
            position: agent.position,
            sinceTick,
            code: "AGENT_STUCK",
          });
        }
      }
    }
  }

  // 4. Auto-clearing PATH_OR_TASK_ERROR
  const scanStart = Math.max(0, events.length - 400);
  const latestErrorByAgent = new Map<string, EventEnvelope>();
  const lastProgressSeqByAgent = new Map<string, number>();
  const errorBaselineByAgent = new Map<string, { x: number; y: number; statsSum: number }>();

  for (let i = scanStart; i < events.length; i += 1) {
    const ev = events[i];
    const aid = ev.agent_id;

    if (ev.kind === "error") {
      const key = aid ?? "__global__";
      latestErrorByAgent.set(key, ev);
      if (aid) {
        errorBaselineByAgent.delete(aid);
      }
    } else if (ev.kind === "world_event") {
      const sub = typeof ev.payload?.subtype === "string" ? ev.payload.subtype : "";
      if (sub === "task_failed" || sub === "path_failed") {
        const key = aid ?? "__global__";
        latestErrorByAgent.set(key, ev);
        if (aid) errorBaselineByAgent.delete(aid);
      } else if (aid && sub === "task_completed") {
        lastProgressSeqByAgent.set(aid, ev.seq);
      }
    } else if (aid && (ev.kind === "agent_action" || ev.kind === "comms")) {
      const data = ev.payload?.data as Record<string, unknown> | undefined;
      const status = typeof data?.status === "string" ? data.status : "";
      if (status !== "failed" && status !== "error") {
        lastProgressSeqByAgent.set(aid, ev.seq);
      }
    } else if (ev.kind === "telemetry" && Array.isArray(ev.payload?.agents)) {
      for (const raw of ev.payload.agents as Record<string, unknown>[]) {
        if (!raw || typeof raw.id !== "string") continue;
        const errEv = latestErrorByAgent.get(raw.id);
        if (!errEv || ev.seq <= errEv.seq) continue;
        const pt = extractAgentPointFromPayload(raw, ev.tick, 60);
        if (!pt) continue;
        const base = errorBaselineByAgent.get(raw.id);
        if (!base) {
          errorBaselineByAgent.set(raw.id, { x: pt.x, y: pt.y, statsSum: pt.statsSum });
        } else {
          const moved = Math.hypot(pt.x - base.x, pt.y - base.y) > 1.5;
          const worked = pt.statsSum > base.statsSum;
          if (moved || worked) {
            lastProgressSeqByAgent.set(raw.id, ev.seq);
          }
        }
      }
    }
  }

  for (const [key, errEv] of latestErrorByAgent.entries()) {
    const aid = key === "__global__" ? null : key;
    if (aid) {
      const clearedSeq = lastProgressSeqByAgent.get(aid) ?? 0;
      if (clearedSeq > errEv.seq) {
        continue; // Auto-cleared by subsequent agent progress/success!
      }
    }
    const code =
      (typeof errEv.payload?.code === "string" && errEv.payload.code) ||
      (typeof errEv.payload?.subtype === "string" && errEv.payload.subtype.toUpperCase()) ||
      "TASK_ERROR";
    const msg =
      (typeof errEv.payload?.message === "string" && errEv.payload.message) ||
      describeEvent(errEv);
    items.push({
      id: `err-blocker-${errEv.seq}`,
      category: "PATH_OR_TASK_ERROR",
      severity: "error",
      title: aid ? `${aid}: ${code}` : code,
      detail: msg,
      agentId: aid,
      nodeId: null,
      seq: errEv.seq,
      tick: errEv.tick,
      position:
        parsePosition(errEv.payload?.position) ??
        (aid ? (agentById.get(aid)?.position ?? null) : null),
      code,
    });
  }

  // 5. AGENT_PAUSED
  for (const agent of agents) {
    if (!agent.paused) continue;
    items.push({
      id: `paused-blocker-${agent.id}`,
      category: "AGENT_PAUSED",
      severity: "warning",
      title: `${agent.id} is paused`,
      detail:
        agent.unacknowledged_directives > 0
          ? `${agent.unacknowledged_directives} queued directive(s) awaiting operator resume`
          : `Paused at (${agent.position.x.toFixed(1)}, ${agent.position.y.toFixed(1)})`,
      agentId: agent.id,
      nodeId: null,
      seq: latestSeq,
      tick: currentTick,
      position: agent.position,
      code: "AGENT_PAUSED",
    });
  }

  // 6a. CRISIS_ALERT (recent alert / severe world_event within alertWindowTicks)
  const seenAlertKeys = new Set<string>();
  for (let i = events.length - 1; i >= scanStart; i -= 1) {
    const ev = events[i];
    if (currentTick > 0 && ev.tick > 0 && currentTick - ev.tick > alertWindowTicks) {
      break;
    }
    if (ev.kind === "alert") {
      const itype =
        typeof ev.payload?.incident_type === "string" ? ev.payload.incident_type : "ALERT";
      const entity =
        typeof ev.payload?.entity_name === "string" ? ev.payload.entity_name : "";
      const dedup = `alert:${itype}:${entity}:${ev.agent_id ?? ""}`;
      if (seenAlertKeys.has(dedup)) continue;
      seenAlertKeys.add(dedup);
      const sevRaw = typeof ev.payload?.severity === "string" ? ev.payload.severity : "";
      const severity: BlockerSeverity =
        sevRaw === "critical" || itype === "SECTOR_ATTACKED" || itype === "POWER_OUTAGE"
          ? "critical"
          : "error";
      items.push({
        id: `crisis-alert-${ev.seq}`,
        category: "CRISIS_ALERT",
        severity,
        title: entity ? `${itype}: ${entity}` : itype,
        detail: describeEvent(ev),
        agentId: ev.agent_id,
        nodeId: null,
        seq: ev.seq,
        tick: ev.tick,
        position:
          parsePosition(ev.payload?.position) ??
          (ev.agent_id ? (agentById.get(ev.agent_id)?.position ?? null) : null),
        code: itype,
      });
    } else if (ev.kind === "world_event") {
      const sub = typeof ev.payload?.subtype === "string" ? ev.payload.subtype : "";
      if (sub === "entity_died" || sub === "entity_damaged" || sub === "reflex_retreat") {
        const entity =
          typeof ev.payload?.entity_name === "string" ? ev.payload.entity_name : "";
        const dedup = `we:${sub}:${entity}:${ev.agent_id ?? ""}`;
        if (seenAlertKeys.has(dedup)) continue;
        seenAlertKeys.add(dedup);
        items.push({
          id: `crisis-world-${ev.seq}`,
          category: "CRISIS_ALERT",
          severity: sub === "entity_died" ? "critical" : "warning",
          title: entity ? `${sub}: ${entity}` : sub,
          detail: describeEvent(ev),
          agentId: ev.agent_id,
          nodeId: null,
          seq: ev.seq,
          tick: ev.tick,
          position:
            parsePosition(ev.payload?.position) ??
            (ev.agent_id ? (agentById.get(ev.agent_id)?.position ?? null) : null),
          code: sub.toUpperCase(),
        });
      }
    }
  }

  // 6b. LLM_THROTTLED (rate_limited_calls > 0 OR error_calls > 0 OR llm_frozen)
  const rateLimited = llmSummary?.rate_limited_calls ?? 0;
  const errorCalls = llmSummary?.error_calls ?? 0;
  const llmFrozen = Boolean(swarmControl?.llm_frozen);
  if (rateLimited > 0 || errorCalls > 0 || llmFrozen) {
    const parts: string[] = [];
    if (llmFrozen) parts.push("LLM circuit breaker is FROZEN");
    if (rateLimited > 0) parts.push(`${rateLimited} rate-limited (429) call(s)`);
    if (errorCalls > 0) parts.push(`${errorCalls} LLM error call(s)`);
    items.push({
      id: "llm-throttled",
      category: "LLM_THROTTLED",
      severity: errorCalls > 0 || llmFrozen ? "error" : "warning",
      title: llmFrozen ? "LLM Frozen (Heuristic Fallback)" : "LLM Throttled / Errors",
      detail: parts.join(" · "),
      agentId: null,
      nodeId: null,
      seq: latestSeq,
      tick: currentTick,
      position: null,
      code: llmFrozen ? "LLM_FROZEN" : rateLimited > 0 ? "LLM_429" : "LLM_ERROR",
    });
  }

  items.sort((a, b) => {
    const sevDiff = SEVERITY_RANK[a.severity] - SEVERITY_RANK[b.severity];
    if (sevDiff !== 0) return sevDiff;
    const catDiff = CATEGORY_RANK[a.category] - CATEGORY_RANK[b.category];
    if (catDiff !== 0) return catDiff;
    return b.tick - a.tick || a.id.localeCompare(b.id);
  });

  return items;
}
