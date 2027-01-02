import type {
  AgentSummary,
  DagSnapshot,
  DashboardMode,
  DirectiveRecord,
  DrillKind,
  HealthStatus,
  LlmSummary,
  MacroStatus,
  Position,
  ReservationArea,
  ReservationRecord,
  ResetAndRunMacroRequest,
  RunEventsPage,
  RunIndex,
  RunMetadataRecord,
  RunMetadataRequest,
  RunSummary,
  SpawnAgentPayload,
  SwarmCommandKind,
  SwarmControlState,
  SwarmControlUpdatePayload,
  SwarmLaunchRequest,
  SwarmRunnerStatus,
  SwarmStopRequest,
  TelemetrySnapshot,
  WorldResetRequest,
  WorldResetResponse,
} from "../types/events";
import { canMutateLiveServer, normalizeDagSnapshot } from "./replay";

export class ReplayReadOnlyError extends Error {
  constructor(action: string) {
    super(`Blocked live mutation "${action}" while dashboard is in read-only Replay mode.`);
    this.name = "ReplayReadOnlyError";
  }
}

export class ApiRequestError extends Error {
  status: number;
  code: string;
  hint: string;

  constructor(status: number, code: string, message: string, hint = "") {
    super(message);
    this.name = "ApiRequestError";
    this.status = status;
    this.code = code;
    this.hint = hint;
  }
}

export function assertLiveMutationAllowed(mode: DashboardMode, action: string): void {
  if (!canMutateLiveServer(mode)) {
    throw new ReplayReadOnlyError(action);
  }
}

async function requestJson<T>(
  input: string,
  init?: RequestInit,
  fetchImpl: typeof fetch = fetch,
): Promise<T> {
  const response = await fetchImpl(input, {
    ...init,
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers ?? {}),
    },
  });

  if (!response.ok) {
    let code = `HTTP_${response.status}`;
    let message = `Request failed (${response.status})`;
    let hint = "";
    try {
      const body = (await response.json()) as {
        error?: { code?: string; message?: string; hint?: string };
        detail?: { code?: string; message?: string; hint?: string } | string;
      };
      const errObj =
        body.error ||
        (typeof body.detail === "object" && body.detail !== null ? body.detail : undefined);
      if (errObj) {
        if (errObj.code) code = errObj.code;
        if (errObj.message) message = errObj.message;
        if (errObj.hint) hint = errObj.hint;
      } else if (typeof body.detail === "string") {
        message = body.detail;
      }
    } catch {
      // keep default HTTP status message
    }
    throw new ApiRequestError(response.status, code, message, hint);
  }

  return (await response.json()) as T;
}

export function fetchHealth(fetchImpl: typeof fetch = fetch): Promise<HealthStatus> {
  return requestJson<HealthStatus>("/api/health", { method: "GET" }, fetchImpl);
}

export function fetchTelemetry(
  fresh = false,
  fetchImpl: typeof fetch = fetch,
): Promise<TelemetrySnapshot> {
  const suffix = fresh ? "?fresh=true" : "";
  return requestJson<TelemetrySnapshot>(`/api/telemetry${suffix}`, { method: "GET" }, fetchImpl);
}

export async function fetchDagSnapshot(
  fetchImpl: typeof fetch = fetch,
): Promise<DagSnapshot | null> {
  const raw = await requestJson<unknown>("/api/dag", { method: "GET" }, fetchImpl);
  return normalizeDagSnapshot(raw);
}

export function fetchRuns(fetchImpl: typeof fetch = fetch): Promise<RunSummary[]> {
  return requestJson<RunSummary[]>("/api/runs", { method: "GET" }, fetchImpl);
}

export function fetchRunIndex(
  runId: string,
  fetchImpl: typeof fetch = fetch,
): Promise<RunIndex> {
  return requestJson<RunIndex>(
    `/api/runs/${encodeURIComponent(runId)}/index`,
    { method: "GET" },
    fetchImpl,
  );
}

export function fetchRunEvents(
  runId: string,
  options: { afterSeq?: number; limit?: number; stride?: number } = {},
  fetchImpl: typeof fetch = fetch,
): Promise<RunEventsPage> {
  const params = new URLSearchParams();
  if (options.afterSeq !== undefined) {
    params.set("after_seq", String(options.afterSeq));
  }
  if (options.limit !== undefined) {
    params.set("limit", String(options.limit));
  }
  if (options.stride !== undefined) {
    params.set("stride", String(options.stride));
  }
  const query = params.toString();
  const path = `/api/runs/${encodeURIComponent(runId)}/events${query ? `?${query}` : ""}`;
  return requestJson<RunEventsPage>(path, { method: "GET" }, fetchImpl);
}

export function fetchRunMetadata(
  runId: string,
  fetchImpl: typeof fetch = fetch,
): Promise<RunMetadataRecord> {
  return requestJson<RunMetadataRecord>(
    `/api/runs/${encodeURIComponent(runId)}/metadata`,
    { method: "GET" },
    fetchImpl,
  );
}

export async function upsertRunMetadata(
  runId: string,
  payload: RunMetadataRequest,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<RunMetadataRecord> {
  assertLiveMutationAllowed(mode, `upsertRunMetadata(${runId})`);
  return requestJson<RunMetadataRecord>(
    `/api/runs/${encodeURIComponent(runId)}/metadata`,
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}

export async function pauseAgent(
  agentId: string,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<{ agent_id: string; paused: boolean }> {
  assertLiveMutationAllowed(mode, `pauseAgent(${agentId})`);
  return requestJson<{ agent_id: string; paused: boolean }>(
    `/api/agents/${encodeURIComponent(agentId)}/pause`,
    { method: "POST" },
    fetchImpl,
  );
}

export async function resumeAgent(
  agentId: string,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<{ agent_id: string; paused: boolean }> {
  assertLiveMutationAllowed(mode, `resumeAgent(${agentId})`);
  return requestJson<{ agent_id: string; paused: boolean }>(
    `/api/agents/${encodeURIComponent(agentId)}/resume`,
    { method: "POST" },
    fetchImpl,
  );
}

export async function pauseAll(
  agentIds: string[],
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<void> {
  assertLiveMutationAllowed(mode, "pauseAll");
  await Promise.all(agentIds.map((id) => pauseAgent(id, mode, fetchImpl)));
}

export async function resumeAll(
  agentIds: string[],
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<void> {
  assertLiveMutationAllowed(mode, "resumeAll");
  await Promise.all(agentIds.map((id) => resumeAgent(id, mode, fetchImpl)));
}

export async function sendDirective(
  agentId: string,
  text: string,
  pause: boolean,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<DirectiveRecord> {
  assertLiveMutationAllowed(mode, `sendDirective(${agentId})`);
  return requestJson<DirectiveRecord>(
    `/api/agents/${encodeURIComponent(agentId)}/directive`,
    {
      method: "POST",
      body: JSON.stringify({ text, pause }),
    },
    fetchImpl,
  );
}

export async function toggleOverlay(
  enabled: boolean,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<{ enabled: boolean }> {
  assertLiveMutationAllowed(mode, "toggleOverlay");
  return requestJson<{ enabled: boolean }>(
    "/api/overlay",
    {
      method: "POST",
      body: JSON.stringify({ enabled }),
    },
    fetchImpl,
  );
}

export function fetchSwarmControl(
  fetchImpl: typeof fetch = fetch,
): Promise<SwarmControlState> {
  return requestJson<SwarmControlState>("/api/swarm/control", { method: "GET" }, fetchImpl);
}

export async function updateSwarmControl(
  patch: SwarmControlUpdatePayload,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<SwarmControlState> {
  assertLiveMutationAllowed(mode, "updateSwarmControl");
  return requestJson<SwarmControlState>(
    "/api/swarm/control",
    {
      method: "POST",
      body: JSON.stringify(patch),
    },
    fetchImpl,
  );
}

export async function updateGoal(
  goal: string,
  preset: string | undefined,
  strategy: "append" | "replan_tail",
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<{ ok: boolean; goal: string; goal_version: number; control: SwarmControlState }> {
  assertLiveMutationAllowed(mode, "updateGoal");
  const payload: Record<string, unknown> = { goal, strategy };
  if (preset) {
    payload.preset = preset;
  }
  return requestJson(
    "/api/dag/goal",
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}

export async function enqueueSwarmCommand(
  command: SwarmCommandKind,
  opts: { agent_id?: string; node_id?: string; note?: string },
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<{ command_id: string; command: SwarmCommandKind; status: string }> {
  assertLiveMutationAllowed(mode, `enqueueSwarmCommand(${command})`);
  const payload: Record<string, unknown> = { command };
  if (opts.agent_id) payload.agent_id = opts.agent_id;
  if (opts.node_id) payload.node_id = opts.node_id;
  if (opts.note) payload.note = opts.note;
  return requestJson(
    "/api/swarm/commands",
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}

export function retryDagNode(
  nodeId: string,
  mode: DashboardMode,
  note = "Operator retried node from dashboard",
  fetchImpl: typeof fetch = fetch,
): Promise<{ command_id: string; command: SwarmCommandKind; status: string }> {
  return enqueueSwarmCommand("retry_node", { node_id: nodeId, note }, mode, fetchImpl);
}

export function resetBot(
  agentId: string,
  mode: DashboardMode,
  note = "Operator reset bot from dashboard",
  fetchImpl: typeof fetch = fetch,
): Promise<{ command_id: string; command: SwarmCommandKind; status: string }> {
  return enqueueSwarmCommand("reset_bot", { agent_id: agentId, note }, mode, fetchImpl);
}

export function fetchSwarmRunner(
  fetchImpl: typeof fetch = fetch,
): Promise<SwarmRunnerStatus> {
  return requestJson<SwarmRunnerStatus>("/api/swarm/runner", { method: "GET" }, fetchImpl);
}

export async function resetFactorioWorld(
  payload: WorldResetRequest,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<WorldResetResponse> {
  assertLiveMutationAllowed(mode, "resetFactorioWorld");
  return requestJson<WorldResetResponse>(
    "/api/world/reset",
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}

export async function launchSwarm(
  payload: SwarmLaunchRequest,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<SwarmRunnerStatus> {
  assertLiveMutationAllowed(mode, "launchSwarm");
  return requestJson<SwarmRunnerStatus>(
    "/api/swarm/launch",
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}

export async function stopSwarm(
  payload: SwarmStopRequest,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<SwarmRunnerStatus> {
  assertLiveMutationAllowed(mode, "stopSwarm");
  return requestJson<SwarmRunnerStatus>(
    "/api/swarm/stop",
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}

export async function startResetAndRunMacro(
  payload: ResetAndRunMacroRequest,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<MacroStatus> {
  assertLiveMutationAllowed(mode, "startResetAndRunMacro");
  return requestJson<MacroStatus>(
    "/api/macros/reset-and-run",
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}

export function fetchMacroStatus(
  macroId: string,
  fetchImpl: typeof fetch = fetch,
): Promise<MacroStatus> {
  return requestJson<MacroStatus>(
    `/api/macros/${encodeURIComponent(macroId)}`,
    { method: "GET" },
    fetchImpl,
  );
}

export function fetchLlmSummary(
  recentLimit = 20,
  fetchImpl: typeof fetch = fetch,
): Promise<LlmSummary> {
  return requestJson<LlmSummary>(
    `/api/telemetry/llm/summary?recent_limit=${encodeURIComponent(String(recentLimit))}`,
    { method: "GET" },
    fetchImpl,
  );
}

export async function saveCheckpoint(
  name: string,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<{ ok: boolean; name: string; saved: boolean; tick: number }> {
  assertLiveMutationAllowed(mode, `saveCheckpoint(${name})`);
  return requestJson(
    "/api/checkpoints",
    {
      method: "POST",
      body: JSON.stringify({ name }),
    },
    fetchImpl,
  );
}

export async function triggerDrill(
  kind: DrillKind,
  opts: { agent_id?: string; position?: Position },
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<Record<string, unknown>> {
  assertLiveMutationAllowed(mode, `triggerDrill(${kind})`);
  const body: Record<string, unknown> = {};
  if (opts.agent_id) body.agent_id = opts.agent_id;
  if (opts.position) body.position = opts.position;
  return requestJson(
    `/api/drills/${encodeURIComponent(kind)}`,
    {
      method: "POST",
      body: JSON.stringify(body),
    },
    fetchImpl,
  );
}

export async function spawnAgent(
  payload: SpawnAgentPayload,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<AgentSummary> {
  assertLiveMutationAllowed(mode, `spawnAgent(${payload.agent_id})`);
  return requestJson<AgentSummary>(
    "/api/agents",
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}

export async function despawnAgent(
  agentId: string,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<{ agent_id: string; despawned: boolean }> {
  assertLiveMutationAllowed(mode, `despawnAgent(${agentId})`);
  return requestJson(
    `/api/agents/${encodeURIComponent(agentId)}`,
    { method: "DELETE" },
    fetchImpl,
  );
}

export async function cancelAgentTask(
  agentId: string,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<Record<string, unknown>> {
  assertLiveMutationAllowed(mode, `cancelAgentTask(${agentId})`);
  return requestJson(
    `/api/agents/${encodeURIComponent(agentId)}/cancel`,
    { method: "POST" },
    fetchImpl,
  );
}

export async function moveAgentTo(
  agentId: string,
  x: number,
  y: number,
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<Record<string, unknown>> {
  assertLiveMutationAllowed(mode, `moveAgentTo(${agentId})`);
  return requestJson(
    `/api/agents/${encodeURIComponent(agentId)}/actions/move_to`,
    {
      method: "POST",
      body: JSON.stringify({
        x: Math.round(x * 10) / 10,
        y: Math.round(y * 10) / 10,
        await_completion: false,
        thought: `Move to (${Math.round(x)}, ${Math.round(y)})`,
      }),
    },
    fetchImpl,
  );
}

export async function createReservation(
  payload: {
    agent_id: string;
    label: string;
    area: ReservationArea;
    strict?: boolean;
    ttl_s?: number;
  },
  mode: DashboardMode,
  fetchImpl: typeof fetch = fetch,
): Promise<{ reservation: ReservationRecord }> {
  assertLiveMutationAllowed(mode, `createReservation(${payload.agent_id})`);
  return requestJson(
    "/api/reservations",
    {
      method: "POST",
      body: JSON.stringify(payload),
    },
    fetchImpl,
  );
}
