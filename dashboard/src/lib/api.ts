import type {
  DagSnapshot,
  DashboardMode,
  DirectiveRecord,
  HealthStatus,
  RunEventsPage,
  RunIndex,
  RunSummary,
  TelemetrySnapshot,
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
