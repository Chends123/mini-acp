import type { components, paths } from "./schema";

export type Priority = components["schemas"]["Priority"];
export type TaskStatus = components["schemas"]["TaskStatus"];
export type AttemptStatus = components["schemas"]["AttemptStatus"];
export type NodeState = components["schemas"]["NodeState"];
export type CreateTaskRequest = components["schemas"]["CreateTaskRequest"];
export type Task = components["schemas"]["Task"];
export type TaskAttempt = components["schemas"]["TaskAttempt"];
export type TaskDetail = components["schemas"]["TaskDetail"];
export type TaskListResponse = components["schemas"]["TaskListResponse"];
export type GPUSlot = components["schemas"]["GPUSlot"];
export type Node = components["schemas"]["Node"];
export type NodeListResponse = components["schemas"]["NodeListResponse"];
export type ClusterSummary = components["schemas"]["ClusterSummary"];
export type ErrorResponse = components["schemas"]["ErrorResponse"];

export type ListTasksParams = NonNullable<
  paths["/api/v1/tasks"]["get"]["parameters"]["query"]
>;

const TASKS_PATH: keyof paths = "/api/v1/tasks";
const NODES_PATH: keyof paths = "/api/v1/nodes";
const CLUSTER_SUMMARY_PATH: keyof paths = "/api/v1/cluster/summary";

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details: ErrorResponse["details"];

  constructor(
    status: number,
    code: string,
    message: string,
    details: ErrorResponse["details"] = null,
  ) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export function isApiError(error: unknown): error is ApiError {
  return error instanceof ApiError;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseErrorPayload(raw: unknown): ErrorResponse | null {
  if (!isRecord(raw)) {
    return null;
  }
  if (typeof raw.code !== "string" || typeof raw.message !== "string") {
    return null;
  }
  const details =
    raw.details === undefined || raw.details === null
      ? null
      : isRecord(raw.details)
        ? raw.details
        : null;

  return {
    code: raw.code,
    message: raw.message,
    details,
  };
}

async function toApiError(response: Response): Promise<ApiError> {
  const status = response.status;
  let bodyText = "";
  try {
    bodyText = await response.text();
  } catch {
    return new ApiError(status, `HTTP_${status}`, response.statusText || "请求失败");
  }

  if (bodyText.trim().length > 0) {
    try {
      const parsed: unknown = JSON.parse(bodyText);
      const payload = parseErrorPayload(parsed);
      if (payload) {
        return new ApiError(status, payload.code, payload.message, payload.details ?? null);
      }
    } catch {
      // Non-JSON error body; fall back to raw text.
    }
    return new ApiError(status, `HTTP_${status}`, bodyText.trim());
  }

  return new ApiError(status, `HTTP_${status}`, response.statusText || "请求失败");
}

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, {
    ...init,
    headers: {
      Accept: "application/json",
      ...init?.headers,
    },
  });

  if (!response.ok) {
    throw await toApiError(response);
  }

  return (await response.json()) as T;
}

export async function listTasks(
  params?: ListTasksParams,
  signal?: AbortSignal,
): Promise<TaskListResponse> {
  const query = new URLSearchParams();
  if (params?.status) {
    query.set("status", params.status);
  }
  if (params?.flavor !== undefined && params.flavor.trim().length > 0) {
    query.set("flavor", params.flavor.trim());
  }
  if (params?.q !== undefined && params.q.trim().length > 0) {
    query.set("q", params.q.trim());
  }
  if (params?.limit !== undefined) {
    query.set("limit", String(params.limit));
  }
  if (params?.offset !== undefined) {
    query.set("offset", String(params.offset));
  }

  const suffix = query.toString();
  const url = suffix.length > 0 ? `${TASKS_PATH}?${suffix}` : TASKS_PATH;
  return requestJson<TaskListResponse>(url, { method: "GET", signal });
}

export async function getTask(taskId: string, signal?: AbortSignal): Promise<TaskDetail> {
  const url = `${TASKS_PATH}/${encodeURIComponent(taskId)}`;
  return requestJson<TaskDetail>(url, { method: "GET", signal });
}

export async function createTask(
  req: CreateTaskRequest,
  idempotencyKey?: string,
  signal?: AbortSignal,
): Promise<Task> {
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
  };
  if (idempotencyKey && idempotencyKey.trim().length > 0) {
    headers["Idempotency-Key"] = idempotencyKey.trim();
  }

  return requestJson<Task>(TASKS_PATH, {
    method: "POST",
    headers,
    body: JSON.stringify(req),
    signal,
  });
}

export async function completeTask(taskId: string, signal?: AbortSignal): Promise<Task> {
  const url = `${TASKS_PATH}/${encodeURIComponent(taskId)}/complete`;
  return requestJson<Task>(url, { method: "POST", signal });
}

export async function cancelTask(taskId: string, signal?: AbortSignal): Promise<Task> {
  const url = `${TASKS_PATH}/${encodeURIComponent(taskId)}/cancel`;
  return requestJson<Task>(url, { method: "POST", signal });
}

export async function listNodes(signal?: AbortSignal): Promise<NodeListResponse> {
  return requestJson<NodeListResponse>(NODES_PATH, { method: "GET", signal });
}

export async function getClusterSummary(signal?: AbortSignal): Promise<ClusterSummary> {
  return requestJson<ClusterSummary>(CLUSTER_SUMMARY_PATH, { method: "GET", signal });
}
