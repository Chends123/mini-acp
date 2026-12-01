import { isApiError } from "../api/client";
import type { AttemptStatus, NodeState, Priority, TaskStatus } from "../api/client";

export interface StatusMeta {
  label: string;
  tagColor: string;
  cssVariant: "success" | "processing" | "warning" | "error" | "default";
}

export const PRIORITY_META: Record<Priority, { label: string; tagColor: string }> = {
  0: { label: "低 (P0)", tagColor: "default" },
  1: { label: "标准 (P1)", tagColor: "blue" },
  2: { label: "高 (P2)", tagColor: "volcano" },
};

export const TASK_STATUS_META: Record<TaskStatus, StatusMeta> = {
  QUEUED: { label: "排队中", tagColor: "gold", cssVariant: "warning" },
  RUNNING: { label: "运行中", tagColor: "processing", cssVariant: "processing" },
  COMPLETED: { label: "已完成", tagColor: "success", cssVariant: "success" },
  CANCELED: { label: "已取消", tagColor: "default", cssVariant: "default" },
  FAILED: { label: "已失败", tagColor: "error", cssVariant: "error" },
};

export const ATTEMPT_STATUS_META: Record<AttemptStatus, StatusMeta> = {
  RUNNING: { label: "运行中", tagColor: "processing", cssVariant: "processing" },
  COMPLETED: { label: "已完成", tagColor: "success", cssVariant: "success" },
  CANCELED: { label: "已取消", tagColor: "default", cssVariant: "default" },
  EVICTED: { label: "已驱逐", tagColor: "error", cssVariant: "error" },
};

export const NODE_STATE_META: Record<NodeState, StatusMeta> = {
  READY: { label: "可用", tagColor: "success", cssVariant: "success" },
  CORDONED: { label: "维护排空中", tagColor: "warning", cssVariant: "warning" },
  DOWN: { label: "离线", tagColor: "error", cssVariant: "error" },
};

export function shortId(id: string): string {
  return id.length > 8 ? id.slice(0, 8) : id;
}

export function formatDuration(seconds: number): string {
  const safe = Math.max(0, Math.floor(seconds));
  if (safe < 60) {
    return `${safe}s`;
  }
  const hours = Math.floor(safe / 3600);
  const minutes = Math.floor((safe % 3600) / 60);
  const remSec = safe % 60;
  if (hours > 0) {
    return remSec > 0 ? `${hours}h ${minutes}m ${remSec}s` : `${hours}h ${minutes}m`;
  }
  return remSec > 0 ? `${minutes}m ${remSec}s` : `${minutes}m`;
}

export function formatElapsedBetween(
  startedAt: string | null,
  finishedAt: string | null,
  nowMs: number,
): string {
  if (!startedAt) {
    return "-";
  }
  const startMs = Date.parse(startedAt);
  if (Number.isNaN(startMs)) {
    return "-";
  }
  const endMs = finishedAt ? Date.parse(finishedAt) : nowMs;
  if (Number.isNaN(endMs)) {
    return "-";
  }
  const diffSec = Math.max(0, Math.floor((endMs - startMs) / 1000));
  return formatDuration(diffSec);
}

export function formatTimestamp(iso: string | null): string {
  if (!iso) {
    return "-";
  }
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) {
    return iso;
  }
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

export function formatGpuIndices(indices: readonly number[]): string {
  if (indices.length === 0) {
    return "-";
  }
  return indices.map((idx) => `GPU #${idx}`).join(", ");
}

export interface RunProgress {
  percent: number;
  elapsedSec: number;
  remainingSec: number;
  isConverging: boolean;
}

export function computeRunProgress(
  startedAt: string | null,
  runDurationSec: number,
  nowMs: number,
): RunProgress {
  const safeDuration = Math.max(1, runDurationSec);
  if (!startedAt) {
    return {
      percent: 0,
      elapsedSec: 0,
      remainingSec: safeDuration,
      isConverging: false,
    };
  }
  const startMs = Date.parse(startedAt);
  if (Number.isNaN(startMs)) {
    return {
      percent: 0,
      elapsedSec: 0,
      remainingSec: safeDuration,
      isConverging: false,
    };
  }
  const elapsedSec = Math.max(0, Math.floor((nowMs - startMs) / 1000));
  if (elapsedSec >= safeDuration) {
    return {
      percent: 99,
      elapsedSec,
      remainingSec: 0,
      isConverging: true,
    };
  }
  const rawPercent = Math.floor((elapsedSec / safeDuration) * 100);
  return {
    percent: Math.min(99, Math.max(0, rawPercent)),
    elapsedSec,
    remainingSec: safeDuration - elapsedSec,
    isConverging: false,
  };
}

export function generateIdempotencyKey(): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  const bytes = new Uint8Array(16);
  if (typeof globalThis.crypto?.getRandomValues === "function") {
    globalThis.crypto.getRandomValues(bytes);
  } else {
    for (let i = 0; i < bytes.length; i += 1) {
      bytes[i] = Math.floor(Math.random() * 256);
    }
  }
  bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x40;
  bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

export interface DescribedError {
  title: string;
  description: string;
  status?: number;
  code?: string;
  detailsEntries: Array<{ key: string; value: string }>;
}

const HTTP_STATUS_TITLE: Record<number, string> = {
  400: "请求参数校验失败 (400)",
  404: "目标资源不存在 (404)",
  409: "请求状态冲突 (409)",
  422: "集群算力不可满足 (422)",
  503: "服务暂不可用 (503)",
};

export function describeApiError(error: unknown): DescribedError {
  if (isApiError(error)) {
    const title = HTTP_STATUS_TITLE[error.status] ?? `接口请求失败 (${error.status})`;
    const detailsEntries: Array<{ key: string; value: string }> = [];
    if (error.details) {
      for (const [key, value] of Object.entries(error.details)) {
        const rendered =
          typeof value === "string" || typeof value === "number" || typeof value === "boolean"
            ? String(value)
            : JSON.stringify(value);
        detailsEntries.push({ key, value: rendered });
      }
    }
    return {
      title,
      description: error.message,
      status: error.status,
      code: error.code,
      detailsEntries,
    };
  }

  if (error instanceof Error) {
    return {
      title: "网络或服务请求失败",
      description: error.message,
      detailsEntries: [],
    };
  }

  return {
    title: "发生未知错误",
    description: "请稍后重试或检查后端 API 服务状态。",
    detailsEntries: [],
  };
}
