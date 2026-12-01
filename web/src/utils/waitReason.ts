export type ReasonTone = "info" | "warning" | "error" | "neutral";

export interface FormattedReason {
  code: string;
  label: string;
  description: string;
  tone: ReasonTone;
  reservedNodeId?: string;
}

const DRAINING_PREFIX = "DRAINING_RESERVED_NODE:";

const WAIT_REASON_CATALOG: Record<string, Omit<FormattedReason, "code">> = {
  WAITING_FOR_GPU_CAPACITY: {
    label: "等待单机空闲 GPU",
    description: "当前可用兼容节点没有足够单机空闲卡，任务正按优先级与等待老化排队。",
    tone: "info",
  },
  NO_READY_COMPATIBLE_NODE: {
    label: "暂无可用兼容节点",
    description: "匹配规格与卡数要求的节点均处于维护排空或离线状态，节点恢复后将自动调度。",
    tone: "warning",
  },
  WAITING_FOR_SCHEDULER: {
    label: "等待调度器分配",
    description: "任务已成功入队，等待下一轮调度周期评估落位方案。",
    tone: "neutral",
  },
  REQUEUED_AFTER_NODE_FAILURE: {
    label: "节点故障后已重新入队",
    description: "原执行节点离线，系统已自动驱逐原尝试并重新入队等待迁移重试。",
    tone: "warning",
  },
  REQUEUED_AFTER_FAILURE: {
    label: "执行异常后已重新入队",
    description: "上一次执行尝试异常退出，任务已自动重新入队等待下一次重试。",
    tone: "warning",
  },
  REQUEUED_AFTER_NODE_CAPACITY_SHRANK: {
    label: "节点算力缩容后重排",
    description: "原节点可用 GPU 数量缩减至低于需求，任务已重新入队等待兼容节点。",
    tone: "warning",
  },
  MAX_RETRIES_EXCEEDED: {
    label: "已达最大重试上限",
    description: "任务多次故障迁移或重试仍未完成，已终止为失败状态。",
    tone: "error",
  },
};

const EVICT_REASON_CATALOG: Record<string, Omit<FormattedReason, "code">> = {
  NODE_FAILURE: {
    label: "节点离线故障",
    description: "执行节点状态变为离线 (DOWN)，当前尝试被自动驱逐并释放卡槽。",
    tone: "error",
  },
  NODE_CAPACITY_SHRANK: {
    label: "节点 GPU 算力缩容",
    description: "节点可分配 GPU 总数缩减，无法继续承载本次尝试，已触发重排。",
    tone: "warning",
  },
  K8sJobFailed: {
    label: "Kubernetes Job 执行失败",
    description: "底层 Kubernetes Job 上报失败终止条件。",
    tone: "error",
  },
};

export function formatWaitReason(rawReason: string): FormattedReason | null {
  const code = rawReason.trim();
  if (code.length === 0) {
    return null;
  }

  if (code.startsWith(DRAINING_PREFIX)) {
    const reservedNodeId = code.slice(DRAINING_PREFIX.length).trim();
    const target = reservedNodeId.length > 0 ? reservedNodeId : "目标节点";
    return {
      code,
      label: `排空预留中 · 等待 ${target}`,
      description: `已锁定节点 ${target} 不再接纳其他新任务，等待现有运行任务释放卡槽后立即启动。`,
      tone: "warning",
      reservedNodeId: reservedNodeId || undefined,
    };
  }

  const matched = WAIT_REASON_CATALOG[code];
  if (matched) {
    return { code, ...matched };
  }

  return {
    code,
    label: code,
    description: `调度器原因码: ${code}`,
    tone: "neutral",
  };
}

export function formatEvictReason(rawReason: string): FormattedReason | null {
  const code = rawReason.trim();
  if (code.length === 0) {
    return null;
  }

  const matched = EVICT_REASON_CATALOG[code];
  if (matched) {
    return { code, ...matched };
  }

  if (code.startsWith("BackoffLimitExceeded")) {
    return {
      code,
      label: "Kubernetes Job 失败退出",
      description: `底层执行容器达到重试上限 (${code})。`,
      tone: "error",
    };
  }

  return {
    code,
    label: code,
    description: `驱逐原因码: ${code}`,
    tone: "warning",
  };
}
