import type { Node } from "../api/client";

export interface FlavorOption {
  flavor: string;
  gpuModels: string[];
  nodeCount: number;
  readyNodeCount: number;
  maxTotalGPUs: number;
  totalGPUs: number;
  freeGPUs: number;
}

export type SchedulingPreview =
  | {
      kind: "loading_nodes";
      title: string;
      description: string;
    }
  | {
      kind: "no_nodes";
      title: string;
      description: string;
    }
  | {
      kind: "inadmissible";
      title: string;
      description: string;
      hasMatchingFlavor: boolean;
      maxCompatibleTotalGPUs: number;
    }
  | {
      kind: "immediate_fit";
      title: string;
      description: string;
      targetNodeId: string;
      targetFlavor: string;
      targetFreeGPUs: number;
      targetTotalGPUs: number;
    }
  | {
      kind: "queued_no_ready_node";
      title: string;
      description: string;
      compatibleNodeCount: number;
    }
  | {
      kind: "queued_wait_capacity";
      title: string;
      description: string;
      readyCompatibleCount: number;
      maxReadyFreeGPUs: number;
    };

function flavorMatches(requestedFlavor: string, nodeFlavor: string): boolean {
  const trimmed = requestedFlavor.trim();
  return trimmed.length === 0 || trimmed === nodeFlavor;
}

function isBetterBinpackCandidate(cand: Node, best: Node, reqGPUs: number): boolean {
  const candUsedAfter = Math.max(0, cand.total_gpus - cand.free_gpus + reqGPUs);
  const bestUsedAfter = Math.max(0, best.total_gpus - best.free_gpus + reqGPUs);

  // Compare exact ratios candUsedAfter / cand.total_gpus vs bestUsedAfter / best.total_gpus.
  const lhs = BigInt(candUsedAfter) * BigInt(best.total_gpus);
  const rhs = BigInt(bestUsedAfter) * BigInt(cand.total_gpus);
  if (lhs !== rhs) {
    return lhs > rhs;
  }
  if (cand.total_gpus !== best.total_gpus) {
    return cand.total_gpus < best.total_gpus;
  }
  return cand.node_id < best.node_id;
}

export function evaluateSchedulingPreview(input: {
  gpuCount: number;
  flavor: string;
  nodes: readonly Node[];
  isNodesLoading?: boolean;
  isNodesError?: boolean;
}): SchedulingPreview {
  const { gpuCount, flavor, nodes, isNodesLoading = false, isNodesError = false } = input;
  const trimmedFlavor = flavor.trim();

  if (nodes.length === 0) {
    if (isNodesLoading) {
      return {
        kind: "loading_nodes",
        title: "正在同步集群节点拓扑...",
        description: "正在读取计算节点容量与空闲卡槽，您可直接填写并提交任务，由服务端执行准入校验。",
      };
    }
    if (isNodesError) {
      return {
        kind: "loading_nodes",
        title: "暂时无法读取集群节点列表",
        description: "本地预览暂不可用，提交任务后将由服务端直接校验硬件规格与单机算力上限。",
      };
    }
    return {
      kind: "no_nodes",
      title: "当前集群尚未注册 GPU 节点",
      description: "无可用计算节点清单，提交任务将由服务端校验并返回 422 不可满足。",
    };
  }

  const flavorCompatibleNodes = nodes.filter(
    (node) => node.total_gpus > 0 && flavorMatches(trimmedFlavor, node.flavor),
  );

  if (flavorCompatibleNodes.length === 0) {
    return {
      kind: "inadmissible",
      title: `未找到规格为 ${trimmedFlavor} 的节点，提交将返回 422 不可满足`,
      description: "当前集群节点清单中不存在匹配该硬件规格的 GPU 节点，可切换规格或选择不限规格。",
      hasMatchingFlavor: false,
      maxCompatibleTotalGPUs: 0,
    };
  }

  const maxCompatibleTotalGPUs = flavorCompatibleNodes.reduce(
    (max, node) => (node.total_gpus > max ? node.total_gpus : max),
    0,
  );

  if (gpuCount > maxCompatibleTotalGPUs) {
    const scopeLabel = trimmedFlavor.length > 0 ? `规格 ${trimmedFlavor}` : "当前集群";
    return {
      kind: "inadmissible",
      title: `超过单机最大兼容卡数上限 (${maxCompatibleTotalGPUs} GPU)，提交将返回 422 不可满足`,
      description: `Mini-ACP 采用单机多卡不可拆分调度，单个任务无法跨节点拼接 GPU。${scopeLabel} 单节点上限为 ${maxCompatibleTotalGPUs} 卡，请求 ${gpuCount} 卡无法满足；您仍可点击提交以验证服务端 422 校验。`,
      hasMatchingFlavor: true,
      maxCompatibleTotalGPUs,
    };
  }

  const capacityCompatibleNodes = flavorCompatibleNodes.filter(
    (node) => node.total_gpus >= gpuCount,
  );
  const readyCompatibleNodes = capacityCompatibleNodes.filter((node) => node.state === "READY");

  let bestImmediateNode: Node | null = null;
  for (const node of readyCompatibleNodes) {
    if (node.reserved_for_task_id !== null) {
      continue;
    }
    if (node.free_gpus < gpuCount) {
      continue;
    }
    if (bestImmediateNode === null || isBetterBinpackCandidate(node, bestImmediateNode, gpuCount)) {
      bestImmediateNode = node;
    }
  }

  if (bestImmediateNode !== null) {
    return {
      kind: "immediate_fit",
      title: `预计立即启动 · 可落位至 ${bestImmediateNode.node_id}`,
      description: `节点 ${bestImmediateNode.node_id} (${bestImmediateNode.flavor} · ${bestImmediateNode.gpu_model}) 当前空闲 ${bestImmediateNode.free_gpus}/${bestImmediateNode.total_gpus} 卡且未被排空锁定，按 Binpack 策略可立即分配 ${gpuCount} 卡启动。`,
      targetNodeId: bestImmediateNode.node_id,
      targetFlavor: bestImmediateNode.flavor,
      targetFreeGPUs: bestImmediateNode.free_gpus,
      targetTotalGPUs: bestImmediateNode.total_gpus,
    };
  }

  if (readyCompatibleNodes.length === 0) {
    return {
      kind: "queued_no_ready_node",
      title: "当前兼容节点均不可调度，提交后将进入排队等待恢复",
      description: `集群共有 ${capacityCompatibleNodes.length} 个满足 ${gpuCount} 卡上限的节点，但均处于维护排空 (CORDONED) 或离线 (DOWN) 状态，提交后将处于排队等待节点恢复可用。`,
      compatibleNodeCount: capacityCompatibleNodes.length,
    };
  }

  const maxReadyFreeGPUs = readyCompatibleNodes.reduce(
    (max, node) => (node.free_gpus > max ? node.free_gpus : max),
    0,
  );
  const maxUnreservedFreeGPUs = readyCompatibleNodes.reduce((max, node) => {
    if (node.reserved_for_task_id !== null) {
      return max;
    }
    return node.free_gpus > max ? node.free_gpus : max;
  }, 0);

  if (maxReadyFreeGPUs >= gpuCount && maxUnreservedFreeGPUs < gpuCount) {
    return {
      kind: "queued_wait_capacity",
      title: `兼容空闲卡已被排空预留锁定，提交后将进入排队`,
      description: `现有 ${readyCompatibleNodes.length} 个可用兼容节点，满足 ${gpuCount} 卡空闲的节点当前已被更高分排队任务排空预留锁定（未锁定节点单机最大空闲 ${maxUnreservedFreeGPUs} 卡）。入队后将按优先级与等待时间线性老化排队。`,
      readyCompatibleCount: readyCompatibleNodes.length,
      maxReadyFreeGPUs,
    };
  }

  return {
    kind: "queued_wait_capacity",
    title: `当前无单机同时空闲 ${gpuCount} 卡，提交后将进入排队并触发防饥饿老化 / 排空预留`,
    description: `现有 ${readyCompatibleNodes.length} 个可用兼容节点（当前单机最大空闲 ${maxReadyFreeGPUs} 卡）。入队后调度器将按优先级与等待时间线性老化，并在需要时锁定合适节点排空预留。`,
    readyCompatibleCount: readyCompatibleNodes.length,
    maxReadyFreeGPUs,
  };
}

export function extractFlavorOptions(nodes: readonly Node[]): FlavorOption[] {
  const byFlavor = new Map<
    string,
    {
      gpuModels: Set<string>;
      nodeCount: number;
      readyNodeCount: number;
      maxTotalGPUs: number;
      totalGPUs: number;
      freeGPUs: number;
    }
  >();

  for (const node of nodes) {
    const existing = byFlavor.get(node.flavor);
    if (!existing) {
      byFlavor.set(node.flavor, {
        gpuModels: new Set(node.gpu_model ? [node.gpu_model] : []),
        nodeCount: 1,
        readyNodeCount: node.state === "READY" ? 1 : 0,
        maxTotalGPUs: node.total_gpus,
        totalGPUs: node.total_gpus,
        freeGPUs: node.state === "READY" ? node.free_gpus : 0,
      });
    } else {
      if (node.gpu_model) {
        existing.gpuModels.add(node.gpu_model);
      }
      existing.nodeCount += 1;
      if (node.state === "READY") {
        existing.readyNodeCount += 1;
        existing.freeGPUs += node.free_gpus;
      }
      if (node.total_gpus > existing.maxTotalGPUs) {
        existing.maxTotalGPUs = node.total_gpus;
      }
      existing.totalGPUs += node.total_gpus;
    }
  }

  return Array.from(byFlavor.entries())
    .map(([flavor, stats]) => ({
      flavor,
      gpuModels: Array.from(stats.gpuModels).sort(),
      nodeCount: stats.nodeCount,
      readyNodeCount: stats.readyNodeCount,
      maxTotalGPUs: stats.maxTotalGPUs,
      totalGPUs: stats.totalGPUs,
      freeGPUs: stats.freeGPUs,
    }))
    .sort((a, b) => {
      if (a.maxTotalGPUs !== b.maxTotalGPUs) {
        return b.maxTotalGPUs - a.maxTotalGPUs;
      }
      return a.flavor.localeCompare(b.flavor);
    });
}
