import { describe, expect, it } from "vitest";
import { computeRunProgress } from "../utils/formatters";
import { evaluateSchedulingPreview, extractFlavorOptions } from "../utils/schedulingPreview";
import { formatEvictReason, formatWaitReason } from "../utils/waitReason";
import { createSixNodeClusterFixture } from "./fixtures";

describe("Domain utilities: wait reasons, scheduling preview, and run progress", () => {
  it("maps every documented wait_reason and evict_reason code into human-readable Chinese labels", () => {
    const cases: Array<[string, string]> = [
      ["DRAINING_RESERVED_NODE:node-a", "排空预留中 · 等待 node-a"],
      ["WAITING_FOR_GPU_CAPACITY", "等待单机空闲 GPU"],
      ["NO_READY_COMPATIBLE_NODE", "暂无可用兼容节点"],
      ["WAITING_FOR_SCHEDULER", "等待调度器分配"],
      ["REQUEUED_AFTER_NODE_FAILURE", "节点故障后已重新入队"],
      ["REQUEUED_AFTER_FAILURE", "执行异常后已重新入队"],
      ["REQUEUED_AFTER_NODE_CAPACITY_SHRANK", "节点算力缩容后重排"],
      ["MAX_RETRIES_EXCEEDED", "已达最大重试上限"],
    ];

    for (const [code, expectedLabel] of cases) {
      const formatted = formatWaitReason(code);
      expect(formatted).not.toBeNull();
      expect(formatted?.label).toBe(expectedLabel);
      expect(formatted?.code).toBe(code);
    }

    expect(formatWaitReason("")).toBeNull();
    expect(formatEvictReason("NODE_FAILURE")?.label).toBe("节点离线故障");
    expect(formatEvictReason("NODE_CAPACITY_SHRANK")?.label).toBe("节点 GPU 算力缩容");
    expect(formatEvictReason("BackoffLimitExceeded: pod evicted")?.label).toBe(
      "Kubernetes Job 失败退出",
    );
  });

  it("evaluates binpack immediate fit, queued drain, no-ready-node, and inadmissible 422 previews", () => {
    const { nodes } = createSixNodeClusterFixture();

    // 2 GPUs with no flavor -> node-a (2/4 free -> 100% binpack) beats node-b-02 (2/2 free -> 100%, smaller TotalGPUs tie-breaker picks node-b-02!)
    const fit2 = evaluateSchedulingPreview({ gpuCount: 2, flavor: "", nodes });
    expect(fit2.kind).toBe("immediate_fit");
    if (fit2.kind === "immediate_fit") {
      expect(fit2.targetNodeId).toBe("node-b-02");
    }

    // 4 GPUs on gpu-4x -> node-a has 2 free, node-a-02 is CORDONED -> queued wait capacity
    const queue4 = evaluateSchedulingPreview({ gpuCount: 4, flavor: "gpu-4x", nodes });
    expect(queue4.kind).toBe("queued_wait_capacity");

    // 8 GPUs on gpu-4x -> inadmissible (> max compatible 4)
    const inadmissible = evaluateSchedulingPreview({ gpuCount: 8, flavor: "gpu-4x", nodes });
    expect(inadmissible.kind).toBe("inadmissible");

    // All compatible nodes CORDONED/DOWN -> queued_no_ready_node
    const degradedNodes = nodes.map((n) =>
      n.flavor === "gpu-2x" ? { ...n, state: "DOWN" as const } : n,
    );
    const noReady = evaluateSchedulingPreview({
      gpuCount: 2,
      flavor: "gpu-2x",
      nodes: degradedNodes,
    });
    expect(noReady.kind).toBe("queued_no_ready_node");

    // Distinct flavors sorted by maxTotalGPUs DESC
    const flavors = extractFlavorOptions(nodes);
    expect(flavors.map((f) => f.flavor)).toEqual(["gpu-8x", "gpu-4x", "gpu-2x"]);

    // Loading/error empty node states never falsely claim 422 no_nodes
    expect(
      evaluateSchedulingPreview({ gpuCount: 1, flavor: "", nodes: [], isNodesLoading: true }).kind,
    ).toBe("loading_nodes");
    expect(
      evaluateSchedulingPreview({ gpuCount: 1, flavor: "", nodes: [], isNodesError: true }).kind,
    ).toBe("loading_nodes");
    expect(evaluateSchedulingPreview({ gpuCount: 1, flavor: "", nodes: [] }).kind).toBe("no_nodes");

    // Reserved node with sufficient free GPUs (node-h100-02 has 6 free, node-h100-01 has 4 free)
    // reports reservation lock rather than missing free GPUs
    const reservedPreview = evaluateSchedulingPreview({
      gpuCount: 6,
      flavor: "gpu-8x",
      nodes,
    });
    expect(reservedPreview.kind).toBe("queued_wait_capacity");
    expect(reservedPreview.title).toContain("排空预留锁定");
  });

  it("clamps running task progress at 99% once elapsed time reaches run_duration_sec", () => {
    const start = "2026-12-02T05:00:00Z";
    const startMs = Date.parse(start);

    const mid = computeRunProgress(start, 30, startMs + 15_000);
    expect(mid.percent).toBe(50);
    expect(mid.remainingSec).toBe(15);
    expect(mid.isConverging).toBe(false);

    const converging = computeRunProgress(start, 30, startMs + 35_000);
    expect(converging.percent).toBe(99);
    expect(converging.remainingSec).toBe(0);
    expect(converging.isConverging).toBe(true);
  });
});
