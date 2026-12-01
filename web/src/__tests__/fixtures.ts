import { QueryClient } from "@tanstack/react-query";
import type {
  ClusterSummary,
  GPUSlot,
  Node,
  Task,
  TaskDetail,
} from "../api/client";

export const TASK_IDS = {
  pretrainH100: "11111111-1111-4111-8111-111111111111",
  vlmEval: "22222222-2222-4222-8222-222222222222",
  drainWaiting8Gpu: "33333333-3333-4333-8333-333333333333",
  failoverSft: "44444444-4444-4444-8444-444444444444",
  cordonedWorker: "55555555-5555-4555-8555-555555555555",
  queuedCapacity: "66666666-6666-4666-8666-666666666666",
  failedRetries: "77777777-7777-4777-8777-777777777777",
  convergingJob: "88888888-8888-4888-8888-888888888888",
} as const;

const BASE_TIME = "2026-12-02T05:00:00Z";

function makeSlots(
  total: number,
  occupied: Array<{ index: number; taskId: string; taskName: string; attemptNo: number }>,
): GPUSlot[] {
  const byIndex = new Map(occupied.map((item) => [item.index, item]));
  const slots: GPUSlot[] = [];
  for (let i = 0; i < total; i += 1) {
    const match = byIndex.get(i);
    slots.push({
      slot_index: i,
      task_id: match?.taskId ?? null,
      task_name: match?.taskName ?? null,
      attempt_no: match?.attemptNo ?? null,
      updated_at: BASE_TIME,
    });
  }
  return slots;
}

export function createSixNodeClusterFixture(): {
  summary: ClusterSummary;
  nodes: Node[];
  tasks: Task[];
  details: Record<string, TaskDetail>;
} {
  const nowIso = new Date().toISOString();
  const twelveSecondsAgoIso = new Date(Date.now() - 12_000).toISOString();
  const fortyFiveSecondsAgoIso = new Date(Date.now() - 45_000).toISOString();

  const nodes: Node[] = [
    {
      node_id: "node-h100-01",
      flavor: "gpu-8x",
      gpu_model: "NVIDIA-H100-80GB",
      total_gpus: 8,
      allocated_gpus: 4,
      free_gpus: 4,
      state: "READY",
      admin_state: null,
      k8s_state: "READY",
      node_epoch: 1,
      reserved_for_task_id: null,
      slots: makeSlots(8, [
        { index: 0, taskId: TASK_IDS.pretrainH100, taskName: "llm-pretrain-h100", attemptNo: 1 },
        { index: 1, taskId: TASK_IDS.pretrainH100, taskName: "llm-pretrain-h100", attemptNo: 1 },
        { index: 2, taskId: TASK_IDS.pretrainH100, taskName: "llm-pretrain-h100", attemptNo: 1 },
        { index: 3, taskId: TASK_IDS.pretrainH100, taskName: "llm-pretrain-h100", attemptNo: 1 },
      ]),
      updated_at: nowIso,
    },
    {
      node_id: "node-h100-02",
      flavor: "gpu-8x",
      gpu_model: "NVIDIA-H100-80GB",
      total_gpus: 8,
      allocated_gpus: 2,
      free_gpus: 6,
      state: "READY",
      admin_state: null,
      k8s_state: "READY",
      node_epoch: 1,
      reserved_for_task_id: TASK_IDS.drainWaiting8Gpu,
      slots: makeSlots(8, [
        { index: 0, taskId: TASK_IDS.vlmEval, taskName: "vlm-eval-job", attemptNo: 1 },
        { index: 1, taskId: TASK_IDS.vlmEval, taskName: "vlm-eval-job", attemptNo: 1 },
      ]),
      updated_at: nowIso,
    },
    {
      node_id: "node-a",
      flavor: "gpu-4x",
      gpu_model: "NVIDIA-A100-80GB",
      total_gpus: 4,
      allocated_gpus: 2,
      free_gpus: 2,
      state: "READY",
      admin_state: null,
      k8s_state: "READY",
      node_epoch: 2,
      reserved_for_task_id: null,
      slots: makeSlots(4, [
        { index: 0, taskId: TASK_IDS.failoverSft, taskName: "failover-sft-job", attemptNo: 2 },
        { index: 1, taskId: TASK_IDS.failoverSft, taskName: "failover-sft-job", attemptNo: 2 },
      ]),
      updated_at: nowIso,
    },
    {
      node_id: "node-a-02",
      flavor: "gpu-4x",
      gpu_model: "NVIDIA-A100-80GB",
      total_gpus: 4,
      allocated_gpus: 2,
      free_gpus: 2,
      state: "CORDONED",
      admin_state: "CORDONED",
      k8s_state: "CORDONED",
      node_epoch: 1,
      reserved_for_task_id: null,
      slots: makeSlots(4, [
        { index: 0, taskId: TASK_IDS.cordonedWorker, taskName: "a100-drain-worker", attemptNo: 1 },
        { index: 1, taskId: TASK_IDS.cordonedWorker, taskName: "a100-drain-worker", attemptNo: 1 },
      ]),
      updated_at: nowIso,
    },
    {
      node_id: "node-b",
      flavor: "gpu-2x",
      gpu_model: "NVIDIA-L4-24GB",
      total_gpus: 2,
      allocated_gpus: 0,
      free_gpus: 2,
      state: "DOWN",
      admin_state: "DOWN",
      k8s_state: "DOWN",
      node_epoch: 2,
      reserved_for_task_id: null,
      slots: makeSlots(2, []),
      updated_at: nowIso,
    },
    {
      node_id: "node-b-02",
      flavor: "gpu-2x",
      gpu_model: "NVIDIA-L4-24GB",
      total_gpus: 2,
      allocated_gpus: 0,
      free_gpus: 2,
      state: "READY",
      admin_state: null,
      k8s_state: "READY",
      node_epoch: 1,
      reserved_for_task_id: null,
      slots: makeSlots(2, []),
      updated_at: nowIso,
    },
  ];

  const summary: ClusterSummary = {
    total_nodes: 6,
    ready_nodes: 4,
    cordoned_nodes: 1,
    down_nodes: 1,
    total_gpus: 28,
    allocated_gpus: 10,
    free_gpus: 18,
    max_ready_node_free_gpus: 6,
    max_single_node_gpus: 8,
    queued_tasks: 2,
    running_tasks: 4,
    completed_tasks: 5,
    canceled_tasks: 1,
    failed_tasks: 1,
  };

  const pretrainTask: Task = {
    task_id: TASK_IDS.pretrainH100,
    name: "llm-pretrain-h100",
    gpu_count: 4,
    flavor: "gpu-8x",
    priority: 2,
    run_duration_sec: 120,
    status: "RUNNING",
    wait_reason: "",
    assigned_node_id: "node-h100-01",
    gpu_indices: [0, 1, 2, 3],
    current_attempt: 1,
    max_retries: 3,
    created_at: BASE_TIME,
    started_at: twelveSecondsAgoIso,
    finished_at: null,
    updated_at: nowIso,
  };

  const drainWaitingTask: Task = {
    task_id: TASK_IDS.drainWaiting8Gpu,
    name: "deepseek-8gpu-full-train",
    gpu_count: 8,
    flavor: "gpu-8x",
    priority: 2,
    run_duration_sec: 180,
    status: "QUEUED",
    wait_reason: "DRAINING_RESERVED_NODE:node-h100-02",
    assigned_node_id: null,
    gpu_indices: [],
    current_attempt: 0,
    max_retries: 3,
    created_at: BASE_TIME,
    started_at: null,
    finished_at: null,
    updated_at: nowIso,
  };

  const failoverTask: Task = {
    task_id: TASK_IDS.failoverSft,
    name: "failover-sft-job",
    gpu_count: 2,
    flavor: "",
    priority: 1,
    run_duration_sec: 60,
    status: "RUNNING",
    wait_reason: "",
    assigned_node_id: "node-a",
    gpu_indices: [0, 1],
    current_attempt: 2,
    max_retries: 3,
    created_at: BASE_TIME,
    started_at: twelveSecondsAgoIso,
    finished_at: null,
    updated_at: nowIso,
  };

  const convergingTask: Task = {
    task_id: TASK_IDS.convergingJob,
    name: "vlm-eval-job",
    gpu_count: 2,
    flavor: "gpu-8x",
    priority: 1,
    run_duration_sec: 30,
    status: "RUNNING",
    wait_reason: "",
    assigned_node_id: "node-h100-02",
    gpu_indices: [0, 1],
    current_attempt: 1,
    max_retries: 3,
    created_at: BASE_TIME,
    started_at: fortyFiveSecondsAgoIso,
    finished_at: null,
    updated_at: nowIso,
  };

  const queuedCapacityTask: Task = {
    task_id: TASK_IDS.queuedCapacity,
    name: "a100-batch-inference",
    gpu_count: 4,
    flavor: "gpu-4x",
    priority: 0,
    run_duration_sec: 30,
    status: "QUEUED",
    wait_reason: "WAITING_FOR_GPU_CAPACITY",
    assigned_node_id: null,
    gpu_indices: [],
    current_attempt: 0,
    max_retries: 3,
    created_at: BASE_TIME,
    started_at: null,
    finished_at: null,
    updated_at: nowIso,
  };

  const failedTask: Task = {
    task_id: TASK_IDS.failedRetries,
    name: "unstable-cuda-kernel",
    gpu_count: 2,
    flavor: "gpu-2x",
    priority: 1,
    run_duration_sec: 30,
    status: "FAILED",
    wait_reason: "MAX_RETRIES_EXCEEDED",
    assigned_node_id: null,
    gpu_indices: [],
    current_attempt: 4,
    max_retries: 3,
    created_at: BASE_TIME,
    started_at: BASE_TIME,
    finished_at: nowIso,
    updated_at: nowIso,
  };

  const tasks: Task[] = [
    pretrainTask,
    drainWaitingTask,
    failoverTask,
    convergingTask,
    queuedCapacityTask,
    failedTask,
  ];

  const details: Record<string, TaskDetail> = {
    [TASK_IDS.pretrainH100]: {
      ...pretrainTask,
      attempts: [
        {
          task_id: TASK_IDS.pretrainH100,
          attempt_no: 1,
          job_name: "job-11111111111141118111111111111111-a1",
          node_id: "node-h100-01",
          node_epoch: 1,
          gpu_indices: [0, 1, 2, 3],
          status: "RUNNING",
          k8s_phase: "Running",
          evict_reason: "",
          started_at: twelveSecondsAgoIso,
          finished_at: null,
        },
      ],
    },
    [TASK_IDS.drainWaiting8Gpu]: {
      ...drainWaitingTask,
      attempts: [],
    },
    [TASK_IDS.failoverSft]: {
      ...failoverTask,
      attempts: [
        {
          task_id: TASK_IDS.failoverSft,
          attempt_no: 1,
          job_name: "job-44444444444444448444444444444444-a1",
          node_id: "node-b",
          node_epoch: 1,
          gpu_indices: [0, 1],
          status: "EVICTED",
          k8s_phase: "Failed",
          evict_reason: "NODE_FAILURE",
          started_at: "2026-12-02T05:00:05Z",
          finished_at: "2026-12-02T05:00:18Z",
        },
        {
          task_id: TASK_IDS.failoverSft,
          attempt_no: 2,
          job_name: "job-44444444444444448444444444444444-a2",
          node_id: "node-a",
          node_epoch: 2,
          gpu_indices: [0, 1],
          status: "RUNNING",
          k8s_phase: "Running",
          evict_reason: "",
          started_at: twelveSecondsAgoIso,
          finished_at: null,
        },
      ],
    },
  };

  return { summary, nodes, tasks, details };
}

export function createFourGpuClusterFixture(): {
  summary: ClusterSummary;
  nodes: Node[];
  tasks: Task[];
} {
  const nowIso = new Date().toISOString();
  const nodes: Node[] = [
    {
      node_id: "node-a",
      flavor: "gpu-4x",
      gpu_model: "NVIDIA-A100-80GB",
      total_gpus: 4,
      allocated_gpus: 1,
      free_gpus: 3,
      state: "READY",
      admin_state: null,
      k8s_state: "READY",
      node_epoch: 1,
      reserved_for_task_id: null,
      slots: makeSlots(4, [
        { index: 0, taskId: TASK_IDS.pretrainH100, taskName: "warm-cache", attemptNo: 1 },
      ]),
      updated_at: nowIso,
    },
    {
      node_id: "node-b",
      flavor: "gpu-4x",
      gpu_model: "NVIDIA-A100-80GB",
      total_gpus: 4,
      allocated_gpus: 2,
      free_gpus: 2,
      state: "READY",
      admin_state: null,
      k8s_state: "READY",
      node_epoch: 1,
      reserved_for_task_id: null,
      slots: makeSlots(4, [
        { index: 0, taskId: TASK_IDS.vlmEval, taskName: "eval-2gpu", attemptNo: 1 },
        { index: 1, taskId: TASK_IDS.vlmEval, taskName: "eval-2gpu", attemptNo: 1 },
      ]),
      updated_at: nowIso,
    },
  ];

  const summary: ClusterSummary = {
    total_nodes: 2,
    ready_nodes: 2,
    cordoned_nodes: 0,
    down_nodes: 0,
    total_gpus: 8,
    allocated_gpus: 3,
    free_gpus: 5,
    max_ready_node_free_gpus: 3,
    max_single_node_gpus: 4,
    queued_tasks: 0,
    running_tasks: 2,
    completed_tasks: 0,
    canceled_tasks: 0,
    failed_tasks: 0,
  };

  return { summary, nodes, tasks: [] };
}

export function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

export function createTestQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
        gcTime: 0,
      },
      mutations: {
        retry: false,
      },
    },
  });
}
