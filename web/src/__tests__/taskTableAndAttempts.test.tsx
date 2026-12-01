import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent, { PointerEventsCheckLevel } from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { WorkbenchApp } from "../App";
import type { Task } from "../api/client";
import {
  createSixNodeClusterFixture,
  createTestQueryClient,
  jsonResponse,
  TASK_IDS,
} from "./fixtures";

function installTaskWorkbenchMock() {
  const fixture = createSixNodeClusterFixture();
  let tasksState: Task[] = [...fixture.tasks];
  const requestedTaskQueries: string[] = [];
  const postMutations: string[] = [];

  vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const parsed = new URL(url, "http://localhost");
    const method = (init?.method ?? "GET").toUpperCase();

    if (parsed.pathname === "/api/v1/cluster/summary") {
      return jsonResponse(fixture.summary);
    }
    if (parsed.pathname === "/api/v1/nodes") {
      return jsonResponse({ items: fixture.nodes });
    }
    if (parsed.pathname === "/api/v1/tasks" && method === "GET") {
      requestedTaskQueries.push(parsed.search);
      const statusParam = parsed.searchParams.get("status");
      const qParam = parsed.searchParams.get("q")?.toLowerCase();
      const filtered = tasksState.filter((task) => {
        if (statusParam && task.status !== statusParam) {
          return false;
        }
        if (
          qParam &&
          !task.name.toLowerCase().includes(qParam) &&
          !task.task_id.toLowerCase().includes(qParam)
        ) {
          return false;
        }
        return true;
      });
      return jsonResponse({ items: filtered, total: filtered.length });
    }
    if (parsed.pathname === `/api/v1/tasks/${TASK_IDS.failoverSft}` && method === "GET") {
      return jsonResponse(fixture.details[TASK_IDS.failoverSft]);
    }
    if (parsed.pathname.endsWith("/cancel") && method === "POST") {
      postMutations.push(parsed.pathname);
      const id = parsed.pathname.split("/")[4];
      const target = tasksState.find((t) => t.task_id === id);
      if (!target) {
        return jsonResponse({ code: "NOT_FOUND", message: "missing" }, 404);
      }
      const updated: Task = { ...target, status: "CANCELED", wait_reason: "" };
      tasksState = tasksState.map((t) => (t.task_id === id ? updated : t));
      return jsonResponse(updated);
    }
    if (parsed.pathname.endsWith("/complete") && method === "POST") {
      postMutations.push(parsed.pathname);
      const id = parsed.pathname.split("/")[4];
      const target = tasksState.find((t) => t.task_id === id);
      if (!target) {
        return jsonResponse({ code: "NOT_FOUND", message: "missing" }, 404);
      }
      const updated: Task = { ...target, status: "COMPLETED", wait_reason: "" };
      tasksState = tasksState.map((t) => (t.task_id === id ? updated : t));
      return jsonResponse(updated);
    }

    return jsonResponse({ code: "NOT_FOUND", message: `Unexpected ${parsed.pathname}` }, 404);
  });

  return { requestedTaskQueries, postMutations };
}

describe("TaskTable filtering, wait reasons, progress bars, actions, and failover AttemptDrawer", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("filters by status and search, and renders human-readable wait reasons and RUNNING progress bars", async () => {
    const { requestedTaskQueries } = installTaskWorkbenchMock();
    const user = userEvent.setup({ pointerEventsCheck: PointerEventsCheckLevel.Never });

    render(<WorkbenchApp queryClient={createTestQueryClient()} pollIntervalMs={false} />);

    // Human-readable wait_reasons
    expect(await screen.findByText("排空预留中 · 等待 node-h100-02")).toBeInTheDocument();
    expect(screen.getByText("等待单机空闲 GPU")).toBeInTheDocument();
    expect(screen.getByText("已达最大重试上限")).toBeInTheDocument();

    // RUNNING progress bars: active elapsed + clamped 99% converging state
    const activeProgress = screen.getByTestId(`task-progress-${TASK_IDS.pretrainH100}`);
    expect(activeProgress).toHaveTextContent(/\/ 2m/);
    expect(activeProgress).toHaveTextContent(/剩余/);

    const convergingProgress = screen.getByTestId(`task-progress-${TASK_IDS.convergingJob}`);
    expect(convergingProgress).toHaveTextContent("即将完成收敛...");
    expect(convergingProgress).toHaveTextContent("99%");

    // Status segmented filter sends status=QUEUED
    const statusFilter = screen.getByRole("radiogroup", { name: "按任务状态筛选" });
    await user.click(within(statusFilter).getByText("QUEUED"));

    await waitFor(() => {
      expect(requestedTaskQueries.some((q) => q.includes("status=QUEUED"))).toBe(true);
    });
    expect(screen.getByText("deepseek-8gpu-full-train")).toBeInTheDocument();
    expect(screen.queryByText("unstable-cuda-kernel")).not.toBeInTheDocument();

    // Search query sends q=pretrain
    await user.click(within(statusFilter).getByText("全部"));
    const searchInput = screen.getByPlaceholderText("搜索任务名称或 UUID");
    await user.type(searchInput, "pretrain{Enter}");

    await waitFor(() => {
      expect(requestedTaskQueries.some((q) => q.includes("q=pretrain"))).toBe(true);
    });
    expect(screen.getByRole("button", { name: "llm-pretrain-h100" })).toBeInTheDocument();
  });

  it("executes Cancel (POST /cancel) on QUEUED tasks and Early Complete (POST /complete) on RUNNING tasks", async () => {
    const { postMutations } = installTaskWorkbenchMock();
    const user = userEvent.setup({ pointerEventsCheck: PointerEventsCheckLevel.Never });

    render(<WorkbenchApp queryClient={createTestQueryClient()} pollIntervalMs={false} />);

    // Early Complete on RUNNING failover task
    const tasksRegion = await screen.findByRole("region", { name: "计算任务队列与执行列表" });
    const failoverBtn = await within(tasksRegion).findByRole("button", {
      name: "failover-sft-job",
    });
    const runningRow = failoverBtn.closest("tr");
    expect(runningRow).not.toBeNull();
    await user.click(within(runningRow as HTMLElement).getByText("提前完成"));
    const completeConfirmText = await screen.findByText("确认完成");
    await user.click(completeConfirmText.closest("button") ?? completeConfirmText);

    await waitFor(() => {
      expect(postMutations).toContain(`/api/v1/tasks/${TASK_IDS.failoverSft}/complete`);
    });

    // Cancel on QUEUED draining task
    const queuedRow = screen.getByText("deepseek-8gpu-full-train").closest("tr");
    expect(queuedRow).not.toBeNull();
    await user.click(within(queuedRow as HTMLElement).getByText("取消"));
    const cancelConfirmText = await screen.findByText("确认取消");
    await user.click(cancelConfirmText.closest("button") ?? cancelConfirmText);

    await waitFor(() => {
      expect(postMutations).toContain(`/api/v1/tasks/${TASK_IDS.drainWaiting8Gpu}/cancel`);
    });
  });

  it("renders multi-attempt failover history (EVICTED on node-b -> RUNNING on node-a) inside AttemptDrawer", async () => {
    installTaskWorkbenchMock();
    const user = userEvent.setup({ pointerEventsCheck: PointerEventsCheckLevel.Never });

    render(<WorkbenchApp queryClient={createTestQueryClient()} pollIntervalMs={false} />);

    const tasksRegion = await screen.findByRole("region", { name: "计算任务队列与执行列表" });
    const failoverButton = await within(tasksRegion).findByRole("button", {
      name: "failover-sft-job",
    });
    await user.click(failoverButton);

    const drawer = await screen.findByRole("dialog");
    expect(within(drawer).getByText("任务详情 · failover-sft-job")).toBeInTheDocument();
    expect(within(drawer).getByText("执行尝试时间线 (2)")).toBeInTheDocument();

    const attempt1 = within(drawer).getByTestId("attempt-card-1");
    expect(attempt1).toHaveTextContent("Attempt #1");
    expect(attempt1).toHaveTextContent("已驱逐");
    expect(attempt1).toHaveTextContent("node-b (Epoch #1)");
    expect(attempt1).toHaveTextContent("job-44444444444444448444444444444444-a1");
    expect(attempt1).toHaveTextContent("GPU #0");
    expect(attempt1).toHaveTextContent("GPU #1");
    expect(attempt1).toHaveTextContent("节点离线故障");
    expect(attempt1).toHaveTextContent("NODE_FAILURE");

    const attempt2 = within(drawer).getByTestId("attempt-card-2");
    expect(attempt2).toHaveTextContent("Attempt #2");
    expect(attempt2).toHaveTextContent("运行中");
    expect(attempt2).toHaveTextContent("node-a (Epoch #2)");
    expect(attempt2).toHaveTextContent("job-44444444444444448444444444444444-a2");
    expect(attempt2).toHaveTextContent("Running");
  });

  it("clamps pagination offset when canceling the sole item on page 2 and surfaces 409 inside AttemptDrawer", async () => {
    const fixture = createSixNodeClusterFixture();
    let tasksState: Task[] = Array.from({ length: 21 }, (_, idx) => ({
      ...fixture.tasks[0]!,
      task_id: `10000000-0000-4000-8000-${String(idx + 1).padStart(12, "0")}`,
      name: `paged-job-${idx + 1}`,
      status: "QUEUED",
      wait_reason: "WAITING_FOR_GPU_CAPACITY",
      assigned_node_id: null,
      gpu_indices: [],
    }));
    const seenOffsets: number[] = [];

    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const parsed = new URL(url, "http://localhost");
      const method = (init?.method ?? "GET").toUpperCase();

      if (parsed.pathname === "/api/v1/cluster/summary") {
        return jsonResponse(fixture.summary);
      }
      if (parsed.pathname === "/api/v1/nodes") {
        return jsonResponse({ items: [] });
      }
      if (parsed.pathname === "/api/v1/tasks" && method === "GET") {
        const limit = Number(parsed.searchParams.get("limit") ?? "20");
        const offset = Number(parsed.searchParams.get("offset") ?? "0");
        seenOffsets.push(offset);
        return jsonResponse({
          items: tasksState.slice(offset, offset + limit),
          total: tasksState.length,
        });
      }
      if (parsed.pathname === `/api/v1/tasks/${tasksState[0]?.task_id}` && method === "GET") {
        return jsonResponse({ ...tasksState[0]!, attempts: [] });
      }
      if (parsed.pathname.endsWith("/cancel") && method === "POST") {
        const id = parsed.pathname.split("/")[4];
        if (id === tasksState[0]?.task_id) {
          return jsonResponse({ code: "STATE_CONFLICT", message: "task already completed" }, 409);
        }
        tasksState = tasksState.filter((t) => t.task_id !== id);
        return jsonResponse({ ...fixture.tasks[0]!, task_id: id ?? "", status: "CANCELED" });
      }
      return jsonResponse({ code: "NOT_FOUND", message: "missing" }, 404);
    });

    const user = userEvent.setup({ pointerEventsCheck: PointerEventsCheckLevel.Never });
    render(<WorkbenchApp queryClient={createTestQueryClient()} pollIntervalMs={false} />);

    expect(await screen.findByText("paged-job-1")).toBeInTheDocument();

    // Navigate to page 2 (offset=20) and cancel the 21st item -> clamps back to page 1 (offset=0)
    await user.click(screen.getByTitle("2"));
    const page2Text = await screen.findByText("paged-job-21");
    const page2Row = page2Text.closest("tr") as HTMLElement;
    await user.click(within(page2Row).getByText("取消"));
    const confirmCancel = await screen.findByText("确认取消");
    await user.click(confirmCancel.closest("button") ?? confirmCancel);

    expect(await screen.findByText("paged-job-1")).toBeInTheDocument();
    expect(seenOffsets.at(-1)).toBe(0);

    // Open AttemptDrawer on paged-job-1 and trigger 409 on Cancel -> error shown inside drawer
    await user.click(screen.getByText("paged-job-1"));
    const drawer = await screen.findByRole("dialog");
    const cancelDrawerSpan = within(drawer).getByText("取消任务");
    await user.click(cancelDrawerSpan.closest("button") ?? cancelDrawerSpan);
    const drawerConfirmSpan = await screen.findByText("确认取消");
    await user.click(drawerConfirmSpan.closest("button") ?? drawerConfirmSpan);

    const drawerErr = await within(drawer).findByTestId("attempt-drawer-action-error");
    expect(drawerErr).toHaveTextContent("请求状态冲突 (409)");
  });
});
