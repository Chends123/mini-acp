import { render, screen, within } from "@testing-library/react";
import userEvent, { PointerEventsCheckLevel } from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { WorkbenchApp } from "../App";
import {
  createSixNodeClusterFixture,
  createTestQueryClient,
  jsonResponse,
  TASK_IDS,
} from "./fixtures";

describe("Workbench cluster KPIs and physical GPU slot topology", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("renders 6-node/28-GPU KPIs, per-slot occupancy, CORDONED/DOWN badges, draining lock, zero fault buttons, and opens AttemptDrawer on occupied slot click", async () => {
    const fixture = createSixNodeClusterFixture();
    const user = userEvent.setup({ pointerEventsCheck: PointerEventsCheckLevel.Never });

    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const parsed = new URL(url, "http://localhost");

      if (parsed.pathname === "/api/v1/cluster/summary") {
        return jsonResponse(fixture.summary);
      }
      if (parsed.pathname === "/api/v1/nodes") {
        return jsonResponse({ items: fixture.nodes });
      }
      if (parsed.pathname === "/api/v1/tasks") {
        return jsonResponse({ items: fixture.tasks, total: fixture.tasks.length });
      }
      if (parsed.pathname === `/api/v1/tasks/${TASK_IDS.pretrainH100}`) {
        return jsonResponse(fixture.details[TASK_IDS.pretrainH100]);
      }
      if (parsed.pathname === `/api/v1/tasks/${TASK_IDS.drainWaiting8Gpu}`) {
        return jsonResponse(fixture.details[TASK_IDS.drainWaiting8Gpu]);
      }

      return jsonResponse({ code: "NOT_FOUND", message: `Unexpected ${parsed.pathname}` }, 404);
    });

    render(<WorkbenchApp queryClient={createTestQueryClient()} pollIntervalMs={false} />);

    // 1. Cluster KPI bar values
    const gpuKpi = await screen.findByTestId("kpi-gpu-utilization");
    expect(within(gpuKpi).getByText("10 / 28")).toBeInTheDocument();
    expect(within(gpuKpi).getByText("36%")).toBeInTheDocument();
    expect(within(gpuKpi).getByText("当前空闲 18 卡")).toBeInTheDocument();

    const maxNodeKpi = screen.getByTestId("kpi-max-single-node");
    expect(within(maxNodeKpi).getByText("6")).toBeInTheDocument();
    expect(within(maxNodeKpi).getByText("单节点物理上限 8 卡")).toBeInTheDocument();

    const nodesKpi = screen.getByTestId("kpi-cluster-nodes");
    expect(within(nodesKpi).getByText("4 / 6")).toBeInTheDocument();
    expect(within(nodesKpi).getByText("维护排空中 1")).toBeInTheDocument();
    expect(within(nodesKpi).getByText("离线 1")).toBeInTheDocument();

    const workloadKpi = screen.getByTestId("kpi-workload-queue");
    expect(within(workloadKpi).getByText("4")).toBeInTheDocument();
    expect(within(workloadKpi).getByText("排队中 2")).toBeInTheDocument();
    expect(within(workloadKpi).getByText("已完成 5")).toBeInTheDocument();

    // 2. Hardware flavor groupings & CORDONED / DOWN node states
    expect(screen.getByText("NVIDIA-H100-80GB")).toBeInTheDocument();
    expect(screen.getByText("NVIDIA-A100-80GB")).toBeInTheDocument();
    expect(screen.getByText("NVIDIA-L4-24GB")).toBeInTheDocument();

    const cordonedCard = screen.getByTestId("node-card-node-a-02");
    expect(within(cordonedCard).getByText("维护排空中")).toBeInTheDocument();

    const downCard = screen.getByTestId("node-card-node-b");
    expect(within(downCard).getByText("离线")).toBeInTheDocument();

    // 3. Draining reservation lock banner on node-h100-02
    const reservedNodeCard = screen.getByTestId("node-card-node-h100-02");
    const reservationButton = within(reservedNodeCard).getByRole("button", {
      name: /排空预留锁定.*33333333/,
    });
    expect(reservationButton).toBeInTheDocument();

    // 4. Zero admin / fault-injection controls leak onto any user node card
    for (const node of fixture.nodes) {
      const card = screen.getByTestId(`node-card-${node.node_id}`);
      const buttons = within(card).queryAllByRole("button");
      for (const button of buttons) {
        const label = `${button.getAttribute("aria-label") ?? ""} ${button.textContent ?? ""}`;
        expect(label).not.toMatch(/cordon|drain node|down|模拟故障|驱逐节点|设为离线|恢复节点|admin/i);
      }
      const occupiedCount = node.slots.filter((slot) => slot.task_id !== null).length;
      const expectedButtons = occupiedCount + (node.reserved_for_task_id ? 1 : 0);
      expect(buttons).toHaveLength(expectedButtons);
    }

    // 5. Clicking an occupied GPU slot opens AttemptDrawer for that task
    const h100Card = screen.getByTestId("node-card-node-h100-01");
    const slot0Button = within(h100Card).getByRole("button", {
      name: /node-h100-01 GPU #0 由 llm-pretrain-h100/,
    });
    await user.click(slot0Button);

    const drawer = await screen.findByRole("dialog");
    expect(within(drawer).getByText("任务详情 · llm-pretrain-h100")).toBeInTheDocument();
    expect(
      within(drawer).getByText("job-11111111111141118111111111111111-a1"),
    ).toBeInTheDocument();
    expect(within(drawer).getByText("Attempt #1")).toBeInTheDocument();
    expect(fetchMock).toHaveBeenCalledWith(
      `/api/v1/tasks/${TASK_IDS.pretrainH100}`,
      expect.objectContaining({ method: "GET" }),
    );

    // 6. Clicking the draining reservation lock banner opens AttemptDrawer for the reserved waiting task
    await user.click(reservationButton);
    expect(await screen.findByText("任务详情 · deepseek-8gpu-full-train")).toBeInTheDocument();
    expect(screen.getByText("DRAINING_RESERVED_NODE:node-h100-02")).toBeInTheDocument();
  });
});
