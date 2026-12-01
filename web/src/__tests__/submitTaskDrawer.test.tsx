import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent, { PointerEventsCheckLevel } from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { WorkbenchApp } from "../App";
import type { CreateTaskRequest, Task } from "../api/client";
import {
  createFourGpuClusterFixture,
  createTestQueryClient,
  jsonResponse,
} from "./fixtures";

const UUID_V4_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

describe("SubmitTaskDrawer live preview, Idempotency-Key submission, and server error display", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("shows live immediate-fit, queued-drain, and >max-single-node previews, submits with UUIDv4 Idempotency-Key, and surfaces 422/409/400 errors", async () => {
    const cluster = createFourGpuClusterFixture();
    const user = userEvent.setup({ pointerEventsCheck: PointerEventsCheckLevel.Never });

    let postAttempt = 0;
    const capturedPosts: Array<{
      idempotencyKey: string | null;
      body: CreateTaskRequest;
    }> = [];

    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const parsed = new URL(url, "http://localhost");
      const method = (init?.method ?? "GET").toUpperCase();

      if (parsed.pathname === "/api/v1/cluster/summary") {
        return jsonResponse(cluster.summary);
      }
      if (parsed.pathname === "/api/v1/nodes") {
        return jsonResponse({ items: cluster.nodes });
      }
      if (parsed.pathname === "/api/v1/tasks" && method === "GET") {
        return jsonResponse({ items: cluster.tasks, total: cluster.tasks.length });
      }
      if (parsed.pathname === "/api/v1/tasks" && method === "POST") {
        postAttempt += 1;
        const headers = new Headers(init?.headers);
        const body = JSON.parse(String(init?.body ?? "{}")) as CreateTaskRequest;
        capturedPosts.push({
          idempotencyKey: headers.get("Idempotency-Key"),
          body,
        });

        if (postAttempt === 1) {
          return jsonResponse(
            {
              code: "INADMISSIBLE_REQUEST",
              message: "requested 8 GPUs exceeds max compatible node capacity 4",
              details: { requested_gpus: 8, max_compatible_gpus: 4 },
            },
            422,
          );
        }

        if (postAttempt === 2) {
          return jsonResponse(
            {
              code: "IDEMPOTENCY_CONFLICT",
              message: "idempotency key was already used with a different payload",
              details: { field: "gpu_count" },
            },
            409,
          );
        }

        if (postAttempt === 3) {
          return jsonResponse(
            {
              code: "INVALID_INPUT",
              message: "name contains unsupported control characters",
            },
            400,
          );
        }

        const created: Task = {
          task_id: "99999999-9999-4999-8999-999999999999",
          name: body.name,
          gpu_count: body.gpu_count,
          flavor: body.flavor ?? "",
          priority: body.priority ?? 1,
          run_duration_sec: body.run_duration_sec ?? 30,
          status: "QUEUED",
          wait_reason: "WAITING_FOR_SCHEDULER",
          assigned_node_id: null,
          gpu_indices: [],
          current_attempt: 0,
          max_retries: 3,
          created_at: new Date().toISOString(),
          started_at: null,
          finished_at: null,
          updated_at: new Date().toISOString(),
        };
        cluster.tasks.unshift(created);
        return jsonResponse(created, 201);
      }

      return jsonResponse({ code: "NOT_FOUND", message: "Not found" }, 404);
    });

    render(<WorkbenchApp queryClient={createTestQueryClient()} pollIntervalMs={false} />);

    // Wait for initial cluster data to load
    await screen.findByTestId("node-card-node-a");

    // Open SubmitTaskDrawer
    await user.click(screen.getByRole("button", { name: /新建训练 \/ 推理任务/ }));
    const drawer = await screen.findByRole("dialog");

    // 1. Default 1 GPU -> immediate fit on node-b (binpack: (2+1)/4 = 75% > (1+1)/4 = 50% on node-a)
    const previewAlert = within(drawer).getByTestId("scheduling-preview-alert");
    expect(previewAlert).toHaveTextContent("预计立即启动 · 可落位至 node-b");

    // 2. Select 4 GPUs (max_ready_free=3, max_single_node=4) -> amber queued drain preview
    await user.click(within(drawer).getByText("4 GPUs"));
    expect(within(drawer).getByTestId("scheduling-preview-alert")).toHaveTextContent(
      "当前无单机同时空闲 4 卡，提交后将进入排队并触发防饥饿老化 / 排空预留",
    );

    // 3. Select 8 GPUs on 4-GPU cluster -> inadmissible warning, still submittable to verify 422
    await user.click(within(drawer).getByText("8 GPUs"));
    expect(within(drawer).getByTestId("scheduling-preview-alert")).toHaveTextContent(
      "超过单机最大兼容卡数上限 (4 GPU)，提交将返回 422 不可满足",
    );

    const nameInput = within(drawer).getByLabelText(/任务名称/);
    await user.type(nameInput, "oversized-8gpu-test");

    const submitButton = within(drawer).getByRole("button", { name: "提交任务" });
    await user.click(submitButton);

    // Structured 422 error alert rendered cleanly
    const err422 = await within(drawer).findByTestId("submit-server-error");
    expect(err422).toHaveTextContent("集群算力不可满足 (422)");
    expect(err422).toHaveTextContent("INADMISSIBLE_REQUEST");
    expect(err422).toHaveTextContent("requested 8 GPUs exceeds max compatible node capacity 4");
    expect(err422).toHaveTextContent("max_compatible_gpus=4");

    expect(capturedPosts[0]?.idempotencyKey).toMatch(UUID_V4_PATTERN);
    expect(capturedPosts[0]?.body).toEqual({
      name: "oversized-8gpu-test",
      gpu_count: 8,
      flavor: "",
      priority: 1,
      run_duration_sec: 30,
    });

    // 4. Switch to 2 GPUs (regenerates Idempotency-Key) and trigger 409 error
    const firstKey = capturedPosts[0]?.idempotencyKey;
    await user.click(within(drawer).getByText("2 GPUs"));
    await user.click(submitButton);

    const err409 = await within(drawer).findByTestId("submit-server-error");
    expect(err409).toHaveTextContent("请求状态冲突 (409)");
    expect(err409).toHaveTextContent("IDEMPOTENCY_CONFLICT");
    expect(capturedPosts[1]?.idempotencyKey).toMatch(UUID_V4_PATTERN);
    expect(capturedPosts[1]?.idempotencyKey).not.toBe(firstKey);

    // 5. Modify task name and trigger 400 error
    await user.clear(nameInput);
    await user.type(nameInput, "bad-input-name");
    await user.click(submitButton);

    const err400 = await within(drawer).findByTestId("submit-server-error");
    expect(err400).toHaveTextContent("请求参数校验失败 (400)");
    expect(err400).toHaveTextContent("INVALID_INPUT");

    // 6. Fix task name, set high priority + 60s duration, submit successfully
    await user.clear(nameInput);
    await user.type(nameInput, "qwen2-sft-clean");
    await user.click(within(drawer).getByText("高 (2)"));
    await user.click(within(drawer).getByText("60s"));
    await user.click(submitButton);

    await waitFor(() => {
      expect(capturedPosts).toHaveLength(4);
    });
    expect(capturedPosts[3]?.idempotencyKey).toMatch(UUID_V4_PATTERN);
    expect(capturedPosts[3]?.body).toEqual({
      name: "qwen2-sft-clean",
      gpu_count: 2,
      flavor: "",
      priority: 2,
      run_duration_sec: 60,
    });

    // Newly created task appears in refreshed table
    expect(await screen.findByText("qwen2-sft-clean")).toBeInTheDocument();
  });

  it("preserves Idempotency-Key across network failure + trailing space or close/reopen, rotates after 409, and supports >32 GPUs", async () => {
    const cluster = createFourGpuClusterFixture();
    const user = userEvent.setup({ pointerEventsCheck: PointerEventsCheckLevel.Never });

    let callNo = 0;
    const seenPosts: Array<{ key: string | null; body: CreateTaskRequest }> = [];

    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      const parsed = new URL(url, "http://localhost");
      const method = (init?.method ?? "GET").toUpperCase();

      if (parsed.pathname === "/api/v1/cluster/summary") {
        return jsonResponse(cluster.summary);
      }
      if (parsed.pathname === "/api/v1/nodes") {
        return jsonResponse({ items: cluster.nodes });
      }
      if (parsed.pathname === "/api/v1/tasks" && method === "GET") {
        return jsonResponse({ items: cluster.tasks, total: cluster.tasks.length });
      }
      if (parsed.pathname === "/api/v1/tasks" && method === "POST") {
        callNo += 1;
        const headers = new Headers(init?.headers);
        const body = JSON.parse(String(init?.body ?? "{}")) as CreateTaskRequest;
        seenPosts.push({ key: headers.get("Idempotency-Key"), body });

        if (callNo === 1 || callNo === 2) {
          throw new TypeError("Failed to fetch");
        }
        if (callNo === 3) {
          return jsonResponse({ code: "IDEMPOTENCY_MISMATCH", message: "key conflict" }, 409);
        }

        const created: Task = {
          task_id: "88888888-8888-4888-8888-888888888888",
          name: body.name,
          gpu_count: body.gpu_count,
          flavor: body.flavor ?? "",
          priority: body.priority ?? 1,
          run_duration_sec: body.run_duration_sec ?? 30,
          status: "QUEUED",
          wait_reason: "WAITING_FOR_SCHEDULER",
          assigned_node_id: null,
          gpu_indices: [],
          current_attempt: 0,
          max_retries: 3,
          created_at: new Date().toISOString(),
          started_at: null,
          finished_at: null,
          updated_at: new Date().toISOString(),
        };
        return jsonResponse(created, 201);
      }
      return jsonResponse({ code: "NOT_FOUND", message: "Not found" }, 404);
    });

    render(<WorkbenchApp queryClient={createTestQueryClient()} pollIntervalMs={false} />);
    await screen.findByTestId("node-card-node-a");

    await user.click(screen.getByRole("button", { name: /新建训练 \/ 推理任务/ }));
    let drawer = await screen.findByRole("dialog");

    const nameInput = within(drawer).getByLabelText(/任务名称/);
    const customGpuInput = within(drawer).getByLabelText("自定义卡数");
    await user.clear(customGpuInput);
    await user.type(customGpuInput, "40");
    await user.type(nameInput, "𠮷".repeat(65));

    // Attempt 1: network error -> records pendingAttempt key K1
    await user.click(within(drawer).getByRole("button", { name: "提交任务" }));
    await within(drawer).findByTestId("submit-server-error");
    const k1 = seenPosts[0]?.key;
    expect(k1).toMatch(UUID_V4_PATTERN);
    expect(seenPosts[0]?.body.gpu_count).toBe(40);
    expect(Array.from(seenPosts[0]?.body.name ?? "")).toHaveLength(65);

    // Attempt 2: append trailing space + close & reopen drawer -> canonical payload unchanged, MUST reuse K1
    await user.type(nameInput, " ");
    await user.click(within(drawer).getByRole("button", { name: "取消" }));
    await user.click(screen.getByRole("button", { name: /新建训练 \/ 推理任务/ }));
    drawer = await screen.findByRole("dialog");
    await user.click(within(drawer).getByRole("button", { name: "提交任务" }));
    await within(drawer).findByTestId("submit-server-error");
    expect(seenPosts[1]?.key).toBe(k1);

    // Attempt 3: receives 409 -> rotates key so Attempt 4 without field edits uses fresh K2 != K1
    await user.click(within(drawer).getByRole("button", { name: "提交任务" }));
    await within(drawer).findByTestId("submit-server-error");
    expect(seenPosts[2]?.key).toBe(k1);

    await user.click(within(drawer).getByRole("button", { name: "提交任务" }));
    await waitFor(() => {
      expect(seenPosts).toHaveLength(4);
    });
    expect(seenPosts[3]?.key).toMatch(UUID_V4_PATTERN);
    expect(seenPosts[3]?.key).not.toBe(k1);
  });
});
