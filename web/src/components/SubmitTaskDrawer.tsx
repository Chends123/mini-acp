import { useMemo, useRef, useState } from "react";
import { Alert, Button, Drawer, Input, InputNumber, Segmented, Select, Space } from "antd";
import { isApiError } from "../api/client";
import type { CreateTaskRequest, Node, Priority, Task } from "../api/client";
import { useCreateTask } from "../hooks/useWorkbenchData";
import { describeApiError, generateIdempotencyKey } from "../utils/formatters";
import { evaluateSchedulingPreview, extractFlavorOptions } from "../utils/schedulingPreview";

export interface SubmitTaskDrawerProps {
  open: boolean;
  nodes: readonly Node[];
  isNodesLoading?: boolean;
  isNodesError?: boolean;
  onClose: () => void;
  onCreated: (task: Task) => void;
}

const GPU_PRESETS = [1, 2, 4, 8] as const;
const DURATION_PRESETS = [15, 30, 60, 180] as const;
const CUSTOM_DURATION_VALUE = "custom";
const MAX_GPU_COUNT = 2147483647;

interface PendingIdempotentAttempt {
  canonicalPayloadJson: string;
  idempotencyKey: string;
}

function serializeCanonicalPayload(req: CreateTaskRequest): string {
  return JSON.stringify({
    name: req.name,
    gpu_count: req.gpu_count,
    flavor: req.flavor ?? "",
    priority: req.priority ?? 1,
    run_duration_sec: req.run_duration_sec ?? 30,
  });
}

export function SubmitTaskDrawer({
  open,
  nodes,
  isNodesLoading = false,
  isNodesError = false,
  onClose,
  onCreated,
}: SubmitTaskDrawerProps) {
  const [name, setName] = useState("");
  const [gpuCount, setGpuCount] = useState<number>(1);
  const [flavor, setFlavor] = useState<string>("");
  const [priority, setPriority] = useState<Priority>(1);
  const [runDurationSec, setRunDurationSec] = useState<number>(30);
  const [draftKey, setDraftKey] = useState<string>(() => generateIdempotencyKey());
  const [pendingAttempt, setPendingAttempt] = useState<PendingIdempotentAttempt | null>(null);
  const [validationError, setValidationError] = useState<string | null>(null);
  const inFlightRef = useRef(false);

  const createTaskMutation = useCreateTask();
  const isSubmitting = createTaskMutation.isPending;

  const currentCanonicalJson = useMemo(
    () =>
      serializeCanonicalPayload({
        name: name.trim(),
        gpu_count: gpuCount,
        flavor,
        priority,
        run_duration_sec: runDurationSec,
      }),
    [name, gpuCount, flavor, priority, runDurationSec],
  );

  const effectiveIdempotencyKey =
    pendingAttempt !== null && pendingAttempt.canonicalPayloadJson === currentCanonicalJson
      ? pendingAttempt.idempotencyKey
      : draftKey;

  const flavorOptions = useMemo(() => extractFlavorOptions(nodes), [nodes]);
  const preview = useMemo(
    () =>
      evaluateSchedulingPreview({
        gpuCount,
        flavor,
        nodes,
        isNodesLoading,
        isNodesError,
      }),
    [gpuCount, flavor, nodes, isNodesLoading, isNodesError],
  );

  const maxCompatibleForHint = useMemo(() => {
    const compatible = nodes.filter((n) => flavor === "" || n.flavor === flavor);
    return compatible.reduce((max, n) => (n.total_gpus > max ? n.total_gpus : max), 0);
  }, [nodes, flavor]);

  const handleFieldChange = (updater: () => void) => {
    if (inFlightRef.current) {
      return;
    }
    updater();
    setValidationError(null);
    if (createTaskMutation.isError) {
      createTaskMutation.reset();
    }
  };

  const resetForm = () => {
    if (inFlightRef.current) {
      return;
    }
    setName("");
    setGpuCount(1);
    setFlavor("");
    setPriority(1);
    setRunDurationSec(30);
    setPendingAttempt(null);
    setDraftKey(generateIdempotencyKey());
    setValidationError(null);
    createTaskMutation.reset();
  };

  const handleSubmit = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (inFlightRef.current || createTaskMutation.isPending) {
      return;
    }

    const trimmedName = name.trim();
    const runeCount = Array.from(trimmedName).length;
    if (runeCount === 0) {
      setValidationError("请输入任务名称（1 至 128 个非空白字符）。");
      return;
    }
    if (runeCount > 128) {
      setValidationError("任务名称长度不能超过 128 个字符。");
      return;
    }
    if (!Number.isInteger(gpuCount) || gpuCount < 1 || gpuCount > MAX_GPU_COUNT) {
      setValidationError("申请 GPU 数量需为不小于 1 的有效整数。");
      return;
    }
    if (!Number.isInteger(runDurationSec) || runDurationSec < 1 || runDurationSec > 86400) {
      setValidationError("模拟运行时长需为 1 至 86400 秒之间的整数。");
      return;
    }

    setValidationError(null);

    const payload: CreateTaskRequest = {
      name: trimmedName,
      gpu_count: gpuCount,
      flavor,
      priority,
      run_duration_sec: runDurationSec,
    };
    const canonicalPayloadJson = serializeCanonicalPayload(payload);
    const keyToSubmit =
      pendingAttempt !== null && pendingAttempt.canonicalPayloadJson === canonicalPayloadJson
        ? pendingAttempt.idempotencyKey
        : draftKey;

    inFlightRef.current = true;
    setPendingAttempt({
      canonicalPayloadJson,
      idempotencyKey: keyToSubmit,
    });
    if (keyToSubmit === draftKey) {
      setDraftKey(generateIdempotencyKey());
    }

    try {
      const created = await createTaskMutation.mutateAsync({
        req: payload,
        idempotencyKey: keyToSubmit,
      });
      inFlightRef.current = false;
      resetForm();
      onCreated(created);
      onClose();
    } catch (err) {
      inFlightRef.current = false;
      // HTTP 409 IDEMPOTENCY_MISMATCH permanently binds that key to another payload on the server;
      // rotate immediately so retrying the current form does not stay wedged on the conflicting key.
      if (isApiError(err) && err.status === 409) {
        setPendingAttempt(null);
        setDraftKey(generateIdempotencyKey());
      }
    }
  };

  const previewAlertType =
    preview.kind === "immediate_fit"
      ? "success"
      : preview.kind === "loading_nodes"
        ? "info"
        : preview.kind === "inadmissible" || preview.kind === "no_nodes"
          ? "error"
          : "warning";

  const durationPresetValue: number | typeof CUSTOM_DURATION_VALUE = (
    DURATION_PRESETS as readonly number[]
  ).includes(runDurationSec)
    ? runDurationSec
    : CUSTOM_DURATION_VALUE;

  const durationOptions: Array<{ label: string; value: number | typeof CUSTOM_DURATION_VALUE }> = [
    { label: "15s", value: 15 },
    { label: "30s", value: 30 },
    { label: "60s", value: 60 },
    { label: "180s", value: 180 },
  ];
  if (durationPresetValue === CUSTOM_DURATION_VALUE) {
    durationOptions.push({ label: "自定义", value: CUSTOM_DURATION_VALUE });
  }

  const describedServerError = createTaskMutation.isError
    ? describeApiError(createTaskMutation.error)
    : null;

  return (
    <Drawer
      title="新建训练 / 推理任务"
      open={open}
      onClose={() => {
        if (!isSubmitting) {
          onClose();
        }
      }}
      closable={!isSubmitting}
      maskClosable={!isSubmitting}
      keyboard={!isSubmitting}
      width={540}
      destroyOnClose={false}
      footer={
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
            gap: 12,
          }}
        >
          <Button onClick={resetForm} disabled={isSubmitting}>
            重置表单
          </Button>
          <Space>
            <Button onClick={onClose} disabled={isSubmitting}>
              取消
            </Button>
            <Button
              type="primary"
              htmlType="submit"
              form="submit-task-form"
              loading={isSubmitting}
            >
              提交任务
            </Button>
          </Space>
        </div>
      }
    >
      <form
        id="submit-task-form"
        onSubmit={handleSubmit}
        style={{ display: "flex", flexDirection: "column", gap: 18 }}
      >
        <div>
          <label
            htmlFor="task-name-input"
            style={{ display: "block", fontWeight: 600, marginBottom: 6 }}
          >
            任务名称 <span style={{ color: "var(--state-error-fg)" }}>*</span>
          </label>
          <Input
            id="task-name-input"
            value={name}
            disabled={isSubmitting}
            placeholder="例如：qwen2-7b-sft-run01"
            onChange={(e) => handleFieldChange(() => setName(e.target.value))}
          />
          <div style={{ marginTop: 4, fontSize: "var(--text-sm)", color: "var(--text-muted)" }}>
            必填，去除首尾空格后 1 至 128 个字符。
          </div>
        </div>

        <div>
          <div style={{ fontWeight: 600, marginBottom: 6 }}>
            申请 GPU 数量 <span style={{ color: "var(--state-error-fg)" }}>*</span>
          </div>
          <div className="wb-gpu-preset-grid" role="radiogroup" aria-label="GPU 数量快捷规格">
            {GPU_PRESETS.map((preset) => {
              const selected = gpuCount === preset;
              const exceedsMax = maxCompatibleForHint > 0 && preset > maxCompatibleForHint;
              return (
                <label
                  key={preset}
                  className={`wb-gpu-preset-option ${
                    selected ? "wb-gpu-preset-option--selected" : ""
                  }`}
                >
                  <input
                    type="radio"
                    name="gpu-count-preset"
                    className="wb-gpu-preset-input"
                    value={preset}
                    checked={selected}
                    disabled={isSubmitting}
                    onChange={() => handleFieldChange(() => setGpuCount(preset))}
                  />
                  <span className="wb-gpu-preset-count tabular-nums">
                    {preset === 1 ? "1 GPU" : `${preset} GPUs`}
                  </span>
                  <span className="wb-gpu-preset-hint">
                    {exceedsMax ? "超出单机上限" : "单机整卡"}
                  </span>
                </label>
              );
            })}
          </div>
          <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
            <label
              htmlFor="gpu-count-custom"
              style={{ fontSize: "var(--text-sm)", color: "var(--text-secondary)" }}
            >
              自定义卡数
            </label>
            <InputNumber
              id="gpu-count-custom"
              min={1}
              max={MAX_GPU_COUNT}
              precision={0}
              disabled={isSubmitting}
              value={gpuCount}
              onChange={(val) => {
                if (typeof val === "number" && Number.isFinite(val)) {
                  handleFieldChange(() => setGpuCount(Math.trunc(val)));
                }
              }}
              style={{ width: 120 }}
            />
          </div>
        </div>

        <div>
          <label
            htmlFor="task-flavor-select"
            style={{ display: "block", fontWeight: 600, marginBottom: 6 }}
          >
            硬件规格 (Flavor)
          </label>
          <Select
            id="task-flavor-select"
            aria-label="硬件规格 (Flavor)"
            disabled={isSubmitting}
            value={flavor}
            onChange={(val) => handleFieldChange(() => setFlavor(val))}
            style={{ width: "100%" }}
            options={[
              {
                value: "",
                label: "不限规格 (自动匹配兼容节点)",
              },
              ...flavorOptions.map((opt) => ({
                value: opt.flavor,
                label: `${opt.flavor} · ${opt.gpuModels.join("/") || "GPU"} (单机上限 ${opt.maxTotalGPUs} 卡 · ${opt.readyNodeCount}/${opt.nodeCount} 节点可用)`,
              })),
            ]}
          />
        </div>

        <div>
          <div style={{ fontWeight: 600, marginBottom: 6 }}>调度优先级</div>
          <Segmented<Priority>
            block
            disabled={isSubmitting}
            value={priority}
            onChange={(val) => handleFieldChange(() => setPriority(val))}
            options={[
              { label: "低 (0)", value: 0 },
              { label: "标准 (1 · 默认)", value: 1 },
              { label: "高 (2)", value: 2 },
            ]}
          />
          <div style={{ marginTop: 4, fontSize: "var(--text-sm)", color: "var(--text-muted)" }}>
            支持等待时长线性老化（每等待 60s 提升 1 级等效优先级），避免低优先级任务长期饥饿。
          </div>
        </div>

        <div>
          <div style={{ fontWeight: 600, marginBottom: 6 }}>模拟运行时长</div>
          <div className="wb-duration-row">
            <Segmented<number | typeof CUSTOM_DURATION_VALUE>
              disabled={isSubmitting}
              value={durationPresetValue}
              onChange={(val) => {
                if (typeof val === "number") {
                  handleFieldChange(() => setRunDurationSec(val));
                }
              }}
              options={durationOptions}
            />
            <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
              <label
                htmlFor="run-duration-custom"
                style={{ fontSize: "var(--text-sm)", color: "var(--text-secondary)" }}
              >
                秒数
              </label>
              <InputNumber
                id="run-duration-custom"
                min={1}
                max={86400}
                precision={0}
                disabled={isSubmitting}
                value={runDurationSec}
                onChange={(val) => {
                  if (typeof val === "number" && Number.isFinite(val)) {
                    handleFieldChange(() => setRunDurationSec(Math.trunc(val)));
                  }
                }}
                style={{ width: 108 }}
              />
            </div>
          </div>
        </div>

        <Alert
          type={previewAlertType}
          showIcon
          message={preview.title}
          description={preview.description}
          data-testid="scheduling-preview-alert"
        />

        {validationError ? (
          <Alert type="error" showIcon message={validationError} role="alert" />
        ) : null}

        {describedServerError ? (
          <Alert
            type="error"
            showIcon
            role="alert"
            data-testid="submit-server-error"
            message={
              <span className="tabular-nums">
                {describedServerError.title}
                {describedServerError.code ? ` · ${describedServerError.code}` : ""}
              </span>
            }
            description={
              <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
                <span>{describedServerError.description}</span>
                {describedServerError.detailsEntries.length > 0 ? (
                  <div className="mono-text" style={{ fontSize: "var(--text-sm)" }}>
                    {describedServerError.detailsEntries
                      .map((entry) => `${entry.key}=${entry.value}`)
                      .join(", ")}
                  </div>
                ) : null}
              </div>
            }
          />
        ) : null}

        <div className="wb-idempotency-row">
          <span>幂等保护键 (Idempotency-Key)</span>
          <span
            className="mono-text"
            title={effectiveIdempotencyKey}
            data-testid="idempotency-key-display"
          >
            {effectiveIdempotencyKey}
          </span>
        </div>
      </form>
    </Drawer>
  );
}
