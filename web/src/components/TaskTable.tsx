import { useEffect, useMemo, useState } from "react";
import { LockOutlined } from "@ant-design/icons";
import {
  Button,
  Input,
  Popconfirm,
  Progress,
  Segmented,
  Select,
  Space,
  Table,
  Tag,
  Tooltip,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import type { ListTasksParams, Node, Task, TaskStatus } from "../api/client";
import { useNowTicker } from "../hooks/useNowTicker";
import {
  computeRunProgress,
  formatDuration,
  formatElapsedBetween,
  formatGpuIndices,
  formatTimestamp,
  PRIORITY_META,
  shortId,
  TASK_STATUS_META,
} from "../utils/formatters";
import { extractFlavorOptions } from "../utils/schedulingPreview";
import { formatWaitReason } from "../utils/waitReason";

export type TaskStatusFilter = "ALL" | TaskStatus;
export type PendingTaskActionsMap = Readonly<Record<string, "cancel" | "complete" | undefined>>;

export interface TaskTableProps {
  tasks: readonly Task[];
  total: number;
  nodes: readonly Node[];
  params: ListTasksParams;
  isLoading: boolean;
  pendingActions: PendingTaskActionsMap;
  onParamsChange: (next: ListTasksParams) => void;
  onSelectTask: (taskId: string) => void;
  onCancelTask: (task: Task) => Promise<void>;
  onCompleteTask: (task: Task) => Promise<void>;
}

const STATUS_OPTIONS: Array<{ label: string; value: TaskStatusFilter }> = [
  { label: "全部", value: "ALL" },
  { label: "QUEUED", value: "QUEUED" },
  { label: "RUNNING", value: "RUNNING" },
  { label: "COMPLETED", value: "COMPLETED" },
  { label: "CANCELED", value: "CANCELED" },
  { label: "FAILED", value: "FAILED" },
];

function RunningProgressCell({
  taskId,
  startedAt,
  runDurationSec,
}: {
  taskId: string;
  startedAt: string | null;
  runDurationSec: number;
}) {
  const nowMs = useNowTicker(true, 1000);
  const progress = computeRunProgress(startedAt, runDurationSec, nowMs);

  return (
    <div className="wb-progress-cell" data-testid={`task-progress-${taskId}`}>
      <div className="wb-progress-meta tabular-nums">
        <span>
          {progress.isConverging
            ? "即将完成收敛..."
            : `${formatDuration(progress.elapsedSec)} / ${formatDuration(runDurationSec)}`}
        </span>
        <span>
          {progress.isConverging ? "99%" : `剩余 ${formatDuration(progress.remainingSec)}`}
        </span>
      </div>
      <Progress
        percent={progress.percent}
        size="small"
        showInfo={false}
        strokeColor="#1d4ed8"
        trailColor="#e2e8f0"
      />
    </div>
  );
}

export function TaskTable({
  tasks,
  total,
  nodes,
  params,
  isLoading,
  pendingActions,
  onParamsChange,
  onSelectTask,
  onCancelTask,
  onCompleteTask,
}: TaskTableProps) {
  const [searchDraft, setSearchDraft] = useState(params.q ?? "");

  useEffect(() => {
    setSearchDraft(params.q ?? "");
  }, [params.q]);

  const flavorOptions = useMemo(() => extractFlavorOptions(nodes), [nodes]);

  const activeStatus: TaskStatusFilter = params.status ?? "ALL";
  const pageSize = params.limit ?? 20;
  const currentPage = Math.floor((params.offset ?? 0) / pageSize) + 1;

  const applySearch = (value: string) => {
    const trimmed = value.trim();
    onParamsChange({
      ...params,
      q: trimmed.length > 0 ? trimmed : undefined,
      offset: 0,
    });
  };

  const columns: ColumnsType<Task> = [
    {
      title: "任务名称",
      dataIndex: "name",
      key: "name",
      width: 240,
      render: (_value, task) => (
        <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
          <button
            type="button"
            className="wb-task-name-btn"
            onClick={(e) => {
              e.stopPropagation();
              onSelectTask(task.task_id);
            }}
          >
            {task.name}
          </button>
          <span className="wb-task-id-sub mono-text" title={task.task_id}>
            {shortId(task.task_id)}
          </span>
        </div>
      ),
    },
    {
      title: "状态",
      dataIndex: "status",
      key: "status",
      width: 105,
      render: (status: TaskStatus) => {
        const meta = TASK_STATUS_META[status];
        return (
          <Tag color={meta.tagColor} style={{ marginInlineEnd: 0 }}>
            {meta.label}
          </Tag>
        );
      },
    },
    {
      title: "GPU / 规格",
      key: "resources",
      width: 165,
      render: (_value, task) => {
        const prioMeta = PRIORITY_META[task.priority];
        return (
          <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
              <span className="tabular-nums" style={{ fontWeight: 600 }}>
                {task.gpu_count} GPU
              </span>
              <Tag color={prioMeta.tagColor} style={{ marginInlineEnd: 0 }}>
                {prioMeta.label}
              </Tag>
            </div>
            <span
              className={task.flavor ? "mono-text" : undefined}
              style={{ fontSize: "var(--text-sm)", color: "var(--text-secondary)" }}
            >
              {task.flavor || "不限规格"}
            </span>
          </div>
        );
      },
    },
    {
      title: "落位节点 / 卡槽",
      key: "placement",
      width: 180,
      render: (_value, task) => {
        if (!task.assigned_node_id) {
          return <span style={{ color: "var(--text-muted)" }}>-</span>;
        }
        return (
          <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
            <span className="mono-text" style={{ fontWeight: 600 }}>
              {task.assigned_node_id}
            </span>
            <span
              className="mono-text"
              style={{ fontSize: "var(--text-sm)", color: "var(--text-secondary)" }}
            >
              {formatGpuIndices(task.gpu_indices)}
            </span>
          </div>
        );
      },
    },
    {
      title: "执行进度 / 调度状态",
      key: "progress",
      width: 240,
      render: (_value, task) => {
        if (task.status === "RUNNING") {
          return (
            <RunningProgressCell
              taskId={task.task_id}
              startedAt={task.started_at}
              runDurationSec={task.run_duration_sec}
            />
          );
        }

        const formattedReason = formatWaitReason(task.wait_reason);
        if (formattedReason) {
          return (
            <Tooltip
              title={
                <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
                  <span>{formattedReason.description}</span>
                  <span className="mono-text" style={{ opacity: 0.85 }}>
                    {formattedReason.code}
                  </span>
                </div>
              }
            >
              <span className={`wb-wait-reason wb-wait-reason--${formattedReason.tone}`}>
                {formattedReason.reservedNodeId ? <LockOutlined aria-hidden="true" /> : null}
                <span>{formattedReason.label}</span>
              </span>
            </Tooltip>
          );
        }

        if (task.started_at && task.finished_at) {
          return (
            <span className="tabular-nums" style={{ color: "var(--text-secondary)" }}>
              耗时 {formatElapsedBetween(task.started_at, task.finished_at, Date.now())}
            </span>
          );
        }

        return <span style={{ color: "var(--text-muted)" }}>-</span>;
      },
    },
    {
      title: "尝试次数",
      key: "attempt",
      width: 100,
      render: (_value, task) => (
        <span className="mono-text" style={{ color: "var(--text-secondary)" }}>
          {task.current_attempt > 0 ? `#${task.current_attempt}` : "-"}
          <span style={{ color: "var(--text-muted)" }}> / {task.max_retries + 1}</span>
        </span>
      ),
    },
    {
      title: "创建时间",
      dataIndex: "created_at",
      key: "created_at",
      width: 140,
      render: (value: string) => (
        <span className="tabular-nums" style={{ color: "var(--text-secondary)" }}>
          {formatTimestamp(value)}
        </span>
      ),
    },
    {
      title: "操作",
      key: "actions",
      width: 215,
      fixed: "right",
      render: (_value, task) => {
        const canCancel = task.status === "QUEUED" || task.status === "RUNNING";
        const canComplete = task.status === "RUNNING";
        const activeAction = pendingActions[task.task_id];
        const isCanceling = activeAction === "cancel";
        const isCompleting = activeAction === "complete";
        const hasPendingMutation = activeAction !== undefined;

        return (
          <Space
            size={4}
            onClick={(e) => {
              e.stopPropagation();
            }}
          >
            <Button
              type="link"
              size="small"
              onClick={() => onSelectTask(task.task_id)}
              style={{ paddingInline: 6 }}
            >
              详情 / 执行记录
            </Button>
            {canComplete ? (
              <Popconfirm
                title="确认提前标记完成？"
                description="任务将转为已完成状态并立即释放所占用的 GPU 卡槽。"
                okText="确认完成"
                cancelText="返回"
                disabled={hasPendingMutation}
                onConfirm={() => onCompleteTask(task)}
              >
                <Button
                  type="text"
                  size="small"
                  loading={isCompleting}
                  disabled={hasPendingMutation && !isCompleting}
                  style={{ paddingInline: 6 }}
                >
                  提前完成
                </Button>
              </Popconfirm>
            ) : null}
            {canCancel ? (
              <Popconfirm
                title="确认取消该任务？"
                description="取消后将停止排队或中止运行并回收 GPU 资源。"
                okText="确认取消"
                cancelText="返回"
                disabled={hasPendingMutation}
                okButtonProps={{ danger: true }}
                onConfirm={() => onCancelTask(task)}
              >
                <Button
                  type="text"
                  danger
                  size="small"
                  loading={isCanceling}
                  disabled={hasPendingMutation && !isCanceling}
                  style={{ paddingInline: 6 }}
                >
                  取消
                </Button>
              </Popconfirm>
            ) : null}
          </Space>
        );
      },
    },
  ];

  return (
    <section className="wb-section" aria-labelledby="tasks-section-title">
      <div className="wb-section-header">
        <h2 id="tasks-section-title" className="wb-section-title">
          计算任务队列与执行列表
        </h2>
        <span className="wb-section-meta tabular-nums">共匹配 {total} 个任务</span>
      </div>

      <div className="wb-table-panel">
        <div className="wb-table-toolbar">
          <div className="wb-status-filter-scroll">
            <Segmented<TaskStatusFilter>
              aria-label="按任务状态筛选"
              value={activeStatus}
              onChange={(val) => {
                const trimmedDraft = searchDraft.trim();
                onParamsChange({
                  ...params,
                  status: val === "ALL" ? undefined : val,
                  q: trimmedDraft.length > 0 ? trimmedDraft : undefined,
                  offset: 0,
                });
              }}
              options={STATUS_OPTIONS}
            />
          </div>

          <div className="wb-table-filters">
            <Select
              aria-label="按硬件规格筛选"
              value={params.flavor ?? ""}
              onChange={(val) => {
                const trimmedDraft = searchDraft.trim();
                onParamsChange({
                  ...params,
                  flavor: val.length > 0 ? val : undefined,
                  q: trimmedDraft.length > 0 ? trimmedDraft : undefined,
                  offset: 0,
                });
              }}
              style={{ width: 190 }}
              options={[
                { value: "", label: "全部硬件规格" },
                ...flavorOptions.map((opt) => ({
                  value: opt.flavor,
                  label: `${opt.flavor} (${opt.maxTotalGPUs} GPU)`,
                })),
              ]}
            />

            <Input.Search
              aria-label="搜索任务名称或 ID"
              placeholder="搜索任务名称或 UUID"
              allowClear
              value={searchDraft}
              onChange={(e) => {
                const next = e.target.value;
                setSearchDraft(next);
                if (next.trim().length === 0 && params.q) {
                  applySearch("");
                }
              }}
              onSearch={(val) => applySearch(val)}
              style={{ width: 240 }}
            />
          </div>
        </div>

        <Table<Task>
          rowKey="task_id"
          columns={columns}
          dataSource={[...tasks]}
          loading={isLoading}
          size="middle"
          scroll={{ x: 1120 }}
          onRow={(record) => ({
            onClick: () => onSelectTask(record.task_id),
            style: { cursor: "pointer" },
          })}
          locale={{
            emptyText: "当前筛选条件下暂无任务",
          }}
          pagination={{
            current: currentPage,
            pageSize,
            total,
            showSizeChanger: true,
            pageSizeOptions: [10, 20, 50],
            showTotal: (count, range) => `第 ${range[0]}-${range[1]} 条 / 共 ${count} 条`,
            onChange: (page, nextPageSize) => {
              onParamsChange({
                ...params,
                limit: nextPageSize,
                offset: (page - 1) * nextPageSize,
              });
            },
          }}
        />
      </div>
    </section>
  );
}
