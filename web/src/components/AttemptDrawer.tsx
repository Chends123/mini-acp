import { Alert, Button, Descriptions, Drawer, Empty, Popconfirm, Skeleton, Space, Tag, Timeline } from "antd";
import type { Task } from "../api/client";
import { useNowTicker } from "../hooks/useNowTicker";
import { useTaskDetail } from "../hooks/useWorkbenchData";
import {
  ATTEMPT_STATUS_META,
  describeApiError,
  formatDuration,
  formatElapsedBetween,
  formatTimestamp,
  PRIORITY_META,
  TASK_STATUS_META,
} from "../utils/formatters";
import { formatEvictReason, formatWaitReason } from "../utils/waitReason";
import type { PendingTaskActionsMap } from "./TaskTable";

export interface AttemptDrawerProps {
  taskId: string | null;
  pollIntervalMs: number | false;
  pendingActions: PendingTaskActionsMap;
  actionError?: { title: string; description: string } | null;
  onClearActionError?: () => void;
  onClose: () => void;
  onCancelTask: (task: Task) => Promise<void>;
  onCompleteTask: (task: Task) => Promise<void>;
}

function LiveElapsedText({
  startedAt,
  finishedAt,
}: {
  startedAt: string;
  finishedAt: string | null;
}) {
  const nowMs = useNowTicker(finishedAt === null, 1000);
  return <>耗时 {formatElapsedBetween(startedAt, finishedAt, nowMs)}</>;
}

export function AttemptDrawer({
  taskId,
  pollIntervalMs,
  pendingActions,
  actionError = null,
  onClearActionError,
  onClose,
  onCancelTask,
  onCompleteTask,
}: AttemptDrawerProps) {
  const detailQuery = useTaskDetail(taskId, pollIntervalMs);
  const detail = detailQuery.data;

  const sortedAttempts = detail
    ? [...detail.attempts].sort((a, b) => a.attempt_no - b.attempt_no)
    : [];

  const waitReason = detail ? formatWaitReason(detail.wait_reason) : null;
  const activeAction = detail !== undefined ? pendingActions[detail.task_id] : undefined;
  const isCanceling = activeAction === "cancel";
  const isCompleting = activeAction === "complete";
  const hasPendingMutation = activeAction !== undefined;

  const errorInfo = detailQuery.isError ? describeApiError(detailQuery.error) : null;

  return (
    <Drawer
      title={detail ? `任务详情 · ${detail.name}` : "任务详情与执行记录"}
      open={taskId !== null}
      onClose={onClose}
      width={620}
      extra={
        detail ? (
          <Space size={8}>
            {detail.status === "RUNNING" ? (
              <Popconfirm
                title="确认提前标记完成？"
                description="任务将立即完成并释放 GPU 卡槽。"
                okText="确认完成"
                cancelText="返回"
                disabled={hasPendingMutation}
                onConfirm={() => onCompleteTask(detail)}
              >
                <Button
                  size="small"
                  loading={isCompleting}
                  disabled={hasPendingMutation && !isCompleting}
                >
                  提前完成
                </Button>
              </Popconfirm>
            ) : null}
            {detail.status === "QUEUED" || detail.status === "RUNNING" ? (
              <Popconfirm
                title="确认取消该任务？"
                description="取消后将停止排队或中止运行并回收 GPU。"
                okText="确认取消"
                cancelText="返回"
                disabled={hasPendingMutation}
                okButtonProps={{ danger: true }}
                onConfirm={() => onCancelTask(detail)}
              >
                <Button
                  size="small"
                  danger
                  loading={isCanceling}
                  disabled={hasPendingMutation && !isCanceling}
                >
                  取消任务
                </Button>
              </Popconfirm>
            ) : null}
          </Space>
        ) : null
      }
    >
      {detailQuery.isLoading && !detail ? (
        <Skeleton active paragraph={{ rows: 8 }} />
      ) : errorInfo && !detail ? (
        <Alert
          type="error"
          showIcon
          message={errorInfo.title}
          description={errorInfo.description}
          action={
            <Button size="small" onClick={() => void detailQuery.refetch()}>
              重试
            </Button>
          }
        />
      ) : detail ? (
        <div style={{ display: "flex", flexDirection: "column", gap: 20 }}>
          {actionError ? (
            <Alert
              type="error"
              showIcon
              closable
              onClose={onClearActionError}
              message={actionError.title}
              description={actionError.description}
              data-testid="attempt-drawer-action-error"
            />
          ) : null}
          {errorInfo ? (
            <Alert
              type="warning"
              showIcon
              message={`后台刷新暂不可用 · ${errorInfo.title}`}
              description={errorInfo.description}
              action={
                <Button size="small" onClick={() => void detailQuery.refetch()}>
                  重试
                </Button>
              }
            />
          ) : null}
          <div
            style={{
              display: "flex",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 12,
              flexWrap: "wrap",
            }}
          >
            <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
              <Tag color={TASK_STATUS_META[detail.status].tagColor} style={{ marginInlineEnd: 0 }}>
                {TASK_STATUS_META[detail.status].label}
              </Tag>
              <Tag color={PRIORITY_META[detail.priority].tagColor} style={{ marginInlineEnd: 0 }}>
                {PRIORITY_META[detail.priority].label}
              </Tag>
            </div>
            <span className="mono-text" style={{ fontSize: "var(--text-sm)", color: "var(--text-muted)" }}>
              {detail.task_id}
            </span>
          </div>

          <Descriptions bordered size="small" column={2}>
            <Descriptions.Item label="申请 GPU">
              <span className="tabular-nums" style={{ fontWeight: 600 }}>
                {detail.gpu_count} GPU
              </span>
            </Descriptions.Item>
            <Descriptions.Item label="硬件规格">
              <span className={detail.flavor ? "mono-text" : undefined}>
                {detail.flavor || "不限规格"}
              </span>
            </Descriptions.Item>
            <Descriptions.Item label="落位节点">
              <span className="mono-text">{detail.assigned_node_id ?? "-"}</span>
            </Descriptions.Item>
            <Descriptions.Item label="分配卡槽">
              {detail.gpu_indices.length > 0 ? (
                <div className="wb-gpu-chip-row">
                  {detail.gpu_indices.map((idx) => (
                    <span key={idx} className="wb-gpu-chip">
                      GPU #{idx}
                    </span>
                  ))}
                </div>
              ) : (
                "-"
              )}
            </Descriptions.Item>
            <Descriptions.Item label="预计时长">
              <span className="tabular-nums">{formatDuration(detail.run_duration_sec)}</span>
            </Descriptions.Item>
            <Descriptions.Item label="尝试 / 重试上限">
              <span className="tabular-nums">
                第 {detail.current_attempt} 次尝试 · 最多重试 {detail.max_retries} 次
              </span>
            </Descriptions.Item>
            <Descriptions.Item label="创建时间">
              <span className="tabular-nums">{formatTimestamp(detail.created_at)}</span>
            </Descriptions.Item>
            <Descriptions.Item label="开始时间">
              <span className="tabular-nums">{formatTimestamp(detail.started_at)}</span>
            </Descriptions.Item>
            <Descriptions.Item label="结束时间">
              <span className="tabular-nums">{formatTimestamp(detail.finished_at)}</span>
            </Descriptions.Item>
            <Descriptions.Item label="更新时间">
              <span className="tabular-nums">{formatTimestamp(detail.updated_at)}</span>
            </Descriptions.Item>
            {waitReason ? (
              <Descriptions.Item label="调度 / 状态原因" span={2}>
                <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
                  <span className={`wb-wait-reason wb-wait-reason--${waitReason.tone}`}>
                    {waitReason.label}
                  </span>
                  <span style={{ fontSize: "var(--text-sm)", color: "var(--text-secondary)" }}>
                    {waitReason.description}
                  </span>
                  <span className="mono-text" style={{ fontSize: "var(--text-sm)", color: "var(--text-muted)" }}>
                    {waitReason.code}
                  </span>
                </div>
              </Descriptions.Item>
            ) : null}
          </Descriptions>

          <div>
            <h3
              style={{
                margin: "0 0 12px 0",
                fontSize: "var(--text-body)",
                fontWeight: 600,
                color: "var(--text-primary)",
              }}
            >
              执行尝试时间线 ({sortedAttempts.length})
            </h3>

            {sortedAttempts.length === 0 ? (
              <Empty
                image={Empty.PRESENTED_IMAGE_SIMPLE}
                description={
                  detail.status === "CANCELED"
                    ? "任务在首次调度落位前已取消"
                    : detail.status === "FAILED"
                      ? "任务在首次调度落位前已终止"
                      : "尚无执行尝试记录，任务正在等待首次调度落位"
                }
              />
            ) : (
              <Timeline
                items={sortedAttempts.map((attempt) => {
                  const statusMeta = ATTEMPT_STATUS_META[attempt.status];
                  const evictInfo = formatEvictReason(attempt.evict_reason);
                  const dotColor =
                    attempt.status === "COMPLETED"
                      ? "green"
                      : attempt.status === "EVICTED"
                        ? "red"
                        : attempt.status === "RUNNING"
                          ? "blue"
                          : "gray";

                  return {
                    key: `${attempt.task_id}-${attempt.attempt_no}`,
                    color: dotColor,
                    children: (
                      <div
                        className={`wb-attempt-card ${
                          attempt.status === "EVICTED" ? "wb-attempt-card--evicted" : ""
                        }`.trim()}
                        data-testid={`attempt-card-${attempt.attempt_no}`}
                      >
                        <div className="wb-attempt-header">
                          <Space size={8}>
                            <span className="mono-text" style={{ fontWeight: 700 }}>
                              Attempt #{attempt.attempt_no}
                            </span>
                            <Tag color={statusMeta.tagColor} style={{ marginInlineEnd: 0 }}>
                              {statusMeta.label}
                            </Tag>
                          </Space>
                          <span
                            className="tabular-nums"
                            style={{ fontSize: "var(--text-sm)", color: "var(--text-secondary)" }}
                          >
                            <LiveElapsedText
                              startedAt={attempt.started_at}
                              finishedAt={attempt.finished_at}
                            />
                          </span>
                        </div>

                        <div className="wb-attempt-meta-grid">
                          <div>
                            <div className="wb-attempt-meta-label">执行节点 & Epoch</div>
                            <div className="wb-attempt-meta-value mono-text">
                              {attempt.node_id} (Epoch #{attempt.node_epoch})
                            </div>
                          </div>
                          <div>
                            <div className="wb-attempt-meta-label">K8s 阶段</div>
                            <div className="wb-attempt-meta-value mono-text">{attempt.k8s_phase}</div>
                          </div>
                          <div>
                            <div className="wb-attempt-meta-label">Kubernetes Job</div>
                            <div className="wb-attempt-meta-value mono-text">{attempt.job_name}</div>
                          </div>
                          <div>
                            <div className="wb-attempt-meta-label">分配 GPU 卡槽</div>
                            <div className="wb-gpu-chip-row" style={{ marginTop: 2 }}>
                              {attempt.gpu_indices.map((idx) => (
                                <span key={idx} className="wb-gpu-chip">
                                  GPU #{idx}
                                </span>
                              ))}
                            </div>
                          </div>
                          <div>
                            <div className="wb-attempt-meta-label">开始时间</div>
                            <div className="wb-attempt-meta-value tabular-nums">
                              {formatTimestamp(attempt.started_at)}
                            </div>
                          </div>
                          <div>
                            <div className="wb-attempt-meta-label">结束时间</div>
                            <div className="wb-attempt-meta-value tabular-nums">
                              {formatTimestamp(attempt.finished_at)}
                            </div>
                          </div>
                        </div>

                        {evictInfo ? (
                          <div className="wb-evict-box">
                            <div style={{ fontWeight: 600 }}>驱逐原因 · {evictInfo.label}</div>
                            <div>{evictInfo.description}</div>
                            <div className="mono-text" style={{ opacity: 0.85, marginTop: 2 }}>
                              {evictInfo.code}
                            </div>
                          </div>
                        ) : null}
                      </div>
                    ),
                  };
                })}
              />
            )}
          </div>
        </div>
      ) : null}
    </Drawer>
  );
}
