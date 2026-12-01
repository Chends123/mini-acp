import { QuestionCircleOutlined } from "@ant-design/icons";
import { Skeleton, Tooltip } from "antd";
import type { ClusterSummary } from "../api/client";

export interface ClusterKPIBarProps {
  summary: ClusterSummary | undefined;
  isLoading: boolean;
}

export function ClusterKPIBar({ summary, isLoading }: ClusterKPIBarProps) {
  if (isLoading && !summary) {
    return (
      <section aria-label="集群核心指标" className="wb-kpi-grid">
        {[0, 1, 2, 3].map((idx) => (
          <div key={idx} className="wb-kpi-card">
            <Skeleton active paragraph={{ rows: 2 }} title={false} />
          </div>
        ))}
      </section>
    );
  }

  const totalGPUs = summary?.total_gpus ?? 0;
  const allocatedGPUs = summary?.allocated_gpus ?? 0;
  const freeGPUs = summary?.free_gpus ?? 0;
  const utilizationPct = totalGPUs > 0 ? Math.round((allocatedGPUs / totalGPUs) * 100) : 0;

  const maxReadyFree = summary?.max_ready_node_free_gpus ?? 0;
  const maxSingleNode = summary?.max_single_node_gpus ?? 0;

  const totalNodes = summary?.total_nodes ?? 0;
  const readyNodes = summary?.ready_nodes ?? 0;
  const cordonedNodes = summary?.cordoned_nodes ?? 0;
  const downNodes = summary?.down_nodes ?? 0;

  const runningTasks = summary?.running_tasks ?? 0;
  const queuedTasks = summary?.queued_tasks ?? 0;
  const completedTasks = summary?.completed_tasks ?? 0;
  const failedTasks = summary?.failed_tasks ?? 0;

  return (
    <section aria-label="集群核心指标" className="wb-kpi-grid">
      <div className="wb-kpi-card" data-testid="kpi-gpu-utilization">
        <div className="wb-kpi-label-row">
          <span>GPU 算力利用率</span>
          <span className="tabular-nums">{utilizationPct}%</span>
        </div>
        <div className="wb-kpi-value-row">
          <div className="wb-kpi-value tabular-nums">
            {allocatedGPUs} / {totalGPUs}
            <span className="wb-kpi-unit">GPU</span>
          </div>
        </div>
        <div
          className="wb-kpi-bar-track"
          role="progressbar"
          aria-label="GPU 算力利用率"
          aria-valuenow={utilizationPct}
          aria-valuemin={0}
          aria-valuemax={100}
        >
          <div className="wb-kpi-bar-fill" style={{ width: `${utilizationPct}%` }} />
        </div>
        <div className="wb-kpi-sub tabular-nums">
          <span>当前空闲 {freeGPUs} 卡</span>
        </div>
      </div>

      <div className="wb-kpi-card" data-testid="kpi-max-single-node">
        <div className="wb-kpi-label-row">
          <span>单机最大可用卡数</span>
          <Tooltip title="Mini-ACP 采用单机多卡不可拆分调度策略：单个任务请求的 GPU 必须完整落位在同一可用节点上，不能跨节点拆分拼接。">
            <QuestionCircleOutlined
              aria-label="单机多卡不可拆分调度说明"
              style={{ color: "var(--text-muted)", cursor: "help" }}
            />
          </Tooltip>
        </div>
        <div className="wb-kpi-value-row">
          <div className="wb-kpi-value tabular-nums">
            {maxReadyFree}
            <span className="wb-kpi-unit">GPU</span>
          </div>
        </div>
        <div className="wb-kpi-sub tabular-nums">
          <span>单节点物理上限 {maxSingleNode} 卡</span>
        </div>
      </div>

      <div className="wb-kpi-card" data-testid="kpi-cluster-nodes">
        <div className="wb-kpi-label-row">
          <span>集群计算节点</span>
          <span className="tabular-nums">共 {totalNodes} 台</span>
        </div>
        <div className="wb-kpi-value-row">
          <div className="wb-kpi-value tabular-nums">
            {readyNodes} / {totalNodes}
            <span className="wb-kpi-unit">可用</span>
          </div>
        </div>
        <div className="wb-kpi-sub tabular-nums">
          {cordonedNodes === 0 && downNodes === 0 ? (
            <span>全部节点处于可调度状态</span>
          ) : (
            <>
              {cordonedNodes > 0 && (
                <span className="wb-inline-pill wb-inline-pill--warning">
                  维护排空中 {cordonedNodes}
                </span>
              )}
              {downNodes > 0 && (
                <span className="wb-inline-pill wb-inline-pill--error">离线 {downNodes}</span>
              )}
            </>
          )}
        </div>
      </div>

      <div className="wb-kpi-card" data-testid="kpi-workload-queue">
        <div className="wb-kpi-label-row">
          <span>任务队列与执行</span>
          {failedTasks > 0 ? (
            <span className="wb-inline-pill wb-inline-pill--error tabular-nums">
              失败 {failedTasks}
            </span>
          ) : null}
        </div>
        <div className="wb-kpi-value-row">
          <div className="wb-kpi-value tabular-nums">
            {runningTasks}
            <span className="wb-kpi-unit">运行中</span>
          </div>
        </div>
        <div className="wb-kpi-sub tabular-nums">
          <span className="wb-inline-pill wb-inline-pill--warning">排队中 {queuedTasks}</span>
          <span className="wb-inline-pill wb-inline-pill--success">已完成 {completedTasks}</span>
        </div>
      </div>
    </section>
  );
}
