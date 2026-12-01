import { LockOutlined } from "@ant-design/icons";
import { Empty, Skeleton, Tag } from "antd";
import type { GPUSlot, Node } from "../api/client";
import { NODE_STATE_META, shortId } from "../utils/formatters";

export interface NodeSlotGridProps {
  nodes: readonly Node[];
  isLoading: boolean;
  onSelectTask: (taskId: string) => void;
}

interface FlavorGroup {
  key: string;
  flavor: string;
  gpuModel: string;
  maxTotalGPUs: number;
  totalGPUs: number;
  freeGPUs: number;
  nodes: Node[];
}

function groupNodesByHardware(nodes: readonly Node[]): FlavorGroup[] {
  const groups = new Map<string, FlavorGroup>();

  for (const node of nodes) {
    const key = `${node.flavor}::${node.gpu_model}`;
    const existing = groups.get(key);
    if (!existing) {
      groups.set(key, {
        key,
        flavor: node.flavor,
        gpuModel: node.gpu_model,
        maxTotalGPUs: node.total_gpus,
        totalGPUs: node.total_gpus,
        freeGPUs: node.state === "READY" ? node.free_gpus : 0,
        nodes: [node],
      });
    } else {
      existing.nodes.push(node);
      existing.totalGPUs += node.total_gpus;
      if (node.state === "READY") {
        existing.freeGPUs += node.free_gpus;
      }
      if (node.total_gpus > existing.maxTotalGPUs) {
        existing.maxTotalGPUs = node.total_gpus;
      }
    }
  }

  return Array.from(groups.values())
    .map((group) => ({
      ...group,
      nodes: [...group.nodes].sort((a, b) => a.node_id.localeCompare(b.node_id)),
    }))
    .sort((a, b) => {
      if (a.maxTotalGPUs !== b.maxTotalGPUs) {
        return b.maxTotalGPUs - a.maxTotalGPUs;
      }
      if (a.flavor !== b.flavor) {
        return a.flavor.localeCompare(b.flavor);
      }
      return a.gpuModel.localeCompare(b.gpuModel);
    });
}

function normalizeSlots(node: Node): GPUSlot[] {
  const slotByIndex = new Map<number, GPUSlot>();
  for (const slot of node.slots) {
    slotByIndex.set(slot.slot_index, slot);
  }
  const slotCount = Math.max(node.total_gpus, node.slots.length);
  const result: GPUSlot[] = [];
  for (let i = 0; i < slotCount; i += 1) {
    const existing = slotByIndex.get(i);
    if (existing) {
      result.push(existing);
    } else {
      result.push({
        slot_index: i,
        task_id: null,
        task_name: null,
        attempt_no: null,
        updated_at: node.updated_at,
      });
    }
  }
  return result;
}

export function NodeSlotGrid({ nodes, isLoading, onSelectTask }: NodeSlotGridProps) {
  const groups = groupNodesByHardware(nodes);
  const totalGPUs = nodes.reduce((sum, node) => sum + node.total_gpus, 0);

  return (
    <section className="wb-section" aria-labelledby="nodes-section-title">
      <div className="wb-section-header">
        <h2 id="nodes-section-title" className="wb-section-title">
          计算节点与 GPU 卡槽矩阵
        </h2>
        <span className="wb-section-meta tabular-nums">
          共 {nodes.length} 节点 · {totalGPUs} GPU · 点击已占用卡槽或预留锁定条可查看任务详情
        </span>
      </div>

      {isLoading && nodes.length === 0 ? (
        <div className="wb-nodes-grid">
          {[0, 1].map((idx) => (
            <div key={idx} className="wb-node-card">
              <Skeleton active paragraph={{ rows: 3 }} />
            </div>
          ))}
        </div>
      ) : groups.length === 0 ? (
        <div className="wb-table-panel" style={{ padding: "32px 16px" }}>
          <Empty description="当前集群暂无已注册的计算节点" />
        </div>
      ) : (
        groups.map((group) => (
          <div key={group.key} className="wb-flavor-group">
            <div className="wb-flavor-group-header">
              <h3 className="wb-flavor-group-title">
                <span className="mono-text">{group.flavor}</span>
                <span aria-hidden="true">·</span>
                <span className="wb-flavor-group-model">{group.gpuModel}</span>
              </h3>
              <span className="wb-flavor-group-stats tabular-nums">
                {group.nodes.length} 节点 · 可用空闲 {group.freeGPUs} / {group.totalGPUs} GPU
              </span>
            </div>

            <div className="wb-nodes-grid">
              {group.nodes.map((node) => {
                const stateMeta = NODE_STATE_META[node.state];
                const slots = normalizeSlots(node);
                const matrixColsClass =
                  slots.length <= 2 ? "wb-slot-matrix--cols-2" : "wb-slot-matrix--cols-4";
                const cardStateClass =
                  node.state === "CORDONED"
                    ? "wb-node-card--cordoned"
                    : node.state === "DOWN"
                      ? "wb-node-card--down"
                      : "";

                return (
                  <article
                    key={node.node_id}
                    className={`wb-node-card ${cardStateClass}`.trim()}
                    data-testid={`node-card-${node.node_id}`}
                  >
                    <div className="wb-node-header">
                      <div className="wb-node-identity">
                        <div className="wb-node-name-row">
                          <span className="wb-node-name mono-text">{node.node_id}</span>
                          <Tag color={stateMeta.tagColor} style={{ marginInlineEnd: 0 }}>
                            {stateMeta.label}
                          </Tag>
                        </div>
                        <span className="wb-node-spec">
                          <span className="mono-text">{node.flavor}</span> · {node.gpu_model}
                        </span>
                      </div>
                      <div className="wb-node-capacity tabular-nums">
                        <div className="wb-node-capacity-value">
                          {node.allocated_gpus} / {node.total_gpus} GPU
                        </div>
                        <div className="wb-node-capacity-free">空闲 {node.free_gpus} 卡</div>
                      </div>
                    </div>

                    {node.reserved_for_task_id !== null ? (
                      <button
                        type="button"
                        className="wb-reservation-banner"
                        onClick={() => {
                          if (node.reserved_for_task_id) {
                            onSelectTask(node.reserved_for_task_id);
                          }
                        }}
                      >
                        <span className="wb-reservation-banner-text">
                          <LockOutlined aria-hidden="true" />
                          <span>
                            排空预留锁定 · 等待运行任务释放以分配给任务{" "}
                            <span className="mono-text">{shortId(node.reserved_for_task_id)}</span>
                          </span>
                        </span>
                        <span>查看</span>
                      </button>
                    ) : null}

                    <ul
                      className={`wb-slot-matrix ${matrixColsClass}`}
                      aria-label={`${node.node_id} GPU 卡槽列表`}
                    >
                      {slots.map((slot) => {
                        if (slot.task_id !== null) {
                          const taskId = slot.task_id;
                          const displayName = slot.task_name ?? shortId(taskId);
                          const attemptLabel =
                            slot.attempt_no !== null ? `Attempt #${slot.attempt_no}` : "运行中";
                          return (
                            <li key={slot.slot_index} className="wb-slot-item">
                              <button
                                type="button"
                                className="wb-slot-tile wb-slot-tile--occupied"
                                onClick={() => onSelectTask(taskId)}
                                aria-label={`${node.node_id} GPU #${slot.slot_index} 由 ${displayName} (${attemptLabel}) 占用，点击查看任务详情`}
                              >
                                <div className="wb-slot-top">
                                  <span className="mono-text">GPU #{slot.slot_index}</span>
                                  <span className="mono-text">#{slot.attempt_no ?? 1}</span>
                                </div>
                                <div className="wb-slot-task" title={displayName}>
                                  {displayName}
                                </div>
                              </button>
                            </li>
                          );
                        }

                        const isReady = node.state === "READY";
                        const isReserved = isReady && node.reserved_for_task_id !== null;
                        const idleTileClass = !isReady
                          ? "wb-slot-tile--unavailable"
                          : isReserved
                            ? "wb-slot-tile--reserved"
                            : "wb-slot-tile--idle";
                        const idleLabel = !isReady
                          ? "不可调度"
                          : isReserved
                            ? "预留锁定中"
                            : "空闲可用";
                        return (
                          <li key={slot.slot_index} className="wb-slot-item">
                            <div className={`wb-slot-tile ${idleTileClass}`}>
                              <div className="wb-slot-top">
                                <span className="mono-text">GPU #{slot.slot_index}</span>
                              </div>
                              <div className="wb-slot-idle-label">{idleLabel}</div>
                            </div>
                          </li>
                        );
                      })}
                    </ul>
                  </article>
                );
              })}
            </div>
          </div>
        ))
      )}
    </section>
  );
}
