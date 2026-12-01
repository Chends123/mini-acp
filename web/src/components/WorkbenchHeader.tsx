import { PlusOutlined, ReloadOutlined } from "@ant-design/icons";
import { Button } from "antd";
import { formatTimestamp } from "../utils/formatters";

export interface WorkbenchHeaderProps {
  lastSyncedAt: number | null;
  isRefreshing: boolean;
  onRefresh: () => void;
  onOpenSubmit: () => void;
}

export function WorkbenchHeader({
  lastSyncedAt,
  isRefreshing,
  onRefresh,
  onOpenSubmit,
}: WorkbenchHeaderProps) {
  const syncedText =
    lastSyncedAt !== null ? formatTimestamp(new Date(lastSyncedAt).toISOString()) : "-";

  return (
    <header className="wb-header">
      <div className="wb-header-inner">
        <div className="wb-brand">
          <div className="wb-brand-icon" aria-hidden="true">
            <svg width="18" height="18" viewBox="0 0 20 20" fill="none">
              <rect x="2.5" y="2.5" width="6" height="6" rx="1.5" fill="currentColor" />
              <rect x="11.5" y="2.5" width="6" height="6" rx="1.5" fill="currentColor" opacity="0.6" />
              <rect x="2.5" y="11.5" width="6" height="6" rx="1.5" fill="currentColor" opacity="0.6" />
              <rect x="11.5" y="11.5" width="6" height="6" rx="1.5" fill="#60a5fa" />
            </svg>
          </div>
          <div className="wb-brand-title-group">
            <h1 className="wb-brand-title">Mini-ACP</h1>
            <span className="wb-brand-subtitle">GPU 算力调度工作台</span>
          </div>
        </div>

        <div className="wb-header-actions">
          <span className="wb-sync-meta tabular-nums">同步时间 {syncedText}</span>
          <Button
            icon={<ReloadOutlined />}
            onClick={onRefresh}
            loading={isRefreshing}
            aria-label="立即刷新集群状态"
          >
            刷新
          </Button>
          <Button type="primary" icon={<PlusOutlined />} onClick={onOpenSubmit}>
            新建训练 / 推理任务
          </Button>
        </div>
      </div>
    </header>
  );
}
