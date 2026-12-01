import { useCallback, useMemo, useState } from "react";
import { QueryClientProvider } from "@tanstack/react-query";
import type { QueryClient } from "@tanstack/react-query";
import { Alert, App as AntApp, Button, ConfigProvider } from "antd";
import zhCN from "antd/locale/zh_CN";
import type { ListTasksParams, Task } from "./api/client";
import { AttemptDrawer } from "./components/AttemptDrawer";
import { ClusterKPIBar } from "./components/ClusterKPIBar";
import { NodeSlotGrid } from "./components/NodeSlotGrid";
import { SubmitTaskDrawer } from "./components/SubmitTaskDrawer";
import { TaskTable } from "./components/TaskTable";
import type { PendingTaskAction } from "./components/TaskTable";
import { WorkbenchHeader } from "./components/WorkbenchHeader";
import {
  createWorkbenchQueryClient,
  useCancelTask,
  useClusterSummary,
  useCompleteTask,
  useNodes,
  useTasks,
} from "./hooks/useWorkbenchData";
import { describeApiError } from "./utils/formatters";
import "./styles/tokens.css";
import "./styles/workbench.css";

const defaultQueryClient = createWorkbenchQueryClient();

export interface WorkbenchProps {
  pollIntervalMs?: number | false;
}

function WorkbenchView({ pollIntervalMs = 2000 }: WorkbenchProps) {
  const { message } = AntApp.useApp();

  const [submitOpen, setSubmitOpen] = useState(false);
  const [selectedTaskId, setSelectedTaskId] = useState<string | null>(null);
  const [taskParams, setTaskParams] = useState<ListTasksParams>({
    limit: 20,
    offset: 0,
  });
  const [pendingAction, setPendingAction] = useState<PendingTaskAction | null>(null);
  const [actionError, setActionError] = useState<{ title: string; description: string } | null>(
    null,
  );

  const summaryQuery = useClusterSummary(pollIntervalMs);
  const nodesQuery = useNodes(pollIntervalMs);
  const tasksQuery = useTasks(taskParams, pollIntervalMs);

  const cancelTaskMutation = useCancelTask();
  const completeTaskMutation = useCompleteTask();

  const nodes = useMemo(() => nodesQuery.data?.items ?? [], [nodesQuery.data]);
  const tasks = useMemo(() => tasksQuery.data?.items ?? [], [tasksQuery.data]);
  const totalTasks = tasksQuery.data?.total ?? 0;

  const lastSyncedAt = useMemo(() => {
    const timestamps = [
      summaryQuery.dataUpdatedAt,
      nodesQuery.dataUpdatedAt,
      tasksQuery.dataUpdatedAt,
    ].filter((t) => t > 0);
    return timestamps.length > 0 ? Math.max(...timestamps) : null;
  }, [summaryQuery.dataUpdatedAt, nodesQuery.dataUpdatedAt, tasksQuery.dataUpdatedAt]);

  const isRefreshing =
    summaryQuery.isFetching || nodesQuery.isFetching || tasksQuery.isFetching;

  const handleRefreshAll = useCallback(() => {
    void Promise.all([summaryQuery.refetch(), nodesQuery.refetch(), tasksQuery.refetch()]);
  }, [summaryQuery, nodesQuery, tasksQuery]);

  const handleCancelTask = useCallback(
    async (task: Task) => {
      setActionError(null);
      setPendingAction({ taskId: task.task_id, action: "cancel" });
      try {
        await cancelTaskMutation.mutateAsync(task.task_id);
        message.success(`已取消任务 ${task.name}`);
      } catch (err) {
        const info = describeApiError(err);
        setActionError({ title: info.title, description: info.description });
      } finally {
        setPendingAction(null);
      }
    },
    [cancelTaskMutation, message],
  );

  const handleCompleteTask = useCallback(
    async (task: Task) => {
      setActionError(null);
      setPendingAction({ taskId: task.task_id, action: "complete" });
      try {
        await completeTaskMutation.mutateAsync(task.task_id);
        message.success(`已提前完成任务 ${task.name}`);
      } catch (err) {
        const info = describeApiError(err);
        setActionError({ title: info.title, description: info.description });
      } finally {
        setPendingAction(null);
      }
    },
    [completeTaskMutation, message],
  );

  const handleTaskCreated = useCallback(
    (task: Task) => {
      setActionError(null);
      message.success(`任务 ${task.name} 已提交进入调度流程`);
    },
    [message],
  );

  const loadError = summaryQuery.error ?? nodesQuery.error ?? tasksQuery.error;
  const describedLoadError = loadError ? describeApiError(loadError) : null;

  return (
    <div className="wb-shell">
      <WorkbenchHeader
        lastSyncedAt={lastSyncedAt}
        isRefreshing={isRefreshing}
        onRefresh={handleRefreshAll}
        onOpenSubmit={() => setSubmitOpen(true)}
      />

      <main className="wb-main">
        {describedLoadError ? (
          <Alert
            type="error"
            showIcon
            message={describedLoadError.title}
            description={describedLoadError.description}
            action={
              <Button size="small" onClick={handleRefreshAll}>
                重新加载
              </Button>
            }
          />
        ) : null}

        {actionError ? (
          <Alert
            type="error"
            showIcon
            closable
            onClose={() => setActionError(null)}
            message={actionError.title}
            description={actionError.description}
          />
        ) : null}

        <ClusterKPIBar summary={summaryQuery.data} isLoading={summaryQuery.isLoading} />

        <NodeSlotGrid
          nodes={nodes}
          isLoading={nodesQuery.isLoading}
          onSelectTask={(taskId) => setSelectedTaskId(taskId)}
        />

        <TaskTable
          tasks={tasks}
          total={totalTasks}
          nodes={nodes}
          params={taskParams}
          isLoading={tasksQuery.isLoading}
          pendingAction={pendingAction}
          onParamsChange={setTaskParams}
          onSelectTask={(taskId) => setSelectedTaskId(taskId)}
          onCancelTask={handleCancelTask}
          onCompleteTask={handleCompleteTask}
        />
      </main>

      <SubmitTaskDrawer
        open={submitOpen}
        nodes={nodes}
        onClose={() => setSubmitOpen(false)}
        onCreated={handleTaskCreated}
      />

      <AttemptDrawer
        taskId={selectedTaskId}
        pollIntervalMs={pollIntervalMs}
        pendingAction={pendingAction}
        onClose={() => setSelectedTaskId(null)}
        onCancelTask={handleCancelTask}
        onCompleteTask={handleCompleteTask}
      />
    </div>
  );
}

export interface WorkbenchAppProps extends WorkbenchProps {
  queryClient?: QueryClient;
}

export function WorkbenchApp({
  queryClient = defaultQueryClient,
  pollIntervalMs = 2000,
}: WorkbenchAppProps) {
  return (
    <ConfigProvider
      locale={zhCN}
      button={{ autoInsertSpace: false }}
      theme={{
        token: {
          colorPrimary: "#1d4ed8",
          colorInfo: "#1d4ed8",
          colorSuccess: "#047857",
          colorWarning: "#b45309",
          colorError: "#be123c",
          colorTextBase: "#0f172a",
          colorBgLayout: "#f4f6f9",
          borderRadius: 6,
          fontFamily:
            '"Inter", "PingFang SC", "Hiragino Sans GB", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif',
        },
      }}
    >
      <AntApp>
        <QueryClientProvider client={queryClient}>
          <WorkbenchView pollIntervalMs={pollIntervalMs} />
        </QueryClientProvider>
      </AntApp>
    </ConfigProvider>
  );
}

export default WorkbenchApp;
