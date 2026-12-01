import { keepPreviousData, QueryClient, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  cancelTask,
  completeTask,
  createTask,
  getClusterSummary,
  getTask,
  listNodes,
  listTasks,
} from "../api/client";
import type { CreateTaskRequest, ListTasksParams, Task } from "../api/client";

export function createWorkbenchQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: 1,
        refetchOnWindowFocus: false,
      },
    },
  });
}

export const workbenchKeys = {
  summary: ["cluster", "summary"] as const,
  nodes: ["nodes"] as const,
  tasksAll: ["tasks"] as const,
  tasksList: (params: ListTasksParams) => ["tasks", "list", params] as const,
  taskDetail: (taskId: string) => ["tasks", "detail", taskId] as const,
};

export function useClusterSummary(pollIntervalMs: number | false) {
  return useQuery({
    queryKey: workbenchKeys.summary,
    queryFn: ({ signal }) => getClusterSummary(signal),
    refetchInterval: pollIntervalMs,
  });
}

export function useNodes(pollIntervalMs: number | false) {
  return useQuery({
    queryKey: workbenchKeys.nodes,
    queryFn: ({ signal }) => listNodes(signal),
    refetchInterval: pollIntervalMs,
  });
}

export function useTasks(params: ListTasksParams, pollIntervalMs: number | false) {
  return useQuery({
    queryKey: workbenchKeys.tasksList(params),
    queryFn: ({ signal }) => listTasks(params, signal),
    placeholderData: keepPreviousData,
    refetchInterval: pollIntervalMs,
  });
}

export function useTaskDetail(taskId: string | null, pollIntervalMs: number | false) {
  return useQuery({
    queryKey: workbenchKeys.taskDetail(taskId ?? ""),
    queryFn: ({ signal }) => {
      if (!taskId) {
        throw new Error("Missing taskId");
      }
      return getTask(taskId, signal);
    },
    enabled: taskId !== null && taskId.length > 0,
    refetchInterval: (query) => {
      if (pollIntervalMs === false) {
        return false;
      }
      const status = query.state.data?.status;
      if (status === "COMPLETED" || status === "CANCELED" || status === "FAILED") {
        return false;
      }
      return pollIntervalMs;
    },
  });
}

function useInvalidateWorkbench() {
  const queryClient = useQueryClient();
  return async (taskId?: string) => {
    const tasks: Array<Promise<void>> = [
      queryClient.invalidateQueries({ queryKey: workbenchKeys.summary }),
      queryClient.invalidateQueries({ queryKey: workbenchKeys.nodes }),
      queryClient.invalidateQueries({ queryKey: workbenchKeys.tasksAll }),
    ];
    if (taskId) {
      tasks.push(queryClient.invalidateQueries({ queryKey: workbenchKeys.taskDetail(taskId) }));
    }
    await Promise.all(tasks);
  };
}

export interface CreateTaskVariables {
  req: CreateTaskRequest;
  idempotencyKey: string;
}

export function useCreateTask() {
  const invalidate = useInvalidateWorkbench();
  return useMutation<Task, unknown, CreateTaskVariables>({
    mutationFn: ({ req, idempotencyKey }) => createTask(req, idempotencyKey),
    onSuccess: async (task) => {
      await invalidate(task.task_id);
    },
  });
}

export function useCancelTask() {
  const invalidate = useInvalidateWorkbench();
  return useMutation<Task, unknown, string>({
    mutationFn: (taskId) => cancelTask(taskId),
    onSuccess: async (task) => {
      await invalidate(task.task_id);
    },
  });
}

export function useCompleteTask() {
  const invalidate = useInvalidateWorkbench();
  return useMutation<Task, unknown, string>({
    mutationFn: (taskId) => completeTask(taskId),
    onSuccess: async (task) => {
      await invalidate(task.task_id);
    },
  });
}
