package coordinator_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

func TestReadViewsAndJSONShapes(t *testing.T) {
	coord, _ := newTestCoordinator(t, coordinator.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Empty cluster views must return empty non-nil slices and zeroed summary.
	emptyNodes, err := coord.ListNodes(ctx)
	if err != nil || emptyNodes == nil || len(emptyNodes) != 0 {
		t.Fatalf("empty ListNodes: nodes=%#v err=%v", emptyNodes, err)
	}
	emptyTasks, err := coord.ListTasks(ctx, coordinator.ListTasksFilter{})
	if err != nil || emptyTasks.Items == nil || len(emptyTasks.Items) != 0 || emptyTasks.Total != 0 {
		t.Fatalf("empty ListTasks: list=%#v err=%v", emptyTasks, err)
	}
	emptyRunning, err := coord.ListRunningAttempts(ctx)
	if err != nil || emptyRunning == nil || len(emptyRunning) != 0 {
		t.Fatalf("empty ListRunningAttempts: running=%#v err=%v", emptyRunning, err)
	}
	emptySummary, err := coord.GetClusterSummary(ctx)
	if err != nil || emptySummary != (coordinator.ClusterSummaryView{}) {
		t.Fatalf("empty GetClusterSummary: summary=%+v err=%v", emptySummary, err)
	}

	// Register 3 nodes: node-a (READY, a100, 4), node-b (CORDONED, a100, 2), node-c (DOWN, h100, 8).
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
	})
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-b", Flavor: "a100", GPUModel: "A100", TotalGPUs: 2, K8sState: domain.NodeReady,
	})
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-c", Flavor: "h100", GPUModel: "H100", TotalGPUs: 8, K8sState: domain.NodeDown,
	})
	if _, err := coord.SetNodeAdminState(ctx, "node-b", domain.NodeCordoned); err != nil {
		t.Fatalf("cordon node-b: %v", err)
	}

	// Submit tasks covering all statuses:
	// tRun: RUNNING (2 GPUs on node-a)
	// tQueued: QUEUED (4 GPUs on node-a -> reserves node-a!)
	// tDone: COMPLETED (2 GPUs on node-a, completed before tQueued)
	// tCancel: CANCELED
	// tFail: FAILED (max_retries=0)
	tDone, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "alpha_done", GPUCount: 2, Flavor: "a100", RunDurationSec: intPtr(45)},
	})
	if err != nil {
		t.Fatalf("submit tDone: %v", err)
	}
	tFail, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input:      domain.RawSubmissionInput{Name: "beta_fail", GPUCount: 1, Flavor: "a100"},
		MaxRetries: intPtr(0),
	})
	if err != nil {
		t.Fatalf("submit tFail: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("schedule tDone+tFail: %v", err)
	}
	if _, err := coord.CompleteTask(ctx, tDone.Task.TaskID, attemptPtr(1)); err != nil {
		t.Fatalf("complete tDone: %v", err)
	}
	if err := coord.FailOrRetryAttempt(ctx, tFail.Task.TaskID, 1, "boom"); err != nil {
		t.Fatalf("fail tFail: %v", err)
	}

	tCancel, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "gamma_cancel", GPUCount: 1, Flavor: "h100"},
	})
	if err != nil {
		t.Fatalf("submit tCancel: %v", err)
	}
	if _, err := coord.CancelTask(ctx, tCancel.Task.TaskID); err != nil {
		t.Fatalf("cancel tCancel: %v", err)
	}

	tRun, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "delta_100%_run", GPUCount: 2, Flavor: "a100", RunDurationSec: intPtr(90)},
	})
	if err != nil {
		t.Fatalf("submit tRun: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("schedule tRun: %v", err)
	}
	if err := coord.UpdateAttemptK8sPhase(ctx, tRun.Task.TaskID, 1, "Running"); err != nil {
		t.Fatalf("UpdateAttemptK8sPhase: %v", err)
	}

	tQueued, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "epsilon_wait", GPUCount: 4, Flavor: "a100"},
	})
	if err != nil {
		t.Fatalf("submit tQueued: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("schedule tQueued (reserve node-a): %v", err)
	}

	// GetTask checks + JSON encoding checks (non-nil gpu_indices & attempts).
	if _, err := coord.GetTask(ctx, domain.TaskID("bad")); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for bad taskID, got %v", err)
	}
	if _, err := coord.GetTask(ctx, domain.NewTaskID()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing taskID, got %v", err)
	}

	detailRun, err := coord.GetTask(ctx, tRun.Task.TaskID)
	if err != nil {
		t.Fatalf("GetTask(tRun): %v", err)
	}
	if detailRun.Status != domain.TaskRunning || len(detailRun.GPUIndices) != 2 || len(detailRun.Attempts) != 1 {
		t.Fatalf("unexpected detailRun: %+v", detailRun)
	}
	if detailRun.Attempts[0].K8sPhase != "Running" || detailRun.Attempts[0].AttemptNo != 1 {
		t.Fatalf("unexpected attempt view: %+v", detailRun.Attempts[0])
	}

	detailQueued, err := coord.GetTask(ctx, tQueued.Task.TaskID)
	if err != nil {
		t.Fatalf("GetTask(tQueued): %v", err)
	}
	if detailQueued.GPUIndices == nil || detailQueued.Attempts == nil || len(detailQueued.Attempts) != 0 {
		t.Fatalf("expected non-nil empty slices on queued task detail: %+v", detailQueued)
	}
	rawJSON, err := json.Marshal(detailQueued)
	if err != nil {
		t.Fatalf("marshal TaskDetailView: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(rawJSON, &parsed); err != nil {
		t.Fatalf("unmarshal TaskDetailView: %v", err)
	}
	if _, ok := parsed["gpu_indices"].([]any); !ok {
		t.Fatalf("gpu_indices did not marshal as JSON array: %s", string(rawJSON))
	}
	if _, ok := parsed["attempts"].([]any); !ok {
		t.Fatalf("attempts did not marshal as JSON array: %s", string(rawJSON))
	}

	// ListTasks filtering, LIKE-escaping (% and _), UUID search, pagination, validation.
	badStatus := domain.TaskStatus("INVALID")
	if _, err := coord.ListTasks(ctx, coordinator.ListTasksFilter{Status: &badStatus}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for invalid status filter, got %v", err)
	}
	if _, err := coord.ListTasks(ctx, coordinator.ListTasksFilter{Limit: 201}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for limit > 200, got %v", err)
	}
	if _, err := coord.ListTasks(ctx, coordinator.ListTasksFilter{Offset: -1}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for negative offset, got %v", err)
	}

	allTasks, err := coord.ListTasks(ctx, coordinator.ListTasksFilter{Limit: 2, Offset: 1})
	if err != nil {
		t.Fatalf("ListTasks paginated: %v", err)
	}
	if allTasks.Total != 5 || len(allTasks.Items) != 2 {
		t.Fatalf("expected total=5 len=2, got total=%d len=%d", allTasks.Total, len(allTasks.Items))
	}

	runningStatus := domain.TaskRunning
	onlyRun, err := coord.ListTasks(ctx, coordinator.ListTasksFilter{Status: &runningStatus, Flavor: "a100", Query: "100%"})
	if err != nil {
		t.Fatalf("ListTasks filtered with %% literal: %v", err)
	}
	if onlyRun.Total != 1 || len(onlyRun.Items) != 1 || onlyRun.Items[0].TaskID != tRun.Task.TaskID {
		t.Fatalf("unexpected filtered running tasks: %+v", onlyRun)
	}

	byID, err := coord.ListTasks(ctx, coordinator.ListTasksFilter{Query: string(tQueued.Task.TaskID)[:8]})
	if err != nil || byID.Total != 1 || byID.Items[0].TaskID != tQueued.Task.TaskID {
		t.Fatalf("ListTasks query by UUID substring failed: %+v err=%v", byID, err)
	}

	// ListNodes checks: ordered node_id ASC, slot task_name joined, reserved_for_task_id populated.
	nodes, err := coord.ListNodes(ctx)
	if err != nil || len(nodes) != 3 {
		t.Fatalf("ListNodes: len=%d err=%v", len(nodes), err)
	}
	if nodes[0].NodeID != "node-a" || nodes[1].NodeID != "node-b" || nodes[2].NodeID != "node-c" {
		t.Fatalf("nodes not sorted by node_id ASC: %+v", nodes)
	}
	if nodes[0].AllocatedGPUs != 2 || nodes[0].FreeGPUs != 2 || nodes[0].ReservedForTaskID == nil || *nodes[0].ReservedForTaskID != tQueued.Task.TaskID {
		t.Fatalf("unexpected node-a view: %+v", nodes[0])
	}
	if len(nodes[0].Slots) != 4 || nodes[0].Slots[0].TaskName == nil || *nodes[0].Slots[0].TaskName != "delta_100%_run" {
		t.Fatalf("unexpected node-a slots: %+v", nodes[0].Slots)
	}

	// ListRunningAttempts checks.
	runningAttempts, err := coord.ListRunningAttempts(ctx)
	if err != nil || len(runningAttempts) != 1 {
		t.Fatalf("ListRunningAttempts: %+v err=%v", runningAttempts, err)
	}
	ra := runningAttempts[0]
	if ra.TaskID != tRun.Task.TaskID || ra.AttemptNo != 1 || ra.NodeID != "node-a" || ra.GPUCount != 2 || ra.RunDurationSec != 90 || ra.K8sPhase != "Running" {
		t.Fatalf("unexpected RunningAttemptRecord: %+v", ra)
	}

	// GetClusterSummary checks all 14 fields.
	summary, err := coord.GetClusterSummary(ctx)
	if err != nil {
		t.Fatalf("GetClusterSummary: %v", err)
	}
	wantSummary := coordinator.ClusterSummaryView{
		TotalNodes:           3,
		ReadyNodes:           1,
		CordonedNodes:        1,
		DownNodes:            1,
		TotalGPUs:            14,
		AllocatedGPUs:        2,
		FreeGPUs:             12,
		MaxReadyNodeFreeGPUs: 2,
		MaxSingleNodeGPUs:    8,
		QueuedTasks:          1,
		RunningTasks:         1,
		CompletedTasks:       1,
		CanceledTasks:        1,
		FailedTasks:          1,
	}
	if summary != wantSummary {
		t.Fatalf("ClusterSummary mismatch:\ngot:  %+v\nwant: %+v", summary, wantSummary)
	}

	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants failed on valid cluster state: %v", err)
	}
}

func TestAssertInvariantsDetectsCorruptions(t *testing.T) {
	cases := []struct {
		name    string
		corrupt func(t *testing.T, ctx context.Context, coord *coordinator.Coordinator, runTaskID domain.TaskID, execSQL func(string, ...any))
	}{
		{
			name: "missing gpu_slot row",
			corrupt: func(t *testing.T, _ context.Context, _ *coordinator.Coordinator, _ domain.TaskID, execSQL func(string, ...any)) {
				execSQL("DELETE FROM gpu_slots WHERE node_id = 'node-b' AND slot_index = 1")
			},
		},
		{
			name: "split-node allocation",
			corrupt: func(t *testing.T, _ context.Context, _ *coordinator.Coordinator, runTaskID domain.TaskID, execSQL func(string, ...any)) {
				// runner is binpacked onto node-b (slots 0,1); move slot 1 onto node-a slot 0 so count=2 stays split across nodes.
				execSQL("UPDATE gpu_slots SET task_id = NULL, attempt_no = NULL WHERE node_id = 'node-b' AND slot_index = 1")
				execSQL("UPDATE gpu_slots SET task_id = $1, attempt_no = 1 WHERE node_id = 'node-a' AND slot_index = 0", runTaskID)
			},
		},
		{
			name: "down node with allocated slot",
			corrupt: func(t *testing.T, _ context.Context, _ *coordinator.Coordinator, _ domain.TaskID, execSQL func(string, ...any)) {
				// runner holds slots on node-b; directly force node-b DOWN in SQL.
				execSQL("UPDATE nodes SET k8s_state = 'DOWN', state = 'DOWN' WHERE node_id = 'node-b'")
			},
		},
		{
			name: "effective state mismatch",
			corrupt: func(t *testing.T, _ context.Context, _ *coordinator.Coordinator, _ domain.TaskID, execSQL func(string, ...any)) {
				execSQL("UPDATE nodes SET admin_state = 'CORDONED', state = 'READY' WHERE node_id = 'node-b'")
			},
		},
		{
			name: "reservation on non-ready node",
			corrupt: func(t *testing.T, ctx context.Context, coord *coordinator.Coordinator, _ domain.TaskID, execSQL func(string, ...any)) {
				q, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "q", GPUCount: 1}})
				if err != nil {
					t.Fatalf("submit q: %v", err)
				}
				execSQL("UPDATE nodes SET k8s_state = 'CORDONED', state = 'CORDONED' WHERE node_id = 'node-b'")
				execSQL("INSERT INTO node_reservations (node_id, task_id) VALUES ('node-b', $1)", q.Task.TaskID)
			},
		},
		{
			name: "ghost running attempt on non-running task",
			corrupt: func(t *testing.T, _ context.Context, _ *coordinator.Coordinator, runTaskID domain.TaskID, execSQL func(string, ...any)) {
				execSQL("UPDATE tasks SET status = 'COMPLETED' WHERE task_id = $1", runTaskID)
				execSQL("UPDATE gpu_slots SET task_id = NULL, attempt_no = NULL WHERE task_id = $1", runTaskID)
			},
		},
		{
			name: "tier reservation cap exceeded",
			corrupt: func(t *testing.T, ctx context.Context, coord *coordinator.Coordinator, _ domain.TaskID, execSQL func(string, ...any)) {
				mustSyncNode(t, coord, coordinator.NodeObservation{
					NodeID: "node-c", Flavor: "a100", GPUModel: "A100", TotalGPUs: 2, K8sState: domain.NodeReady,
				})
				q1, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "q1", GPUCount: 2, Flavor: "a100"}})
				if err != nil {
					t.Fatalf("submit q1: %v", err)
				}
				q2, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "q2", GPUCount: 2, Flavor: "a100"}})
				if err != nil {
					t.Fatalf("submit q2: %v", err)
				}
				execSQL("INSERT INTO node_reservations (node_id, task_id) VALUES ('node-b', $1), ('node-c', $2)", q1.Task.TaskID, q2.Task.TaskID)
			},
		},
		{
			name: "running attempt node_epoch mismatch",
			corrupt: func(t *testing.T, _ context.Context, _ *coordinator.Coordinator, runTaskID domain.TaskID, execSQL func(string, ...any)) {
				execSQL("UPDATE nodes SET node_epoch = 5 WHERE node_id = 'node-b'")
			},
		},
		{
			name: "orphan terminal attempt after task deletion",
			corrupt: func(t *testing.T, ctx context.Context, coord *coordinator.Coordinator, runTaskID domain.TaskID, execSQL func(string, ...any)) {
				if _, err := coord.CompleteTask(ctx, runTaskID, nil); err != nil {
					t.Fatalf("CompleteTask: %v", err)
				}
				execSQL("DELETE FROM tasks WHERE task_id = $1", runTaskID)
			},
		},
		{
			name: "terminal task with dangling assigned_node_id",
			corrupt: func(t *testing.T, ctx context.Context, coord *coordinator.Coordinator, runTaskID domain.TaskID, execSQL func(string, ...any)) {
				if _, err := coord.CompleteTask(ctx, runTaskID, nil); err != nil {
					t.Fatalf("CompleteTask: %v", err)
				}
				execSQL("UPDATE tasks SET assigned_node_id = 'ghost-node' WHERE task_id = $1", runTaskID)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coord, pool := newTestCoordinator(t, coordinator.Config{})
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			mustSyncNode(t, coord, coordinator.NodeObservation{
				NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
			})
			mustSyncNode(t, coord, coordinator.NodeObservation{
				NodeID: "node-b", Flavor: "a100", GPUModel: "A100", TotalGPUs: 2, K8sState: domain.NodeReady,
			})
			sub, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
				Input: domain.RawSubmissionInput{Name: "runner", GPUCount: 2, Flavor: "a100"},
			})
			if err != nil {
				t.Fatalf("submit runner: %v", err)
			}
			if _, err := coord.RunScheduleOnce(ctx); err != nil {
				t.Fatalf("RunScheduleOnce: %v", err)
			}
			if err := coord.AssertInvariants(ctx); err != nil {
				t.Fatalf("baseline AssertInvariants failed: %v", err)
			}

			execSQL := func(q string, args ...any) {
				t.Helper()
				if _, err := pool.Exec(ctx, q, args...); err != nil {
					t.Fatalf("corrupt SQL %q failed: %v", q, err)
				}
			}
			tc.corrupt(t, ctx, coord, sub.Task.TaskID, execSQL)

			if err := coord.AssertInvariants(ctx); err == nil {
				t.Fatalf("AssertInvariants failed to detect corruption %q", tc.name)
			}
		})
	}
}

func TestAdversarialCoordinatorRegressions(t *testing.T) {
	coord, pool := newTestCoordinator(t, coordinator.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. RV=0 cannot overwrite a node that already holds a positive Kubernetes ResourceVersion.
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-rv", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady, ResourceVersion: 500,
	})
	sub, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "mesh alpha beta", GPUCount: 2, Flavor: "a100"},
	})
	if err != nil {
		t.Fatalf("submit mesh alpha beta: %v", err)
	}
	if _, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "alpha", GPUCount: 2, Flavor: "a100"},
	}); err != nil {
		t.Fatalf("submit alpha: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("RunScheduleOnce: %v", err)
	}

	// Send RV=0 DOWN after RV=500 -> must be fenced as non-advancing!
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-rv", Flavor: "a100", GPUModel: "A100", TotalGPUs: 0, K8sState: domain.NodeDown, ResourceVersion: 0,
	})
	detail, err := coord.GetTask(ctx, sub.Task.TaskID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if detail.Status != domain.TaskRunning {
		t.Fatalf("RV=0 bypassed last_k8s_rv=500 fence and evicted task to %s", detail.Status)
	}
	if detail.StartedAt == nil || detail.StartedAt.Before(detail.CreatedAt) {
		t.Fatalf("invalid started_at=%v vs created_at=%v", detail.StartedAt, detail.CreatedAt)
	}

	// 2. Literal substring query " alpha " matches "mesh alpha beta" and NOT "alpha".
	filtered, err := coord.ListTasks(ctx, coordinator.ListTasksFilter{Query: " alpha "})
	if err != nil {
		t.Fatalf("ListTasks literal space query: %v", err)
	}
	if filtered.Total != 1 || len(filtered.Items) != 1 || filtered.Items[0].Name != "mesh alpha beta" {
		t.Fatalf("expected literal ' alpha ' to match only 'mesh alpha beta', got %+v", filtered)
	}

	// 3. Concurrent Migrate during active scheduling & task submission causes zero 40P01 deadlocks.
	errCh := make(chan error, 8)
	for range 4 {
		go func() {
			for range 15 {
				if mErr := coordinator.Migrate(ctx, pool); mErr != nil {
					errCh <- mErr
					return
				}
			}
			errCh <- nil
		}()
		go func() {
			for range 15 {
				if _, sErr := coord.SubmitTask(ctx, coordinator.SubmitParams{
					Input: domain.RawSubmissionInput{Name: "mig-race", GPUCount: 1, Flavor: "a100"},
				}); sErr != nil {
					errCh <- sErr
					return
				}
				if _, rErr := coord.RunScheduleOnce(ctx); rErr != nil {
					errCh <- rErr
					return
				}
			}
			errCh <- nil
		}()
	}
	for range 8 {
		if gErr := <-errCh; gErr != nil {
			t.Fatalf("concurrent Migrate/Schedule race failed: %v", gErr)
		}
	}
	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants after Migrate race failed: %v", err)
	}
}
