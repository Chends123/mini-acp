package coordinator_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

func intPtr(v int) *int                               { return &v }
func attemptPtr(v domain.AttemptNo) *domain.AttemptNo { return &v }
func priorityPtr(v domain.Priority) *domain.Priority  { return &v }

func mustSyncNode(t *testing.T, coord *coordinator.Coordinator, obs coordinator.NodeObservation) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := coord.SyncNodeFromK8s(ctx, obs); err != nil {
		t.Fatalf("SyncNodeFromK8s(%s): %v", obs.NodeID, err)
	}
}

func TestSubmitTaskValidationIdempotencyAndConcurrency(t *testing.T) {
	coord, pool := newTestCoordinator(t, coordinator.Config{
		FallbackPollInterval: 500 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Validation errors (400) happen before admission.
	badInputs := []coordinator.SubmitParams{
		{Input: domain.RawSubmissionInput{Name: "   ", GPUCount: 1}},
		{Input: domain.RawSubmissionInput{Name: "job", GPUCount: 0}},
		{IdempotencyKey: "   ", Input: domain.RawSubmissionInput{Name: "job", GPUCount: 1}},
		{Input: domain.RawSubmissionInput{Name: "job", GPUCount: 1}, MaxRetries: intPtr(-1)},
		{Input: domain.RawSubmissionInput{Name: "job", GPUCount: 1}, MaxRetries: intPtr(11)},
	}
	for i, params := range badInputs {
		if _, err := coord.SubmitTask(ctx, params); !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatalf("case %d: expected ErrInvalidInput, got %v", i, err)
		}
	}

	// No nodes yet -> inadmissible (422).
	if _, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "too-early", GPUCount: 1},
	}); !errors.Is(err, domain.ErrInadmissible) {
		t.Fatalf("expected ErrInadmissible with no nodes, got %v", err)
	}

	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID:    "node-a",
		Flavor:    "a100",
		GPUModel:  "NVIDIA-A100",
		TotalGPUs: 4,
		K8sState:  domain.NodeReady,
	})

	// Subscribe before submitting to verify <100ms NOTIFY wakeup.
	wakeCtx, wakeCancel := context.WithCancel(ctx)
	defer wakeCancel()
	schedWake, err := coord.SubscribeWake(wakeCtx, coordinator.WakeScheduler)
	if err != nil {
		t.Fatalf("SubscribeWake: %v", err)
	}

	// Submit a 4-GPU task with Idempotency-Key: k1.
	t0 := time.Now()
	res1, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		IdempotencyKey: "k1",
		Input: domain.RawSubmissionInput{
			Name:     "train-4gpu",
			GPUCount: 4,
			Flavor:   "a100",
		},
	})
	if err != nil {
		t.Fatalf("SubmitTask k1: %v", err)
	}
	if !res1.Created {
		t.Fatalf("expected Created=true on first submit")
	}
	if res1.Task.Status != domain.TaskQueued || res1.Task.GPUIndices == nil || len(res1.Task.GPUIndices) != 0 {
		t.Fatalf("unexpected initial task view: %+v", res1.Task)
	}
	if res1.Task.MaxRetries != coordinator.DefaultMaxRetries {
		t.Fatalf("expected default max_retries=%d, got %d", coordinator.DefaultMaxRetries, res1.Task.MaxRetries)
	}

	select {
	case <-schedWake:
		if elapsed := time.Since(t0); elapsed >= 100*time.Millisecond {
			t.Fatalf("SubmitTask wakeup took %s, expected < 100ms", elapsed)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("SubmitTask did not wake scheduler subscriber within 100ms")
	}

	// Shrink node-a to 2 GPUs and mark it DOWN -> new 4-GPU task is inadmissible,
	// but idempotency replay of k1 MUST STILL succeed (200) and mismatch MUST return 409!
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID:    "node-a",
		Flavor:    "a100",
		GPUModel:  "NVIDIA-A100",
		TotalGPUs: 2,
		K8sState:  domain.NodeDown,
	})

	if _, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "fresh-4gpu", GPUCount: 4, Flavor: "a100"},
	}); !errors.Is(err, domain.ErrInadmissible) {
		t.Fatalf("expected ErrInadmissible after shrink, got %v", err)
	}

	replay, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		IdempotencyKey: "k1",
		Input: domain.RawSubmissionInput{
			Name:     "  train-4gpu  ", // trims to identical canonical payload
			GPUCount: 4,
			Flavor:   "a100",
		},
	})
	if err != nil {
		t.Fatalf("idempotent replay failed after capacity shrink: %v", err)
	}
	if replay.Created || replay.Task.TaskID != res1.Task.TaskID {
		t.Fatalf("expected replay Created=false TaskID=%s, got Created=%v TaskID=%s", res1.Task.TaskID, replay.Created, replay.Task.TaskID)
	}

	// Mutated name -> ErrIdempotencyMismatch (409).
	if _, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		IdempotencyKey: "k1",
		Input:          domain.RawSubmissionInput{Name: "train-4gpu-mutated", GPUCount: 4, Flavor: "a100"},
	}); !errors.Is(err, domain.ErrIdempotencyMismatch) {
		t.Fatalf("expected ErrIdempotencyMismatch on mutated name, got %v", err)
	}

	// Mutated gpu_count -> ErrIdempotencyMismatch (409).
	if _, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		IdempotencyKey: "k1",
		Input:          domain.RawSubmissionInput{Name: "train-4gpu", GPUCount: 2, Flavor: "a100"},
	}); !errors.Is(err, domain.ErrIdempotencyMismatch) {
		t.Fatalf("expected ErrIdempotencyMismatch on mutated gpu_count, got %v", err)
	}

	// Restore node-a to 4 GPUs READY and fire 20 concurrent goroutines with identical key "k-race".
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID:    "node-a",
		Flavor:    "a100",
		GPUModel:  "NVIDIA-A100",
		TotalGPUs: 4,
		K8sState:  domain.NodeReady,
	})

	const workers = 20
	results := make([]coordinator.SubmitResult, workers)
	errs := make([]error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = coord.SubmitTask(ctx, coordinator.SubmitParams{
				IdempotencyKey: "k-race",
				Input: domain.RawSubmissionInput{
					Name:     "concurrent-race",
					GPUCount: 2,
					Flavor:   "a100",
				},
			})
		}(i)
	}
	close(start)
	wg.Wait()

	createdCount := 0
	var winnerID domain.TaskID
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d failed: %v", i, errs[i])
		}
		if results[i].Created {
			createdCount++
		}
		if winnerID == "" {
			winnerID = results[i].Task.TaskID
		} else if results[i].Task.TaskID != winnerID {
			t.Fatalf("worker %d saw different task_id %s != %s", i, results[i].Task.TaskID, winnerID)
		}
	}
	if createdCount != 1 {
		t.Fatalf("expected exactly 1 Created=true among %d concurrent submits, got %d", workers, createdCount)
	}

	// Confirm only 1 row exists for k-race.
	var rowCount int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM tasks WHERE idempotency_key = 'k-race'").Scan(&rowCount); err != nil {
		t.Fatalf("count k-race rows: %v", err)
	}
	if rowCount != 1 {
		t.Fatalf("expected 1 DB row for k-race, got %d", rowCount)
	}
}

func TestScheduleCompleteCancelMigrationAndRetries(t *testing.T) {
	coord, pool := newTestCoordinator(t, coordinator.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
	})
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-b", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
	})

	// Submit a task and check CompleteTask conflict while QUEUED.
	sub, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "mig-task", GPUCount: 2, Flavor: "a100"},
	})
	if err != nil {
		t.Fatalf("SubmitTask: %v", err)
	}
	if _, err := coord.CompleteTask(ctx, sub.Task.TaskID, nil); !errors.Is(err, domain.ErrStateConflict) {
		t.Fatalf("expected ErrStateConflict completing QUEUED task, got %v", err)
	}

	// Schedule -> runs on node-a (attempt 1).
	placed, err := coord.RunScheduleOnce(ctx)
	if err != nil || placed != 1 {
		t.Fatalf("RunScheduleOnce: placed=%d err=%v", placed, err)
	}

	// Update K8s phase on attempt 1.
	if err := coord.UpdateAttemptK8sPhase(ctx, sub.Task.TaskID, 1, "Running"); err != nil {
		t.Fatalf("UpdateAttemptK8sPhase: %v", err)
	}

	// Mark node-a DOWN -> task evicts and requeues; schedule again -> lands on node-b (attempt 2).
	if _, err := coord.SetNodeAdminState(ctx, "node-a", domain.NodeDown); err != nil {
		t.Fatalf("SetNodeAdminState node-a DOWN: %v", err)
	}
	placed, err = coord.RunScheduleOnce(ctx)
	if err != nil || placed != 1 {
		t.Fatalf("RunScheduleOnce after migration: placed=%d err=%v", placed, err)
	}

	// Stale fenced CompleteTask for attempt 1 MUST be a safe no-op!
	noopView, err := coord.CompleteTask(ctx, sub.Task.TaskID, attemptPtr(1))
	if err != nil {
		t.Fatalf("stale CompleteTask(attempt=1): %v", err)
	}
	if noopView.Status != domain.TaskRunning || noopView.CurrentAttempt != 2 || noopView.AssignedNodeID == nil || *noopView.AssignedNodeID != "node-b" {
		t.Fatalf("stale fenced CompleteTask mutated task: %+v", noopView)
	}

	// CancelTask frees node-b slots cleanly and is idempotent on replay.
	canceled, err := coord.CancelTask(ctx, sub.Task.TaskID)
	if err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	if canceled.Status != domain.TaskCanceled {
		t.Fatalf("expected CANCELED, got %s", canceled.Status)
	}
	canceledAgain, err := coord.CancelTask(ctx, sub.Task.TaskID)
	if err != nil || canceledAgain.Status != domain.TaskCanceled {
		t.Fatalf("idempotent CancelTask failed: view=%+v err=%v", canceledAgain, err)
	}
	if _, err := coord.CompleteTask(ctx, sub.Task.TaskID, nil); !errors.Is(err, domain.ErrStateConflict) {
		t.Fatalf("expected ErrStateConflict completing CANCELED task, got %v", err)
	}

	// Verify 0 ghost slots allocated on node-b.
	var allocatedSlots int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM gpu_slots WHERE task_id IS NOT NULL").Scan(&allocatedSlots); err != nil {
		t.Fatalf("count allocated slots: %v", err)
	}
	if allocatedSlots != 0 {
		t.Fatalf("expected 0 allocated slots after cancel, got %d", allocatedSlots)
	}

	// Verify max_retries = 0 transitions immediately to FAILED on attempt 1 failure.
	zeroRetry, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input:      domain.RawSubmissionInput{Name: "zero-retry", GPUCount: 1},
		MaxRetries: intPtr(0),
	})
	if err != nil {
		t.Fatalf("SubmitTask zero-retry: %v", err)
	}
	if placed, err := coord.RunScheduleOnce(ctx); err != nil || placed != 1 {
		t.Fatalf("schedule zero-retry: placed=%d err=%v", placed, err)
	}
	if err := coord.FailOrRetryAttempt(ctx, zeroRetry.Task.TaskID, 1, "OOMKilled"); err != nil {
		t.Fatalf("FailOrRetryAttempt zero-retry: %v", err)
	}
	var st, waitReason string
	if err := pool.QueryRow(ctx, "SELECT status, wait_reason FROM tasks WHERE task_id = $1", zeroRetry.Task.TaskID).Scan(&st, &waitReason); err != nil {
		t.Fatalf("query zero-retry status: %v", err)
	}
	if st != string(domain.TaskFailed) || waitReason != "MAX_RETRIES_EXCEEDED" {
		t.Fatalf("max_retries=0 expected FAILED/MAX_RETRIES_EXCEEDED, got %s/%s", st, waitReason)
	}

	// Verify max_retries = 2 allows exactly 2 retries (attempts 1, 2 requeue; attempt 3 -> FAILED).
	twoRetry, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input:      domain.RawSubmissionInput{Name: "two-retry", GPUCount: 1},
		MaxRetries: intPtr(2),
	})
	if err != nil {
		t.Fatalf("SubmitTask two-retry: %v", err)
	}
	for attempt := domain.AttemptNo(1); attempt <= 3; attempt++ {
		if placed, err := coord.RunScheduleOnce(ctx); err != nil || placed != 1 {
			t.Fatalf("attempt %d schedule: placed=%d err=%v", attempt, placed, err)
		}
		if err := coord.FailOrRetryAttempt(ctx, twoRetry.Task.TaskID, attempt, "PodFailed"); err != nil {
			t.Fatalf("attempt %d FailOrRetryAttempt: %v", attempt, err)
		}
		var curStatus string
		if err := pool.QueryRow(ctx, "SELECT status FROM tasks WHERE task_id = $1", twoRetry.Task.TaskID).Scan(&curStatus); err != nil {
			t.Fatalf("query two-retry status: %v", err)
		}
		wantStatus := string(domain.TaskQueued)
		if attempt == 3 {
			wantStatus = string(domain.TaskFailed)
		}
		if curStatus != wantStatus {
			t.Fatalf("after attempt %d failure: expected %s, got %s", attempt, wantStatus, curStatus)
		}
	}

	// Verify CancelTask on terminal FAILED returns ErrStateConflict, and CompleteTask user path is idempotent.
	if _, err := coord.CancelTask(ctx, twoRetry.Task.TaskID); !errors.Is(err, domain.ErrStateConflict) {
		t.Fatalf("expected ErrStateConflict canceling FAILED task, got %v", err)
	}

	okTask, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "ok-complete", GPUCount: 2},
	})
	if err != nil {
		t.Fatalf("SubmitTask ok-complete: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("schedule ok-complete: %v", err)
	}
	comp1, err := coord.CompleteTask(ctx, okTask.Task.TaskID, attemptPtr(1))
	if err != nil || comp1.Status != domain.TaskCompleted || len(comp1.GPUIndices) != 2 {
		t.Fatalf("fenced CompleteTask failed: view=%+v err=%v", comp1, err)
	}
	// User HTTP replay on already COMPLETED returns 200 idempotently.
	comp2, err := coord.CompleteTask(ctx, okTask.Task.TaskID, nil)
	if err != nil || comp2.Status != domain.TaskCompleted {
		t.Fatalf("idempotent CompleteTask failed: view=%+v err=%v", comp2, err)
	}
	if _, err := coord.CancelTask(ctx, okTask.Task.TaskID); !errors.Is(err, domain.ErrStateConflict) {
		t.Fatalf("expected ErrStateConflict canceling COMPLETED task, got %v", err)
	}
}

func TestSyncNodeCapacityShrinkFlavorChangeRVAndAdminState(t *testing.T) {
	coord, pool := newTestCoordinator(t, coordinator.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Register node-a with RV=10, 4 GPUs.
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady, ResourceVersion: 10,
	})

	// Stale RV=9 and duplicate RV=10 must be ignored.
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "stale", GPUModel: "A100", TotalGPUs: 1, K8sState: domain.NodeDown, ResourceVersion: 9,
	})
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "dup", GPUModel: "A100", TotalGPUs: 1, K8sState: domain.NodeDown, ResourceVersion: 10,
	})
	var flavor string
	var totalGPUs int
	if err := pool.QueryRow(ctx, "SELECT flavor, total_gpus FROM nodes WHERE node_id = 'node-a'").Scan(&flavor, &totalGPUs); err != nil {
		t.Fatalf("query node-a: %v", err)
	}
	if flavor != "a100" || totalGPUs != 4 {
		t.Fatalf("stale/duplicate RV overwrote node-a: flavor=%q totalGPUs=%d", flavor, totalGPUs)
	}

	// Place three tasks: t1 (1 GPU -> slot 0), t2 (2 GPUs -> slots 1,2), t3 (1 GPU -> slot 3).
	t1, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "t1", GPUCount: 1}})
	if err != nil {
		t.Fatalf("submit t1: %v", err)
	}
	t2, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "t2", GPUCount: 2}})
	if err != nil {
		t.Fatalf("submit t2: %v", err)
	}
	t3, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "t3", GPUCount: 1}})
	if err != nil {
		t.Fatalf("submit t3: %v", err)
	}
	if placed, err := coord.RunScheduleOnce(ctx); err != nil || placed != 3 {
		t.Fatalf("schedule 3 tasks: placed=%d err=%v", placed, err)
	}

	// Shrink node-a to 2 GPUs (RV=11):
	// t1 on slot 0 stays RUNNING; t2 (slots 1,2) and t3 (slot 3) are evicted cleanly
	// and ALL of t2's slots (including slot 1!) are freed; slots 2 and 3 are deleted.
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 2, K8sState: domain.NodeReady, ResourceVersion: 11,
	})

	var s1, s2, s3 string
	if err := pool.QueryRow(ctx, "SELECT status FROM tasks WHERE task_id = $1", t1.Task.TaskID).Scan(&s1); err != nil {
		t.Fatalf("query t1: %v", err)
	}
	if err := pool.QueryRow(ctx, "SELECT status FROM tasks WHERE task_id = $1", t2.Task.TaskID).Scan(&s2); err != nil {
		t.Fatalf("query t2: %v", err)
	}
	if err := pool.QueryRow(ctx, "SELECT status FROM tasks WHERE task_id = $1", t3.Task.TaskID).Scan(&s3); err != nil {
		t.Fatalf("query t3: %v", err)
	}
	if s1 != string(domain.TaskRunning) || s2 != string(domain.TaskQueued) || s3 != string(domain.TaskQueued) {
		t.Fatalf("unexpected statuses after shrink: t1=%s t2=%s t3=%s", s1, s2, s3)
	}

	var slotCount, allocCount int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*), COUNT(*) FILTER (WHERE task_id IS NOT NULL) FROM gpu_slots WHERE node_id = 'node-a'").Scan(&slotCount, &allocCount); err != nil {
		t.Fatalf("query slots: %v", err)
	}
	if slotCount != 2 || allocCount != 1 {
		t.Fatalf("expected slotCount=2 allocCount=1, got %d/%d", slotCount, allocCount)
	}

	// Create a drain reservation on node-a (for t2 needing 2 GPUs while t1 holds slot 0),
	// then change node-a's flavor to h100 and verify incompatible reservation is cleared.
	// First submit a flavor-pinned 2-GPU task at High priority so it grabs reservation on node-a.
	tPin, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "t-pin", GPUCount: 2, Flavor: "a100", Priority: priorityPtr(domain.PriorityHigh)},
	})
	if err != nil {
		t.Fatalf("submit t-pin: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("RunScheduleOnce for reservation: %v", err)
	}
	var resTaskID domain.TaskID
	if err := pool.QueryRow(ctx, "SELECT task_id FROM node_reservations WHERE node_id = 'node-a'").Scan(&resTaskID); err != nil {
		t.Fatalf("expected reservation on node-a: %v", err)
	}
	if resTaskID != tPin.Task.TaskID {
		t.Fatalf("expected reservation for %s, got %s", tPin.Task.TaskID, resTaskID)
	}

	// Change node-a flavor to h100 (RV=12) -> reservation for a100-pinned tPin must be deleted immediately.
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "h100", GPUModel: "H100", TotalGPUs: 2, K8sState: domain.NodeReady, ResourceVersion: 12,
	})
	var resCount int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM node_reservations WHERE node_id = 'node-a'").Scan(&resCount); err != nil {
		t.Fatalf("count reservations: %v", err)
	}
	if resCount != 0 {
		t.Fatalf("expected incompatible reservation cleared after flavor change, got %d", resCount)
	}

	// Test SetNodeAdminState transitions: CORDONED -> DOWN (increments epoch, evicts t1 & t3) -> READY.
	// Note: during the RunScheduleOnce above, requeued 1-GPU t3 legitimately filled slot 1 before node-a was reserved.
	nvCordoned, err := coord.SetNodeAdminState(ctx, "node-a", domain.NodeCordoned)
	if err != nil || nvCordoned.State != domain.NodeCordoned || nvCordoned.AdminState == nil || *nvCordoned.AdminState != domain.NodeCordoned {
		t.Fatalf("SetNodeAdminState CORDONED failed: %+v err=%v", nvCordoned, err)
	}
	if nvCordoned.AllocatedGPUs != 2 || nvCordoned.FreeGPUs != 0 {
		t.Fatalf("cordoning must preserve running tasks t1 and t3: %+v", nvCordoned)
	}

	nvDown, err := coord.SetNodeAdminState(ctx, "node-a", domain.NodeDown)
	if err != nil || nvDown.State != domain.NodeDown || nvDown.NodeEpoch != 2 || nvDown.AllocatedGPUs != 0 {
		t.Fatalf("SetNodeAdminState DOWN failed: %+v err=%v", nvDown, err)
	}

	nvReady, err := coord.SetNodeAdminState(ctx, "node-a", domain.NodeReady)
	if err != nil || nvReady.State != domain.NodeReady || nvReady.AdminState != nil {
		t.Fatalf("SetNodeAdminState READY failed: %+v err=%v", nvReady, err)
	}

	if _, err := coord.SetNodeAdminState(ctx, "missing-node", domain.NodeDown); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing node, got %v", err)
	}
	if _, err := coord.SetNodeAdminState(ctx, "node-a", domain.NodeState("BOGUS")); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for invalid state, got %v", err)
	}
}
