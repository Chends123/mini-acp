package coordinator_test

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"math/rand"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

func isPostgresDeadlock(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

func TestConcurrencyChaos50GoroutinesZeroDeadlocksAndInvariants(t *testing.T) {
	pool := newIsolatedPool(t, 32)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	coord, err := coordinator.New(ctx, pool, coordinator.Config{
		LockTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("coordinator.New: %v", err)
	}

	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
	})
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-b", Flavor: "a100", GPUModel: "A100", TotalGPUs: 2, K8sState: domain.NodeReady,
	})

	var (
		mu          sync.RWMutex
		knownTasks  []domain.TaskID
		deadlocks   atomic.Int64
		unexpected  atomic.Int64
		invChecks   atomic.Int64
		firstErrMu  sync.Mutex
		firstErrStr string
	)

	recordTask := func(id domain.TaskID) {
		mu.Lock()
		knownTasks = append(knownTasks, id)
		mu.Unlock()
	}
	pickTask := func(rng *rand.Rand) (domain.TaskID, bool) {
		mu.RLock()
		defer mu.RUnlock()
		if len(knownTasks) == 0 {
			return "", false
		}
		return knownTasks[rng.Intn(len(knownTasks))], true
	}
	recordErr := func(op string, err error) {
		if err == nil {
			return
		}
		if isPostgresDeadlock(err) {
			deadlocks.Add(1)
		}
		unexpected.Add(1)
		firstErrMu.Lock()
		if firstErrStr == "" {
			firstErrStr = fmt.Sprintf("%s: %v", op, err)
		}
		firstErrMu.Unlock()
	}

	// Spawn 50 concurrent goroutines across submitters, schedulers, completers, cancelers,
	// fail/retry workers, node state flippers, and continuous invariant/read checkers.
	const totalWorkers = 50
	var wg sync.WaitGroup
	start := make(chan struct{})

	for w := 0; w < totalWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(1000 + workerID))) //nolint:gosec // deterministic PRNG for chaos test reproducibility.
			<-start

			switch {
			case workerID < 14: // 14 task submitters
				gpuChoices := []domain.GPUCount{1, 1, 2, 4}
				for i := 0; i < 12; i++ {
					gpu := gpuChoices[rng.Intn(len(gpuChoices))]
					prio := domain.Priority(rng.Intn(3))
					res, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
						Input: domain.RawSubmissionInput{
							Name:     fmt.Sprintf("chaos-w%d-t%d", workerID, i),
							GPUCount: gpu,
							Flavor:   "a100",
							Priority: &prio,
						},
						MaxRetries: intPtr(2),
					})
					if err != nil {
						recordErr("SubmitTask", err)
						continue
					}
					recordTask(res.Task.TaskID)
				}

			case workerID < 24: // 10 concurrent scheduler workers
				for i := 0; i < 20; i++ {
					if _, err := coord.RunScheduleOnce(ctx); err != nil {
						recordErr("RunScheduleOnce", err)
					}
					time.Sleep(time.Duration(rng.Intn(4)) * time.Millisecond)
				}

			case workerID < 32: // 8 task completers (mix of user and fenced paths)
				for i := 0; i < 18; i++ {
					if id, ok := pickTask(rng); ok {
						if rng.Intn(2) == 0 {
							_, err := coord.CompleteTask(ctx, id, nil)
							if err != nil && !errors.Is(err, domain.ErrStateConflict) {
								recordErr("CompleteTask(user)", err)
							}
						} else {
							att := domain.AttemptNo(1 + rng.Intn(3))
							if _, err := coord.CompleteTask(ctx, id, &att); err != nil {
								recordErr("CompleteTask(fenced)", err)
							}
						}
					}
					time.Sleep(time.Duration(rng.Intn(3)) * time.Millisecond)
				}

			case workerID < 38: // 6 task cancelers
				for i := 0; i < 16; i++ {
					if id, ok := pickTask(rng); ok {
						_, err := coord.CancelTask(ctx, id)
						if err != nil && !errors.Is(err, domain.ErrStateConflict) {
							recordErr("CancelTask", err)
						}
					}
					time.Sleep(time.Duration(rng.Intn(4)) * time.Millisecond)
				}

			case workerID < 42: // 4 attempt failure/retry & phase reporters
				for i := 0; i < 16; i++ {
					if id, ok := pickTask(rng); ok {
						att := domain.AttemptNo(1 + rng.Intn(3))
						if rng.Intn(2) == 0 {
							if err := coord.UpdateAttemptK8sPhase(ctx, id, att, "Running"); err != nil {
								recordErr("UpdateAttemptK8sPhase", err)
							}
						} else {
							if err := coord.FailOrRetryAttempt(ctx, id, att, "ChaosFail"); err != nil {
								recordErr("FailOrRetryAttempt", err)
							}
						}
					}
					time.Sleep(time.Duration(rng.Intn(4)) * time.Millisecond)
				}

			case workerID < 46: // 4 node state flippers
				nodes := []domain.NodeID{"node-a", "node-b"}
				states := []domain.NodeState{domain.NodeReady, domain.NodeCordoned, domain.NodeDown, domain.NodeReady}
				for i := 0; i < 12; i++ {
					n := nodes[rng.Intn(len(nodes))]
					st := states[rng.Intn(len(states))]
					if rng.Intn(2) == 0 {
						if _, err := coord.SetNodeAdminState(ctx, n, st); err != nil {
							recordErr("SetNodeAdminState", err)
						}
					} else {
						gpus := domain.GPUCount(4)
						if n == "node-b" {
							gpus = 2
						}
						if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{
							NodeID: n, Flavor: "a100", GPUModel: "A100", TotalGPUs: gpus, K8sState: st,
						}); err != nil {
							recordErr("SyncNodeFromK8s", err)
						}
					}
					time.Sleep(time.Duration(rng.Intn(5)) * time.Millisecond)
				}

			default: // 4 continuous AssertInvariants + read-view verifiers
				for i := 0; i < 15; i++ {
					if err := coord.AssertInvariants(ctx); err != nil {
						recordErr("AssertInvariants(mid-chaos)", err)
					} else {
						invChecks.Add(1)
					}
					if _, err := coord.GetClusterSummary(ctx); err != nil {
						recordErr("GetClusterSummary", err)
					}
					if _, err := coord.ListNodes(ctx); err != nil {
						recordErr("ListNodes", err)
					}
					if _, err := coord.ListRunningAttempts(ctx); err != nil {
						recordErr("ListRunningAttempts", err)
					}
					time.Sleep(3 * time.Millisecond)
				}
			}
		}(w)
	}

	close(start)
	wg.Wait()

	if d := deadlocks.Load(); d != 0 {
		t.Fatalf("detected %d PostgreSQL 40P01 deadlocks during 50-goroutine chaos (first: %s)", d, firstErrStr)
	}
	if u := unexpected.Load(); u != 0 {
		t.Fatalf("detected %d unexpected errors during 50-goroutine chaos (first: %s)", u, firstErrStr)
	}
	if invChecks.Load() == 0 {
		t.Fatalf("expected continuous invariant checks to run")
	}

	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("post-chaos AssertInvariants failed: %v", err)
	}

	// Bring both nodes back to READY and drain all remaining queued/running tasks to terminal state.
	for _, n := range []struct {
		id   domain.NodeID
		gpus domain.GPUCount
	}{{"node-a", 4}, {"node-b", 2}} {
		if _, err := coord.SetNodeAdminState(ctx, n.id, domain.NodeReady); err != nil {
			t.Fatalf("restore admin state %s: %v", n.id, err)
		}
		mustSyncNode(t, coord, coordinator.NodeObservation{
			NodeID: n.id, Flavor: "a100", GPUModel: "A100", TotalGPUs: n.gpus, K8sState: domain.NodeReady,
		})
	}

	for step := 0; step < 500; step++ {
		if _, err := coord.RunScheduleOnce(ctx); err != nil {
			t.Fatalf("drain schedule step %d: %v", step, err)
		}
		running, err := coord.ListRunningAttempts(ctx)
		if err != nil {
			t.Fatalf("drain ListRunningAttempts: %v", err)
		}
		if len(running) == 0 {
			break
		}
		for _, r := range running {
			att := r.AttemptNo
			if _, err := coord.CompleteTask(ctx, r.TaskID, &att); err != nil {
				t.Fatalf("drain CompleteTask %s: %v", r.TaskID, err)
			}
		}
	}

	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("post-drain AssertInvariants failed: %v", err)
	}

	summary, err := coord.GetClusterSummary(ctx)
	if err != nil {
		t.Fatalf("post-drain GetClusterSummary: %v", err)
	}
	if summary.QueuedTasks != 0 || summary.RunningTasks != 0 || summary.AllocatedGPUs != 0 || summary.FreeGPUs != 6 {
		t.Fatalf("cluster did not drain cleanly: %+v", summary)
	}
}

func TestConcurrentMigrationVsCancelAndStaleComplete(t *testing.T) {
	coord, _ := newTestCoordinator(t, coordinator.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for iter := 0; iter < 15; iter++ {
		mustSyncNode(t, coord, coordinator.NodeObservation{
			NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
		})
		mustSyncNode(t, coord, coordinator.NodeObservation{
			NodeID: "node-b", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
		})
		if _, err := coord.SetNodeAdminState(ctx, "node-a", domain.NodeReady); err != nil {
			t.Fatalf("iter %d reset node-a: %v", iter, err)
		}

		sub, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: fmt.Sprintf("race-mig-%d", iter), GPUCount: 2, Flavor: "a100"},
		})
		if err != nil {
			t.Fatalf("iter %d submit: %v", iter, err)
		}
		if placed, err := coord.RunScheduleOnce(ctx); err != nil || placed != 1 {
			t.Fatalf("iter %d initial schedule: placed=%d err=%v", iter, placed, err)
		}

		// Race node-a DOWN, scheduler migration, stale attempt-1 complete, and user cancel.
		var wg sync.WaitGroup
		errCh := make(chan error, 4)
		start := make(chan struct{})

		wg.Add(4)
		go func() {
			defer wg.Done()
			<-start
			_, err := coord.SetNodeAdminState(ctx, "node-a", domain.NodeDown)
			errCh <- err
		}()
		go func() {
			defer wg.Done()
			<-start
			_, err := coord.RunScheduleOnce(ctx)
			errCh <- err
		}()
		go func() {
			defer wg.Done()
			<-start
			_, err := coord.CompleteTask(ctx, sub.Task.TaskID, attemptPtr(1))
			errCh <- err
		}()
		go func() {
			defer wg.Done()
			<-start
			_, err := coord.CancelTask(ctx, sub.Task.TaskID)
			if errors.Is(err, domain.ErrStateConflict) {
				err = nil // CompleteTask won first
			}
			errCh <- err
		}()

		close(start)
		wg.Wait()
		close(errCh)

		for err := range errCh {
			if err != nil {
				t.Fatalf("iter %d race error (deadlock=%v): %v", iter, isPostgresDeadlock(err), err)
			}
		}

		if err := coord.AssertInvariants(ctx); err != nil {
			t.Fatalf("iter %d AssertInvariants failed: %v", iter, err)
		}
		summary, err := coord.GetClusterSummary(ctx)
		if err != nil {
			t.Fatalf("iter %d summary: %v", iter, err)
		}
		if summary.AllocatedGPUs != 0 {
			t.Fatalf("iter %d leaked %d allocated GPUs", iter, summary.AllocatedGPUs)
		}
	}
}

func TestConcurrentIdempotencyKeyMixedPayloads(t *testing.T) {
	coord, _ := newTestCoordinator(t, coordinator.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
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
			name := "payload-A"
			if idx%2 == 1 {
				name = "payload-B"
			}
			<-start
			results[idx], errs[idx] = coord.SubmitTask(ctx, coordinator.SubmitParams{
				IdempotencyKey: "k-mixed",
				Input:          domain.RawSubmissionInput{Name: name, GPUCount: 2, Flavor: "a100"},
			})
		}(i)
	}
	close(start)
	wg.Wait()

	var (
		createdCount  int
		replayCount   int
		mismatchCount int
		winnerName    string
		winnerID      domain.TaskID
	)
	for i := 0; i < workers; i++ {
		if errors.Is(errs[i], domain.ErrIdempotencyMismatch) {
			mismatchCount++
			continue
		}
		if errs[i] != nil {
			t.Fatalf("worker %d unexpected error: %v", i, errs[i])
		}
		if results[i].Created {
			createdCount++
			winnerName = results[i].Task.Name
			winnerID = results[i].Task.TaskID
		} else {
			replayCount++
		}
	}
	if createdCount != 1 || replayCount != 9 || mismatchCount != 10 {
		t.Fatalf("expected 1 created, 9 replays, 10 mismatches; got created=%d replay=%d mismatch=%d", createdCount, replayCount, mismatchCount)
	}
	for i := 0; i < workers; i++ {
		if errs[i] == nil && (results[i].Task.TaskID != winnerID || results[i].Task.Name != winnerName) {
			t.Fatalf("worker %d saw inconsistent winning task %+v vs winner %s/%s", i, results[i].Task, winnerID, winnerName)
		}
	}
}

func TestSyncNodeTierCapShrinkToZeroAndEdgeValidations(t *testing.T) {
	coord, pool := newTestCoordinator(t, coordinator.Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Validate error paths across all coordinator methods.
	if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{NodeID: " ", TotalGPUs: 1, K8sState: domain.NodeReady}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for blank NodeID, got %v", err)
	}
	if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{NodeID: "n1", TotalGPUs: -1, K8sState: domain.NodeReady}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for negative TotalGPUs, got %v", err)
	}
	if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{NodeID: "n1", TotalGPUs: 1, K8sState: "BAD"}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for invalid K8sState, got %v", err)
	}
	if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{NodeID: "n1", TotalGPUs: 1, K8sState: domain.NodeReady, ResourceVersion: -1}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for negative RV, got %v", err)
	}
	if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{NodeID: "n1", Flavor: "a\x00b", TotalGPUs: 1, K8sState: domain.NodeReady}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for NUL in flavor, got %v", err)
	}
	if _, err := coord.CompleteTask(ctx, domain.TaskID("bad"), nil); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for bad CompleteTask ID, got %v", err)
	}
	if _, err := coord.CompleteTask(ctx, domain.NewTaskID(), attemptPtr(0)); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for attempt 0, got %v", err)
	}
	if _, err := coord.CompleteTask(ctx, domain.NewTaskID(), nil); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing CompleteTask ID, got %v", err)
	}
	if _, err := coord.CancelTask(ctx, domain.TaskID("bad")); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for bad CancelTask ID, got %v", err)
	}
	if _, err := coord.CancelTask(ctx, domain.NewTaskID()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing CancelTask ID, got %v", err)
	}
	if err := coord.FailOrRetryAttempt(ctx, domain.TaskID("bad"), 1, "x"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for bad FailOrRetryAttempt ID, got %v", err)
	}
	if err := coord.FailOrRetryAttempt(ctx, domain.NewTaskID(), 0, "x"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for FailOrRetryAttempt attempt 0, got %v", err)
	}
	if err := coord.FailOrRetryAttempt(ctx, domain.NewTaskID(), 1, "bad\x00"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for NUL in FailOrRetryAttempt reason, got %v", err)
	}
	// Missing task on FailOrRetryAttempt is a fenced no-op.
	if err := coord.FailOrRetryAttempt(ctx, domain.NewTaskID(), 1, "missing"); err != nil {
		t.Fatalf("expected nil on missing task FailOrRetryAttempt, got %v", err)
	}
	if err := coord.UpdateAttemptK8sPhase(ctx, domain.NewTaskID(), 1, "   "); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for blank k8s_phase, got %v", err)
	}

	// Tier reservation cap preservation when moving a reserved node into a tier already at cap=1.
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "a100", GPUModel: "A100", TotalGPUs: 4, K8sState: domain.NodeReady,
	})
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-h", Flavor: "h100", GPUModel: "H100", TotalGPUs: 4, K8sState: domain.NodeReady,
	})
	// Occupy 1 GPU on each node so 4-GPU tasks reserve both nodes (one per tier).
	if _, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "fill-a", GPUCount: 1, Flavor: "a100"}}); err != nil {
		t.Fatalf("submit fill-a: %v", err)
	}
	if _, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "fill-h", GPUCount: 1, Flavor: "h100"}}); err != nil {
		t.Fatalf("submit fill-h: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("schedule fillers: %v", err)
	}
	qAny, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "wait-any", GPUCount: 4, Flavor: ""}})
	if err != nil {
		t.Fatalf("submit wait-any: %v", err)
	}
	if _, err := coord.SubmitTask(ctx, coordinator.SubmitParams{Input: domain.RawSubmissionInput{Name: "wait-h", GPUCount: 4, Flavor: "h100"}}); err != nil {
		t.Fatalf("submit wait-h: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("schedule reservations: %v", err)
	}
	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants before flavor move: %v", err)
	}

	// Change node-a's flavor from a100 -> h100: both nodes are now in tier (h100, 4).
	// node-a's reservation (even though flavor="" still matches h100!) MUST be dropped so tier cap=1 holds!
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "h100", GPUModel: "H100", TotalGPUs: 4, K8sState: domain.NodeReady,
	})
	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants after flavor move into occupied tier: %v", err)
	}

	// Cancel a queued task that holds a reservation and confirm reservation is deleted.
	if _, err := coord.CancelTask(ctx, qAny.Task.TaskID); err != nil {
		t.Fatalf("cancel queued wait-any: %v", err)
	}

	// Shrink node-h to 0 GPUs while fill-h is running -> fill-h evicted cleanly, 0 slots remain.
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-h", Flavor: "h100", GPUModel: "H100", TotalGPUs: 0, K8sState: domain.NodeReady,
	})
	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants after shrink to 0 GPUs: %v", err)
	}
	var hSlots int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM gpu_slots WHERE node_id = 'node-h'").Scan(&hSlots); err != nil {
		t.Fatalf("count node-h slots: %v", err)
	}
	if hSlots != 0 {
		t.Fatalf("expected 0 slots on node-h after shrink to 0, got %d", hSlots)
	}

	// Combined DOWN + shrink in a single SyncNodeFromK8s on node-a (where fill-a still runs).
	mustSyncNode(t, coord, coordinator.NodeObservation{
		NodeID: "node-a", Flavor: "h100", GPUModel: "H100", TotalGPUs: 2, K8sState: domain.NodeDown,
	})
	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants after combined DOWN + shrink: %v", err)
	}
}

func TestNoKubernetesImportsInCoordinator(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("glob coordinator go files: %v", err)
	}
	fset := token.NewFileSet()
	for _, file := range files {
		parsed, err := parser.ParseFile(fset, file, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse imports of %s: %v", file, err)
		}
		for _, imp := range parsed.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(path, "k8s.io/") {
				t.Fatalf("forbidden Kubernetes import %q found in %s", path, file)
			}
		}
	}
}
