package policy_test

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/policy"
)

func mustTaskID(t *testing.T, suffix int) domain.TaskID {
	t.Helper()
	raw := fmt.Sprintf("00000000-0000-4000-8000-%012d", suffix)
	id, err := domain.ParseTaskID(raw)
	if err != nil {
		t.Fatalf("ParseTaskID(%q): %v", raw, err)
	}
	return id
}

func TestValidateSubmission(t *testing.T) {
	inventory := []policy.NodeSnapshot{
		{NodeID: "node-a", Flavor: "gpu-4x", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
		{NodeID: "node-b", Flavor: "gpu-2x", TotalGPUs: 2, FreeGPUs: 2, State: domain.NodeReady},
		{NodeID: "node-down", Flavor: "gpu-8x", TotalGPUs: 8, FreeGPUs: 0, State: domain.NodeDown},
		{NodeID: "node-zero", Flavor: "cpu-only", TotalGPUs: 0, FreeGPUs: 0, State: domain.NodeReady},
	}

	tests := []struct {
		name      string
		gpuCount  domain.GPUCount
		flavor    domain.FlavorName
		inventory []policy.NodeSnapshot
		wantErr   error
	}{
		{
			name:      "zero gpu_count fails with ErrInvalidInput even on empty inventory",
			gpuCount:  0,
			flavor:    "",
			inventory: nil,
			wantErr:   domain.ErrInvalidInput,
		},
		{
			name:      "negative gpu_count fails with ErrInvalidInput",
			gpuCount:  -2,
			flavor:    "gpu-4x",
			inventory: inventory,
			wantErr:   domain.ErrInvalidInput,
		},
		{
			name:      "empty inventory returns ErrInadmissible for valid gpu_count",
			gpuCount:  1,
			flavor:    "",
			inventory: nil,
			wantErr:   domain.ErrInadmissible,
		},
		{
			name:      "zero-GPU node is ignored for admissibility",
			gpuCount:  1,
			flavor:    "cpu-only",
			inventory: inventory,
			wantErr:   domain.ErrInadmissible,
		},
		{
			name:      "exceeds max single node total GPUs returns ErrInadmissible (non-splittable)",
			gpuCount:  5,
			flavor:    "",
			inventory: inventory[:2],
			wantErr:   domain.ErrInadmissible,
		},
		{
			name:      "compatible DOWN node still counts toward inventory admissibility",
			gpuCount:  8,
			flavor:    "gpu-8x",
			inventory: inventory,
			wantErr:   nil,
		},
		{
			name:      "flavor mismatch returns ErrInadmissible",
			gpuCount:  4,
			flavor:    "gpu-2x",
			inventory: inventory,
			wantErr:   domain.ErrInadmissible,
		},
		{
			name:      "wildcard flavor matches largest compatible node",
			gpuCount:  4,
			flavor:    "",
			inventory: inventory[:2],
			wantErr:   nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := policy.ValidateSubmission(tc.gpuCount, tc.flavor, tc.inventory)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestPlanTwoNodeBinpackAndNonSplittableQueuing(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t1 := mustTaskID(t, 1)
	t2 := mustTaskID(t, 2)
	t3 := mustTaskID(t, 3)

	// Initial empty cluster: node-a (4 GPUs), node-b (2 GPUs).
	// Task requesting 2 GPUs should pack onto node-b (2/2 = 1.0) over node-a (2/4 = 0.5).
	res1 := policy.Plan(policy.ClusterSnapshot{
		Now: now,
		Nodes: []policy.NodeSnapshot{
			{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
			{NodeID: "node-b", Flavor: "a100", TotalGPUs: 2, FreeGPUs: 2, State: domain.NodeReady},
		},
		QueuedTasks: []policy.QueuedTask{
			{TaskID: t1, GPUCount: 2, Priority: domain.PriorityNormal, CreatedAt: now},
		},
	}, policy.Config{})

	if len(res1.Placements) != 1 || res1.Placements[0].NodeID != "node-b" || res1.Placements[0].TaskID != t1 {
		t.Fatalf("expected 2-GPU task packed on node-b, got %+v", res1.Placements)
	}

	// Non-splittable 4-GPU task when free = 2 on node-a and 2 on node-b (total free 4, max single node free 2).
	// Must NOT split; must queue and acquire drain reservation on node-a.
	res2 := policy.Plan(policy.ClusterSnapshot{
		Now: now,
		Nodes: []policy.NodeSnapshot{
			{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 2, State: domain.NodeReady},
			{NodeID: "node-b", Flavor: "a100", TotalGPUs: 2, FreeGPUs: 2, State: domain.NodeReady},
		},
		QueuedTasks: []policy.QueuedTask{
			{TaskID: t2, GPUCount: 4, Priority: domain.PriorityNormal, CreatedAt: now},
			{TaskID: t3, GPUCount: 2, Priority: domain.PriorityNormal, CreatedAt: now.Add(time.Second)},
		},
	}, policy.Config{})

	// t2 cannot fit anywhere, reserves node-a; t3 can fit on unreserved node-b!
	if len(res2.Placements) != 1 || res2.Placements[0].TaskID != t3 || res2.Placements[0].NodeID != "node-b" {
		t.Fatalf("expected t3 on node-b while t2 waits, got placements=%+v", res2.Placements)
	}
	if res2.ReservationsToSet["node-a"] != t2 {
		t.Fatalf("expected t2 to reserve node-a, got %+v", res2.ReservationsToSet)
	}
	if got := res2.TaskWaitReasons[t2]; got != policy.WaitReasonDrainingPrefix+"node-a" {
		t.Fatalf("t2 wait reason = %q, want %q", got, policy.WaitReasonDrainingPrefix+"node-a")
	}

	// Once node-a frees all 4 GPUs, t2 places on node-a and clears its reservation.
	res3 := policy.Plan(policy.ClusterSnapshot{
		Now: now.Add(30 * time.Second),
		Nodes: []policy.NodeSnapshot{
			{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
			{NodeID: "node-b", Flavor: "a100", TotalGPUs: 2, FreeGPUs: 0, State: domain.NodeReady},
		},
		QueuedTasks: []policy.QueuedTask{
			{TaskID: t2, GPUCount: 4, Priority: domain.PriorityNormal, CreatedAt: now},
		},
		Reservations: map[domain.NodeID]domain.TaskID{
			"node-a": t2,
		},
	}, policy.Config{})

	if len(res3.Placements) != 1 || res3.Placements[0].TaskID != t2 || res3.Placements[0].NodeID != "node-a" {
		t.Fatalf("expected t2 placed on node-a, got %+v", res3.Placements)
	}
	if !slices.Equal(res3.ReservationsToClear, []domain.NodeID{"node-a"}) {
		t.Fatalf("expected ReservationsToClear=[node-a], got %+v", res3.ReservationsToClear)
	}
	if len(res3.ReservationsToSet) != 0 {
		t.Fatalf("expected empty ReservationsToSet, got %+v", res3.ReservationsToSet)
	}
}

func TestPlanBinpackExactRatioTieBreak(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t1 := mustTaskID(t, 1)

	// For req=1:
	// node-6 (total=6, used=3 -> free=3): (3+1)/6 = 4/6 = 2/3
	// node-3 (total=3, used=1 -> free=2): (1+1)/3 = 2/3
	// Exact cross-multiplication must treat 4/6 == 2/3 and tie-break by TotalGPUs ASC -> node-3.
	res := policy.Plan(policy.ClusterSnapshot{
		Now: now,
		Nodes: []policy.NodeSnapshot{
			{NodeID: "node-a-6", Flavor: "a100", TotalGPUs: 6, FreeGPUs: 3, State: domain.NodeReady},
			{NodeID: "node-z-3", Flavor: "a100", TotalGPUs: 3, FreeGPUs: 2, State: domain.NodeReady},
		},
		QueuedTasks: []policy.QueuedTask{
			{TaskID: t1, GPUCount: 1, Priority: domain.PriorityNormal, CreatedAt: now},
		},
	}, policy.Config{})

	if len(res.Placements) != 1 || res.Placements[0].NodeID != "node-z-3" {
		t.Fatalf("expected exact ratio tie-break TotalGPUs ASC to pick node-z-3, got %+v", res.Placements)
	}
}

func TestPlanMultiTickZeroStarvationUnderContinuousHighPriorityArrivals(t *testing.T) {
	// Reproduces and defeats the v1 fair.py starvation counterexample:
	// PriorityLow tasks requesting 1, 2, 4, and 8 GPUs MUST all be placed within a bounded window
	// despite continuous PriorityHigh arrivals on every tick.
	type runningJob struct {
		taskID   domain.TaskID
		nodeID   domain.NodeID
		gpuCount domain.GPUCount
		finishAt time.Time
	}

	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	cfg := policy.Config{PriorityStepSec: 60.0, MaxReservedPerTier: 1}

	nodes := []policy.NodeSnapshot{
		{NodeID: "node-2x", Flavor: "gpu", TotalGPUs: 2, FreeGPUs: 0, State: domain.NodeReady},
		{NodeID: "node-4x", Flavor: "gpu", TotalGPUs: 4, FreeGPUs: 0, State: domain.NodeReady},
		{NodeID: "node-8x", Flavor: "gpu", TotalGPUs: 8, FreeGPUs: 0, State: domain.NodeReady},
	}
	nodeIndex := map[domain.NodeID]int{
		"node-2x": 0,
		"node-4x": 1,
		"node-8x": 2,
	}

	// Seed busy jobs on every node (duration 30s) so all GPUs start occupied.
	nextID := 100
	newID := func() domain.TaskID {
		nextID++
		return mustTaskID(t, nextID)
	}

	running := []runningJob{
		{taskID: newID(), nodeID: "node-2x", gpuCount: 2, finishAt: start.Add(30 * time.Second)},
		{taskID: newID(), nodeID: "node-4x", gpuCount: 2, finishAt: start.Add(20 * time.Second)},
		{taskID: newID(), nodeID: "node-4x", gpuCount: 2, finishAt: start.Add(30 * time.Second)},
		{taskID: newID(), nodeID: "node-8x", gpuCount: 4, finishAt: start.Add(20 * time.Second)},
		{taskID: newID(), nodeID: "node-8x", gpuCount: 4, finishAt: start.Add(30 * time.Second)},
	}

	// Track the four PriorityLow victim tasks (1, 2, 4, 8 GPUs) submitted at t=0.
	lowSpecs := []domain.GPUCount{1, 2, 4, 8}
	lowIDs := make(map[domain.TaskID]domain.GPUCount, len(lowSpecs))
	lowPlacedAt := make(map[domain.TaskID]time.Time, len(lowSpecs))
	queued := make([]policy.QueuedTask, 0, 64)
	for i, g := range lowSpecs {
		id := mustTaskID(t, i+1)
		lowIDs[id] = g
		queued = append(queued, policy.QueuedTask{
			TaskID:    id,
			GPUCount:  g,
			Flavor:    "gpu",
			Priority:  domain.PriorityLow,
			CreatedAt: start,
		})
	}

	reservations := make(map[domain.NodeID]domain.TaskID)
	const (
		stepSec  = 10
		maxTicks = 40 // 400s simulated horizon
	)

	for tick := 0; tick <= maxTicks; tick++ {
		now := start.Add(time.Duration(tick*stepSec) * time.Second)

		// Complete finished jobs and free GPUs.
		stillRunning := running[:0]
		for _, r := range running {
			if !now.Before(r.finishAt) {
				nodes[nodeIndex[r.nodeID]].FreeGPUs += r.gpuCount
				continue
			}
			stillRunning = append(stillRunning, r)
		}
		running = stillRunning

		// Inject continuous bounded-duration PriorityHigh arrivals (1-GPU and 2-GPU blockers) every tick.
		queued = append(queued,
			policy.QueuedTask{TaskID: newID(), GPUCount: 1, Flavor: "gpu", Priority: domain.PriorityHigh, CreatedAt: now},
			policy.QueuedTask{TaskID: newID(), GPUCount: 2, Flavor: "gpu", Priority: domain.PriorityHigh, CreatedAt: now},
		)

		res := policy.Plan(policy.ClusterSnapshot{
			Now:          now,
			Nodes:        slices.Clone(nodes),
			QueuedTasks:  slices.Clone(queued),
			Reservations: reservations,
		}, cfg)

		// Apply reservation diffs in exact Coordinator SQL order (DELETE ReservationsToClear, then INSERT ReservationsToSet)
		// and assert zero PRIMARY KEY (node_id) or UNIQUE (task_id) conflicts at every step.
		for _, cleared := range res.ReservationsToClear {
			if _, existed := reservations[cleared]; !existed {
				t.Fatalf("tick %d: ReservationsToClear listed unreserved node %q", tick, cleared)
			}
			delete(reservations, cleared)
		}
		usedTasks := make(map[domain.TaskID]domain.NodeID, len(reservations))
		for nID, tID := range reservations {
			usedTasks[tID] = nID
		}
		for nID, tID := range res.ReservationsToSet {
			if _, pkConflict := reservations[nID]; pkConflict {
				t.Fatalf("tick %d: PRIMARY KEY(node_id) conflict inserting %q -> %q without clearing first", tick, nID, tID)
			}
			if otherNode, uniqueConflict := usedTasks[tID]; uniqueConflict {
				t.Fatalf("tick %d: UNIQUE(task_id) conflict inserting %q -> %q while %q still holds %q", tick, nID, tID, otherNode, tID)
			}
			reservations[nID] = tID
			usedTasks[tID] = nID
		}

		// Apply placements and verify cluster safety invariants on every tick.
		placedSet := make(map[domain.TaskID]bool, len(res.Placements))
		for _, p := range res.Placements {
			if placedSet[p.TaskID] {
				t.Fatalf("tick %d: task %q placed twice in one tick", tick, p.TaskID)
			}
			placedSet[p.TaskID] = true

			idx := nodeIndex[p.NodeID]
			nodes[idx].FreeGPUs -= p.GPUCount
			if nodes[idx].FreeGPUs < 0 {
				t.Fatalf("tick %d: node %q over-allocated (free=%d)", tick, p.NodeID, nodes[idx].FreeGPUs)
			}
			running = append(running, runningJob{
				taskID:   p.TaskID,
				nodeID:   p.NodeID,
				gpuCount: p.GPUCount,
				finishAt: now.Add(30 * time.Second),
			})
			if _, isLow := lowIDs[p.TaskID]; isLow {
				lowPlacedAt[p.TaskID] = now
			}
		}

		// Remove placed tasks from queue.
		remaining := queued[:0]
		for _, q := range queued {
			if !placedSet[q.TaskID] {
				remaining = append(remaining, q)
			}
		}
		queued = remaining

		if len(lowPlacedAt) == len(lowIDs) {
			break
		}
	}

	for id, gpus := range lowIDs {
		placedAt, ok := lowPlacedAt[id]
		if !ok {
			t.Errorf("PriorityLow %d-GPU task %s starved over %ds horizon", gpus, id, maxTicks*stepSec)
			continue
		}
		if placedAt.Sub(start) > 300*time.Second {
			t.Errorf("PriorityLow %d-GPU task waited too long: %s", gpus, placedAt.Sub(start))
		}
	}
}

func TestPlanEarlyFitAutoUnreserveWithoutPriorityInversion(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	tLow := mustTaskID(t, 1)
	tHigh := mustTaskID(t, 2)

	t.Run("higher-score competitor takes newly freed node while lower-score keeps drain reservation", func(t *testing.T) {
		res := policy.Plan(policy.ClusterSnapshot{
			Now: now,
			Nodes: []policy.NodeSnapshot{
				{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 2, State: domain.NodeReady},
				{NodeID: "node-b", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
			},
			QueuedTasks: []policy.QueuedTask{
				{TaskID: tLow, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityLow, CreatedAt: now.Add(-10 * time.Second)},
				{TaskID: tHigh, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityHigh, CreatedAt: now},
			},
			Reservations: map[domain.NodeID]domain.TaskID{
				"node-a": tLow,
			},
		}, policy.Config{})

		if len(res.Placements) != 1 || res.Placements[0].TaskID != tHigh || res.Placements[0].NodeID != "node-b" {
			t.Fatalf("expected PriorityHigh to take node-b without priority inversion, got %+v", res.Placements)
		}
		if len(res.ReservationsToClear) != 0 || len(res.ReservationsToSet) != 0 {
			t.Fatalf("expected tLow reservation on node-a unchanged, clear=%+v set=%+v", res.ReservationsToClear, res.ReservationsToSet)
		}
		if got := res.TaskWaitReasons[tLow]; got != policy.WaitReasonDrainingPrefix+"node-a" {
			t.Fatalf("tLow wait reason = %q, want draining node-a", got)
		}
	})

	t.Run("without higher-score competitor reserved task auto-unreserves and takes freed node", func(t *testing.T) {
		res := policy.Plan(policy.ClusterSnapshot{
			Now: now,
			Nodes: []policy.NodeSnapshot{
				{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 2, State: domain.NodeReady},
				{NodeID: "node-b", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
			},
			QueuedTasks: []policy.QueuedTask{
				{TaskID: tLow, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityLow, CreatedAt: now.Add(-10 * time.Second)},
			},
			Reservations: map[domain.NodeID]domain.TaskID{
				"node-a": tLow,
			},
		}, policy.Config{})

		if len(res.Placements) != 1 || res.Placements[0].TaskID != tLow || res.Placements[0].NodeID != "node-b" {
			t.Fatalf("expected tLow to early-fit onto node-b, got %+v", res.Placements)
		}
		if !slices.Equal(res.ReservationsToClear, []domain.NodeID{"node-a"}) {
			t.Fatalf("expected node-a auto-unreserved, got clear=%+v", res.ReservationsToClear)
		}
		if len(res.ReservationsToSet) != 0 {
			t.Fatalf("expected no new reservations, got %+v", res.ReservationsToSet)
		}
	})
}

func TestPlanTierIsolationAndTotalGPUsProtection(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	t.Run("4-GPU task prefers 4-GPU node over 8-GPU node even when 8-GPU has more free GPUs", func(t *testing.T) {
		t4 := mustTaskID(t, 1)
		res := policy.Plan(policy.ClusterSnapshot{
			Now: now,
			Nodes: []policy.NodeSnapshot{
				{NodeID: "node-8x", Flavor: "a100", TotalGPUs: 8, FreeGPUs: 3, State: domain.NodeReady},
				{NodeID: "node-4x", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 1, State: domain.NodeReady},
			},
			QueuedTasks: []policy.QueuedTask{
				{TaskID: t4, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now},
			},
		}, policy.Config{})

		if len(res.Placements) != 0 {
			t.Fatalf("expected no placements, got %+v", res.Placements)
		}
		if res.ReservationsToSet["node-4x"] != t4 || len(res.ReservationsToSet) != 1 {
			t.Fatalf("expected 4-GPU task to reserve node-4x (TotalGPUs ASC), got %+v", res.ReservationsToSet)
		}
	})

	t.Run("2-GPU, 4-GPU, and 8-GPU tiers hold simultaneous reservations with per-tier cap of 1", func(t *testing.T) {
		t2 := mustTaskID(t, 1)
		t4a := mustTaskID(t, 2)
		t4b := mustTaskID(t, 3)
		t8 := mustTaskID(t, 4)

		res := policy.Plan(policy.ClusterSnapshot{
			Now: now,
			Nodes: []policy.NodeSnapshot{
				{NodeID: "node-2x", Flavor: "a100", TotalGPUs: 2, FreeGPUs: 1, State: domain.NodeReady},
				{NodeID: "node-4x-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 1, State: domain.NodeReady},
				{NodeID: "node-4x-b", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 0, State: domain.NodeReady},
				{NodeID: "node-8x", Flavor: "a100", TotalGPUs: 8, FreeGPUs: 1, State: domain.NodeReady},
			},
			QueuedTasks: []policy.QueuedTask{
				{TaskID: t2, GPUCount: 2, Flavor: "a100", Priority: domain.PriorityHigh, CreatedAt: now},
				{TaskID: t4a, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now},
				{TaskID: t4b, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityLow, CreatedAt: now},
				{TaskID: t8, GPUCount: 8, Flavor: "a100", Priority: domain.PriorityLow, CreatedAt: now.Add(-time.Second)},
			},
		}, policy.Config{})

		if res.ReservationsToSet["node-2x"] != t2 {
			t.Errorf("expected node-2x reserved by t2, got %+v", res.ReservationsToSet)
		}
		if res.ReservationsToSet["node-4x-a"] != t4a {
			t.Errorf("expected node-4x-a (higher free GPUs in 4x tier) reserved by t4a, got %+v", res.ReservationsToSet)
		}
		if res.ReservationsToSet["node-8x"] != t8 {
			t.Errorf("expected node-8x reserved by t8, got %+v", res.ReservationsToSet)
		}
		if _, reserved := res.ReservationsToSet["node-4x-b"]; reserved {
			t.Errorf("node-4x-b must not be reserved because 4x tier cap (1) is already reached")
		}
		// t4b cannot reserve a second 4x node, and t8 already took the single 8x tier cap -> waits for GPU capacity.
		if got := res.TaskWaitReasons[t4b]; got != policy.WaitReasonInsufficientFreeGPU {
			t.Errorf("t4b wait reason = %q, want %q", got, policy.WaitReasonInsufficientFreeGPU)
		}
	})
}

func TestPlanStaleReservationCleanupOnFlavorChangeAndNodeState(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	tFlavor := mustTaskID(t, 1)
	tGhost := mustTaskID(t, 2)
	tCordoned := mustTaskID(t, 3)

	res := policy.Plan(policy.ClusterSnapshot{
		Now: now,
		Nodes: []policy.NodeSnapshot{
			// In-place flavor changed from gpu-4x to gpu-2x even though 4 GPUs are free.
			{NodeID: "node-a", Flavor: "gpu-2x", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
			// Ghost task's node is READY.
			{NodeID: "node-b", Flavor: "gpu-4x", TotalGPUs: 4, FreeGPUs: 0, State: domain.NodeReady},
			// Cordoned node must drop reservation.
			{NodeID: "node-c", Flavor: "gpu-4x", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeCordoned},
		},
		QueuedTasks: []policy.QueuedTask{
			{TaskID: tFlavor, GPUCount: 4, Flavor: "gpu-4x", Priority: domain.PriorityHigh, CreatedAt: now},
			{TaskID: tCordoned, GPUCount: 4, Flavor: "gpu-8x", Priority: domain.PriorityNormal, CreatedAt: now},
		},
		Reservations: map[domain.NodeID]domain.TaskID{
			"node-a": tFlavor,
			"node-b": tGhost,
			"node-c": tCordoned,
		},
	}, policy.Config{})

	// tFlavor must NOT be placed on wrong-flavor node-a; node-a and node-c are cleared;
	// node-b (stale tGhost) is handed off to tFlavor in the same tick!
	if len(res.Placements) != 0 {
		t.Fatalf("expected zero placements on wrong-flavor/cordoned/busy nodes, got %+v", res.Placements)
	}
	if !slices.Equal(res.ReservationsToClear, []domain.NodeID{"node-a", "node-b", "node-c"}) {
		t.Fatalf("expected ReservationsToClear=[node-a node-b node-c], got %+v", res.ReservationsToClear)
	}
	if res.ReservationsToSet["node-b"] != tFlavor {
		t.Fatalf("expected tFlavor to acquire node-b after stale tGhost dropped, got %+v", res.ReservationsToSet)
	}
	if got := res.TaskWaitReasons[tCordoned]; got != policy.WaitReasonNoReadyNode {
		t.Fatalf("tCordoned wait reason = %q, want %q", got, policy.WaitReasonNoReadyNode)
	}
}

func TestPlanSameTickReservationHandoff(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t1 := mustTaskID(t, 1)
	t2 := mustTaskID(t, 2)

	res := policy.Plan(policy.ClusterSnapshot{
		Now: now,
		Nodes: []policy.NodeSnapshot{
			{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
		},
		QueuedTasks: []policy.QueuedTask{
			{TaskID: t1, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityHigh, CreatedAt: now},
			{TaskID: t2, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now},
		},
		Reservations: map[domain.NodeID]domain.TaskID{
			"node-a": t1,
		},
	}, policy.Config{})

	if len(res.Placements) != 1 || res.Placements[0].TaskID != t1 || res.Placements[0].NodeID != "node-a" {
		t.Fatalf("expected t1 placed on node-a, got %+v", res.Placements)
	}
	if !slices.Equal(res.ReservationsToClear, []domain.NodeID{"node-a"}) {
		t.Fatalf("expected ReservationsToClear=[node-a] on owner reassignment, got %+v", res.ReservationsToClear)
	}
	if res.ReservationsToSet["node-a"] != t2 || len(res.ReservationsToSet) != 1 {
		t.Fatalf("expected ReservationsToSet={node-a: t2}, got %+v", res.ReservationsToSet)
	}
	if got := res.TaskWaitReasons[t2]; got != policy.WaitReasonDrainingPrefix+"node-a" {
		t.Fatalf("t2 wait reason = %q, want %q", got, policy.WaitReasonDrainingPrefix+"node-a")
	}
}

func TestPlanEdgeCasesClampingAndClockSkew(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t1 := mustTaskID(t, 1)
	t2 := mustTaskID(t, 2)

	// Future CreatedAt clamps wait time to 0; out-of-range FreeGPUs clamps to [0, TotalGPUs];
	// duplicate reservation for same task drops the second node in NodeID ASC order.
	res := policy.Plan(policy.ClusterSnapshot{
		Now: now,
		Nodes: []policy.NodeSnapshot{
			{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: -2, State: domain.NodeReady},
			{NodeID: "node-b", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 10, State: domain.NodeReady},
		},
		QueuedTasks: []policy.QueuedTask{
			{TaskID: t1, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now.Add(30 * time.Second)},
			{TaskID: t2, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now.Add(60 * time.Second)},
		},
		Reservations: map[domain.NodeID]domain.TaskID{
			"node-a": t1,
			"node-b": t1, // duplicate reservation for t1 -> node-b dropped in Step 1
		},
	}, policy.Config{})

	// t1 keeps node-a (NodeID ASC), drops node-b, then early-fits onto clamped node-b (FreeGPUs=4) and auto-unreserves node-a!
	// t2 then reserves node-a (or node-b, both have 0 free -> node-a wins by NodeID ASC) in the same tick!
	if len(res.Placements) != 1 || res.Placements[0].TaskID != t1 || res.Placements[0].NodeID != "node-b" {
		t.Fatalf("expected t1 early-fit onto clamped node-b, got %+v", res.Placements)
	}
	if !slices.Equal(res.ReservationsToClear, []domain.NodeID{"node-a", "node-b"}) {
		t.Fatalf("expected both reassigned node-a and dropped duplicate node-b in ReservationsToClear, got %+v", res.ReservationsToClear)
	}
	if res.ReservationsToSet["node-a"] != t2 {
		t.Fatalf("expected t2 to inherit drain reservation on node-a, got %+v", res.ReservationsToSet)
	}
}

func TestPlanDeterministicTieBreakersAndDefensiveFiltering(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	tA := mustTaskID(t, 1)
	tB := mustTaskID(t, 2)
	tC := mustTaskID(t, 3)

	// Equal EffectiveScore:
	// - tA (PriorityLow, waited 60s -> score 60) vs tB (PriorityNormal, waited 0s -> score 60): CreatedAt ASC picks tA first.
	// - tB vs tC (same PriorityNormal and CreatedAt -> score 60): TaskID ASC picks tB before tC.
	// Equal binpack score and TotalGPUs on node-1 vs node-2 -> NodeID ASC picks node-1 first.
	res := policy.Plan(policy.ClusterSnapshot{
		Now: now,
		Nodes: []policy.NodeSnapshot{
			{NodeID: "node-2", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
			{NodeID: "node-1", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
		},
		QueuedTasks: []policy.QueuedTask{
			{TaskID: mustTaskID(t, 99), GPUCount: 0, Flavor: "a100", Priority: domain.PriorityHigh, CreatedAt: now},
			{TaskID: tC, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now},
			{TaskID: tB, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now},
			{TaskID: tB, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now}, // duplicate ignored
			{TaskID: tA, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityLow, CreatedAt: now.Add(-60 * time.Second)},
		},
	}, policy.Config{})

	if len(res.Placements) != 2 {
		t.Fatalf("expected 2 placements, got %+v", res.Placements)
	}
	if res.Placements[0].TaskID != tA || res.Placements[0].NodeID != "node-1" {
		t.Errorf("first placement = %+v, want tA on node-1", res.Placements[0])
	}
	if res.Placements[1].TaskID != tB || res.Placements[1].NodeID != "node-2" {
		t.Errorf("second placement = %+v, want tB on node-2", res.Placements[1])
	}
	// tC cannot fit; both node-1 and node-2 have total=4, free=0 -> reservation tie-break NodeID ASC picks node-1.
	if res.ReservationsToSet["node-1"] != tC {
		t.Errorf("expected tC to reserve node-1 by NodeID ASC, got %+v", res.ReservationsToSet)
	}
}

func TestAdversarialRegressions(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	t.Run("no reservation relay starvation of higher-scored waiting task", func(t *testing.T) {
		highID := mustTaskID(t, 1)
		low1 := mustTaskID(t, 2)
		low2 := mustTaskID(t, 3)

		// node-a has 1 free GPU and is reserved by low1; highID already sorts ahead of low1, and low2 arrives behind low1.
		// Once low1 fulfills its reservation on node-a, highID (NOT low2!) must claim the freed drain reservation slot.
		res := policy.Plan(policy.ClusterSnapshot{
			Now: now,
			Nodes: []policy.NodeSnapshot{
				{NodeID: "node-a", Flavor: "l4", TotalGPUs: 1, FreeGPUs: 1, State: domain.NodeReady},
			},
			QueuedTasks: []policy.QueuedTask{
				{TaskID: highID, GPUCount: 1, Flavor: "l4", Priority: domain.PriorityHigh, CreatedAt: now},
				{TaskID: low1, GPUCount: 1, Flavor: "l4", Priority: domain.PriorityLow, CreatedAt: now.Add(-time.Second)},
				{TaskID: low2, GPUCount: 1, Flavor: "l4", Priority: domain.PriorityLow, CreatedAt: now},
			},
			Reservations: map[domain.NodeID]domain.TaskID{"node-a": low1},
		}, policy.Config{})

		if len(res.Placements) != 1 || res.Placements[0].TaskID != low1 {
			t.Fatalf("expected low1 to fulfill existing reservation, got %+v", res.Placements)
		}
		if res.ReservationsToSet["node-a"] != highID {
			t.Fatalf("expected highID (highest score) to inherit freed reservation ahead of low2, got %+v", res.ReservationsToSet)
		}
	})

	t.Run("no single-tick leftover GPU placement priority inversion after unreserve", func(t *testing.T) {
		highID := mustTaskID(t, 1)
		resHolder := mustTaskID(t, 2)
		lowTail := mustTaskID(t, 3)

		// resHolder (4 GPUs, Normal) reserved node-a (4 GPUs, 2 free), then node-b (4 GPUs, 4 free) appears.
		// highID (2 GPUs, High) takes 2 GPUs on node-b? Wait: test where resHolder (2 GPUs) reserved node-a (4 GPUs, 4 free):
		// resHolder places 2 GPUs on node-a and releases node-a's reservation leaving 2 free GPUs on node-a;
		// highID (2 GPUs, High) MUST get those remaining 2 GPUs on node-a ahead of lowTail (2 GPUs, Low)!
		res := policy.Plan(policy.ClusterSnapshot{
			Now: now,
			Nodes: []policy.NodeSnapshot{
				{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
			},
			QueuedTasks: []policy.QueuedTask{
				{TaskID: highID, GPUCount: 2, Flavor: "a100", Priority: domain.PriorityHigh, CreatedAt: now},
				{TaskID: resHolder, GPUCount: 2, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now},
				{TaskID: lowTail, GPUCount: 2, Flavor: "a100", Priority: domain.PriorityLow, CreatedAt: now},
			},
			Reservations: map[domain.NodeID]domain.TaskID{"node-a": resHolder},
		}, policy.Config{})

		if len(res.Placements) != 2 {
			t.Fatalf("expected 2 placements, got %+v", res.Placements)
		}
		if res.Placements[0].TaskID != resHolder || res.Placements[1].TaskID != highID {
			t.Fatalf("expected [resHolder, highID] placed without lowTail stealing leftover GPUs, got %+v", res.Placements)
		}
	})

	t.Run("cyclic two-node reservation swap emits both nodes in ReservationsToClear", func(t *testing.T) {
		t1 := mustTaskID(t, 1)
		t2 := mustTaskID(t, 2)

		// Previously node-a was reserved for t1 (wants f1) and node-b for t2 (wants f2); flavors swapped while busy.
		res := policy.Plan(policy.ClusterSnapshot{
			Now: now,
			Nodes: []policy.NodeSnapshot{
				{NodeID: "node-a", Flavor: "f2", TotalGPUs: 4, FreeGPUs: 0, State: domain.NodeReady},
				{NodeID: "node-b", Flavor: "f1", TotalGPUs: 4, FreeGPUs: 0, State: domain.NodeReady},
			},
			QueuedTasks: []policy.QueuedTask{
				{TaskID: t1, GPUCount: 4, Flavor: "f1", Priority: domain.PriorityHigh, CreatedAt: now},
				{TaskID: t2, GPUCount: 4, Flavor: "f2", Priority: domain.PriorityNormal, CreatedAt: now},
			},
			Reservations: map[domain.NodeID]domain.TaskID{
				"node-a": t1,
				"node-b": t2,
			},
		}, policy.Config{})

		if !slices.Equal(res.ReservationsToClear, []domain.NodeID{"node-a", "node-b"}) {
			t.Fatalf("expected ReservationsToClear=[node-a node-b] to prevent UNIQUE(task_id) conflict, got %+v", res.ReservationsToClear)
		}
		if res.ReservationsToSet["node-a"] != t2 || res.ReservationsToSet["node-b"] != t1 {
			t.Fatalf("expected swapped ReservationsToSet, got %+v", res.ReservationsToSet)
		}
	})

	t.Run("NaN and Inf PriorityStepSec fall back to default and large GPU counts never overflow binpack", func(t *testing.T) {
		tLow := mustTaskID(t, 1)
		tHigh := mustTaskID(t, 2)

		for _, badStep := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			res := policy.Plan(policy.ClusterSnapshot{
				Now: now,
				Nodes: []policy.NodeSnapshot{
					{NodeID: "node-a", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeReady},
				},
				QueuedTasks: []policy.QueuedTask{
					{TaskID: tLow, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityLow, CreatedAt: now},
					{TaskID: tHigh, GPUCount: 4, Flavor: "a100", Priority: domain.PriorityHigh, CreatedAt: now},
				},
			}, policy.Config{PriorityStepSec: badStep})

			if len(res.Placements) != 1 || res.Placements[0].TaskID != tHigh {
				t.Fatalf("badStep=%v failed to prioritize tHigh: %+v", badStep, res.Placements)
			}
		}

		// Large int32 MaxGPUCount binpack comparison without overflow.
		resBig := policy.Plan(policy.ClusterSnapshot{
			Now: now,
			Nodes: []policy.NodeSnapshot{
				{NodeID: "node-half", Flavor: "h100", TotalGPUs: domain.MaxGPUCount, FreeGPUs: domain.MaxGPUCount, State: domain.NodeReady},
				{NodeID: "node-full", Flavor: "h100", TotalGPUs: 2_000_000_000, FreeGPUs: 1_000_000_000, State: domain.NodeReady},
			},
			QueuedTasks: []policy.QueuedTask{
				{TaskID: tHigh, GPUCount: 1_000_000_000, Flavor: "h100", Priority: domain.PriorityHigh, CreatedAt: now},
			},
		}, policy.Config{})
		if len(resBig.Placements) != 1 || resBig.Placements[0].NodeID != "node-full" {
			t.Fatalf("expected 100%%-full node-full selected without overflow, got %+v", resBig.Placements)
		}
	})

	t.Run("duplicate NodeID and TaskID slices are order-invariant and match ValidateSubmission", func(t *testing.T) {
		t1 := mustTaskID(t, 1)
		nDown := policy.NodeSnapshot{NodeID: "node-dup", Flavor: "a100", TotalGPUs: 4, FreeGPUs: 4, State: domain.NodeDown}
		nReady := policy.NodeSnapshot{NodeID: "node-dup", Flavor: "a100", TotalGPUs: 8, FreeGPUs: 8, State: domain.NodeReady}

		if err := policy.ValidateSubmission(8, "a100", []policy.NodeSnapshot{nDown, nReady}); err == nil {
			t.Fatal("expected conservative canonicalNodes to prefer higher-severity DOWN duplicate and reject 8 GPUs")
		}
		r1 := policy.Plan(policy.ClusterSnapshot{
			Now:         now,
			Nodes:       []policy.NodeSnapshot{nDown, nReady},
			QueuedTasks: []policy.QueuedTask{{TaskID: t1, GPUCount: 2, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now}},
		}, policy.Config{})
		r2 := policy.Plan(policy.ClusterSnapshot{
			Now:         now,
			Nodes:       []policy.NodeSnapshot{nReady, nDown},
			QueuedTasks: []policy.QueuedTask{{TaskID: t1, GPUCount: 2, Flavor: "a100", Priority: domain.PriorityNormal, CreatedAt: now}},
		}, policy.Config{})
		if r1.TaskWaitReasons[t1] != r2.TaskWaitReasons[t1] {
			t.Fatalf("order-dependent duplicate NodeID behavior: %+v vs %+v", r1, r2)
		}
	})
}
