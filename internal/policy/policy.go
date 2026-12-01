// Package policy implements Mini-ACP's pure in-process GPU scheduling policy.
// It performs zero I/O, holds zero locks, and depends only on the Go standard library
// and internal/domain.
package policy

import (
	"cmp"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"time"

	"github.com/Chends123/mini-acp/internal/domain"
)

const (
	// DefaultPriorityStepSec is the linear wait-time aging equivalent of one priority tier.
	DefaultPriorityStepSec = 60.0
	// DefaultMaxReservedPerTier caps simultaneous drain reservations per (flavor, total_gpus) tier.
	DefaultMaxReservedPerTier = 1

	// WaitReasonDrainingPrefix prefixes the reserved node ID when a queued task is draining a node.
	WaitReasonDrainingPrefix = "DRAINING_RESERVED_NODE:"
	// WaitReasonInsufficientFreeGPU indicates ready compatible nodes exist but cannot place or reserve yet.
	WaitReasonInsufficientFreeGPU = "WAITING_FOR_GPU_CAPACITY"
	// WaitReasonNoReadyNode indicates no READY node matches the task's flavor and GPU capacity.
	WaitReasonNoReadyNode = "NO_READY_COMPATIBLE_NODE"
)

// Config tunes scheduling aging and drain-reservation concurrency.
type Config struct {
	PriorityStepSec    float64
	MaxReservedPerTier int
}

// NodeSnapshot is the scheduling view of a single cluster node at planning time.
type NodeSnapshot struct {
	NodeID    domain.NodeID
	Flavor    domain.FlavorName
	TotalGPUs domain.GPUCount
	FreeGPUs  domain.GPUCount
	State     domain.NodeState
}

// QueuedTask is the scheduling view of a single QUEUED task.
type QueuedTask struct {
	TaskID    domain.TaskID
	GPUCount  domain.GPUCount
	Flavor    domain.FlavorName
	Priority  domain.Priority
	CreatedAt time.Time
}

// ClusterSnapshot is the immutable input state passed to Plan.
type ClusterSnapshot struct {
	Now          time.Time
	Nodes        []NodeSnapshot
	QueuedTasks  []QueuedTask
	Reservations map[domain.NodeID]domain.TaskID
}

// Placement instructs the coordinator to assign a queued task onto a single node.
type Placement struct {
	TaskID   domain.TaskID
	NodeID   domain.NodeID
	GPUCount domain.GPUCount
}

// PlanResult captures the deterministic scheduling decisions and reservation diffs for one tick.
type PlanResult struct {
	Placements          []Placement
	ReservationsToSet   map[domain.NodeID]domain.TaskID
	ReservationsToClear []domain.NodeID
	TaskWaitReasons     map[domain.TaskID]string
}

type tierKey struct {
	flavor    domain.FlavorName
	totalGPUs domain.GPUCount
}

func normalizeConfig(cfg Config) Config {
	if math.IsNaN(cfg.PriorityStepSec) || math.IsInf(cfg.PriorityStepSec, 0) || cfg.PriorityStepSec <= 0 {
		cfg.PriorityStepSec = DefaultPriorityStepSec
	}
	if cfg.MaxReservedPerTier <= 0 {
		cfg.MaxReservedPerTier = DefaultMaxReservedPerTier
	}
	return cfg
}

func canonicalNodes(raw []NodeSnapshot) ([]NodeSnapshot, map[domain.NodeID]NodeSnapshot) {
	nodeByID := make(map[domain.NodeID]NodeSnapshot, len(raw))
	for _, n := range raw {
		if !n.NodeID.IsValid() || !n.State.IsValid() {
			continue
		}
		if prev, exists := nodeByID[n.NodeID]; exists && !preferDuplicateNode(n, prev) {
			continue
		}
		nodeByID[n.NodeID] = n
	}
	nodes := make([]NodeSnapshot, 0, len(nodeByID))
	for _, n := range nodeByID {
		nodes = append(nodes, n)
	}
	slices.SortFunc(nodes, func(a, b NodeSnapshot) int {
		return cmp.Compare(a.NodeID, b.NodeID)
	})
	return nodes, nodeByID
}

// preferDuplicateNode provides deterministic order-independent resolution if a malformed snapshot repeats a NodeID.
func preferDuplicateNode(cand, prev NodeSnapshot) bool {
	if cand.State.Severity() != prev.State.Severity() {
		return cand.State.Severity() > prev.State.Severity()
	}
	if cand.TotalGPUs != prev.TotalGPUs {
		return cand.TotalGPUs < prev.TotalGPUs
	}
	if cand.FreeGPUs != prev.FreeGPUs {
		return cand.FreeGPUs < prev.FreeGPUs
	}
	return cand.Flavor < prev.Flavor
}

// ValidateSubmission checks whether a task requesting gpuCount GPUs on flavor can ever be
// admitted by any known node in inventory (regardless of current READY/CORDONED/DOWN state).
func ValidateSubmission(gpuCount domain.GPUCount, flavor domain.FlavorName, inventory []NodeSnapshot) error {
	if gpuCount <= 0 || gpuCount > domain.MaxGPUCount {
		return fmt.Errorf("%w: gpu_count must be between 1 and %d", domain.ErrInvalidInput, domain.MaxGPUCount)
	}

	nodes, _ := canonicalNodes(inventory)
	var maxTotalGPUs domain.GPUCount
	foundCompatible := false
	for _, n := range nodes {
		if n.TotalGPUs <= 0 || !flavor.Matches(n.Flavor) {
			continue
		}
		foundCompatible = true
		if n.TotalGPUs > maxTotalGPUs {
			maxTotalGPUs = n.TotalGPUs
		}
	}

	if !foundCompatible || gpuCount > maxTotalGPUs {
		return fmt.Errorf(
			"%w: requested %d GPUs for flavor %q exceeds max compatible node capacity %d",
			domain.ErrInadmissible,
			gpuCount,
			flavor,
			maxTotalGPUs,
		)
	}
	return nil
}

// EffectiveScore computes the uncapped linear-aging scheduling score for task t at time now.
func EffectiveScore(t QueuedTask, now time.Time, cfg Config) float64 {
	norm := normalizeConfig(cfg)
	waitSec := math.Max(0, now.Sub(t.CreatedAt).Seconds())
	return float64(t.Priority)*norm.PriorityStepSec + waitSec
}

// Plan computes deterministic placements, sticky per-tier drain reservation diffs, and wait reasons.
func Plan(snap ClusterSnapshot, cfg Config) PlanResult {
	normCfg := normalizeConfig(cfg)
	state := newPlannerState(snap, normCfg)

	// Step 1: Retain valid existing reservations in deterministic NodeID ASC order.
	state.retainValidReservations(snap.Reservations)

	// Step 2: Sort eligible queued tasks by EffectiveScore DESC, CreatedAt ASC, TaskID ASC.
	state.sortQueuedTasks(snap.Now)

	result := PlanResult{
		TaskWaitReasons: make(map[domain.TaskID]string),
	}

	// Step 3a: Placement fixed-point loop in EffectiveScore DESC order.
	// Whenever fulfilling or auto-unreserving a task releases a node reservation, restart the scan
	// from index 0 so any higher-scored waiting task gets first claim on newly unlocked GPUs.
	placed := make(map[domain.TaskID]bool, len(state.tasks))
	for {
		releasedReservation := false
		for _, task := range state.tasks {
			if placed[task.TaskID] {
				continue
			}
			didPlace, didReleaseRes := state.tryPlaceTask(task, &result)
			if didPlace {
				placed[task.TaskID] = true
				if didReleaseRes {
					releasedReservation = true
					break
				}
			}
		}
		if !releasedReservation {
			break
		}
	}

	// Step 3b: Drain reservation and wait-reason assignment in EffectiveScore DESC order
	// across all remaining unplaced tasks (ensuring highest-scored waiting tasks claim freed tier slots first).
	for _, task := range state.tasks {
		if placed[task.TaskID] {
			continue
		}
		state.assignReservationOrWaitReason(task, &result)
	}

	// Step 4: Emit conflict-free reservation diffs between snap.Reservations and final workingRes.
	result.ReservationsToSet, result.ReservationsToClear = state.finalizeReservationDiffs(snap.Reservations)
	return result
}

type plannerState struct {
	cfg          Config
	nodes        []NodeSnapshot
	nodeByID     map[domain.NodeID]NodeSnapshot
	workingFree  map[domain.NodeID]domain.GPUCount
	tasks        []QueuedTask
	queuedByID   map[domain.TaskID]QueuedTask
	workingRes   map[domain.NodeID]domain.TaskID
	taskRes      map[domain.TaskID]domain.NodeID
	tierResCount map[tierKey]int
}

func newPlannerState(snap ClusterSnapshot, cfg Config) *plannerState {
	nodes, nodeByID := canonicalNodes(snap.Nodes)
	workingFree := make(map[domain.NodeID]domain.GPUCount, len(nodes))
	for _, n := range nodes {
		workingFree[n.NodeID] = clampFree(n.FreeGPUs, n.TotalGPUs)
	}

	queuedByID := make(map[domain.TaskID]QueuedTask, len(snap.QueuedTasks))
	for _, t := range snap.QueuedTasks {
		if !t.TaskID.IsValid() || !t.Priority.IsValid() || t.GPUCount <= 0 || t.GPUCount > domain.MaxGPUCount {
			continue
		}
		if prev, dup := queuedByID[t.TaskID]; dup && !preferDuplicateTask(t, prev) {
			continue
		}
		queuedByID[t.TaskID] = t
	}
	tasks := make([]QueuedTask, 0, len(queuedByID))
	for _, t := range queuedByID {
		tasks = append(tasks, t)
	}

	return &plannerState{
		cfg:          cfg,
		nodes:        nodes,
		nodeByID:     nodeByID,
		workingFree:  workingFree,
		tasks:        tasks,
		queuedByID:   queuedByID,
		workingRes:   make(map[domain.NodeID]domain.TaskID),
		taskRes:      make(map[domain.TaskID]domain.NodeID),
		tierResCount: make(map[tierKey]int),
	}
}

func preferDuplicateTask(cand, prev QueuedTask) bool {
	if !cand.CreatedAt.Equal(prev.CreatedAt) {
		return cand.CreatedAt.Before(prev.CreatedAt)
	}
	if cand.Priority != prev.Priority {
		return cand.Priority > prev.Priority
	}
	if cand.GPUCount != prev.GPUCount {
		return cand.GPUCount > prev.GPUCount
	}
	return cand.Flavor < prev.Flavor
}

func (s *plannerState) retainValidReservations(existing map[domain.NodeID]domain.TaskID) {
	if len(existing) == 0 {
		return
	}
	resNodes := make([]domain.NodeID, 0, len(existing))
	for nodeID := range existing {
		resNodes = append(resNodes, nodeID)
	}
	slices.Sort(resNodes)

	for _, resNode := range resNodes {
		taskID := existing[resNode]
		task, taskOK := s.queuedByID[taskID]
		if !taskOK || task.GPUCount <= 0 {
			continue
		}
		if _, alreadyHolds := s.taskRes[taskID]; alreadyHolds {
			continue
		}
		node, nodeOK := s.nodeByID[resNode]
		if !nodeOK || node.State != domain.NodeReady {
			continue
		}
		if node.TotalGPUs < task.GPUCount || !task.Flavor.Matches(node.Flavor) {
			continue
		}
		s.acquireReservation(taskID, node)
	}
}

func (s *plannerState) sortQueuedTasks(now time.Time) {
	slices.SortFunc(s.tasks, func(a, b QueuedTask) int {
		scoreA := EffectiveScore(a, now, s.cfg)
		scoreB := EffectiveScore(b, now, s.cfg)
		if scoreA != scoreB {
			return cmp.Compare(scoreB, scoreA)
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			if a.CreatedAt.Before(b.CreatedAt) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.TaskID, b.TaskID)
	})
}

func (s *plannerState) tryPlaceTask(task QueuedTask, result *PlanResult) (placed bool, releasedRes bool) {
	// 1. Reserved node ready.
	if resNode, hasRes := s.taskRes[task.TaskID]; hasRes && s.workingFree[resNode] >= task.GPUCount {
		s.placeOnNode(task, resNode, result)
		s.releaseReservation(task.TaskID, resNode)
		return true, true
	}

	// 2. Immediate fit on any unreserved READY compatible node (including early-fit auto-unreserve).
	if best, found := s.pickBestBinpackNode(task); found {
		s.placeOnNode(task, best.NodeID, result)
		if resNode, hasRes := s.taskRes[task.TaskID]; hasRes {
			s.releaseReservation(task.TaskID, resNode)
			return true, true
		}
		return true, false
	}

	return false, false
}

func (s *plannerState) assignReservationOrWaitReason(task QueuedTask, result *PlanResult) {
	if resNode, hasRes := s.taskRes[task.TaskID]; hasRes {
		result.TaskWaitReasons[task.TaskID] = WaitReasonDrainingPrefix + string(resNode)
		return
	}

	if best, found := s.pickBestReservationNode(task); found {
		s.acquireReservation(task.TaskID, best)
		result.TaskWaitReasons[task.TaskID] = WaitReasonDrainingPrefix + string(best.NodeID)
		return
	}

	if s.hasReadyCompatibleNode(task) {
		result.TaskWaitReasons[task.TaskID] = WaitReasonInsufficientFreeGPU
		return
	}
	result.TaskWaitReasons[task.TaskID] = WaitReasonNoReadyNode
}

func (s *plannerState) placeOnNode(task QueuedTask, nodeID domain.NodeID, result *PlanResult) {
	result.Placements = append(result.Placements, Placement{
		TaskID:   task.TaskID,
		NodeID:   nodeID,
		GPUCount: task.GPUCount,
	})
	s.workingFree[nodeID] -= task.GPUCount
}

func (s *plannerState) acquireReservation(taskID domain.TaskID, node NodeSnapshot) {
	s.workingRes[node.NodeID] = taskID
	s.taskRes[taskID] = node.NodeID
	s.tierResCount[tierKey{flavor: node.Flavor, totalGPUs: node.TotalGPUs}]++
}

func (s *plannerState) releaseReservation(taskID domain.TaskID, resNode domain.NodeID) {
	delete(s.workingRes, resNode)
	delete(s.taskRes, taskID)
	node := s.nodeByID[resNode]
	s.tierResCount[tierKey{flavor: node.Flavor, totalGPUs: node.TotalGPUs}]--
}

func (s *plannerState) pickBestBinpackNode(task QueuedTask) (NodeSnapshot, bool) {
	var best NodeSnapshot
	found := false
	for _, n := range s.nodes {
		if n.State != domain.NodeReady {
			continue
		}
		if _, reserved := s.workingRes[n.NodeID]; reserved {
			continue
		}
		if !task.Flavor.Matches(n.Flavor) || n.TotalGPUs < task.GPUCount {
			continue
		}
		if s.workingFree[n.NodeID] < task.GPUCount {
			continue
		}
		if !found || isBetterBinpackCandidate(n, best, s.workingFree[n.NodeID], s.workingFree[best.NodeID], task.GPUCount) {
			best = n
			found = true
		}
	}
	return best, found
}

func (s *plannerState) pickBestReservationNode(task QueuedTask) (NodeSnapshot, bool) {
	var best NodeSnapshot
	found := false
	for _, n := range s.nodes {
		if n.State != domain.NodeReady {
			continue
		}
		if _, reserved := s.workingRes[n.NodeID]; reserved {
			continue
		}
		if !task.Flavor.Matches(n.Flavor) || n.TotalGPUs < task.GPUCount {
			continue
		}
		if s.tierResCount[tierKey{flavor: n.Flavor, totalGPUs: n.TotalGPUs}] >= s.cfg.MaxReservedPerTier {
			continue
		}
		if !found || isBetterReservationCandidate(n, best, s.workingFree[n.NodeID], s.workingFree[best.NodeID]) {
			best = n
			found = true
		}
	}
	return best, found
}

func (s *plannerState) hasReadyCompatibleNode(task QueuedTask) bool {
	for _, n := range s.nodes {
		if n.State == domain.NodeReady && task.Flavor.Matches(n.Flavor) && n.TotalGPUs >= task.GPUCount {
			return true
		}
	}
	return false
}

func (s *plannerState) finalizeReservationDiffs(
	existing map[domain.NodeID]domain.TaskID,
) (map[domain.NodeID]domain.TaskID, []domain.NodeID) {
	toSet := make(map[domain.NodeID]domain.TaskID)
	var toClear []domain.NodeID

	// Clear every existing node reservation that was either removed OR reassigned to a different task.
	// Deleting ReservationsToClear first before inserting ReservationsToSet prevents any PostgreSQL
	// PRIMARY KEY (node_id) or UNIQUE (task_id) conflict even across cyclic multi-node swaps.
	for nodeID, origTaskID := range existing {
		if finalTaskID, stillReserved := s.workingRes[nodeID]; !stillReserved || finalTaskID != origTaskID {
			toClear = append(toClear, nodeID)
		}
	}
	slices.Sort(toClear)

	for nodeID, finalTaskID := range s.workingRes {
		if origTaskID, hadOrig := existing[nodeID]; !hadOrig || origTaskID != finalTaskID {
			toSet[nodeID] = finalTaskID
		}
	}
	return toSet, toClear
}

func nonNegUint64(v domain.GPUCount) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

func isBetterBinpackCandidate(cand, best NodeSnapshot, candFree, bestFree, req domain.GPUCount) bool {
	candNewUsed := nonNegUint64(cand.TotalGPUs - candFree + req)
	bestNewUsed := nonNegUint64(best.TotalGPUs - bestFree + req)
	lhsHi, lhsLo := bits.Mul64(candNewUsed, nonNegUint64(best.TotalGPUs))
	rhsHi, rhsLo := bits.Mul64(bestNewUsed, nonNegUint64(cand.TotalGPUs))
	if lhsHi != rhsHi {
		return lhsHi > rhsHi
	}
	if lhsLo != rhsLo {
		return lhsLo > rhsLo
	}
	if cand.TotalGPUs != best.TotalGPUs {
		return cand.TotalGPUs < best.TotalGPUs
	}
	return cand.NodeID < best.NodeID
}

func isBetterReservationCandidate(cand, best NodeSnapshot, candFree, bestFree domain.GPUCount) bool {
	if cand.TotalGPUs != best.TotalGPUs {
		return cand.TotalGPUs < best.TotalGPUs
	}
	if candFree != bestFree {
		return candFree > bestFree
	}
	return cand.NodeID < best.NodeID
}

func clampFree(free, total domain.GPUCount) domain.GPUCount {
	if total <= 0 || free < 0 {
		return 0
	}
	if free > total {
		return total
	}
	return free
}
