package coordinator

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Chends123/mini-acp/internal/domain"
)

type invNode struct {
	nodeID     domain.NodeID
	flavor     domain.FlavorName
	totalGPUs  domain.GPUCount
	adminState *domain.NodeState
	k8sState   domain.NodeState
	state      domain.NodeState
	nodeEpoch  int64
}

type invSlot struct {
	nodeID    domain.NodeID
	slotIndex int
	taskID    *domain.TaskID
	attemptNo *int
}

type invTask struct {
	taskID         domain.TaskID
	gpuCount       domain.GPUCount
	flavor         domain.FlavorName
	status         domain.TaskStatus
	assignedNodeID *domain.NodeID
	currentAttempt int
	hasStartedAt   bool
	hasFinishedAt  bool
}

type invAttempt struct {
	taskID        domain.TaskID
	attemptNo     int
	nodeID        domain.NodeID
	nodeEpoch     int64
	gpuIndices    []int
	status        domain.AttemptStatus
	hasFinishedAt bool
}

type invReservation struct {
	nodeID domain.NodeID
	taskID domain.TaskID
}

type invSnapshot struct {
	nodes        map[domain.NodeID]invNode
	slots        []invSlot
	tasks        map[domain.TaskID]invTask
	allAttempts  []invAttempt
	reservations []invReservation
}

type invTierKey struct {
	flavor    domain.FlavorName
	totalGPUs domain.GPUCount
}

// AssertInvariants verifies all cross-table PostgreSQL invariants inside a single
// REPEATABLE READ READ ONLY MVCC snapshot.
func (c *Coordinator) AssertInvariants(ctx context.Context) error {
	return c.withReadOnlySnapshot(ctx, func(tx pgx.Tx) error {
		snap, err := loadInvariantSnapshotTx(ctx, tx)
		if err != nil {
			return err
		}
		var errs []error
		errs = append(errs, verifyNodesAndSlots(snap)...)
		errs = append(errs, verifyNoSplitNodeAllocations(snap)...)
		errs = append(errs, verifyRunningBijection(snap)...)
		errs = append(errs, verifyReservations(snap, c.cfg.Policy.MaxReservedPerTier)...)
		return errors.Join(errs...)
	})
}

func loadInvariantSnapshotTx(ctx context.Context, tx pgx.Tx) (invSnapshot, error) {
	nodes, err := loadInvNodesTx(ctx, tx)
	if err != nil {
		return invSnapshot{}, err
	}
	slots, err := loadInvSlotsTx(ctx, tx)
	if err != nil {
		return invSnapshot{}, err
	}
	tasks, err := loadInvTasksTx(ctx, tx)
	if err != nil {
		return invSnapshot{}, err
	}
	attempts, err := loadInvAllAttemptsTx(ctx, tx)
	if err != nil {
		return invSnapshot{}, err
	}
	reservations, err := loadInvReservationsTx(ctx, tx)
	if err != nil {
		return invSnapshot{}, err
	}
	return invSnapshot{
		nodes:        nodes,
		slots:        slots,
		tasks:        tasks,
		allAttempts:  attempts,
		reservations: reservations,
	}, nil
}

func loadInvNodesTx(ctx context.Context, tx pgx.Tx) (map[domain.NodeID]invNode, error) {
	rows, err := tx.Query(ctx, `
		SELECT node_id, flavor, total_gpus, admin_state, k8s_state, state, node_epoch
		FROM nodes
		ORDER BY node_id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("invariant query nodes: %w", err)
	}
	defer rows.Close()

	nodes := make(map[domain.NodeID]invNode)
	for rows.Next() {
		var (
			nodeID     string
			flavor     string
			totalGPUs  int
			adminState *string
			k8sState   string
			state      string
			nodeEpoch  int64
		)
		if err := rows.Scan(&nodeID, &flavor, &totalGPUs, &adminState, &k8sState, &state, &nodeEpoch); err != nil {
			return nil, fmt.Errorf("invariant scan node: %w", err)
		}
		id := domain.NodeID(nodeID)
		nodes[id] = invNode{
			nodeID:     id,
			flavor:     domain.FlavorName(flavor),
			totalGPUs:  domain.GPUCount(totalGPUs),
			adminState: nodeStatePtrFromString(adminState),
			k8sState:   domain.NodeState(k8sState),
			state:      domain.NodeState(state),
			nodeEpoch:  nodeEpoch,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invariant iterate nodes: %w", err)
	}
	return nodes, nil
}

func loadInvSlotsTx(ctx context.Context, tx pgx.Tx) ([]invSlot, error) {
	rows, err := tx.Query(ctx, `
		SELECT node_id, slot_index, task_id, attempt_no
		FROM gpu_slots
		ORDER BY node_id ASC, slot_index ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("invariant query gpu_slots: %w", err)
	}
	defer rows.Close()

	var slots []invSlot
	for rows.Next() {
		var (
			nodeID    string
			slotIndex int
			taskIDRaw pgtype.UUID
			attemptNo *int
		)
		if err := rows.Scan(&nodeID, &slotIndex, &taskIDRaw, &attemptNo); err != nil {
			return nil, fmt.Errorf("invariant scan gpu_slot: %w", err)
		}
		taskID, err := pgUUIDToTaskIDPtr(taskIDRaw)
		if err != nil {
			return nil, fmt.Errorf("invariant parse slot task_id: %w", err)
		}
		slots = append(slots, invSlot{
			nodeID:    domain.NodeID(nodeID),
			slotIndex: slotIndex,
			taskID:    taskID,
			attemptNo: attemptNo,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invariant iterate gpu_slots: %w", err)
	}
	return slots, nil
}

func loadInvTasksTx(ctx context.Context, tx pgx.Tx) (map[domain.TaskID]invTask, error) {
	rows, err := tx.Query(ctx, `
		SELECT task_id, gpu_count, flavor, status, assigned_node_id, current_attempt,
		       (started_at IS NOT NULL) AS has_started_at,
		       (finished_at IS NOT NULL) AS has_finished_at
		FROM tasks
	`)
	if err != nil {
		return nil, fmt.Errorf("invariant query tasks: %w", err)
	}
	defer rows.Close()

	tasks := make(map[domain.TaskID]invTask)
	for rows.Next() {
		var (
			taskID         domain.TaskID
			gpuCount       int
			flavor         string
			status         string
			assignedNodeID *string
			currentAttempt int
			hasStartedAt   bool
			hasFinishedAt  bool
		)
		if err := rows.Scan(&taskID, &gpuCount, &flavor, &status, &assignedNodeID, &currentAttempt, &hasStartedAt, &hasFinishedAt); err != nil {
			return nil, fmt.Errorf("invariant scan task: %w", err)
		}
		tasks[taskID] = invTask{
			taskID:         taskID,
			gpuCount:       domain.GPUCount(gpuCount),
			flavor:         domain.FlavorName(flavor),
			status:         domain.TaskStatus(status),
			assignedNodeID: nodeIDPtrFromString(assignedNodeID),
			currentAttempt: currentAttempt,
			hasStartedAt:   hasStartedAt,
			hasFinishedAt:  hasFinishedAt,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invariant iterate tasks: %w", err)
	}
	return tasks, nil
}

func loadInvAllAttemptsTx(ctx context.Context, tx pgx.Tx) ([]invAttempt, error) {
	rows, err := tx.Query(ctx, `
		SELECT task_id, attempt_no, node_id, node_epoch, gpu_indices, status,
		       (finished_at IS NOT NULL) AS has_finished_at
		FROM task_attempts
		ORDER BY task_id ASC, attempt_no ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("invariant query task_attempts: %w", err)
	}
	defer rows.Close()

	var attempts []invAttempt
	for rows.Next() {
		var (
			taskID        domain.TaskID
			attemptNo     int
			nodeID        string
			nodeEpoch     int64
			gpuIndices32  []int32
			status        string
			hasFinishedAt bool
		)
		if err := rows.Scan(&taskID, &attemptNo, &nodeID, &nodeEpoch, &gpuIndices32, &status, &hasFinishedAt); err != nil {
			return nil, fmt.Errorf("invariant scan attempt: %w", err)
		}
		attempts = append(attempts, invAttempt{
			taskID:        taskID,
			attemptNo:     attemptNo,
			nodeID:        domain.NodeID(nodeID),
			nodeEpoch:     nodeEpoch,
			gpuIndices:    int32SliceToInt(gpuIndices32),
			status:        domain.AttemptStatus(status),
			hasFinishedAt: hasFinishedAt,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invariant iterate task_attempts: %w", err)
	}
	return attempts, nil
}

func loadInvReservationsTx(ctx context.Context, tx pgx.Tx) ([]invReservation, error) {
	rows, err := tx.Query(ctx, `
		SELECT node_id, task_id
		FROM node_reservations
		ORDER BY node_id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("invariant query node_reservations: %w", err)
	}
	defer rows.Close()

	var res []invReservation
	for rows.Next() {
		var (
			nodeID string
			taskID domain.TaskID
		)
		if err := rows.Scan(&nodeID, &taskID); err != nil {
			return nil, fmt.Errorf("invariant scan node_reservation: %w", err)
		}
		res = append(res, invReservation{
			nodeID: domain.NodeID(nodeID),
			taskID: taskID,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invariant iterate node_reservations: %w", err)
	}
	return res, nil
}

func verifyNodesAndSlots(snap invSnapshot) []error {
	var errs []error
	slotsByNode := make(map[domain.NodeID][]invSlot, len(snap.nodes))

	for _, slot := range snap.slots {
		if _, ok := snap.nodes[slot.nodeID]; !ok {
			errs = append(errs, fmt.Errorf("gpu_slot (%s, %d) references missing node", slot.nodeID, slot.slotIndex))
			continue
		}
		if (slot.taskID == nil) != (slot.attemptNo == nil) {
			errs = append(errs, fmt.Errorf("gpu_slot (%s, %d) has inconsistent task_id/attempt_no nullability", slot.nodeID, slot.slotIndex))
		}
		slotsByNode[slot.nodeID] = append(slotsByNode[slot.nodeID], slot)
	}

	for _, node := range snap.nodes {
		expectedState := domain.EffectiveNodeState(node.adminState, node.k8sState)
		if node.state != expectedState {
			errs = append(errs, fmt.Errorf(
				"node %s state=%s does not match EffectiveNodeState(admin=%v, k8s=%s)=%s",
				node.nodeID, node.state, node.adminState, node.k8sState, expectedState,
			))
		}

		nodeSlots := slotsByNode[node.nodeID]
		if len(nodeSlots) != int(node.totalGPUs) {
			errs = append(errs, fmt.Errorf("node %s has %d gpu_slots rows, expected total_gpus=%d", node.nodeID, len(nodeSlots), node.totalGPUs))
		}

		allocated := 0
		for i, slot := range nodeSlots {
			if slot.slotIndex != i {
				errs = append(errs, fmt.Errorf("node %s gpu_slots missing contiguous index %d (found %d)", node.nodeID, i, slot.slotIndex))
				break
			}
			if slot.taskID != nil {
				allocated++
			}
		}
		if allocated > int(node.totalGPUs) {
			errs = append(errs, fmt.Errorf("node %s has %d allocated slots exceeding total_gpus=%d", node.nodeID, allocated, node.totalGPUs))
		}
		if node.state == domain.NodeDown && allocated > 0 {
			errs = append(errs, fmt.Errorf("DOWN node %s still has %d allocated gpu_slots", node.nodeID, allocated))
		}
	}
	return errs
}

func verifyNoSplitNodeAllocations(snap invSnapshot) []error {
	var errs []error
	nodeByTask := make(map[domain.TaskID]domain.NodeID)
	reported := make(map[domain.TaskID]bool)

	for _, slot := range snap.slots {
		if slot.taskID == nil {
			continue
		}
		taskID := *slot.taskID
		if prevNode, seen := nodeByTask[taskID]; seen && prevNode != slot.nodeID {
			if !reported[taskID] {
				errs = append(errs, fmt.Errorf("task %s is split across multiple nodes (%s and %s)", taskID, prevNode, slot.nodeID))
				reported[taskID] = true
			}
		} else {
			nodeByTask[taskID] = slot.nodeID
		}
	}
	return errs
}

func verifyRunningBijection(snap invSnapshot) []error {
	var errs []error

	slotsByTask := make(map[domain.TaskID][]invSlot)
	for _, slot := range snap.slots {
		if slot.taskID == nil {
			continue
		}
		taskID := *slot.taskID
		slotsByTask[taskID] = append(slotsByTask[taskID], slot)
		task, exists := snap.tasks[taskID]
		if !exists {
			errs = append(errs, fmt.Errorf("gpu_slot (%s, %d) references missing task %s", slot.nodeID, slot.slotIndex, taskID))
		} else if task.status != domain.TaskRunning {
			errs = append(errs, fmt.Errorf("non-RUNNING task %s (status=%s) holds gpu_slot (%s, %d)", taskID, task.status, slot.nodeID, slot.slotIndex))
		}
	}

	attemptsByTask := make(map[domain.TaskID][]invAttempt)
	for _, att := range snap.allAttempts {
		if _, nodeOK := snap.nodes[att.nodeID]; !nodeOK {
			errs = append(errs, fmt.Errorf("attempt (%s, %d) references missing node %s", att.taskID, att.attemptNo, att.nodeID))
		}
		task, exists := snap.tasks[att.taskID]
		if !exists {
			errs = append(errs, fmt.Errorf("attempt (%s, %d) references missing task", att.taskID, att.attemptNo))
			continue
		}
		if att.attemptNo > task.currentAttempt {
			errs = append(errs, fmt.Errorf("attempt (%s, %d) exceeds task current_attempt=%d", att.taskID, att.attemptNo, task.currentAttempt))
		}
		if att.status == domain.AttemptRunning {
			attemptsByTask[att.taskID] = append(attemptsByTask[att.taskID], att)
			if task.status != domain.TaskRunning {
				errs = append(errs, fmt.Errorf("non-RUNNING task %s (status=%s) has RUNNING attempt %d", att.taskID, task.status, att.attemptNo))
			}
			if att.hasFinishedAt {
				errs = append(errs, fmt.Errorf("RUNNING attempt (%s, %d) has non-NULL finished_at", att.taskID, att.attemptNo))
			}
		} else if !att.hasFinishedAt {
			errs = append(errs, fmt.Errorf("terminal attempt (%s, %d) status=%s missing finished_at", att.taskID, att.attemptNo, att.status))
		}
	}

	for _, task := range snap.tasks {
		if task.assignedNodeID != nil {
			if _, ok := snap.nodes[*task.assignedNodeID]; !ok {
				errs = append(errs, fmt.Errorf("task %s assigned_node_id=%s references missing node", task.taskID, *task.assignedNodeID))
			}
		}
		if task.status == domain.TaskQueued {
			if task.assignedNodeID != nil {
				errs = append(errs, fmt.Errorf("QUEUED task %s still has assigned_node_id=%s", task.taskID, *task.assignedNodeID))
			}
			if task.hasStartedAt || task.hasFinishedAt {
				errs = append(errs, fmt.Errorf("QUEUED task %s has started_at or finished_at set", task.taskID))
			}
			continue
		}
		if task.status != domain.TaskRunning {
			if !task.hasFinishedAt {
				errs = append(errs, fmt.Errorf("terminal task %s (status=%s) missing finished_at", task.taskID, task.status))
			}
			continue
		}
		if !task.hasStartedAt || task.hasFinishedAt {
			errs = append(errs, fmt.Errorf("RUNNING task %s has invalid timestamp state (started=%v, finished=%v)", task.taskID, task.hasStartedAt, task.hasFinishedAt))
		}
		errs = append(errs, verifySingleRunningTask(snap.nodes, task, attemptsByTask[task.taskID], slotsByTask[task.taskID])...)
	}
	return errs
}

func verifySingleRunningTask(
	nodes map[domain.NodeID]invNode,
	task invTask,
	attempts []invAttempt,
	slots []invSlot,
) []error {
	var errs []error

	if task.assignedNodeID == nil {
		errs = append(errs, fmt.Errorf("RUNNING task %s has NULL assigned_node_id", task.taskID))
		return errs
	}
	assignedNode, ok := nodes[*task.assignedNodeID]
	if !ok {
		errs = append(errs, fmt.Errorf("RUNNING task %s assigned to missing node %s", task.taskID, *task.assignedNodeID))
	} else if assignedNode.state == domain.NodeDown {
		errs = append(errs, fmt.Errorf("RUNNING task %s assigned to DOWN node %s", task.taskID, assignedNode.nodeID))
	}
	if task.currentAttempt < 1 {
		errs = append(errs, fmt.Errorf("RUNNING task %s has invalid current_attempt=%d", task.taskID, task.currentAttempt))
	}

	if len(attempts) != 1 {
		errs = append(errs, fmt.Errorf("RUNNING task %s has %d RUNNING attempts, expected 1", task.taskID, len(attempts)))
		return errs
	}
	att := attempts[0]
	if att.attemptNo != task.currentAttempt || att.nodeID != *task.assignedNodeID {
		errs = append(errs, fmt.Errorf(
			"RUNNING task %s (attempt=%d, node=%s) disagrees with RUNNING attempt (attempt=%d, node=%s)",
			task.taskID, task.currentAttempt, *task.assignedNodeID, att.attemptNo, att.nodeID,
		))
	}
	if ok && att.nodeEpoch != assignedNode.nodeEpoch {
		errs = append(errs, fmt.Errorf(
			"RUNNING attempt (%s, %d) node_epoch=%d disagrees with node %s node_epoch=%d",
			task.taskID, att.attemptNo, att.nodeEpoch, assignedNode.nodeID, assignedNode.nodeEpoch,
		))
	}

	if len(slots) != int(task.gpuCount) {
		errs = append(errs, fmt.Errorf("RUNNING task %s holds %d gpu_slots, expected gpu_count=%d", task.taskID, len(slots), task.gpuCount))
	}

	slotIndices := make([]int, 0, len(slots))
	for _, s := range slots {
		if s.nodeID != *task.assignedNodeID {
			errs = append(errs, fmt.Errorf("RUNNING task %s holds slot on %s, assigned to %s", task.taskID, s.nodeID, *task.assignedNodeID))
		}
		if s.attemptNo == nil || *s.attemptNo != task.currentAttempt {
			errs = append(errs, fmt.Errorf("RUNNING task %s slot (%s, %d) attempt_no does not match current_attempt=%d", task.taskID, s.nodeID, s.slotIndex, task.currentAttempt))
		}
		slotIndices = append(slotIndices, s.slotIndex)
	}
	slices.Sort(slotIndices)

	attIndices := slices.Clone(att.gpuIndices)
	slices.Sort(attIndices)
	if !slices.Equal(slotIndices, attIndices) {
		errs = append(errs, fmt.Errorf("RUNNING task %s gpu_slots %v != attempt gpu_indices %v", task.taskID, slotIndices, attIndices))
	}
	return errs
}

func verifyReservations(snap invSnapshot, maxReservedPerTier int) []error {
	var errs []error
	tierCounts := make(map[invTierKey]int)
	seenTasks := make(map[domain.TaskID]domain.NodeID)

	for _, r := range snap.reservations {
		if prevNode, dup := seenTasks[r.taskID]; dup {
			errs = append(errs, fmt.Errorf("task %s holds duplicate reservations on %s and %s", r.taskID, prevNode, r.nodeID))
		} else {
			seenTasks[r.taskID] = r.nodeID
		}

		node, nodeOK := snap.nodes[r.nodeID]
		if !nodeOK {
			errs = append(errs, fmt.Errorf("reservation on missing node %s", r.nodeID))
			continue
		}
		if node.state != domain.NodeReady {
			errs = append(errs, fmt.Errorf("reservation on non-READY node %s (state=%s)", r.nodeID, node.state))
		}

		task, taskOK := snap.tasks[r.taskID]
		if !taskOK {
			errs = append(errs, fmt.Errorf("reservation on node %s references missing task %s", r.nodeID, r.taskID))
		} else {
			if task.status != domain.TaskQueued {
				errs = append(errs, fmt.Errorf("reservation on node %s references non-QUEUED task %s (status=%s)", r.nodeID, r.taskID, task.status))
			}
			if task.gpuCount > node.totalGPUs {
				errs = append(errs, fmt.Errorf("reservation on node %s (total=%d) cannot fit task %s (gpu_count=%d)", r.nodeID, node.totalGPUs, r.taskID, task.gpuCount))
			}
			if !task.flavor.Matches(node.flavor) {
				errs = append(errs, fmt.Errorf("reservation on node %s (flavor=%q) does not match task %s (flavor=%q)", r.nodeID, node.flavor, r.taskID, task.flavor))
			}
		}

		tier := invTierKey{flavor: node.flavor, totalGPUs: node.totalGPUs}
		tierCounts[tier]++
		if tierCounts[tier] > maxReservedPerTier {
			errs = append(errs, fmt.Errorf("tier (%s, %d) has %d reservations exceeding cap %d", tier.flavor, tier.totalGPUs, tierCounts[tier], maxReservedPerTier))
		}
	}
	return errs
}
