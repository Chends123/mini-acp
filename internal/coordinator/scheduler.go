package coordinator

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/policy"
)

type scheduleSnapshotData struct {
	snap               policy.ClusterSnapshot
	nodeEpochByID      map[domain.NodeID]int64
	currentWaitByTask  map[domain.TaskID]string
	currentAttemptByID map[domain.TaskID]int
	createdAtByID      map[domain.TaskID]time.Time
}

// RunScheduleOnce executes one opportunistic scheduling pass under non-blocking advisory
// lock 1001. If another worker holds lock 1001, it rolls back immediately and returns (0, nil).
func (c *Coordinator) RunScheduleOnce(ctx context.Context) (int, error) {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin schedule transaction: %w", err)
	}
	defer rollbackTx(tx)

	if err := setLocalLockTimeout(ctx, tx, c.cfg.LockTimeout); err != nil {
		return 0, err
	}

	var acquired bool
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", advisoryLockState).Scan(&acquired); err != nil {
		return 0, fmt.Errorf("try schedule advisory lock: %w", err)
	}
	if !acquired {
		return 0, nil
	}

	now, err := queryNow(ctx, tx)
	if err != nil {
		return 0, err
	}

	data, err := loadScheduleSnapshotTx(ctx, tx, now)
	if err != nil {
		return 0, err
	}

	plan := policy.Plan(data.snap, c.cfg.Policy)

	if err := applyReservationDiffsTx(ctx, tx, now, plan); err != nil {
		return 0, err
	}
	if err := applyWaitReasonsTx(ctx, tx, now, plan.TaskWaitReasons, data.currentWaitByTask); err != nil {
		return 0, err
	}
	if err := applyPlacementsTx(ctx, tx, now, plan.Placements, data.nodeEpochByID, data.currentAttemptByID, data.createdAtByID); err != nil {
		return 0, err
	}

	if len(plan.Placements) > 0 {
		if err := notifyWake(ctx, tx, string(WakeK8s)); err != nil {
			return 0, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit schedule transaction: %w", err)
	}
	return len(plan.Placements), nil
}

func loadScheduleSnapshotTx(ctx context.Context, tx pgx.Tx, now time.Time) (scheduleSnapshotData, error) {
	nodes, nodeEpochByID, err := loadLockedNodesTx(ctx, tx)
	if err != nil {
		return scheduleSnapshotData{}, err
	}

	reservations, err := loadLockedReservationsTx(ctx, tx)
	if err != nil {
		return scheduleSnapshotData{}, err
	}

	freeByNode, err := loadFreeGPUsByNodeTx(ctx, tx)
	if err != nil {
		return scheduleSnapshotData{}, err
	}
	for i := range nodes {
		nodes[i].FreeGPUs = freeByNode[nodes[i].NodeID]
	}

	queuedTasks, currentWaitByTask, currentAttemptByID, createdAtByID, err := loadLockedQueuedTasksTx(ctx, tx)
	if err != nil {
		return scheduleSnapshotData{}, err
	}
	// Ensure snap.Now is never behind any queued task's created_at if submitted just after queryNow.
	for _, qt := range queuedTasks {
		if now.Before(qt.CreatedAt) {
			now = qt.CreatedAt
		}
	}

	return scheduleSnapshotData{
		snap: policy.ClusterSnapshot{
			Now:          now,
			Nodes:        nodes,
			QueuedTasks:  queuedTasks,
			Reservations: reservations,
		},
		nodeEpochByID:      nodeEpochByID,
		currentWaitByTask:  currentWaitByTask,
		currentAttemptByID: currentAttemptByID,
		createdAtByID:      createdAtByID,
	}, nil
}

func loadLockedNodesTx(ctx context.Context, tx pgx.Tx) ([]policy.NodeSnapshot, map[domain.NodeID]int64, error) {
	rows, err := tx.Query(ctx, `
		SELECT node_id, flavor, total_gpus, state, node_epoch
		FROM nodes
		ORDER BY node_id ASC
		FOR UPDATE
	`)
	if err != nil {
		return nil, nil, fmt.Errorf("lock nodes for scheduling: %w", err)
	}
	defer rows.Close()

	var nodes []policy.NodeSnapshot
	epochs := make(map[domain.NodeID]int64)
	for rows.Next() {
		var (
			nodeID    string
			flavor    string
			totalGPUs int
			state     string
			epoch     int64
		)
		if err := rows.Scan(&nodeID, &flavor, &totalGPUs, &state, &epoch); err != nil {
			return nil, nil, fmt.Errorf("scan locked node: %w", err)
		}
		id := domain.NodeID(nodeID)
		nodes = append(nodes, policy.NodeSnapshot{
			NodeID:    id,
			Flavor:    domain.FlavorName(flavor),
			TotalGPUs: domain.GPUCount(totalGPUs),
			State:     domain.NodeState(state),
		})
		epochs[id] = epoch
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate locked nodes: %w", err)
	}
	return nodes, epochs, nil
}

func loadLockedReservationsTx(ctx context.Context, tx pgx.Tx) (map[domain.NodeID]domain.TaskID, error) {
	rows, err := tx.Query(ctx, `
		SELECT node_id, task_id
		FROM node_reservations
		ORDER BY node_id ASC
		FOR UPDATE
	`)
	if err != nil {
		return nil, fmt.Errorf("lock node_reservations: %w", err)
	}
	defer rows.Close()

	res := make(map[domain.NodeID]domain.TaskID)
	for rows.Next() {
		var (
			nodeID string
			taskID domain.TaskID
		)
		if err := rows.Scan(&nodeID, &taskID); err != nil {
			return nil, fmt.Errorf("scan node_reservation: %w", err)
		}
		res[domain.NodeID(nodeID)] = taskID
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate node_reservations: %w", err)
	}
	return res, nil
}

func loadFreeGPUsByNodeTx(ctx context.Context, tx pgx.Tx) (map[domain.NodeID]domain.GPUCount, error) {
	rows, err := tx.Query(ctx, `
		SELECT node_id, COUNT(*) FILTER (WHERE task_id IS NULL) AS free_gpus
		FROM gpu_slots
		GROUP BY node_id
	`)
	if err != nil {
		return nil, fmt.Errorf("query free gpu slots: %w", err)
	}
	defer rows.Close()

	free := make(map[domain.NodeID]domain.GPUCount)
	for rows.Next() {
		var (
			nodeID   string
			freeGPUs int
		)
		if err := rows.Scan(&nodeID, &freeGPUs); err != nil {
			return nil, fmt.Errorf("scan free gpu count: %w", err)
		}
		free[domain.NodeID(nodeID)] = domain.GPUCount(freeGPUs)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate free gpu counts: %w", err)
	}
	return free, nil
}

func loadLockedQueuedTasksTx(
	ctx context.Context,
	tx pgx.Tx,
) ([]policy.QueuedTask, map[domain.TaskID]string, map[domain.TaskID]int, map[domain.TaskID]time.Time, error) {
	rows, err := tx.Query(ctx, `
		SELECT task_id, gpu_count, flavor, priority, created_at, wait_reason, current_attempt
		FROM tasks
		WHERE status = 'QUEUED'
		ORDER BY created_at ASC, task_id ASC
		FOR UPDATE
	`)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("lock queued tasks: %w", err)
	}
	defer rows.Close()

	var queued []policy.QueuedTask
	waitReasons := make(map[domain.TaskID]string)
	attempts := make(map[domain.TaskID]int)
	createdAts := make(map[domain.TaskID]time.Time)
	for rows.Next() {
		var (
			taskID         domain.TaskID
			gpuCount       int
			flavor         string
			priority       int
			createdAt      time.Time
			waitReason     string
			currentAttempt int
		)
		if err := rows.Scan(&taskID, &gpuCount, &flavor, &priority, &createdAt, &waitReason, &currentAttempt); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("scan queued task: %w", err)
		}
		queued = append(queued, policy.QueuedTask{
			TaskID:    taskID,
			GPUCount:  domain.GPUCount(gpuCount),
			Flavor:    domain.FlavorName(flavor),
			Priority:  domain.Priority(priority),
			CreatedAt: createdAt,
		})
		waitReasons[taskID] = waitReason
		attempts[taskID] = currentAttempt
		createdAts[taskID] = createdAt
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("iterate queued tasks: %w", err)
	}
	return queued, waitReasons, attempts, createdAts, nil
}

func applyReservationDiffsTx(ctx context.Context, tx pgx.Tx, now time.Time, plan policy.PlanResult) error {
	if len(plan.ReservationsToClear) > 0 {
		clearIDs := make([]string, len(plan.ReservationsToClear))
		for i, nodeID := range plan.ReservationsToClear {
			clearIDs[i] = string(nodeID)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM node_reservations WHERE node_id = ANY($1::text[])`, clearIDs); err != nil {
			return fmt.Errorf("clear node_reservations: %w", err)
		}
	}

	if len(plan.ReservationsToSet) == 0 {
		return nil
	}
	nodeIDs := make([]domain.NodeID, 0, len(plan.ReservationsToSet))
	for nodeID := range plan.ReservationsToSet {
		nodeIDs = append(nodeIDs, nodeID)
	}
	slices.Sort(nodeIDs)

	for _, nodeID := range nodeIDs {
		taskID := plan.ReservationsToSet[nodeID]
		if _, err := tx.Exec(ctx, `
			INSERT INTO node_reservations (node_id, task_id, reserved_at)
			VALUES ($1, $2, $3)
		`, string(nodeID), taskID, now); err != nil {
			return fmt.Errorf("insert node_reservation (%s -> %s): %w", nodeID, taskID, err)
		}
	}
	return nil
}

func applyWaitReasonsTx(
	ctx context.Context,
	tx pgx.Tx,
	now time.Time,
	nextReasons map[domain.TaskID]string,
	currentReasons map[domain.TaskID]string,
) error {
	if len(nextReasons) == 0 {
		return nil
	}
	taskIDs := make([]domain.TaskID, 0, len(nextReasons))
	for taskID := range nextReasons {
		taskIDs = append(taskIDs, taskID)
	}
	slices.Sort(taskIDs)

	for _, taskID := range taskIDs {
		reason := nextReasons[taskID]
		if reason == currentReasons[taskID] {
			continue
		}
		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET wait_reason = $2, updated_at = $3
			WHERE task_id = $1 AND status = 'QUEUED'
		`, taskID, reason, now); err != nil {
			return fmt.Errorf("update wait_reason for task %s: %w", taskID, err)
		}
	}
	return nil
}

func applyPlacementsTx(
	ctx context.Context,
	tx pgx.Tx,
	now time.Time,
	placements []policy.Placement,
	nodeEpochByID map[domain.NodeID]int64,
	currentAttemptByID map[domain.TaskID]int,
	createdAtByID map[domain.TaskID]time.Time,
) error {
	for _, p := range placements {
		createdAt := createdAtByID[p.TaskID]
		startedAt := clampNotBefore(now, &createdAt)

		slots, err := selectFreeSlotsForUpdateTx(ctx, tx, p.NodeID, p.GPUCount)
		if err != nil {
			return err
		}
		if len(slots) != int(p.GPUCount) {
			return fmt.Errorf(
				"scheduler invariant mismatch: node %s had %d free slots, expected %d for task %s",
				p.NodeID, len(slots), p.GPUCount, p.TaskID,
			)
		}

		attemptNo := domain.AttemptNo(currentAttemptByID[p.TaskID] + 1)
		jobName, err := domain.FormatJobName(p.TaskID, attemptNo)
		if err != nil {
			return fmt.Errorf("format job name for %s/%d: %w", p.TaskID, attemptNo, err)
		}

		tag, err := tx.Exec(ctx, `
			UPDATE gpu_slots
			SET task_id = $1, attempt_no = $2, updated_at = $3
			WHERE node_id = $4 AND slot_index = ANY($5::integer[])
		`, p.TaskID, int(attemptNo), startedAt, string(p.NodeID), slots)
		if err != nil {
			return fmt.Errorf("allocate gpu_slots on %s for task %s: %w", p.NodeID, p.TaskID, err)
		}
		if tag.RowsAffected() != int64(p.GPUCount) {
			return fmt.Errorf(
				"allocated %d gpu_slots on %s for task %s, expected %d",
				tag.RowsAffected(), p.NodeID, p.TaskID, p.GPUCount,
			)
		}

		taskTag, err := tx.Exec(ctx, `
			UPDATE tasks
			SET status = 'RUNNING',
			    wait_reason = '',
			    assigned_node_id = $2,
			    current_attempt = $3,
			    started_at = $4,
			    finished_at = NULL,
			    updated_at = $4
			WHERE task_id = $1 AND status = 'QUEUED'
		`, p.TaskID, string(p.NodeID), int(attemptNo), startedAt)
		if err != nil {
			return fmt.Errorf("transition task %s to RUNNING: %w", p.TaskID, err)
		}
		if taskTag.RowsAffected() != 1 {
			return fmt.Errorf("transitioned %d task rows for %s, expected 1", taskTag.RowsAffected(), p.TaskID)
		}

		nodeEpoch := nodeEpochByID[p.NodeID]
		if _, err := tx.Exec(ctx, `
			INSERT INTO task_attempts (
				task_id, attempt_no, job_name, node_id, node_epoch,
				gpu_indices, status, k8s_phase, evict_reason, started_at
			) VALUES (
				$1, $2, $3, $4, $5,
				$6::integer[], 'RUNNING', 'Pending', '', $7
			)
		`, p.TaskID, int(attemptNo), jobName, string(p.NodeID), nodeEpoch, slots, startedAt); err != nil {
			return fmt.Errorf("insert task_attempt for %s/%d: %w", p.TaskID, attemptNo, err)
		}
	}
	return nil
}

func selectFreeSlotsForUpdateTx(ctx context.Context, tx pgx.Tx, nodeID domain.NodeID, count domain.GPUCount) ([]int32, error) {
	rows, err := tx.Query(ctx, `
		SELECT slot_index
		FROM gpu_slots
		WHERE node_id = $1 AND task_id IS NULL
		ORDER BY slot_index ASC
		LIMIT $2
		FOR UPDATE
	`, string(nodeID), int(count))
	if err != nil {
		return nil, fmt.Errorf("select free gpu_slots on %s: %w", nodeID, err)
	}
	defer rows.Close()

	slots := make([]int32, 0, count)
	for rows.Next() {
		var idx int32
		if err := rows.Scan(&idx); err != nil {
			return nil, fmt.Errorf("scan free slot_index on %s: %w", nodeID, err)
		}
		slots = append(slots, idx)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate free gpu_slots on %s: %w", nodeID, err)
	}
	return slots, nil
}
