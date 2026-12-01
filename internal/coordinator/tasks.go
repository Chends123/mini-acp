package coordinator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/policy"
)

const taskViewColumns = `
	t.task_id, t.name, t.gpu_count, t.flavor, t.priority, t.run_duration_sec,
	t.status, t.wait_reason, t.assigned_node_id,
	COALESCE(ta.gpu_indices, '{}'::integer[]) AS gpu_indices,
	t.current_attempt, t.max_retries,
	t.created_at, t.started_at, t.finished_at, t.updated_at`

const taskViewFrom = `
	FROM tasks t
	LEFT JOIN task_attempts ta
	  ON ta.task_id = t.task_id
	 AND ta.attempt_no = t.current_attempt
	 AND t.assigned_node_id IS NOT NULL`

type runningTaskRef struct {
	taskID         domain.TaskID
	currentAttempt int
	maxRetries     int
}

type evictOptions struct {
	evictReason       string
	k8sPhase          string
	requeueWaitReason string
}

// SubmitTask validates submission input, enforces idempotency-first replay/conflict semantics,
// checks static cluster node capacity admission, and atomically enqueues a new task without
// acquiring state advisory lock 1001.
func (c *Coordinator) SubmitTask(ctx context.Context, params SubmitParams) (SubmitResult, error) {
	idempKey, err := domain.ParseIdempotencyKey(params.IdempotencyKey)
	if err != nil {
		return SubmitResult{}, err
	}
	spec, err := domain.ParseSubmissionSpec(params.Input)
	if err != nil {
		return SubmitResult{}, err
	}
	payloadHash, err := domain.ComputePayloadHash(spec)
	if err != nil {
		return SubmitResult{}, err
	}
	maxRetries, err := parseMaxRetries(params.MaxRetries)
	if err != nil {
		return SubmitResult{}, err
	}

	// Fast lockless idempotency pre-check so replays survive node shrink/removal without locking nodes.
	if idempKey != "" {
		existing, found, err := lookupIdempotentTaskQuery(ctx, c.pool, idempKey, payloadHash)
		if err != nil {
			return SubmitResult{}, err
		}
		if found {
			return SubmitResult{Task: existing, Created: false}, nil
		}
	}

	return c.admitAndInsertTaskAtomic(ctx, idempKey, payloadHash, spec, maxRetries)
}

func parseMaxRetries(raw *int) (int, error) {
	if raw == nil {
		return DefaultMaxRetries, nil
	}
	if *raw < MinMaxRetries || *raw > MaxMaxRetries {
		return 0, fmt.Errorf("%w: max_retries must be between %d and %d", domain.ErrInvalidInput, MinMaxRetries, MaxMaxRetries)
	}
	return *raw, nil
}

func lookupIdempotentTaskQuery(ctx context.Context, q queryRower, idempKey, payloadHash string) (TaskView, bool, error) {
	query := "SELECT t.payload_hash, " + taskViewColumns + taskViewFrom + " WHERE t.idempotency_key = $1"
	var existingHash string
	view, err := scanTaskViewWithPrefix(q.QueryRow(ctx, query, idempKey), &existingHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return TaskView{}, false, nil
	}
	if err != nil {
		return TaskView{}, false, fmt.Errorf("lookup task by idempotency key: %w", err)
	}
	if existingHash != payloadHash {
		return TaskView{}, false, fmt.Errorf(
			"%w: idempotency key %q was already used with a different payload",
			domain.ErrIdempotencyMismatch,
			idempKey,
		)
	}
	return view, true, nil
}

func loadStaticNodeInventoryForShareTx(ctx context.Context, tx pgx.Tx) ([]policy.NodeSnapshot, error) {
	rows, err := tx.Query(ctx, `
		SELECT node_id, flavor, total_gpus, state
		FROM nodes
		ORDER BY node_id ASC
		FOR SHARE
	`)
	if err != nil {
		return nil, fmt.Errorf("query node inventory for share: %w", err)
	}
	defer rows.Close()

	var inventory []policy.NodeSnapshot
	for rows.Next() {
		var (
			nodeID    string
			flavor    string
			totalGPUs int
			state     string
		)
		if err := rows.Scan(&nodeID, &flavor, &totalGPUs, &state); err != nil {
			return nil, fmt.Errorf("scan node inventory row: %w", err)
		}
		inventory = append(inventory, policy.NodeSnapshot{
			NodeID:    domain.NodeID(nodeID),
			Flavor:    domain.FlavorName(flavor),
			TotalGPUs: domain.GPUCount(totalGPUs),
			State:     domain.NodeState(state),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate node inventory: %w", err)
	}
	return inventory, nil
}

func (c *Coordinator) admitAndInsertTaskAtomic(
	ctx context.Context,
	idempKey string,
	payloadHash string,
	spec domain.SubmissionSpec,
	maxRetries int,
) (SubmitResult, error) {
	taskID := domain.NewTaskID()

	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return SubmitResult{}, fmt.Errorf("begin submit transaction: %w", err)
	}
	defer rollbackTx(tx)

	if err := setLocalLockTimeout(ctx, tx, c.cfg.LockTimeout); err != nil {
		return SubmitResult{}, err
	}

	// Lock nodes FOR SHARE first (matching global nodes -> tasks lock order) so concurrent
	// node capacity shrink cannot interleave between admission validation and task insertion.
	inventory, err := loadStaticNodeInventoryForShareTx(ctx, tx)
	if err != nil {
		return SubmitResult{}, err
	}

	// Re-check idempotency inside the transaction after acquiring the node share lock so that
	// if a twin request committed right before a concurrent capacity shrink, we replay it
	// consistently instead of failing capacity validation.
	if idempKey != "" {
		existing, found, err := lookupIdempotentTaskQuery(ctx, tx, idempKey, payloadHash)
		if err != nil {
			return SubmitResult{}, err
		}
		if found {
			return SubmitResult{Task: existing, Created: false}, nil
		}
	}

	if err := policy.ValidateSubmission(spec.GPUCount, spec.Flavor, inventory); err != nil {
		if idempKey != "" {
			if existing, found, lookupErr := lookupIdempotentTaskQuery(ctx, tx, idempKey, payloadHash); lookupErr != nil {
				return SubmitResult{}, lookupErr
			} else if found {
				return SubmitResult{Task: existing, Created: false}, nil
			}
		}
		return SubmitResult{}, err
	}

	now, err := queryNow(ctx, tx)
	if err != nil {
		return SubmitResult{}, err
	}

	var idempArg *string
	conflictClause := ""
	if idempKey != "" {
		idempArg = &idempKey
		conflictClause = " ON CONFLICT (idempotency_key) DO NOTHING"
	}

	insertSQL := `
		INSERT INTO tasks (
			task_id, idempotency_key, payload_hash, name, gpu_count, flavor,
			priority, run_duration_sec, status, wait_reason, assigned_node_id,
			current_attempt, max_retries, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, 'QUEUED', 'WAITING_FOR_SCHEDULER', NULL,
			0, $9, $10, $10
		)` + conflictClause + `
		RETURNING task_id, name, gpu_count, flavor, priority, run_duration_sec,
		          status, wait_reason, assigned_node_id, current_attempt, max_retries,
		          created_at, started_at, finished_at, updated_at`

	view, err := scanInsertedTaskView(tx.QueryRow(
		ctx,
		insertSQL,
		taskID,
		idempArg,
		payloadHash,
		spec.Name,
		int(spec.GPUCount),
		string(spec.Flavor),
		int(spec.Priority),
		spec.RunDurationSec,
		maxRetries,
		now,
	))
	if errors.Is(err, pgx.ErrNoRows) && idempKey != "" {
		// Another concurrent request committed the same idempotency key first.
		rollbackTx(tx)
		existing, found, lookupErr := lookupIdempotentTaskQuery(ctx, c.pool, idempKey, payloadHash)
		if lookupErr != nil {
			return SubmitResult{}, lookupErr
		}
		if !found {
			return SubmitResult{}, fmt.Errorf("idempotency key %q conflicted but row was not found", idempKey)
		}
		return SubmitResult{Task: existing, Created: false}, nil
	}
	if err != nil {
		return SubmitResult{}, fmt.Errorf("insert task: %w", err)
	}

	if err := notifyWake(ctx, tx, string(WakeScheduler)); err != nil {
		return SubmitResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return SubmitResult{}, fmt.Errorf("commit submit transaction: %w", err)
	}
	return SubmitResult{Task: view, Created: true}, nil
}

// CompleteTask transitions a RUNNING task to COMPLETED, releasing all held GPU slots.
// When fencedAttempt is non-nil (Kubernetes Job completion), stale or non-running states
// are treated as idempotent no-ops. When nil (HTTP API path), COMPLETED is idempotent and
// any other non-RUNNING state returns domain.ErrStateConflict.
func (c *Coordinator) CompleteTask(ctx context.Context, taskID domain.TaskID, fencedAttempt *domain.AttemptNo) (TaskView, error) {
	if !taskID.IsValid() {
		return TaskView{}, fmt.Errorf("%w: invalid task_id %q", domain.ErrInvalidInput, taskID)
	}
	if fencedAttempt != nil && !fencedAttempt.IsValid() {
		return TaskView{}, fmt.Errorf("%w: attempt_no must be >= 1", domain.ErrInvalidInput)
	}

	var result TaskView
	err := c.withStateLock(ctx, func(tx pgx.Tx) (bool, error) {
		var (
			statusRaw      string
			currentAttempt int
			createdAt      time.Time
			startedAt      *time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT status, current_attempt, created_at, started_at
			FROM tasks
			WHERE task_id = $1
			FOR UPDATE
		`, taskID).Scan(&statusRaw, &currentAttempt, &createdAt, &startedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, fmt.Errorf("%w: task %s", domain.ErrNotFound, taskID)
		}
		if err != nil {
			return false, fmt.Errorf("lock task %s for complete: %w", taskID, err)
		}

		status := domain.TaskStatus(statusRaw)
		if fencedAttempt != nil {
			if status != domain.TaskRunning || currentAttempt != int(*fencedAttempt) {
				result, err = queryTaskViewByID(ctx, tx, taskID)
				return false, err
			}
		} else {
			if status == domain.TaskCompleted {
				result, err = queryTaskViewByID(ctx, tx, taskID)
				return false, err
			}
			if status != domain.TaskRunning {
				return false, fmt.Errorf("%w: task %s in status %s cannot be completed", domain.ErrStateConflict, taskID, status)
			}
		}

		rawNow, err := queryNow(ctx, tx)
		if err != nil {
			return false, err
		}
		now := clampNotBefore(rawNow, &createdAt, startedAt)

		if _, err := tx.Exec(ctx, `
			UPDATE gpu_slots
			SET task_id = NULL, attempt_no = NULL, updated_at = $2
			WHERE task_id = $1
		`, taskID, now); err != nil {
			return false, fmt.Errorf("release gpu slots for completed task %s: %w", taskID, err)
		}

		isFenced := fencedAttempt != nil
		if _, err := tx.Exec(ctx, `
			UPDATE task_attempts
			SET status = 'COMPLETED',
			    k8s_phase = CASE WHEN $3 THEN 'Succeeded' ELSE k8s_phase END,
			    finished_at = $4
			WHERE task_id = $1 AND attempt_no = $2 AND status = 'RUNNING'
		`, taskID, currentAttempt, isFenced, now); err != nil {
			return false, fmt.Errorf("mark attempt completed for task %s: %w", taskID, err)
		}

		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET status = 'COMPLETED', wait_reason = '', finished_at = $2, updated_at = $2
			WHERE task_id = $1
		`, taskID, now); err != nil {
			return false, fmt.Errorf("mark task %s completed: %w", taskID, err)
		}

		if err := notifyWake(ctx, tx, wakePayloadBoth); err != nil {
			return false, err
		}

		result, err = queryTaskViewByID(ctx, tx, taskID)
		return err == nil, err
	})
	if err != nil {
		return TaskView{}, err
	}
	return result, nil
}

// CancelTask cancels a QUEUED or RUNNING task, releasing any reservation or GPU slots.
// Replaying CancelTask on an already CANCELED task is idempotent; canceling COMPLETED or
// FAILED tasks returns domain.ErrStateConflict.
func (c *Coordinator) CancelTask(ctx context.Context, taskID domain.TaskID) (TaskView, error) {
	if !taskID.IsValid() {
		return TaskView{}, fmt.Errorf("%w: invalid task_id %q", domain.ErrInvalidInput, taskID)
	}

	var result TaskView
	err := c.withStateLock(ctx, func(tx pgx.Tx) (bool, error) {
		var (
			statusRaw      string
			currentAttempt int
			createdAt      time.Time
			startedAt      *time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT status, current_attempt, created_at, started_at
			FROM tasks
			WHERE task_id = $1
			FOR UPDATE
		`, taskID).Scan(&statusRaw, &currentAttempt, &createdAt, &startedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, fmt.Errorf("%w: task %s", domain.ErrNotFound, taskID)
		}
		if err != nil {
			return false, fmt.Errorf("lock task %s for cancel: %w", taskID, err)
		}

		status := domain.TaskStatus(statusRaw)
		if status == domain.TaskCanceled {
			result, err = queryTaskViewByID(ctx, tx, taskID)
			return false, err
		}
		if status == domain.TaskCompleted || status == domain.TaskFailed {
			return false, fmt.Errorf("%w: task %s in status %s cannot be canceled", domain.ErrStateConflict, taskID, status)
		}

		rawNow, err := queryNow(ctx, tx)
		if err != nil {
			return false, err
		}
		now := clampNotBefore(rawNow, &createdAt, startedAt)

		if status == domain.TaskQueued {
			if _, err := tx.Exec(ctx, `DELETE FROM node_reservations WHERE task_id = $1`, taskID); err != nil {
				return false, fmt.Errorf("delete reservation for canceled task %s: %w", taskID, err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE tasks
				SET status = 'CANCELED', wait_reason = '', assigned_node_id = NULL, finished_at = $2, updated_at = $2
				WHERE task_id = $1
			`, taskID, now); err != nil {
				return false, fmt.Errorf("cancel queued task %s: %w", taskID, err)
			}
			if err := notifyWake(ctx, tx, string(WakeScheduler)); err != nil {
				return false, err
			}
		} else {
			if _, err := tx.Exec(ctx, `
				UPDATE gpu_slots
				SET task_id = NULL, attempt_no = NULL, updated_at = $2
				WHERE task_id = $1
			`, taskID, now); err != nil {
				return false, fmt.Errorf("release gpu slots for canceled task %s: %w", taskID, err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE task_attempts
				SET status = 'CANCELED', finished_at = $3
				WHERE task_id = $1 AND attempt_no = $2 AND status = 'RUNNING'
			`, taskID, currentAttempt, now); err != nil {
				return false, fmt.Errorf("mark attempt canceled for task %s: %w", taskID, err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE tasks
				SET status = 'CANCELED', wait_reason = '', finished_at = $2, updated_at = $2
				WHERE task_id = $1
			`, taskID, now); err != nil {
				return false, fmt.Errorf("cancel running task %s: %w", taskID, err)
			}
			if err := notifyWake(ctx, tx, wakePayloadBoth); err != nil {
				return false, err
			}
		}

		result, err = queryTaskViewByID(ctx, tx, taskID)
		return err == nil, err
	})
	if err != nil {
		return TaskView{}, err
	}
	return result, nil
}

// FailOrRetryAttempt handles a fenced attempt failure reported by the Kubernetes bridge.
// If the task is no longer RUNNING on attemptNo, it is a safe idempotent no-op.
// When current_attempt <= max_retries, the task is requeued; otherwise it transitions to FAILED.
func (c *Coordinator) FailOrRetryAttempt(ctx context.Context, taskID domain.TaskID, attemptNo domain.AttemptNo, reason string) error {
	if !taskID.IsValid() {
		return fmt.Errorf("%w: invalid task_id %q", domain.ErrInvalidInput, taskID)
	}
	if !attemptNo.IsValid() {
		return fmt.Errorf("%w: attempt_no must be >= 1", domain.ErrInvalidInput)
	}
	if !isCleanUTF8Text(reason) {
		return fmt.Errorf("%w: reason contains invalid UTF-8 or NUL byte", domain.ErrInvalidInput)
	}
	cleanReason := strings.TrimSpace(reason)

	return c.withStateLock(ctx, func(tx pgx.Tx) (bool, error) {
		var (
			statusRaw      string
			currentAttempt int
			maxRetries     int
		)
		err := tx.QueryRow(ctx, `
			SELECT status, current_attempt, max_retries
			FROM tasks
			WHERE task_id = $1
			FOR UPDATE
		`, taskID).Scan(&statusRaw, &currentAttempt, &maxRetries)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("lock task %s for fail/retry: %w", taskID, err)
		}
		if domain.TaskStatus(statusRaw) != domain.TaskRunning || currentAttempt != int(attemptNo) {
			return false, nil
		}

		now, err := queryNow(ctx, tx)
		if err != nil {
			return false, err
		}

		ref := runningTaskRef{
			taskID:         taskID,
			currentAttempt: currentAttempt,
			maxRetries:     maxRetries,
		}
		opts := evictOptions{
			evictReason:       cleanReason,
			k8sPhase:          "Failed",
			requeueWaitReason: "REQUEUED_AFTER_FAILURE",
		}
		if err := evictRunningTaskTx(ctx, tx, now, ref, opts); err != nil {
			return false, err
		}
		if err := notifyWake(ctx, tx, wakePayloadBoth); err != nil {
			return false, err
		}
		return true, nil
	})
}

// UpdateAttemptK8sPhase updates the observed Kubernetes phase on a RUNNING attempt.
func (c *Coordinator) UpdateAttemptK8sPhase(ctx context.Context, taskID domain.TaskID, attemptNo domain.AttemptNo, k8sPhase string) error {
	if !taskID.IsValid() {
		return fmt.Errorf("%w: invalid task_id %q", domain.ErrInvalidInput, taskID)
	}
	if !attemptNo.IsValid() {
		return fmt.Errorf("%w: attempt_no must be >= 1", domain.ErrInvalidInput)
	}
	if !isCleanUTF8Text(k8sPhase) {
		return fmt.Errorf("%w: k8s_phase contains invalid UTF-8 or NUL byte", domain.ErrInvalidInput)
	}
	trimmed := strings.TrimSpace(k8sPhase)
	if trimmed == "" {
		return fmt.Errorf("%w: k8s_phase must not be empty", domain.ErrInvalidInput)
	}

	return c.withStateLock(ctx, func(tx pgx.Tx) (bool, error) {
		tag, err := tx.Exec(ctx, `
			UPDATE task_attempts
			SET k8s_phase = $3
			WHERE task_id = $1 AND attempt_no = $2 AND status = 'RUNNING'
		`, taskID, int(attemptNo), trimmed)
		if err != nil {
			return false, fmt.Errorf("update attempt k8s_phase for %s/%d: %w", taskID, attemptNo, err)
		}
		return tag.RowsAffected() > 0, nil
	})
}

func evictRunningTaskTx(ctx context.Context, tx pgx.Tx, now time.Time, ref runningTaskRef, opts evictOptions) error {
	if _, err := tx.Exec(ctx, `
		UPDATE gpu_slots
		SET task_id = NULL, attempt_no = NULL, updated_at = $2
		WHERE task_id = $1
	`, ref.taskID, now); err != nil {
		return fmt.Errorf("release gpu slots for evicted task %s: %w", ref.taskID, err)
	}

	if opts.k8sPhase != "" {
		if _, err := tx.Exec(ctx, `
			UPDATE task_attempts
			SET status = 'EVICTED', k8s_phase = $3, evict_reason = $4, finished_at = $5
			WHERE task_id = $1 AND attempt_no = $2 AND status = 'RUNNING'
		`, ref.taskID, ref.currentAttempt, opts.k8sPhase, opts.evictReason, now); err != nil {
			return fmt.Errorf("evict attempt for task %s: %w", ref.taskID, err)
		}
	} else {
		if _, err := tx.Exec(ctx, `
			UPDATE task_attempts
			SET status = 'EVICTED', evict_reason = $3, finished_at = $4
			WHERE task_id = $1 AND attempt_no = $2 AND status = 'RUNNING'
		`, ref.taskID, ref.currentAttempt, opts.evictReason, now); err != nil {
			return fmt.Errorf("evict attempt for task %s: %w", ref.taskID, err)
		}
	}

	// current_attempt starts at 1 for the initial run, so current_attempt <= max_retries
	// grants exactly max_retries retries (0 retries when max_retries == 0).
	if ref.currentAttempt <= ref.maxRetries {
		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET status = 'QUEUED',
			    assigned_node_id = NULL,
			    started_at = NULL,
			    finished_at = NULL,
			    wait_reason = $2,
			    updated_at = $3
			WHERE task_id = $1
		`, ref.taskID, opts.requeueWaitReason, now); err != nil {
			return fmt.Errorf("requeue evicted task %s: %w", ref.taskID, err)
		}
		return nil
	}

	if _, err := tx.Exec(ctx, `
		UPDATE tasks
		SET status = 'FAILED',
		    finished_at = $2,
		    wait_reason = 'MAX_RETRIES_EXCEEDED',
		    updated_at = $2
		WHERE task_id = $1
	`, ref.taskID, now); err != nil {
		return fmt.Errorf("mark exhausted task %s failed: %w", ref.taskID, err)
	}
	return nil
}

func evictNodeRunningTasksTx(ctx context.Context, tx pgx.Tx, now time.Time, nodeID domain.NodeID, opts evictOptions) error {
	rows, err := tx.Query(ctx, `
		SELECT task_id, current_attempt, max_retries
		FROM tasks
		WHERE status = 'RUNNING' AND assigned_node_id = $1
		ORDER BY task_id ASC
		FOR UPDATE
	`, string(nodeID))
	if err != nil {
		return fmt.Errorf("query running tasks on node %s: %w", nodeID, err)
	}

	var refs []runningTaskRef
	for rows.Next() {
		var ref runningTaskRef
		if err := rows.Scan(&ref.taskID, &ref.currentAttempt, &ref.maxRetries); err != nil {
			rows.Close()
			return fmt.Errorf("scan running task on node %s: %w", nodeID, err)
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate running tasks on node %s: %w", nodeID, err)
	}
	rows.Close()

	for _, ref := range refs {
		if err := evictRunningTaskTx(ctx, tx, now, ref, opts); err != nil {
			return err
		}
	}
	return nil
}

func evictRunningTasksByIDsTx(ctx context.Context, tx pgx.Tx, now time.Time, taskIDs []domain.TaskID, opts evictOptions) error {
	if len(taskIDs) == 0 {
		return nil
	}
	idStrings := make([]string, len(taskIDs))
	for i, id := range taskIDs {
		idStrings[i] = string(id)
	}

	rows, err := tx.Query(ctx, `
		SELECT task_id, current_attempt, max_retries
		FROM tasks
		WHERE task_id = ANY($1::uuid[]) AND status = 'RUNNING'
		ORDER BY task_id ASC
		FOR UPDATE
	`, idStrings)
	if err != nil {
		return fmt.Errorf("lock shrunk-node running tasks: %w", err)
	}

	var refs []runningTaskRef
	for rows.Next() {
		var ref runningTaskRef
		if err := rows.Scan(&ref.taskID, &ref.currentAttempt, &ref.maxRetries); err != nil {
			rows.Close()
			return fmt.Errorf("scan shrunk-node running task: %w", err)
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate shrunk-node running tasks: %w", err)
	}
	rows.Close()

	for _, ref := range refs {
		if err := evictRunningTaskTx(ctx, tx, now, ref, opts); err != nil {
			return err
		}
	}
	return nil
}

func queryTaskViewByID(ctx context.Context, q queryRower, taskID domain.TaskID) (TaskView, error) {
	query := "SELECT " + taskViewColumns + taskViewFrom + " WHERE t.task_id = $1"
	view, err := scanTaskView(q.QueryRow(ctx, query, taskID))
	if errors.Is(err, pgx.ErrNoRows) {
		return TaskView{}, fmt.Errorf("%w: task %s", domain.ErrNotFound, taskID)
	}
	if err != nil {
		return TaskView{}, fmt.Errorf("query task %s: %w", taskID, err)
	}
	return view, nil
}

func scanTaskView(row pgx.Row) (TaskView, error) {
	var (
		view         TaskView
		gpuCount     int
		flavor       string
		priority     int
		status       string
		assignedNode *string
		gpuIndices32 []int32
	)
	err := row.Scan(
		&view.TaskID,
		&view.Name,
		&gpuCount,
		&flavor,
		&priority,
		&view.RunDurationSec,
		&status,
		&view.WaitReason,
		&assignedNode,
		&gpuIndices32,
		&view.CurrentAttempt,
		&view.MaxRetries,
		&view.CreatedAt,
		&view.StartedAt,
		&view.FinishedAt,
		&view.UpdatedAt,
	)
	if err != nil {
		return TaskView{}, err
	}
	view.GPUCount = domain.GPUCount(gpuCount)
	view.Flavor = domain.FlavorName(flavor)
	view.Priority = domain.Priority(priority)
	view.Status = domain.TaskStatus(status)
	view.AssignedNodeID = nodeIDPtrFromString(assignedNode)
	view.GPUIndices = int32SliceToInt(gpuIndices32)
	return view, nil
}

func scanTaskViewWithPrefix(row pgx.Row, prefix *string) (TaskView, error) {
	var (
		view         TaskView
		gpuCount     int
		flavor       string
		priority     int
		status       string
		assignedNode *string
		gpuIndices32 []int32
	)
	err := row.Scan(
		prefix,
		&view.TaskID,
		&view.Name,
		&gpuCount,
		&flavor,
		&priority,
		&view.RunDurationSec,
		&status,
		&view.WaitReason,
		&assignedNode,
		&gpuIndices32,
		&view.CurrentAttempt,
		&view.MaxRetries,
		&view.CreatedAt,
		&view.StartedAt,
		&view.FinishedAt,
		&view.UpdatedAt,
	)
	if err != nil {
		return TaskView{}, err
	}
	view.GPUCount = domain.GPUCount(gpuCount)
	view.Flavor = domain.FlavorName(flavor)
	view.Priority = domain.Priority(priority)
	view.Status = domain.TaskStatus(status)
	view.AssignedNodeID = nodeIDPtrFromString(assignedNode)
	view.GPUIndices = int32SliceToInt(gpuIndices32)
	return view, nil
}

func scanInsertedTaskView(row pgx.Row) (TaskView, error) {
	var (
		view         TaskView
		gpuCount     int
		flavor       string
		priority     int
		status       string
		assignedNode *string
	)
	err := row.Scan(
		&view.TaskID,
		&view.Name,
		&gpuCount,
		&flavor,
		&priority,
		&view.RunDurationSec,
		&status,
		&view.WaitReason,
		&assignedNode,
		&view.CurrentAttempt,
		&view.MaxRetries,
		&view.CreatedAt,
		&view.StartedAt,
		&view.FinishedAt,
		&view.UpdatedAt,
	)
	if err != nil {
		return TaskView{}, err
	}
	view.GPUCount = domain.GPUCount(gpuCount)
	view.Flavor = domain.FlavorName(flavor)
	view.Priority = domain.Priority(priority)
	view.Status = domain.TaskStatus(status)
	view.AssignedNodeID = nodeIDPtrFromString(assignedNode)
	view.GPUIndices = []int{}
	return view, nil
}
