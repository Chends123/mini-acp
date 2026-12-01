package coordinator

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Chends123/mini-acp/internal/domain"
)

// GetTask returns a task view along with its ordered attempt history from a single
// repeatable-read snapshot.
func (c *Coordinator) GetTask(ctx context.Context, taskID domain.TaskID) (TaskDetailView, error) {
	if !taskID.IsValid() {
		return TaskDetailView{}, fmt.Errorf("%w: invalid task_id %q", domain.ErrInvalidInput, taskID)
	}

	var detail TaskDetailView
	err := c.withReadOnlySnapshot(ctx, func(tx pgx.Tx) error {
		taskView, err := queryTaskViewByID(ctx, tx, taskID)
		if err != nil {
			return err
		}
		attempts, err := loadTaskAttemptsTx(ctx, tx, taskID)
		if err != nil {
			return err
		}
		detail = TaskDetailView{
			TaskView: taskView,
			Attempts: attempts,
		}
		return nil
	})
	if err != nil {
		return TaskDetailView{}, err
	}
	return detail, nil
}

// ListTasks returns a filtered, paginated page of tasks and the matching total count from
// a single repeatable-read snapshot.
func (c *Coordinator) ListTasks(ctx context.Context, filter ListTasksFilter) (TaskListView, error) {
	limit, err := validateListTasksFilter(filter)
	if err != nil {
		return TaskListView{}, err
	}

	whereClause, args := buildListTasksWhere(filter)

	var out TaskListView
	err = c.withReadOnlySnapshot(ctx, func(tx pgx.Tx) error {
		var total int
		countSQL := "SELECT COUNT(*) FROM tasks t" + whereClause
		if err := tx.QueryRow(ctx, countSQL, args...).Scan(&total); err != nil {
			return fmt.Errorf("count filtered tasks: %w", err)
		}

		limitIdx := len(args) + 1
		offsetIdx := len(args) + 2
		listSQL := fmt.Sprintf(
			"SELECT %s %s %s ORDER BY t.created_at DESC, t.task_id ASC LIMIT $%d OFFSET $%d",
			taskViewColumns, taskViewFrom, whereClause, limitIdx, offsetIdx,
		)
		listArgs := append(append([]any{}, args...), limit, filter.Offset)

		rows, err := tx.Query(ctx, listSQL, listArgs...)
		if err != nil {
			return fmt.Errorf("list tasks: %w", err)
		}
		defer rows.Close()

		items := []TaskView{}
		for rows.Next() {
			view, err := scanTaskView(rows)
			if err != nil {
				return fmt.Errorf("scan listed task: %w", err)
			}
			items = append(items, view)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("iterate listed tasks: %w", err)
		}

		out = TaskListView{
			Items: items,
			Total: total,
		}
		return nil
	})
	if err != nil {
		return TaskListView{}, err
	}
	return out, nil
}

// ListNodes returns all cluster nodes ordered by node_id ASC, each with ordered per-slot
// allocations and active reservation metadata.
func (c *Coordinator) ListNodes(ctx context.Context) ([]NodeView, error) {
	var nodes []NodeView
	err := c.withReadOnlySnapshot(ctx, func(tx pgx.Tx) error {
		var err error
		nodes, err = loadAllNodeViewsTx(ctx, tx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return nodes, nil
}

// GetClusterSummary returns the aggregated 14-field cluster node, GPU, and task summary
// from a single repeatable-read snapshot.
func (c *Coordinator) GetClusterSummary(ctx context.Context) (ClusterSummaryView, error) {
	var summary ClusterSummaryView
	err := c.withReadOnlySnapshot(ctx, func(tx pgx.Tx) error {
		var (
			totalGPUs            int
			allocatedGPUs        int
			freeGPUs             int
			maxReadyNodeFreeGPUs int
			maxSingleNodeGPUs    int
		)
		if err := tx.QueryRow(ctx, `
			WITH slot_stats AS (
				SELECT node_id, COUNT(*) FILTER (WHERE task_id IS NOT NULL) AS allocated_gpus
				FROM gpu_slots
				GROUP BY node_id
			)
			SELECT
				COUNT(*) AS total_nodes,
				COUNT(*) FILTER (WHERE n.state = 'READY') AS ready_nodes,
				COUNT(*) FILTER (WHERE n.state = 'CORDONED') AS cordoned_nodes,
				COUNT(*) FILTER (WHERE n.state = 'DOWN') AS down_nodes,
				COALESCE(SUM(n.total_gpus), 0) AS total_gpus,
				COALESCE(SUM(COALESCE(ss.allocated_gpus, 0)), 0) AS allocated_gpus,
				COALESCE(SUM(n.total_gpus - COALESCE(ss.allocated_gpus, 0)), 0) AS free_gpus,
				COALESCE(MAX(n.total_gpus - COALESCE(ss.allocated_gpus, 0)) FILTER (WHERE n.state = 'READY'), 0) AS max_ready_node_free_gpus,
				COALESCE(MAX(n.total_gpus), 0) AS max_single_node_gpus
			FROM nodes n
			LEFT JOIN slot_stats ss ON ss.node_id = n.node_id
		`).Scan(
			&summary.TotalNodes,
			&summary.ReadyNodes,
			&summary.CordonedNodes,
			&summary.DownNodes,
			&totalGPUs,
			&allocatedGPUs,
			&freeGPUs,
			&maxReadyNodeFreeGPUs,
			&maxSingleNodeGPUs,
		); err != nil {
			return fmt.Errorf("query cluster node summary: %w", err)
		}
		summary.TotalGPUs = domain.GPUCount(totalGPUs)
		summary.AllocatedGPUs = domain.GPUCount(allocatedGPUs)
		summary.FreeGPUs = domain.GPUCount(freeGPUs)
		summary.MaxReadyNodeFreeGPUs = domain.GPUCount(maxReadyNodeFreeGPUs)
		summary.MaxSingleNodeGPUs = domain.GPUCount(maxSingleNodeGPUs)

		if err := tx.QueryRow(ctx, `
			SELECT
				COUNT(*) FILTER (WHERE status = 'QUEUED') AS queued_tasks,
				COUNT(*) FILTER (WHERE status = 'RUNNING') AS running_tasks,
				COUNT(*) FILTER (WHERE status = 'COMPLETED') AS completed_tasks,
				COUNT(*) FILTER (WHERE status = 'CANCELED') AS canceled_tasks,
				COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_tasks
			FROM tasks
		`).Scan(
			&summary.QueuedTasks,
			&summary.RunningTasks,
			&summary.CompletedTasks,
			&summary.CanceledTasks,
			&summary.FailedTasks,
		); err != nil {
			return fmt.Errorf("query cluster task summary: %w", err)
		}
		return nil
	})
	if err != nil {
		return ClusterSummaryView{}, err
	}
	return summary, nil
}

// ListRunningAttempts returns all currently RUNNING attempts for Kubernetes reconciliation.
func (c *Coordinator) ListRunningAttempts(ctx context.Context) ([]RunningAttemptRecord, error) {
	records := []RunningAttemptRecord{}
	err := c.withReadOnlySnapshot(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT ta.task_id, ta.attempt_no, ta.job_name, ta.node_id, ta.node_epoch,
			       t.gpu_count, t.run_duration_sec, ta.k8s_phase
			FROM task_attempts ta
			JOIN tasks t ON t.task_id = ta.task_id AND t.current_attempt = ta.attempt_no
			WHERE ta.status = 'RUNNING' AND t.status = 'RUNNING'
			ORDER BY ta.started_at ASC, ta.task_id ASC
		`)
		if err != nil {
			return fmt.Errorf("query running attempts: %w", err)
		}
		defer rows.Close()

		for rows.Next() {
			var (
				rec       RunningAttemptRecord
				attemptNo int
				nodeID    string
				gpuCount  int
			)
			if err := rows.Scan(
				&rec.TaskID,
				&attemptNo,
				&rec.JobName,
				&nodeID,
				&rec.NodeEpoch,
				&gpuCount,
				&rec.RunDurationSec,
				&rec.K8sPhase,
			); err != nil {
				return fmt.Errorf("scan running attempt: %w", err)
			}
			rec.AttemptNo = domain.AttemptNo(attemptNo)
			rec.NodeID = domain.NodeID(nodeID)
			rec.GPUCount = domain.GPUCount(gpuCount)
			records = append(records, rec)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("iterate running attempts: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

func validateListTasksFilter(filter ListTasksFilter) (int, error) {
	if filter.Status != nil && !filter.Status.IsValid() {
		return 0, fmt.Errorf("%w: invalid task status %q", domain.ErrInvalidInput, *filter.Status)
	}
	if !isCleanUTF8Text(filter.Flavor) || !isCleanUTF8Text(filter.Query) {
		return 0, fmt.Errorf("%w: filter strings must be valid UTF-8 without NUL bytes", domain.ErrInvalidInput)
	}
	limit := filter.Limit
	if limit == 0 {
		limit = DefaultListLimit
	}
	if limit < 1 || limit > MaxListLimit {
		return 0, fmt.Errorf("%w: limit must be between 1 and %d", domain.ErrInvalidInput, MaxListLimit)
	}
	if filter.Offset < 0 {
		return 0, fmt.Errorf("%w: offset must be >= 0", domain.ErrInvalidInput)
	}
	return limit, nil
}

func buildListTasksWhere(filter ListTasksFilter) (string, []any) {
	var (
		conds []string
		args  []any
	)
	if filter.Status != nil {
		args = append(args, string(*filter.Status))
		conds = append(conds, fmt.Sprintf("t.status = $%d", len(args)))
	}
	if flavor := strings.TrimSpace(filter.Flavor); flavor != "" {
		args = append(args, flavor)
		conds = append(conds, fmt.Sprintf("t.flavor = $%d", len(args)))
	}
	if q := strings.TrimSpace(filter.Query); q != "" {
		args = append(args, "%"+escapeLikePattern(q)+"%")
		idx := len(args)
		conds = append(conds, fmt.Sprintf(`(t.name ILIKE $%d ESCAPE '\' OR t.task_id::text ILIKE $%d ESCAPE '\')`, idx, idx))
	}
	if len(conds) == 0 {
		return "", args
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func escapeLikePattern(raw string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(raw)
}

func loadTaskAttemptsTx(ctx context.Context, tx pgx.Tx, taskID domain.TaskID) ([]AttemptView, error) {
	rows, err := tx.Query(ctx, `
		SELECT task_id, attempt_no, job_name, node_id, node_epoch,
		       gpu_indices, status, k8s_phase, evict_reason, started_at, finished_at
		FROM task_attempts
		WHERE task_id = $1
		ORDER BY attempt_no ASC
	`, taskID)
	if err != nil {
		return nil, fmt.Errorf("query task attempts for %s: %w", taskID, err)
	}
	defer rows.Close()

	attempts := []AttemptView{}
	for rows.Next() {
		var (
			att          AttemptView
			attemptNo    int
			nodeID       string
			gpuIndices32 []int32
			status       string
		)
		if err := rows.Scan(
			&att.TaskID,
			&attemptNo,
			&att.JobName,
			&nodeID,
			&att.NodeEpoch,
			&gpuIndices32,
			&status,
			&att.K8sPhase,
			&att.EvictReason,
			&att.StartedAt,
			&att.FinishedAt,
		); err != nil {
			return nil, fmt.Errorf("scan task attempt for %s: %w", taskID, err)
		}
		att.AttemptNo = domain.AttemptNo(attemptNo)
		att.NodeID = domain.NodeID(nodeID)
		att.GPUIndices = int32SliceToInt(gpuIndices32)
		att.Status = domain.AttemptStatus(status)
		attempts = append(attempts, att)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task attempts for %s: %w", taskID, err)
	}
	return attempts, nil
}

func loadAllNodeViewsTx(ctx context.Context, tx pgx.Tx) ([]NodeView, error) {
	nodeRows, err := tx.Query(ctx, `
		SELECT n.node_id, n.flavor, n.gpu_model, n.total_gpus, n.state,
		       n.admin_state, n.k8s_state, n.node_epoch, nr.task_id, n.updated_at
		FROM nodes n
		LEFT JOIN node_reservations nr ON nr.node_id = n.node_id
		ORDER BY n.node_id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}

	nodes := []NodeView{}
	idxByNodeID := make(map[domain.NodeID]int)
	for nodeRows.Next() {
		var (
			view       NodeView
			rawNodeID  string
			flavor     string
			totalGPUs  int
			state      string
			adminState *string
			k8sState   string
			resTaskRaw pgtype.UUID
		)
		if err := nodeRows.Scan(
			&rawNodeID,
			&flavor,
			&view.GPUModel,
			&totalGPUs,
			&state,
			&adminState,
			&k8sState,
			&view.NodeEpoch,
			&resTaskRaw,
			&view.UpdatedAt,
		); err != nil {
			nodeRows.Close()
			return nil, fmt.Errorf("scan node view: %w", err)
		}
		resTaskID, err := pgUUIDToTaskIDPtr(resTaskRaw)
		if err != nil {
			nodeRows.Close()
			return nil, fmt.Errorf("parse reserved_for_task_id on node %s: %w", rawNodeID, err)
		}
		view.NodeID = domain.NodeID(rawNodeID)
		view.Flavor = domain.FlavorName(flavor)
		view.TotalGPUs = domain.GPUCount(totalGPUs)
		view.FreeGPUs = view.TotalGPUs
		view.State = domain.NodeState(state)
		view.AdminState = nodeStatePtrFromString(adminState)
		view.K8sState = domain.NodeState(k8sState)
		view.ReservedForTaskID = resTaskID
		view.Slots = []SlotView{}

		idxByNodeID[view.NodeID] = len(nodes)
		nodes = append(nodes, view)
	}
	if err := nodeRows.Err(); err != nil {
		nodeRows.Close()
		return nil, fmt.Errorf("iterate node views: %w", err)
	}
	nodeRows.Close()

	slotRows, err := tx.Query(ctx, `
		SELECT s.node_id, s.slot_index, s.task_id, t.name, s.attempt_no, s.updated_at
		FROM gpu_slots s
		LEFT JOIN tasks t ON t.task_id = s.task_id
		ORDER BY s.node_id ASC, s.slot_index ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("list gpu slots: %w", err)
	}
	defer slotRows.Close()

	for slotRows.Next() {
		var (
			rawNodeID  string
			slot       SlotView
			taskIDRaw  pgtype.UUID
			attemptRaw *int
		)
		if err := slotRows.Scan(&rawNodeID, &slot.SlotIndex, &taskIDRaw, &slot.TaskName, &attemptRaw, &slot.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan gpu slot: %w", err)
		}
		taskID, err := pgUUIDToTaskIDPtr(taskIDRaw)
		if err != nil {
			return nil, fmt.Errorf("parse slot task_id on node %s: %w", rawNodeID, err)
		}
		slot.TaskID = taskID
		if attemptRaw != nil {
			a := domain.AttemptNo(*attemptRaw)
			slot.AttemptNo = &a
		}
		if idx, ok := idxByNodeID[domain.NodeID(rawNodeID)]; ok {
			nodes[idx].Slots = append(nodes[idx].Slots, slot)
			if slot.TaskID != nil {
				nodes[idx].AllocatedGPUs++
			}
		}
	}
	if err := slotRows.Err(); err != nil {
		return nil, fmt.Errorf("iterate gpu slots: %w", err)
	}

	for i := range nodes {
		nodes[i].FreeGPUs = nodes[i].TotalGPUs - nodes[i].AllocatedGPUs
	}
	return nodes, nil
}
