package coordinator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Chends123/mini-acp/internal/domain"
)

type lockedNodeRow struct {
	flavor     domain.FlavorName
	gpuModel   string
	totalGPUs  domain.GPUCount
	adminState *domain.NodeState
	k8sState   domain.NodeState
	state      domain.NodeState
	nodeEpoch  int64
	lastK8sRV  int64
}

// SyncNodeFromK8s upserts Kubernetes node capacity and state under advisory lock 1001,
// fencing stale/duplicate positive ResourceVersions, reconciling gpu_slots [0..TotalGPUs-1],
// maintaining node_reservations invariants, and evicting running attempts on DOWN or shrink.
func (c *Coordinator) SyncNodeFromK8s(ctx context.Context, obs NodeObservation) error {
	cleanObs, err := validateNodeObservation(obs)
	if err != nil {
		return err
	}

	return c.withStateLock(ctx, func(tx pgx.Tx) (bool, error) {
		now, err := queryNow(ctx, tx)
		if err != nil {
			return false, err
		}

		existing, found, err := lockNodeRowTx(ctx, tx, cleanObs.NodeID)
		if err != nil {
			return false, err
		}

		if !found {
			if err := insertNewNodeTx(ctx, tx, now, cleanObs); err != nil {
				return false, err
			}
			if err := notifyWake(ctx, tx, wakePayloadBoth); err != nil {
				return false, err
			}
			return true, nil
		}

		// Monotonic RV fencing: once a node carries a positive Kubernetes ResourceVersion,
		// ignore any observation whose ResourceVersion does not strictly advance (including RV=0).
		if existing.lastK8sRV > 0 && cleanObs.ResourceVersion <= existing.lastK8sRV {
			return false, nil
		}

		if err := c.updateExistingNodeTx(ctx, tx, now, existing, cleanObs); err != nil {
			return false, err
		}
		if err := notifyWake(ctx, tx, wakePayloadBoth); err != nil {
			return false, err
		}
		return true, nil
	})
}

// SetNodeAdminState updates the administrative override on a node (READY clears admin_state;
// CORDONED or DOWN sets it), recomputes effective state, evicts tasks when transitioning to
// DOWN, and returns the updated NodeView.
func (c *Coordinator) SetNodeAdminState(ctx context.Context, nodeID domain.NodeID, target domain.NodeState) (NodeView, error) {
	if !nodeID.IsValid() {
		return NodeView{}, fmt.Errorf("%w: invalid node_id %q", domain.ErrInvalidInput, nodeID)
	}
	if !target.IsValid() {
		return NodeView{}, fmt.Errorf("%w: invalid node state %q", domain.ErrInvalidInput, target)
	}

	var result NodeView
	err := c.withStateLock(ctx, func(tx pgx.Tx) (bool, error) {
		now, err := queryNow(ctx, tx)
		if err != nil {
			return false, err
		}

		existing, found, err := lockNodeRowTx(ctx, tx, nodeID)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("%w: node %s", domain.ErrNotFound, nodeID)
		}

		var (
			newAdmin    *domain.NodeState
			newAdminArg *string
		)
		if target != domain.NodeReady {
			t := target
			newAdmin = &t
			s := string(target)
			newAdminArg = &s
		}

		newEffective := domain.EffectiveNodeState(newAdmin, existing.k8sState)
		transitionedToDown := existing.state != domain.NodeDown && newEffective == domain.NodeDown
		newEpoch := existing.nodeEpoch
		if transitionedToDown {
			newEpoch++
		}

		if newEffective != domain.NodeReady {
			if _, err := tx.Exec(ctx, `DELETE FROM node_reservations WHERE node_id = $1`, string(nodeID)); err != nil {
				return false, fmt.Errorf("clear reservation on node %s: %w", nodeID, err)
			}
		}

		if transitionedToDown {
			if err := evictAllOnDownNodeTx(ctx, tx, now, nodeID); err != nil {
				return false, err
			}
		}

		if _, err := tx.Exec(ctx, `
			UPDATE nodes
			SET admin_state = $2, state = $3, node_epoch = $4, updated_at = $5
			WHERE node_id = $1
		`, string(nodeID), newAdminArg, string(newEffective), newEpoch, now); err != nil {
			return false, fmt.Errorf("update node %s admin_state: %w", nodeID, err)
		}

		if err := notifyWake(ctx, tx, wakePayloadBoth); err != nil {
			return false, err
		}

		result, err = loadNodeViewTx(ctx, tx, nodeID)
		return err == nil, err
	})
	if err != nil {
		return NodeView{}, err
	}
	return result, nil
}

func validateNodeObservation(obs NodeObservation) (NodeObservation, error) {
	if !obs.NodeID.IsValid() {
		return NodeObservation{}, fmt.Errorf("%w: invalid node_id %q", domain.ErrInvalidInput, obs.NodeID)
	}
	if !obs.K8sState.IsValid() {
		return NodeObservation{}, fmt.Errorf("%w: invalid k8s_state %q", domain.ErrInvalidInput, obs.K8sState)
	}
	if obs.TotalGPUs < 0 || obs.TotalGPUs > domain.MaxGPUCount {
		return NodeObservation{}, fmt.Errorf("%w: total_gpus must be between 0 and %d", domain.ErrInvalidInput, domain.MaxGPUCount)
	}
	if obs.ResourceVersion < 0 {
		return NodeObservation{}, fmt.Errorf("%w: resource_version must be >= 0", domain.ErrInvalidInput)
	}
	if !isCleanUTF8Text(string(obs.Flavor)) || !isCleanUTF8Text(obs.GPUModel) {
		return NodeObservation{}, fmt.Errorf("%w: flavor and gpu_model must be valid UTF-8 without NUL bytes", domain.ErrInvalidInput)
	}
	obs.Flavor = domain.FlavorName(strings.TrimSpace(string(obs.Flavor)))
	obs.GPUModel = strings.TrimSpace(obs.GPUModel)
	return obs, nil
}

func lockNodeRowTx(ctx context.Context, tx pgx.Tx, nodeID domain.NodeID) (lockedNodeRow, bool, error) {
	var (
		row        lockedNodeRow
		flavor     string
		totalGPUs  int
		adminState *string
		k8sState   string
		state      string
	)
	err := tx.QueryRow(ctx, `
		SELECT flavor, gpu_model, total_gpus, admin_state, k8s_state, state, node_epoch, last_k8s_rv
		FROM nodes
		WHERE node_id = $1
		FOR UPDATE
	`, string(nodeID)).Scan(
		&flavor,
		&row.gpuModel,
		&totalGPUs,
		&adminState,
		&k8sState,
		&state,
		&row.nodeEpoch,
		&row.lastK8sRV,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return lockedNodeRow{}, false, nil
	}
	if err != nil {
		return lockedNodeRow{}, false, fmt.Errorf("lock node %s: %w", nodeID, err)
	}
	row.flavor = domain.FlavorName(flavor)
	row.totalGPUs = domain.GPUCount(totalGPUs)
	row.adminState = nodeStatePtrFromString(adminState)
	row.k8sState = domain.NodeState(k8sState)
	row.state = domain.NodeState(state)
	return row, true, nil
}

func insertNewNodeTx(ctx context.Context, tx pgx.Tx, now time.Time, obs NodeObservation) error {
	effective := domain.EffectiveNodeState(nil, obs.K8sState)
	if _, err := tx.Exec(ctx, `
		INSERT INTO nodes (
			node_id, flavor, gpu_model, total_gpus, admin_state,
			k8s_state, state, node_epoch, last_k8s_rv, updated_at
		) VALUES (
			$1, $2, $3, $4, NULL,
			$5, $6, 1, $7, $8
		)
	`, string(obs.NodeID), string(obs.Flavor), obs.GPUModel, int(obs.TotalGPUs),
		string(obs.K8sState), string(effective), obs.ResourceVersion, now); err != nil {
		return fmt.Errorf("insert node %s: %w", obs.NodeID, err)
	}
	return ensureNodeSlotsTx(ctx, tx, now, obs.NodeID, obs.TotalGPUs)
}

func (c *Coordinator) updateExistingNodeTx(
	ctx context.Context,
	tx pgx.Tx,
	now time.Time,
	existing lockedNodeRow,
	obs NodeObservation,
) error {
	newEffective := domain.EffectiveNodeState(existing.adminState, obs.K8sState)
	transitionedToDown := existing.state != domain.NodeDown && newEffective == domain.NodeDown
	newEpoch := existing.nodeEpoch
	if transitionedToDown {
		newEpoch++
	}
	newRV := existing.lastK8sRV
	if obs.ResourceVersion > 0 {
		newRV = obs.ResourceVersion
	}

	if _, err := tx.Exec(ctx, `
		UPDATE nodes
		SET flavor = $2,
		    gpu_model = $3,
		    total_gpus = $4,
		    k8s_state = $5,
		    state = $6,
		    node_epoch = $7,
		    last_k8s_rv = $8,
		    updated_at = $9
		WHERE node_id = $1
	`, string(obs.NodeID), string(obs.Flavor), obs.GPUModel, int(obs.TotalGPUs),
		string(obs.K8sState), string(newEffective), newEpoch, newRV, now); err != nil {
		return fmt.Errorf("update node %s: %w", obs.NodeID, err)
	}

	if transitionedToDown {
		if _, err := tx.Exec(ctx, `DELETE FROM node_reservations WHERE node_id = $1`, string(obs.NodeID)); err != nil {
			return fmt.Errorf("clear reservation on down node %s: %w", obs.NodeID, err)
		}
		if err := evictAllOnDownNodeTx(ctx, tx, now, obs.NodeID); err != nil {
			return err
		}
	}

	if obs.TotalGPUs < existing.totalGPUs {
		if !transitionedToDown {
			if err := evictShrunkSlotTasksTx(ctx, tx, now, obs.NodeID, obs.TotalGPUs); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM gpu_slots
			WHERE node_id = $1 AND slot_index >= $2
		`, string(obs.NodeID), int(obs.TotalGPUs)); err != nil {
			return fmt.Errorf("shrink gpu_slots on node %s: %w", obs.NodeID, err)
		}
	}

	if err := ensureNodeSlotsTx(ctx, tx, now, obs.NodeID, obs.TotalGPUs); err != nil {
		return err
	}

	return reconcileNodeReservationTx(
		ctx, tx, obs.NodeID, obs.Flavor, obs.TotalGPUs, newEffective, c.cfg.Policy.MaxReservedPerTier,
	)
}

func ensureNodeSlotsTx(ctx context.Context, tx pgx.Tx, now time.Time, nodeID domain.NodeID, totalGPUs domain.GPUCount) error {
	if totalGPUs <= 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO gpu_slots (node_id, slot_index, updated_at)
		SELECT $1, gs, $3
		FROM generate_series(0, $2 - 1) AS gs
		ON CONFLICT (node_id, slot_index) DO NOTHING
	`, string(nodeID), int(totalGPUs), now); err != nil {
		return fmt.Errorf("ensure gpu_slots on node %s: %w", nodeID, err)
	}
	return nil
}

func evictAllOnDownNodeTx(ctx context.Context, tx pgx.Tx, now time.Time, nodeID domain.NodeID) error {
	opts := evictOptions{
		evictReason:       "NODE_FAILURE",
		requeueWaitReason: "REQUEUED_AFTER_NODE_FAILURE",
	}
	if err := evictNodeRunningTasksTx(ctx, tx, now, nodeID, opts); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE gpu_slots
		SET task_id = NULL, attempt_no = NULL, updated_at = $2
		WHERE node_id = $1 AND task_id IS NOT NULL
	`, string(nodeID), now); err != nil {
		return fmt.Errorf("clear gpu_slots on down node %s: %w", nodeID, err)
	}
	return nil
}

func evictShrunkSlotTasksTx(ctx context.Context, tx pgx.Tx, now time.Time, nodeID domain.NodeID, newTotal domain.GPUCount) error {
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT task_id
		FROM gpu_slots
		WHERE node_id = $1 AND slot_index >= $2 AND task_id IS NOT NULL
		ORDER BY task_id ASC
	`, string(nodeID), int(newTotal))
	if err != nil {
		return fmt.Errorf("query affected tasks on shrunk node %s: %w", nodeID, err)
	}

	var affected []domain.TaskID
	for rows.Next() {
		var id domain.TaskID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return fmt.Errorf("scan affected task on shrunk node %s: %w", nodeID, err)
		}
		affected = append(affected, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate affected tasks on shrunk node %s: %w", nodeID, err)
	}
	rows.Close()

	return evictRunningTasksByIDsTx(ctx, tx, now, affected, evictOptions{
		evictReason:       "NODE_CAPACITY_SHRANK",
		requeueWaitReason: "REQUEUED_AFTER_NODE_CAPACITY_SHRANK",
	})
}

func reconcileNodeReservationTx(
	ctx context.Context,
	tx pgx.Tx,
	nodeID domain.NodeID,
	flavor domain.FlavorName,
	totalGPUs domain.GPUCount,
	effectiveState domain.NodeState,
	maxReservedPerTier int,
) error {
	if effectiveState != domain.NodeReady {
		if _, err := tx.Exec(ctx, `DELETE FROM node_reservations WHERE node_id = $1`, string(nodeID)); err != nil {
			return fmt.Errorf("delete reservation on non-ready node %s: %w", nodeID, err)
		}
		return nil
	}

	var (
		resTaskID  domain.TaskID
		taskStatus *string
		taskGPUs   *int
		taskFlavor *string
	)
	err := tx.QueryRow(ctx, `
		SELECT nr.task_id, t.status, t.gpu_count, t.flavor
		FROM node_reservations nr
		LEFT JOIN tasks t ON t.task_id = nr.task_id
		WHERE nr.node_id = $1
	`, string(nodeID)).Scan(&resTaskID, &taskStatus, &taskGPUs, &taskFlavor)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check reservation compatibility on node %s: %w", nodeID, err)
	}

	valid := taskStatus != nil &&
		taskGPUs != nil &&
		taskFlavor != nil &&
		domain.TaskStatus(*taskStatus) == domain.TaskQueued &&
		totalGPUs >= domain.GPUCount(*taskGPUs) &&
		domain.FlavorName(*taskFlavor).Matches(flavor)

	if valid {
		var tierCount int
		if err := tx.QueryRow(ctx, `
			SELECT COUNT(*)
			FROM node_reservations nr
			JOIN nodes n ON n.node_id = nr.node_id
			WHERE n.flavor = $1 AND n.total_gpus = $2
		`, string(flavor), int(totalGPUs)).Scan(&tierCount); err != nil {
			return fmt.Errorf("count tier reservations for (%s, %d): %w", flavor, totalGPUs, err)
		}
		if tierCount > maxReservedPerTier {
			valid = false
		}
	}

	if !valid {
		if _, err := tx.Exec(ctx, `DELETE FROM node_reservations WHERE node_id = $1`, string(nodeID)); err != nil {
			return fmt.Errorf("clear invalid reservation on node %s: %w", nodeID, err)
		}
	}
	return nil
}

func loadNodeViewTx(ctx context.Context, tx pgx.Tx, nodeID domain.NodeID) (NodeView, error) {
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
	err := tx.QueryRow(ctx, `
		SELECT n.node_id, n.flavor, n.gpu_model, n.total_gpus, n.state,
		       n.admin_state, n.k8s_state, n.node_epoch, n.last_k8s_rv, nr.task_id, n.updated_at
		FROM nodes n
		LEFT JOIN node_reservations nr ON nr.node_id = n.node_id
		WHERE n.node_id = $1
	`, string(nodeID)).Scan(
		&rawNodeID,
		&flavor,
		&view.GPUModel,
		&totalGPUs,
		&state,
		&adminState,
		&k8sState,
		&view.NodeEpoch,
		&view.LastK8sRV,
		&resTaskRaw,
		&view.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return NodeView{}, fmt.Errorf("%w: node %s", domain.ErrNotFound, nodeID)
	}
	if err != nil {
		return NodeView{}, fmt.Errorf("query node %s: %w", nodeID, err)
	}

	resTaskID, err := pgUUIDToTaskIDPtr(resTaskRaw)
	if err != nil {
		return NodeView{}, fmt.Errorf("parse reserved_for_task_id on node %s: %w", nodeID, err)
	}

	view.NodeID = domain.NodeID(rawNodeID)
	view.Flavor = domain.FlavorName(flavor)
	view.TotalGPUs = domain.GPUCount(totalGPUs)
	view.State = domain.NodeState(state)
	view.AdminState = nodeStatePtrFromString(adminState)
	view.K8sState = domain.NodeState(k8sState)
	view.ReservedForTaskID = resTaskID

	slots, allocated, err := loadNodeSlotsTx(ctx, tx, nodeID)
	if err != nil {
		return NodeView{}, err
	}
	view.Slots = slots
	view.AllocatedGPUs = domain.GPUCount(allocated)
	view.FreeGPUs = view.TotalGPUs - view.AllocatedGPUs
	return view, nil
}

func loadNodeSlotsTx(ctx context.Context, tx pgx.Tx, nodeID domain.NodeID) ([]SlotView, int, error) {
	rows, err := tx.Query(ctx, `
		SELECT s.slot_index, s.task_id, t.name, s.attempt_no, s.updated_at
		FROM gpu_slots s
		LEFT JOIN tasks t ON t.task_id = s.task_id
		WHERE s.node_id = $1
		ORDER BY s.slot_index ASC
	`, string(nodeID))
	if err != nil {
		return nil, 0, fmt.Errorf("query slots for node %s: %w", nodeID, err)
	}
	defer rows.Close()

	slots := []SlotView{}
	allocated := 0
	for rows.Next() {
		var (
			slotIndex  int
			taskIDRaw  pgtype.UUID
			taskName   *string
			attemptRaw *int
			updatedAt  time.Time
		)
		if err := rows.Scan(&slotIndex, &taskIDRaw, &taskName, &attemptRaw, &updatedAt); err != nil {
			return nil, 0, fmt.Errorf("scan slot on node %s: %w", nodeID, err)
		}
		slot, err := buildSlotView(nodeID, slotIndex, taskIDRaw, taskName, attemptRaw, updatedAt)
		if err != nil {
			return nil, 0, err
		}
		if slot.TaskID != nil {
			allocated++
		}
		slots = append(slots, slot)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate slots on node %s: %w", nodeID, err)
	}
	return slots, allocated, nil
}

func buildSlotView(
	nodeID domain.NodeID,
	slotIndex int,
	taskIDRaw pgtype.UUID,
	taskName *string,
	attemptRaw *int,
	updatedAt time.Time,
) (SlotView, error) {
	taskID, err := pgUUIDToTaskIDPtr(taskIDRaw)
	if err != nil {
		return SlotView{}, fmt.Errorf("parse slot task_id on node %s: %w", nodeID, err)
	}
	var attemptNo *domain.AttemptNo
	if attemptRaw != nil {
		a := domain.AttemptNo(*attemptRaw)
		attemptNo = &a
	}
	return SlotView{
		SlotIndex: slotIndex,
		TaskID:    taskID,
		TaskName:  taskName,
		AttemptNo: attemptNo,
		UpdatedAt: updatedAt,
	}, nil
}
