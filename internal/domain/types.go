package domain

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// TaskID is a canonical lowercase UUID string identifying a task.
type TaskID string

// NewTaskID generates a new canonical lowercase UUIDv4 TaskID.
func NewTaskID() TaskID {
	return TaskID(uuid.New().String())
}

// ParseTaskID validates and canonicalizes a raw UUID string into a TaskID.
func ParseTaskID(raw string) (TaskID, error) {
	u, err := uuid.Parse(raw)
	if err != nil || u == uuid.Nil {
		return "", fmt.Errorf("%w: invalid task_id %q", ErrInvalidInput, raw)
	}
	return TaskID(u.String()), nil
}

// String returns the canonical string representation of TaskID.
func (id TaskID) String() string {
	return string(id)
}

// IsValid reports whether id is a valid non-nil canonical UUID.
func (id TaskID) IsValid() bool {
	u, err := uuid.Parse(string(id))
	return err == nil && u != uuid.Nil && u.String() == string(id)
}

// UUID parses TaskID into a non-nil uuid.UUID.
func (id TaskID) UUID() (uuid.UUID, error) {
	parsed, err := ParseTaskID(string(id))
	if err != nil {
		return uuid.Nil, err
	}
	return uuid.MustParse(string(parsed)), nil
}

// MarshalJSON encodes TaskID as a JSON string.
func (id TaskID) MarshalJSON() ([]byte, error) {
	return json.Marshal(string(id))
}

// UnmarshalJSON parses and validates a JSON string into a canonical TaskID.
func (id *TaskID) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("%w: invalid task_id JSON: %w", ErrInvalidInput, err)
	}
	parsed, err := ParseTaskID(raw)
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// Value implements driver.Valuer for PostgreSQL storage.
func (id TaskID) Value() (driver.Value, error) {
	parsed, err := ParseTaskID(string(id))
	if err != nil {
		return nil, err
	}
	return string(parsed), nil
}

// Scan implements sql.Scanner for reading UUID values from PostgreSQL drivers.
func (id *TaskID) Scan(src any) error {
	switch v := src.(type) {
	case string:
		return id.scanString(v)
	case []byte:
		if len(v) == 16 {
			var raw [16]byte
			copy(raw[:], v)
			return id.scanString(uuid.UUID(raw).String())
		}
		return id.scanString(string(v))
	case [16]byte:
		return id.scanString(uuid.UUID(v).String())
	default:
		return fmt.Errorf("%w: unsupported task_id scan type %T", ErrInvalidInput, src)
	}
}

func (id *TaskID) scanString(raw string) error {
	parsed, err := ParseTaskID(raw)
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// NodeID uniquely identifies a GPU node in the cluster.
type NodeID string

// ParseNodeID trims and validates a non-empty NodeID.
func ParseNodeID(raw string) (NodeID, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: node_id must not be empty", ErrInvalidInput)
	}
	return NodeID(trimmed), nil
}

// String returns the raw string value of NodeID.
func (n NodeID) String() string {
	return string(n)
}

// IsValid reports whether n is non-empty after trimming whitespace.
func (n NodeID) IsValid() bool {
	return strings.TrimSpace(string(n)) != ""
}

// FlavorName identifies a node GPU hardware flavor. An empty flavor matches any node.
type FlavorName string

// Matches reports whether the requested flavor matches nodeFlavor.
// An empty requested flavor matches every node flavor.
func (f FlavorName) Matches(nodeFlavor FlavorName) bool {
	return f == "" || f == nodeFlavor
}

// GPUCount represents a whole count of GPUs on a node or requested by a task.
type GPUCount int

// Priority represents a task scheduling priority tier.
type Priority int

const (
	// PriorityLow is the lowest scheduling priority tier (0).
	PriorityLow Priority = 0
	// PriorityNormal is the default scheduling priority tier (1).
	PriorityNormal Priority = 1
	// PriorityHigh is the highest scheduling priority tier (2).
	PriorityHigh Priority = 2
)

// IsValid reports whether p is one of PriorityLow, PriorityNormal, or PriorityHigh.
func (p Priority) IsValid() bool {
	return p == PriorityLow || p == PriorityNormal || p == PriorityHigh
}

// AttemptNo is the 1-based execution attempt number for a task.
type AttemptNo int

// IsValid reports whether a is a valid 1-based attempt number.
func (a AttemptNo) IsValid() bool {
	return a >= 1
}

// NodeState represents the operational schedulability state of a node.
type NodeState string

const (
	// NodeReady indicates the node is healthy and schedulable.
	NodeReady NodeState = "READY"
	// NodeCordoned indicates the node accepts no new placements while running tasks drain.
	NodeCordoned NodeState = "CORDONED"
	// NodeDown indicates the node is unavailable and running attempts must be evicted.
	NodeDown NodeState = "DOWN"
)

// IsValid reports whether s is a recognized NodeState.
func (s NodeState) IsValid() bool {
	return s == NodeReady || s == NodeCordoned || s == NodeDown
}

// Severity returns the ordering rank of a NodeState (READY=0 < CORDONED=1 < DOWN=2),
// or -1 for an invalid state.
func (s NodeState) Severity() int {
	switch s {
	case NodeReady:
		return 0
	case NodeCordoned:
		return 1
	case NodeDown:
		return 2
	default:
		return -1
	}
}

// EffectiveNodeState computes the effective node state as the more severe of admin and k8s.
// A nil admin state means no administrative override is active. An invalid k8s state fails closed to NodeDown.
func EffectiveNodeState(admin *NodeState, k8s NodeState) NodeState {
	effective := k8s
	if !effective.IsValid() {
		effective = NodeDown
	}
	if admin != nil && admin.IsValid() && admin.Severity() > effective.Severity() {
		effective = *admin
	}
	return effective
}

// TaskStatus represents the lifecycle state of a task.
type TaskStatus string

const (
	// TaskQueued indicates the task is waiting for GPU placement.
	TaskQueued TaskStatus = "QUEUED"
	// TaskRunning indicates the task holds GPU slots on an assigned node.
	TaskRunning TaskStatus = "RUNNING"
	// TaskCompleted indicates the task finished successfully.
	TaskCompleted TaskStatus = "COMPLETED"
	// TaskCanceled indicates the task was canceled before completion.
	TaskCanceled TaskStatus = "CANCELED"
	// TaskFailed indicates the task exhausted retries and terminated unsuccessfully.
	TaskFailed TaskStatus = "FAILED"
)

// IsValid reports whether s is a recognized TaskStatus.
func (s TaskStatus) IsValid() bool {
	switch s {
	case TaskQueued, TaskRunning, TaskCompleted, TaskCanceled, TaskFailed:
		return true
	default:
		return false
	}
}

// IsTerminal reports whether s is a terminal task status.
func (s TaskStatus) IsTerminal() bool {
	return s == TaskCompleted || s == TaskCanceled || s == TaskFailed
}

// AttemptStatus represents the lifecycle state of a single task execution attempt.
type AttemptStatus string

const (
	// AttemptRunning indicates the attempt is currently allocated and executing.
	AttemptRunning AttemptStatus = "RUNNING"
	// AttemptCompleted indicates the attempt finished successfully.
	AttemptCompleted AttemptStatus = "COMPLETED"
	// AttemptCanceled indicates the attempt was canceled.
	AttemptCanceled AttemptStatus = "CANCELED"
	// AttemptEvicted indicates the attempt was evicted due to node loss or job failure.
	AttemptEvicted AttemptStatus = "EVICTED"
)

// IsValid reports whether s is a recognized AttemptStatus.
func (s AttemptStatus) IsValid() bool {
	switch s {
	case AttemptRunning, AttemptCompleted, AttemptCanceled, AttemptEvicted:
		return true
	default:
		return false
	}
}
