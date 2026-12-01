// Package coordinator owns Mini-ACP's authoritative PostgreSQL state across nodes,
// gpu_slots, node_reservations, tasks, and task_attempts.
package coordinator

import (
	"time"

	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/policy"
)

const (
	// DefaultFallbackPollInterval is the fallback polling interval for wake subscribers.
	DefaultFallbackPollInterval = 500 * time.Millisecond
	// DefaultLockTimeout bounds lock waits inside coordinator state transactions.
	DefaultLockTimeout = 3 * time.Second
	// DefaultWakeReconnectBase is the initial backoff delay when reconnecting a LISTEN connection.
	DefaultWakeReconnectBase = 100 * time.Millisecond
	// DefaultWakeReconnectMax caps exponential reconnect backoff for LISTEN connections.
	DefaultWakeReconnectMax = 2 * time.Second

	// DefaultMaxRetries is applied when SubmitParams omits MaxRetries.
	DefaultMaxRetries = 3
	// MinMaxRetries is the minimum allowed retry limit for a task.
	MinMaxRetries = 0
	// MaxMaxRetries is the maximum allowed retry limit for a task.
	MaxMaxRetries = 10

	// DefaultListLimit is the default page size for ListTasks.
	DefaultListLimit = 50
	// MaxListLimit is the maximum page size for ListTasks.
	MaxListLimit = 200
)

// WakeTarget identifies which worker loop consumes a wake signal from LISTEN/NOTIFY.
type WakeTarget string

const (
	// WakeScheduler targets the scheduling loop.
	WakeScheduler WakeTarget = "sched"
	// WakeK8s targets the Kubernetes reconciliation loop.
	WakeK8s WakeTarget = "k8s"
)

// IsValid reports whether t is a supported WakeTarget.
func (t WakeTarget) IsValid() bool {
	return t == WakeScheduler || t == WakeK8s
}

// Config configures Coordinator scheduling policy, lock timeout, and wake listener behavior.
type Config struct {
	Policy               policy.Config
	FallbackPollInterval time.Duration
	LockTimeout          time.Duration
	WakeReconnectBase    time.Duration
}

// SubmitParams holds boundary inputs for submitting a task.
type SubmitParams struct {
	IdempotencyKey string
	Input          domain.RawSubmissionInput
	MaxRetries     *int
}

// SubmitResult distinguishes newly created tasks (Created=true, HTTP 201) from
// idempotent replays (Created=false, HTTP 200).
type SubmitResult struct {
	Task    TaskView
	Created bool
}

// NodeObservation represents the latest Kubernetes node state reported into the coordinator.
type NodeObservation struct {
	NodeID          domain.NodeID
	Flavor          domain.FlavorName
	GPUModel        string
	TotalGPUs       domain.GPUCount
	K8sState        domain.NodeState
	ResourceVersion int64
}

// ListTasksFilter constrains and paginates ListTasks queries.
type ListTasksFilter struct {
	Status *domain.TaskStatus
	Flavor string
	Query  string
	Limit  int
	Offset int
}

// TaskView matches the OpenAPI Task schema.
type TaskView struct {
	TaskID         domain.TaskID     `json:"task_id"`
	Name           string            `json:"name"`
	GPUCount       domain.GPUCount   `json:"gpu_count"`
	Flavor         domain.FlavorName `json:"flavor"`
	Priority       domain.Priority   `json:"priority"`
	RunDurationSec int               `json:"run_duration_sec"`
	Status         domain.TaskStatus `json:"status"`
	WaitReason     string            `json:"wait_reason"`
	AssignedNodeID *domain.NodeID    `json:"assigned_node_id"`
	GPUIndices     []int             `json:"gpu_indices"`
	CurrentAttempt int               `json:"current_attempt"`
	MaxRetries     int               `json:"max_retries"`
	CreatedAt      time.Time         `json:"created_at"`
	StartedAt      *time.Time        `json:"started_at"`
	FinishedAt     *time.Time        `json:"finished_at"`
	UpdatedAt      time.Time         `json:"updated_at"`
}

// AttemptView matches the OpenAPI TaskAttempt schema.
type AttemptView struct {
	TaskID      domain.TaskID        `json:"task_id"`
	AttemptNo   domain.AttemptNo     `json:"attempt_no"`
	JobName     string               `json:"job_name"`
	NodeID      domain.NodeID        `json:"node_id"`
	NodeEpoch   int64                `json:"node_epoch"`
	GPUIndices  []int                `json:"gpu_indices"`
	Status      domain.AttemptStatus `json:"status"`
	K8sPhase    string               `json:"k8s_phase"`
	EvictReason string               `json:"evict_reason"`
	StartedAt   time.Time            `json:"started_at"`
	FinishedAt  *time.Time           `json:"finished_at"`
}

// TaskDetailView matches the OpenAPI TaskDetail schema.
type TaskDetailView struct {
	TaskView
	Attempts []AttemptView `json:"attempts"`
}

// TaskListView matches the OpenAPI TaskListResponse schema.
type TaskListView struct {
	Items []TaskView `json:"items"`
	Total int        `json:"total"`
}

// SlotView matches the OpenAPI GPUSlot schema.
type SlotView struct {
	SlotIndex int               `json:"slot_index"`
	TaskID    *domain.TaskID    `json:"task_id"`
	TaskName  *string           `json:"task_name"`
	AttemptNo *domain.AttemptNo `json:"attempt_no"`
	UpdatedAt time.Time         `json:"updated_at"`
}

// NodeView matches the OpenAPI Node schema.
type NodeView struct {
	NodeID            domain.NodeID     `json:"node_id"`
	Flavor            domain.FlavorName `json:"flavor"`
	GPUModel          string            `json:"gpu_model"`
	TotalGPUs         domain.GPUCount   `json:"total_gpus"`
	AllocatedGPUs     domain.GPUCount   `json:"allocated_gpus"`
	FreeGPUs          domain.GPUCount   `json:"free_gpus"`
	State             domain.NodeState  `json:"state"`
	AdminState        *domain.NodeState `json:"admin_state"`
	K8sState          domain.NodeState  `json:"k8s_state"`
	NodeEpoch         int64             `json:"node_epoch"`
	LastK8sRV         int64             `json:"-"`
	ReservedForTaskID *domain.TaskID    `json:"reserved_for_task_id"`
	Slots             []SlotView        `json:"slots"`
	UpdatedAt         time.Time         `json:"updated_at"`
}

// ClusterSummaryView matches the OpenAPI ClusterSummary schema.
type ClusterSummaryView struct {
	TotalNodes           int             `json:"total_nodes"`
	ReadyNodes           int             `json:"ready_nodes"`
	CordonedNodes        int             `json:"cordoned_nodes"`
	DownNodes            int             `json:"down_nodes"`
	TotalGPUs            domain.GPUCount `json:"total_gpus"`
	AllocatedGPUs        domain.GPUCount `json:"allocated_gpus"`
	FreeGPUs             domain.GPUCount `json:"free_gpus"`
	MaxReadyNodeFreeGPUs domain.GPUCount `json:"max_ready_node_free_gpus"`
	MaxSingleNodeGPUs    domain.GPUCount `json:"max_single_node_gpus"`
	QueuedTasks          int             `json:"queued_tasks"`
	RunningTasks         int             `json:"running_tasks"`
	CompletedTasks       int             `json:"completed_tasks"`
	CanceledTasks        int             `json:"canceled_tasks"`
	FailedTasks          int             `json:"failed_tasks"`
}

// RunningAttemptRecord describes an active task attempt for the Kubernetes bridge reconciler.
type RunningAttemptRecord struct {
	TaskID         domain.TaskID
	AttemptNo      domain.AttemptNo
	JobName        string
	NodeID         domain.NodeID
	NodeEpoch      int64
	GPUCount       domain.GPUCount
	RunDurationSec int
	K8sPhase       string
}
