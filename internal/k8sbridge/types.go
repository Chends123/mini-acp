// Package k8sbridge is the sole owner of Kubernetes client-go interactions for Mini-ACP.
// It synchronizes managed GPU Node and batch/v1 Job state between Kubernetes and the
// PostgreSQL Coordinator, guarded by optional Kubernetes Lease leader election.
package k8sbridge

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"

	"github.com/Chends123/mini-acp/internal/domain"
)

const (
	// DefaultWorkloadNamespace is the Kubernetes namespace where Mini-ACP creates batch/v1 Jobs.
	DefaultWorkloadNamespace = "miniacp-workloads"
	// DefaultLeaseNamespace is the Kubernetes namespace where the leader-election Lease resides.
	DefaultLeaseNamespace = "miniacp-system"
	// DefaultLeaseName is the default Kubernetes Lease name for controller-manager leader election.
	DefaultLeaseName = "miniacp-controller-manager"

	// DefaultResyncPeriod is the SharedInformer full resync interval.
	DefaultResyncPeriod = 15 * time.Second
	// DefaultReconcileInterval is the fallback periodic forward-reconciliation interval.
	DefaultReconcileInterval = 2 * time.Second
	// DefaultJobTTLSecondsAfterFinished is the default TTL applied to created batch/v1 Jobs.
	DefaultJobTTLSecondsAfterFinished int32 = 60

	// DefaultLeaseDuration is the default leader-election lease validity window.
	DefaultLeaseDuration = 15 * time.Second
	// DefaultRenewDeadline is the default leader-election renew deadline.
	DefaultRenewDeadline = 10 * time.Second
	// DefaultRetryPeriod is the default leader-election retry interval.
	DefaultRetryPeriod = 2 * time.Second

	// LabelManagedGPUNode marks Kubernetes Nodes discovered and managed by Mini-ACP.
	LabelManagedGPUNode = "miniacp.io/managed-gpu-node"
	// LabelFlavor identifies the Mini-ACP hardware flavor of a GPU Node.
	LabelFlavor = "miniacp.io/flavor"
	// LabelGPUProduct identifies the GPU model reported on a Node.
	LabelGPUProduct = "nvidia.com/gpu.product"
	// LabelManagedBy marks Kubernetes Jobs created and managed by Mini-ACP.
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// LabelTaskID records the Mini-ACP TaskID on a batch/v1 Job and its Pod template.
	LabelTaskID = "miniacp.io/task-id"
	// LabelAttemptNo records the 1-based AttemptNo on a batch/v1 Job and its Pod template.
	LabelAttemptNo = "miniacp.io/attempt-no"

	// AnnotationNodeState instructs KWOK node stages to mark a node down when set to "down".
	AnnotationNodeState = "miniacp.io/node-state"
	// AnnotationAdminManaged records that Mini-ACP's admin override currently owns node state mutations.
	AnnotationAdminManaged = "miniacp.io/admin-managed"
	// AnnotationPrevUnschedulable preserves a pre-existing operator cordon across Mini-ACP admin overrides.
	AnnotationPrevUnschedulable = "miniacp.io/prev-unschedulable"
	// AnnotationRunDuration specifies the KWOK simulated run duration on a Job's Pod template.
	AnnotationRunDuration = "miniacp.io/run-duration"

	// NodeStateDownAnnotationValue is the annotation value triggering KWOK's node-down stage.
	NodeStateDownAnnotationValue = "down"
	// ManagedByValue is the label value identifying Mini-ACP managed Kubernetes resources.
	ManagedByValue = "miniacp"

	// DefaultGPUModel is used when a managed GPU Node omits the nvidia.com/gpu.product label.
	DefaultGPUModel = "GENERIC-GPU"
	// DefaultContainerName is the container name used in created batch/v1 Jobs.
	DefaultContainerName = "gpu-task"
	// DefaultContainerImage is the pause container image used in KWOK workload Jobs.
	DefaultContainerImage = "registry.k8s.io/pause:3.10"

	// ResourceNvidiaGPU is the Kubernetes extended resource name for NVIDIA GPUs.
	ResourceNvidiaGPU = corev1.ResourceName("nvidia.com/gpu")

	// TaintKeyKWOK is the KWOK fake-node taint key tolerated by Mini-ACP Jobs.
	TaintKeyKWOK = "kwok.x-k8s.io/node"
	// TaintValueKWOK is the expected value of the KWOK fake-node taint.
	TaintValueKWOK = "fake"
	// TaintKeyNvidiaGPU is the GPU-present taint key tolerated by Mini-ACP Jobs.
	TaintKeyNvidiaGPU = "nvidia.com/gpu"
	// TaintKeyNotReady is the standard Kubernetes not-ready node condition taint key.
	TaintKeyNotReady = corev1.TaintNodeNotReady
	// TaintKeyUnreachable is the standard Kubernetes unreachable node condition taint key.
	TaintKeyUnreachable = corev1.TaintNodeUnreachable
)

// Observer receives reconciliation lifecycle notifications for metrics or structured logging.
type Observer interface {
	OnReconcile(component string, duration time.Duration, err error)
}

// Config configures the Kubernetes bridge namespaces, leader election, intervals, and observer.
type Config struct {
	WorkloadNamespace          string
	LeaseNamespace             string
	LeaseName                  string
	HolderIdentity             string
	EnableLeaderElection       bool
	LeaseDuration              time.Duration
	RenewDeadline              time.Duration
	RetryPeriod                time.Duration
	ResyncPeriod               time.Duration
	ReconcileInterval          time.Duration
	JobTTLSecondsAfterFinished int32
	Observer                   Observer
}

func normalizeConfig(cfg Config) (Config, error) {
	if err := validateDurations(cfg); err != nil {
		return Config{}, err
	}
	if cfg.JobTTLSecondsAfterFinished < 0 {
		return Config{}, fmt.Errorf("%w: job_ttl_seconds_after_finished must be >= 0", domain.ErrInvalidInput)
	}

	cfg.WorkloadNamespace = defaultString(cfg.WorkloadNamespace, DefaultWorkloadNamespace)
	cfg.LeaseNamespace = defaultString(cfg.LeaseNamespace, DefaultLeaseNamespace)
	cfg.LeaseName = defaultString(cfg.LeaseName, DefaultLeaseName)
	cfg.HolderIdentity = defaultHolderIdentity(cfg.HolderIdentity)

	if cfg.ResyncPeriod == 0 {
		cfg.ResyncPeriod = DefaultResyncPeriod
	}
	if cfg.ReconcileInterval == 0 {
		cfg.ReconcileInterval = DefaultReconcileInterval
	}
	if cfg.JobTTLSecondsAfterFinished == 0 {
		cfg.JobTTLSecondsAfterFinished = DefaultJobTTLSecondsAfterFinished
	}
	if cfg.LeaseDuration == 0 {
		cfg.LeaseDuration = DefaultLeaseDuration
	}
	if cfg.RenewDeadline == 0 {
		cfg.RenewDeadline = DefaultRenewDeadline
	}
	if cfg.RetryPeriod == 0 {
		cfg.RetryPeriod = DefaultRetryPeriod
	}
	if cfg.EnableLeaderElection {
		if cfg.LeaseDuration <= cfg.RenewDeadline || cfg.RenewDeadline <= cfg.RetryPeriod {
			return Config{}, fmt.Errorf(
				"%w: leader election requires LeaseDuration (%s) > RenewDeadline (%s) > RetryPeriod (%s)",
				domain.ErrInvalidInput, cfg.LeaseDuration, cfg.RenewDeadline, cfg.RetryPeriod,
			)
		}
	}
	return cfg, nil
}

func validateDurations(cfg Config) error {
	checks := []struct {
		name string
		val  time.Duration
	}{
		{"resync_period", cfg.ResyncPeriod},
		{"reconcile_interval", cfg.ReconcileInterval},
		{"lease_duration", cfg.LeaseDuration},
		{"renew_deadline", cfg.RenewDeadline},
		{"retry_period", cfg.RetryPeriod},
	}
	for _, c := range checks {
		if c.val < 0 {
			return fmt.Errorf("%w: %s must be >= 0", domain.ErrInvalidInput, c.name)
		}
	}
	return nil
}

func defaultString(raw, fallback string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	return trimmed
}

func defaultHolderIdentity(raw string) string {
	if trimmed := strings.TrimSpace(raw); trimmed != "" {
		return trimmed
	}
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "miniacp"
	}
	return fmt.Sprintf("%s-%s", strings.TrimSpace(host), uuid.NewString()[:8])
}
