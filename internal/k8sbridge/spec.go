package k8sbridge

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

const maxJobNameLen = 42

type jobOutcome uint8

const (
	jobOutcomePending jobOutcome = iota
	jobOutcomeActive
	jobOutcomeComplete
	jobOutcomeFailed
)

func nodeToObservation(node *corev1.Node) (coordinator.NodeObservation, error) {
	if node == nil {
		return coordinator.NodeObservation{}, fmt.Errorf("%w: node must not be nil", domain.ErrInvalidInput)
	}
	nodeID, err := domain.ParseNodeID(node.Name)
	if err != nil {
		return coordinator.NodeObservation{}, err
	}

	rv := parseResourceVersion(node.ResourceVersion)
	flavor := domain.FlavorName(strings.TrimSpace(node.Labels[LabelFlavor]))
	gpuModel := strings.TrimSpace(node.Labels[LabelGPUProduct])
	if gpuModel == "" {
		gpuModel = DefaultGPUModel
	}

	return coordinator.NodeObservation{
		NodeID:          nodeID,
		Flavor:          flavor,
		GPUModel:        gpuModel,
		TotalGPUs:       extractAllocatableGPUs(node),
		K8sState:        classifyK8sNodeState(node),
		ResourceVersion: rv,
	}, nil
}

func parseResourceVersion(raw string) int64 {
	if raw == "" {
		return 0
	}
	rv, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || rv < 0 {
		return 0
	}
	return rv
}

// extractAllocatableGPUs strictly reads Status.Allocatable["nvidia.com/gpu"] (never Capacity)
// and clamps negative values to 0.
func extractAllocatableGPUs(node *corev1.Node) domain.GPUCount {
	if node == nil || node.Status.Allocatable == nil {
		return 0
	}
	qty, ok := node.Status.Allocatable[ResourceNvidiaGPU]
	if !ok {
		return 0
	}
	val := qty.Value()
	if val <= 0 {
		return 0
	}
	if val > int64(domain.MaxGPUCount) {
		val = int64(domain.MaxGPUCount)
	}
	return domain.GPUCount(val)
}

func classifyK8sNodeState(node *corev1.Node) domain.NodeState {
	if node == nil {
		return domain.NodeDown
	}
	if node.Annotations[AnnotationNodeState] == NodeStateDownAnnotationValue || !isNodeReady(node) {
		return domain.NodeDown
	}
	if node.Spec.Unschedulable || hasBlockingTaint(node.Spec.Taints) {
		return domain.NodeCordoned
	}
	return domain.NodeReady
}

func isNodeReady(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// hasBlockingTaint reports whether a Node carries any NoExecute taint (including lingering
// not-ready/unreachable taints) or any NoSchedule taint not tolerated by Mini-ACP Jobs.
func hasBlockingTaint(taints []corev1.Taint) bool {
	for _, t := range taints {
		switch t.Effect {
		case corev1.TaintEffectNoExecute:
			return true
		case corev1.TaintEffectNoSchedule:
			if !isToleratedNoScheduleTaint(t) {
				return true
			}
		}
	}
	return false
}

func isToleratedNoScheduleTaint(t corev1.Taint) bool {
	if t.Key == TaintKeyKWOK && t.Value == TaintValueKWOK {
		return true
	}
	return t.Key == TaintKeyNvidiaGPU
}

func hasLingeringRecoveryTaint(node *corev1.Node) bool {
	if node == nil || !isNodeReady(node) || node.Annotations[AnnotationNodeState] == NodeStateDownAnnotationValue {
		return false
	}
	for _, t := range node.Spec.Taints {
		if isNodeConditionRecoveryTaint(t) {
			return true
		}
		if !node.Spec.Unschedulable && t.Key == corev1.TaintNodeUnschedulable {
			return true
		}
	}
	return false
}

func isNodeConditionRecoveryTaint(t corev1.Taint) bool {
	return t.Key == TaintKeyNotReady || t.Key == TaintKeyUnreachable
}

// desiredNodeMutation computes the idempotent Node update required to converge Kubernetes
// annotations, spec.unschedulable, and recovery taints with Coordinator's admin_state.
// Returns (nil, false) when the Kubernetes Node already matches the desired state.
func desiredNodeMutation(k8sNode *corev1.Node, dbNode coordinator.NodeView) (*corev1.Node, bool) {
	if k8sNode == nil {
		return nil, false
	}
	updated := k8sNode.DeepCopy()
	changed := false

	if dbNode.AdminState != nil && *dbNode.AdminState == domain.NodeDown {
		if updated.Annotations[AnnotationAdminManaged] != "true" && k8sNode.Spec.Unschedulable {
			changed = ensureAnnotation(updated, AnnotationPrevUnschedulable, "true") || changed
		}
		changed = ensureAnnotation(updated, AnnotationAdminManaged, "true") || changed
		changed = ensureAnnotation(updated, AnnotationNodeState, NodeStateDownAnnotationValue) || changed
		changed = ensureUnschedulable(updated, true) || changed
		return returnIfChanged(updated, changed)
	}

	if dbNode.AdminState != nil && *dbNode.AdminState == domain.NodeCordoned {
		if updated.Annotations[AnnotationAdminManaged] != "true" && k8sNode.Spec.Unschedulable {
			changed = ensureAnnotation(updated, AnnotationPrevUnschedulable, "true") || changed
		}
		changed = ensureAnnotation(updated, AnnotationAdminManaged, "true") || changed
		changed = deleteAnnotation(updated, AnnotationNodeState) || changed
		changed = ensureUnschedulable(updated, true) || changed
		return returnIfChanged(updated, changed)
	}

	// AdminState == nil: revert mutations owned by Mini-ACP admin overrides while restoring any
	// pre-existing operator cordon, and strip lingering recovery taints.
	if updated.Annotations[AnnotationAdminManaged] == "true" {
		restoreCordoned := updated.Annotations[AnnotationPrevUnschedulable] == "true"
		changed = deleteAnnotation(updated, AnnotationAdminManaged) || changed
		changed = deleteAnnotation(updated, AnnotationPrevUnschedulable) || changed
		changed = deleteAnnotation(updated, AnnotationNodeState) || changed
		changed = ensureUnschedulable(updated, restoreCordoned) || changed
		changed = stripTaints(updated, !restoreCordoned) || changed
	}

	if isNodeReady(updated) && updated.Annotations[AnnotationNodeState] != NodeStateDownAnnotationValue {
		changed = stripTaints(updated, !updated.Spec.Unschedulable) || changed
	}

	return returnIfChanged(updated, changed)
}

func returnIfChanged(node *corev1.Node, changed bool) (*corev1.Node, bool) {
	if !changed {
		return nil, false
	}
	return node, true
}

func ensureAnnotation(node *corev1.Node, key, value string) bool {
	if node.Annotations != nil && node.Annotations[key] == value {
		return false
	}
	if node.Annotations == nil {
		node.Annotations = make(map[string]string)
	}
	node.Annotations[key] = value
	return true
}

func deleteAnnotation(node *corev1.Node, key string) bool {
	if node.Annotations == nil {
		return false
	}
	if _, exists := node.Annotations[key]; !exists {
		return false
	}
	delete(node.Annotations, key)
	return true
}

func ensureUnschedulable(node *corev1.Node, unschedulable bool) bool {
	if node.Spec.Unschedulable == unschedulable {
		return false
	}
	node.Spec.Unschedulable = unschedulable
	return true
}

func stripTaints(node *corev1.Node, includeUnschedulable bool) bool {
	if len(node.Spec.Taints) == 0 {
		return false
	}
	kept := make([]corev1.Taint, 0, len(node.Spec.Taints))
	removed := false
	for _, t := range node.Spec.Taints {
		if isNodeConditionRecoveryTaint(t) || (includeUnschedulable && t.Key == corev1.TaintNodeUnschedulable) {
			removed = true
			continue
		}
		kept = append(kept, t)
	}
	if !removed {
		return false
	}
	node.Spec.Taints = kept
	return true
}

func buildJobSpec(att coordinator.RunningAttemptRecord, namespace string, ttlSeconds int32) (*batchv1.Job, error) {
	if err := validateRunningAttemptForJob(att, namespace, ttlSeconds); err != nil {
		return nil, err
	}

	labels := map[string]string{
		LabelManagedBy: ManagedByValue,
		LabelTaskID:    att.TaskID.String(),
		LabelAttemptNo: strconv.Itoa(int(att.AttemptNo)),
	}
	backoffLimit := int32(0)
	ttl := ttlSeconds
	tolerationZero := int64(0)
	gpuQty := *resource.NewQuantity(int64(att.GPUCount), resource.DecimalSI)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      att.JobName,
			Namespace: namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: maps.Clone(labels),
					Annotations: map[string]string{
						AnnotationRunDuration: fmt.Sprintf("%ds", att.RunDurationSec),
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{
									{
										MatchFields: []corev1.NodeSelectorRequirement{
											{
												Key:      "metadata.name",
												Operator: corev1.NodeSelectorOpIn,
												Values:   []string{att.NodeID.String()},
											},
										},
									},
								},
							},
						},
					},
					Tolerations: []corev1.Toleration{
						{
							Key:      TaintKeyKWOK,
							Operator: corev1.TolerationOpEqual,
							Value:    TaintValueKWOK,
							Effect:   corev1.TaintEffectNoSchedule,
						},
						{
							Key:      TaintKeyNvidiaGPU,
							Operator: corev1.TolerationOpExists,
							Effect:   corev1.TaintEffectNoSchedule,
						},
						{
							Key:      corev1.TaintNodeUnschedulable,
							Operator: corev1.TolerationOpExists,
							Effect:   corev1.TaintEffectNoSchedule,
						},
						{
							Key:               TaintKeyNotReady,
							Operator:          corev1.TolerationOpExists,
							Effect:            corev1.TaintEffectNoExecute,
							TolerationSeconds: &tolerationZero,
						},
						{
							Key:               TaintKeyUnreachable,
							Operator:          corev1.TolerationOpExists,
							Effect:            corev1.TaintEffectNoExecute,
							TolerationSeconds: &tolerationZero,
						},
					},
					Containers: []corev1.Container{
						{
							Name:  DefaultContainerName,
							Image: DefaultContainerImage,
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									ResourceNvidiaGPU: gpuQty.DeepCopy(),
								},
								Limits: corev1.ResourceList{
									ResourceNvidiaGPU: gpuQty.DeepCopy(),
								},
							},
						},
					},
				},
			},
		},
	}
	return job, nil
}

func validateRunningAttemptForJob(att coordinator.RunningAttemptRecord, namespace string, ttlSeconds int32) error {
	if strings.TrimSpace(namespace) == "" {
		return fmt.Errorf("%w: workload namespace must not be empty", domain.ErrInvalidInput)
	}
	if ttlSeconds < 0 {
		return fmt.Errorf("%w: ttlSeconds must be >= 0", domain.ErrInvalidInput)
	}
	if len(att.JobName) == 0 || len(att.JobName) > maxJobNameLen || !domain.IsValidDNS1123Label(att.JobName) {
		return fmt.Errorf("%w: invalid job name %q", domain.ErrInvalidInput, att.JobName)
	}
	if !att.TaskID.IsValid() {
		return fmt.Errorf("%w: invalid task_id %q", domain.ErrInvalidInput, att.TaskID)
	}
	if !att.AttemptNo.IsValid() {
		return fmt.Errorf("%w: invalid attempt_no %d", domain.ErrInvalidInput, att.AttemptNo)
	}
	if !att.NodeID.IsValid() {
		return fmt.Errorf("%w: invalid node_id %q", domain.ErrInvalidInput, att.NodeID)
	}
	if att.GPUCount <= 0 {
		return fmt.Errorf("%w: gpu_count must be > 0", domain.ErrInvalidInput)
	}
	if att.RunDurationSec <= 0 {
		return fmt.Errorf("%w: run_duration_sec must be > 0", domain.ErrInvalidInput)
	}
	return nil
}

func extractJobAttempt(job *batchv1.Job) (domain.TaskID, domain.AttemptNo, bool) {
	if job == nil || job.Labels[LabelManagedBy] != ManagedByValue {
		return "", 0, false
	}
	taskID, err := domain.ParseTaskID(job.Labels[LabelTaskID])
	if err != nil {
		return "", 0, false
	}
	attInt, err := strconv.Atoi(job.Labels[LabelAttemptNo])
	if err != nil {
		return "", 0, false
	}
	attemptNo := domain.AttemptNo(attInt)
	if !attemptNo.IsValid() {
		return "", 0, false
	}
	return taskID, attemptNo, true
}

func classifyJobStatus(job *batchv1.Job) (jobOutcome, string) {
	if job == nil {
		return jobOutcomePending, ""
	}
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
			return jobOutcomeComplete, ""
		}
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			return jobOutcomeFailed, formatJobFailureReason(cond)
		}
	}
	if job.Status.Active > 0 {
		return jobOutcomeActive, ""
	}
	return jobOutcomePending, ""
}

func formatJobFailureReason(cond batchv1.JobCondition) string {
	reason := strings.TrimSpace(cond.Reason)
	msg := strings.TrimSpace(cond.Message)
	switch {
	case reason != "" && msg != "":
		return reason + ": " + msg
	case reason != "":
		return reason
	case msg != "":
		return msg
	default:
		return "K8sJobFailed"
	}
}

func isJobComplete(job *batchv1.Job) bool {
	outcome, _ := classifyJobStatus(job)
	return outcome == jobOutcomeComplete
}
