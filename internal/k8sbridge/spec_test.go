package k8sbridge

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

func TestBuildJobSpec(t *testing.T) {
	taskID := domain.NewTaskID()
	attemptNo := domain.AttemptNo(2)
	jobName, err := domain.FormatJobName(taskID, attemptNo)
	if err != nil {
		t.Fatalf("FormatJobName: %v", err)
	}

	att := coordinator.RunningAttemptRecord{
		TaskID:         taskID,
		AttemptNo:      attemptNo,
		JobName:        jobName,
		NodeID:         domain.NodeID("node-a"),
		NodeEpoch:      3,
		GPUCount:       4,
		RunDurationSec: 45,
		K8sPhase:       "Pending",
	}

	job, err := buildJobSpec(att, "miniacp-workloads", 60)
	if err != nil {
		t.Fatalf("buildJobSpec: %v", err)
	}

	if len(job.Name) > maxJobNameLen || job.Name != jobName {
		t.Fatalf("job.Name = %q (len %d), want %q (<= %d)", job.Name, len(job.Name), jobName, maxJobNameLen)
	}
	if job.Namespace != "miniacp-workloads" {
		t.Errorf("job.Namespace = %q, want miniacp-workloads", job.Namespace)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
		t.Errorf("BackoffLimit = %v, want 0", job.Spec.BackoffLimit)
	}
	if job.Spec.TTLSecondsAfterFinished == nil || *job.Spec.TTLSecondsAfterFinished != 60 {
		t.Errorf("TTLSecondsAfterFinished = %v, want 60", job.Spec.TTLSecondsAfterFinished)
	}

	for _, lbls := range []map[string]string{job.Labels, job.Spec.Template.Labels} {
		if lbls[LabelManagedBy] != ManagedByValue || lbls[LabelTaskID] != taskID.String() || lbls[LabelAttemptNo] != "2" {
			t.Errorf("unexpected labels: %v", lbls)
		}
	}

	if got := job.Spec.Template.Annotations[AnnotationRunDuration]; got != "45s" {
		t.Errorf("Pod template annotation %s = %q, want 45s", AnnotationRunDuration, got)
	}
	if job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("RestartPolicy = %q, want Never", job.Spec.Template.Spec.RestartPolicy)
	}

	terms := job.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) != 1 || len(terms[0].MatchFields) != 1 {
		t.Fatalf("unexpected NodeAffinity terms: %+v", terms)
	}
	mf := terms[0].MatchFields[0]
	if mf.Key != "metadata.name" || mf.Operator != corev1.NodeSelectorOpIn || len(mf.Values) != 1 || mf.Values[0] != "node-a" {
		t.Errorf("unexpected MatchFields: %+v", mf)
	}

	if len(job.Spec.Template.Spec.Tolerations) != 5 {
		t.Fatalf("expected 5 tolerations (including unschedulable drain toleration), got %d", len(job.Spec.Template.Spec.Tolerations))
	}
	for _, tol := range job.Spec.Template.Spec.Tolerations {
		if tol.Effect == corev1.TaintEffectNoExecute {
			if tol.TolerationSeconds == nil || *tol.TolerationSeconds != 0 {
				t.Errorf("NoExecute toleration %q must have TolerationSeconds=0, got %v", tol.Key, tol.TolerationSeconds)
			}
		}
	}

	if len(job.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("expected 1 container, got %d", len(job.Spec.Template.Spec.Containers))
	}
	c := job.Spec.Template.Spec.Containers[0]
	if c.Name != DefaultContainerName || c.Image != DefaultContainerImage {
		t.Errorf("unexpected container: name=%q image=%q", c.Name, c.Image)
	}
	reqQty := c.Resources.Requests[ResourceNvidiaGPU]
	limQty := c.Resources.Limits[ResourceNvidiaGPU]
	if reqQty.Value() != 4 || limQty.Value() != 4 {
		t.Errorf("nvidia.com/gpu requests=%d limits=%d, want 4/4", reqQty.Value(), limQty.Value())
	}
}

func TestBuildJobSpecValidationErrors(t *testing.T) {
	validID := domain.NewTaskID()
	validJobName, _ := domain.FormatJobName(validID, 1)
	base := coordinator.RunningAttemptRecord{
		TaskID:         validID,
		AttemptNo:      1,
		JobName:        validJobName,
		NodeID:         "node-a",
		GPUCount:       2,
		RunDurationSec: 10,
	}

	badCases := []struct {
		name      string
		mutate    func(*coordinator.RunningAttemptRecord)
		namespace string
		ttl       int32
	}{
		{name: "empty namespace", mutate: func(*coordinator.RunningAttemptRecord) {}, namespace: "", ttl: 60},
		{name: "negative ttl", mutate: func(*coordinator.RunningAttemptRecord) {}, namespace: "ns", ttl: -1},
		{name: "job name too long", mutate: func(r *coordinator.RunningAttemptRecord) { r.JobName = strings.Repeat("a", 43) }, namespace: "ns", ttl: 60},
		{name: "invalid task id", mutate: func(r *coordinator.RunningAttemptRecord) { r.TaskID = "not-a-uuid" }, namespace: "ns", ttl: 60},
		{name: "invalid attempt", mutate: func(r *coordinator.RunningAttemptRecord) { r.AttemptNo = 0 }, namespace: "ns", ttl: 60},
		{name: "invalid node", mutate: func(r *coordinator.RunningAttemptRecord) { r.NodeID = "" }, namespace: "ns", ttl: 60},
		{name: "zero gpus", mutate: func(r *coordinator.RunningAttemptRecord) { r.GPUCount = 0 }, namespace: "ns", ttl: 60},
		{name: "zero duration", mutate: func(r *coordinator.RunningAttemptRecord) { r.RunDurationSec = 0 }, namespace: "ns", ttl: 60},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			rec := base
			tc.mutate(&rec)
			if _, err := buildJobSpec(rec, tc.namespace, tc.ttl); !errors.Is(err, domain.ErrInvalidInput) {
				t.Fatalf("expected ErrInvalidInput, got %v", err)
			}
		})
	}
}

func TestNodeToObservationAllocatableAndStateClassification(t *testing.T) {
	makeNode := func() *corev1.Node {
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "node-a",
				ResourceVersion: "123",
				Labels: map[string]string{
					LabelManagedGPUNode: "true",
					LabelFlavor:         "gpu-4x",
					LabelGPUProduct:     "NVIDIA-A100-80GB",
				},
			},
			Spec: corev1.NodeSpec{
				Taints: []corev1.Taint{
					{Key: TaintKeyKWOK, Value: TaintValueKWOK, Effect: corev1.TaintEffectNoSchedule},
					{Key: TaintKeyNvidiaGPU, Value: "present", Effect: corev1.TaintEffectNoSchedule},
				},
			},
			Status: corev1.NodeStatus{
				Capacity: corev1.ResourceList{
					ResourceNvidiaGPU: resource.MustParse("8"),
				},
				Allocatable: corev1.ResourceList{
					ResourceNvidiaGPU: resource.MustParse("4"),
				},
				Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				},
			},
		}
	}

	t.Run("reads allocatable not capacity", func(t *testing.T) {
		obs, err := nodeToObservation(makeNode())
		if err != nil {
			t.Fatalf("nodeToObservation: %v", err)
		}
		if obs.TotalGPUs != 4 {
			t.Errorf("TotalGPUs = %d, want 4 (from Allocatable, not Capacity=8)", obs.TotalGPUs)
		}
		if obs.K8sState != domain.NodeReady || obs.ResourceVersion != 123 || obs.Flavor != "gpu-4x" || obs.GPUModel != "NVIDIA-A100-80GB" {
			t.Errorf("unexpected observation: %+v", obs)
		}
	})

	t.Run("missing allocatable yields zero and default gpu model", func(t *testing.T) {
		n := makeNode()
		n.Status.Allocatable = corev1.ResourceList{}
		delete(n.Labels, LabelGPUProduct)
		obs, err := nodeToObservation(n)
		if err != nil {
			t.Fatalf("nodeToObservation: %v", err)
		}
		if obs.TotalGPUs != 0 || obs.GPUModel != DefaultGPUModel {
			t.Errorf("got TotalGPUs=%d GPUModel=%q, want 0/%q", obs.TotalGPUs, obs.GPUModel, DefaultGPUModel)
		}
	})

	t.Run("node-state down annotation or Ready=False maps to DOWN", func(t *testing.T) {
		n1 := makeNode()
		n1.Annotations = map[string]string{AnnotationNodeState: NodeStateDownAnnotationValue}
		if obs, _ := nodeToObservation(n1); obs.K8sState != domain.NodeDown {
			t.Errorf("expected DOWN with node-state=down, got %s", obs.K8sState)
		}

		n2 := makeNode()
		n2.Status.Conditions[0].Status = corev1.ConditionFalse
		if obs, _ := nodeToObservation(n2); obs.K8sState != domain.NodeDown {
			t.Errorf("expected DOWN with Ready=False, got %s", obs.K8sState)
		}
	})

	t.Run("lingering NoExecute taint blocks READY as CORDONED", func(t *testing.T) {
		n := makeNode()
		n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{
			Key:    TaintKeyNotReady,
			Effect: corev1.TaintEffectNoExecute,
		})
		obs, err := nodeToObservation(n)
		if err != nil {
			t.Fatalf("nodeToObservation: %v", err)
		}
		if obs.K8sState != domain.NodeCordoned {
			t.Errorf("expected CORDONED while NoExecute taint present, got %s", obs.K8sState)
		}
		if !hasLingeringRecoveryTaint(n) {
			t.Errorf("expected hasLingeringRecoveryTaint=true")
		}
	})

	t.Run("unexpected NoSchedule taint or unschedulable maps to CORDONED", func(t *testing.T) {
		n1 := makeNode()
		n1.Spec.Unschedulable = true
		if obs, _ := nodeToObservation(n1); obs.K8sState != domain.NodeCordoned {
			t.Errorf("expected CORDONED for unschedulable node, got %s", obs.K8sState)
		}

		n2 := makeNode()
		n2.Spec.Taints = append(n2.Spec.Taints, corev1.Taint{
			Key:    "dedicated",
			Value:  "ml",
			Effect: corev1.TaintEffectNoSchedule,
		})
		if obs, _ := nodeToObservation(n2); obs.K8sState != domain.NodeCordoned {
			t.Errorf("expected CORDONED for unexpected NoSchedule taint, got %s", obs.K8sState)
		}

		n3 := makeNode()
		n3.Spec.Taints = append(n3.Spec.Taints, corev1.Taint{
			Key:    "soft-hint",
			Effect: corev1.TaintEffectPreferNoSchedule,
		})
		if obs, _ := nodeToObservation(n3); obs.K8sState != domain.NodeReady {
			t.Errorf("PreferNoSchedule should keep node READY, got %s", obs.K8sState)
		}
	})
}

func TestDesiredNodeMutationAndNonFighting(t *testing.T) {
	down := domain.NodeDown
	cordoned := domain.NodeCordoned

	baseNode := func() *corev1.Node {
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-b"},
			Spec: corev1.NodeSpec{
				Taints: []corev1.Taint{
					{Key: TaintKeyKWOK, Value: TaintValueKWOK, Effect: corev1.TaintEffectNoSchedule},
					{Key: TaintKeyNvidiaGPU, Value: "present", Effect: corev1.TaintEffectNoSchedule},
				},
			},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		}
	}

	t.Run("admin DOWN is applied and idempotent", func(t *testing.T) {
		n := baseNode()
		db := coordinator.NodeView{NodeID: "node-b", AdminState: &down}
		mutated, changed := desiredNodeMutation(n, db)
		if !changed || mutated == nil {
			t.Fatal("expected mutation for admin DOWN")
		}
		if mutated.Annotations[AnnotationAdminManaged] != "true" ||
			mutated.Annotations[AnnotationNodeState] != NodeStateDownAnnotationValue ||
			!mutated.Spec.Unschedulable {
			t.Fatalf("unexpected DOWN mutation: annotations=%v unsched=%v", mutated.Annotations, mutated.Spec.Unschedulable)
		}
		if _, again := desiredNodeMutation(mutated, db); again {
			t.Fatal("expected second mutation for converged DOWN node to be no-op")
		}
	})

	t.Run("admin CORDONED removes node-state down and sets unschedulable", func(t *testing.T) {
		n := baseNode()
		n.Annotations = map[string]string{AnnotationAdminManaged: "true", AnnotationNodeState: "down"}
		db := coordinator.NodeView{NodeID: "node-b", AdminState: &cordoned}
		mutated, changed := desiredNodeMutation(n, db)
		if !changed {
			t.Fatal("expected mutation for admin CORDONED")
		}
		if _, hasDown := mutated.Annotations[AnnotationNodeState]; hasDown {
			t.Fatalf("expected node-state annotation deleted, got %v", mutated.Annotations)
		}
		if mutated.Annotations[AnnotationAdminManaged] != "true" || !mutated.Spec.Unschedulable {
			t.Fatalf("unexpected CORDONED mutation: %+v", mutated)
		}
	})

	t.Run("clearing admin-managed override restores schedulability and strips recovery taints", func(t *testing.T) {
		n := baseNode()
		n.Annotations = map[string]string{AnnotationAdminManaged: "true", AnnotationNodeState: "down"}
		n.Spec.Unschedulable = true
		n.Spec.Taints = append(n.Spec.Taints,
			corev1.Taint{Key: TaintKeyNotReady, Effect: corev1.TaintEffectNoExecute},
			corev1.Taint{Key: TaintKeyUnreachable, Effect: corev1.TaintEffectNoExecute},
			corev1.Taint{Key: corev1.TaintNodeUnschedulable, Effect: corev1.TaintEffectNoSchedule},
		)
		db := coordinator.NodeView{NodeID: "node-b", AdminState: nil}
		mutated, changed := desiredNodeMutation(n, db)
		if !changed {
			t.Fatal("expected mutation when clearing admin-managed override")
		}
		if mutated.Spec.Unschedulable || len(mutated.Annotations) != 0 {
			t.Fatalf("expected cleared annotations and unschedulable=false, got ann=%v unsched=%v", mutated.Annotations, mutated.Spec.Unschedulable)
		}
		if len(mutated.Spec.Taints) != 2 {
			t.Fatalf("expected only kwok and nvidia taints retained, got %+v", mutated.Spec.Taints)
		}
	})

	t.Run("does not fight external kubectl cordon or manual node-state=down", func(t *testing.T) {
		nCordoned := baseNode()
		nCordoned.Spec.Unschedulable = true
		nCordoned.Spec.Taints = append(nCordoned.Spec.Taints, corev1.Taint{
			Key:    corev1.TaintNodeUnschedulable,
			Effect: corev1.TaintEffectNoSchedule,
		})
		if _, changed := desiredNodeMutation(nCordoned, coordinator.NodeView{NodeID: "node-b"}); changed {
			t.Fatal("must not overwrite external kubectl cordon when admin-managed is absent")
		}

		nDown := baseNode()
		nDown.Annotations = map[string]string{AnnotationNodeState: "down"}
		nDown.Spec.Taints = append(nDown.Spec.Taints, corev1.Taint{Key: TaintKeyNotReady, Effect: corev1.TaintEffectNoExecute})
		if _, changed := desiredNodeMutation(nDown, coordinator.NodeView{NodeID: "node-b"}); changed {
			t.Fatal("must not overwrite external node-state=down when admin-managed is absent")
		}
	})

	t.Run("strips lingering recovery taints on recovered Ready node without admin-managed", func(t *testing.T) {
		n := baseNode()
		n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{Key: TaintKeyNotReady, Effect: corev1.TaintEffectNoExecute})
		mutated, changed := desiredNodeMutation(n, coordinator.NodeView{NodeID: "node-b"})
		if !changed || len(mutated.Spec.Taints) != 2 {
			t.Fatalf("expected lingering not-ready taint stripped, changed=%v taints=%+v", changed, mutated.Spec.Taints)
		}
	})
}

func TestClassifyJobStatusAndUnwrapHelpers(t *testing.T) {
	taskID := domain.NewTaskID()
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "job-test",
			Labels: map[string]string{
				LabelManagedBy: ManagedByValue,
				LabelTaskID:    taskID.String(),
				LabelAttemptNo: "3",
			},
		},
	}

	gotID, gotAtt, ok := extractJobAttempt(job)
	if !ok || gotID != taskID || gotAtt != 3 {
		t.Fatalf("extractJobAttempt = (%s, %d, %v), want (%s, 3, true)", gotID, gotAtt, ok, taskID)
	}

	if outcome, _ := classifyJobStatus(job); outcome != jobOutcomePending {
		t.Errorf("expected Pending, got %v", outcome)
	}

	job.Status.Active = 1
	if outcome, _ := classifyJobStatus(job); outcome != jobOutcomeActive {
		t.Errorf("expected Active, got %v", outcome)
	}

	job.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded", Message: "Job reached limit"},
	}
	if outcome, reason := classifyJobStatus(job); outcome != jobOutcomeFailed || reason != "BackoffLimitExceeded: Job reached limit" {
		t.Errorf("expected Failed with formatted reason, got (%v, %q)", outcome, reason)
	}

	job.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobComplete, Status: corev1.ConditionTrue},
	}
	if outcome, _ := classifyJobStatus(job); outcome != jobOutcomeComplete || !isJobComplete(job) {
		t.Errorf("expected Complete, got %v", outcome)
	}

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-z", ResourceVersion: "77"}}
	unwrapped, unknown := unwrapDeletedNode(cache.DeletedFinalStateUnknown{Key: "node-z", Obj: node})
	if !unknown || unwrapped == nil || unwrapped.Name != "node-z" {
		t.Fatalf("expected DeletedFinalStateUnknown unwrapped, got (%v, %v)", unwrapped, unknown)
	}
}

func TestConfigNormalizationAndLeaderCacheReadinessGate(t *testing.T) {
	if _, err := New(nil, nil, Config{}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for nil client, got %v", err)
	}

	client := fake.NewClientset()
	if _, err := normalizeConfig(Config{ResyncPeriod: -time.Second}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for negative resync, got %v", err)
	}
	if _, err := normalizeConfig(Config{JobTTLSecondsAfterFinished: -5}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for negative ttl, got %v", err)
	}
	if _, err := normalizeConfig(Config{
		EnableLeaderElection: true,
		LeaseDuration:        5 * time.Second,
		RenewDeadline:        5 * time.Second,
		RetryPeriod:          1 * time.Second,
	}); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for invalid lease timing, got %v", err)
	}

	norm, err := normalizeConfig(Config{})
	if err != nil {
		t.Fatalf("normalizeConfig defaults: %v", err)
	}
	if norm.WorkloadNamespace != DefaultWorkloadNamespace ||
		norm.LeaseNamespace != DefaultLeaseNamespace ||
		norm.LeaseName != DefaultLeaseName ||
		norm.JobTTLSecondsAfterFinished != DefaultJobTTLSecondsAfterFinished ||
		norm.HolderIdentity == "" {
		t.Fatalf("unexpected defaults: %+v", norm)
	}

	// Verify canceled context fails CheckReadiness immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b := &Bridge{client: client, cfg: norm}
	if err := b.CheckReadiness(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from CheckReadiness, got %v", err)
	}
}
