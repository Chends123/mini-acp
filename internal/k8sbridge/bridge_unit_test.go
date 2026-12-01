package k8sbridge_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/k8sbridge"
)

type recordingObserver struct {
	mu     sync.Mutex
	events map[string]int
}

func (o *recordingObserver) OnReconcile(component string, _ time.Duration, _ error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.events == nil {
		o.events = make(map[string]int)
	}
	o.events[component]++
}

func (o *recordingObserver) count(component string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.events[component]
}

func newFakeGPUNode(name, flavor, model string, allocGPUs, capGPUs string, rv string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			ResourceVersion: rv,
			Labels: map[string]string{
				k8sbridge.LabelManagedGPUNode: "true",
				k8sbridge.LabelFlavor:         flavor,
				k8sbridge.LabelGPUProduct:     model,
			},
			Annotations: map[string]string{
				"kwok.x-k8s.io/node": "fake",
			},
		},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{
				{Key: k8sbridge.TaintKeyKWOK, Value: k8sbridge.TaintValueKWOK, Effect: corev1.TaintEffectNoSchedule},
				{Key: k8sbridge.TaintKeyNvidiaGPU, Value: "present", Effect: corev1.TaintEffectNoSchedule},
			},
		},
		Status: corev1.NodeStatus{
			Capacity: corev1.ResourceList{
				k8sbridge.ResourceNvidiaGPU: resource.MustParse(capGPUs),
			},
			Allocatable: corev1.ResourceList{
				k8sbridge.ResourceNvidiaGPU: resource.MustParse(allocGPUs),
			},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

func TestCheckReadinessStandbyVsLeader(t *testing.T) {
	coord := newTestCoordinator(t)
	client := fake.NewClientset()

	bridge, err := k8sbridge.New(client, coord, k8sbridge.Config{
		WorkloadNamespace: "miniacp-workloads",
		ReconcileInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("k8sbridge.New: %v", err)
	}

	ctx := context.Background()

	// Standby replica (not leader) must pass CheckReadiness even before WorkloadNamespace exists.
	if err := bridge.CheckReadiness(ctx); err != nil {
		t.Fatalf("standby CheckReadiness unexpectedly failed: %v", err)
	}

	// Simulate Kubernetes API failure: CheckReadiness must fail.
	failClient := fake.NewClientset()
	failClient.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unreachable")
	})
	failBridge, err := k8sbridge.New(failClient, coord, k8sbridge.Config{})
	if err != nil {
		t.Fatalf("k8sbridge.New(failClient): %v", err)
	}
	if err := failBridge.CheckReadiness(ctx); err == nil {
		t.Fatal("expected CheckReadiness to fail when K8s API is unreachable")
	}

	// Return transient list errors for Nodes so active leader stays in unsynced cache window
	// without holding fake.Clientset's internal mutex, then allow list and verify CheckReadiness passes.
	var allowList atomic.Bool
	syncClient := fake.NewClientset()
	syncClient.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		if !allowList.Load() {
			return true, nil, errors.New("simulated transient list failure")
		}
		return false, nil, nil
	})
	syncBridge, err := k8sbridge.New(syncClient, coord, k8sbridge.Config{
		ReconcileInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("k8sbridge.New(syncClient): %v", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- syncBridge.Run(runCtx)
	}()

	waitUntil(t, 5*time.Second, "bridge acquires leader role", syncBridge.IsLeader)
	if err := syncBridge.CheckReadiness(ctx); err == nil {
		allowList.Store(true)
		cancel()
		t.Fatal("expected active leader CheckReadiness to fail before informer cache sync")
	}

	allowList.Store(true)
	waitUntil(t, 5*time.Second, "leader CheckReadiness succeeds after cache sync", func() bool {
		return syncBridge.CheckReadiness(ctx) == nil
	})

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("syncBridge.Run returned error: %v", err)
	}
}

func TestBridgeFakeClientReconciliationLifecycle(t *testing.T) {
	coord := newTestCoordinator(t)
	client := fake.NewClientset(
		newFakeGPUNode("node-a", "gpu-4x", "NVIDIA-A100-80GB", "4", "8", "10"),
	)
	obs := &recordingObserver{}

	bridge, err := k8sbridge.New(client, coord, k8sbridge.Config{
		WorkloadNamespace:          "miniacp-workloads",
		ReconcileInterval:          100 * time.Millisecond,
		ResyncPeriod:               5 * time.Second,
		JobTTLSecondsAfterFinished: 60,
		Observer:                   obs,
	})
	if err != nil {
		t.Fatalf("k8sbridge.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- bridge.Run(ctx)
	}()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("bridge.Run returned error: %v", err)
		}
	}()

	// 1. Node discovery synced from Allocatable (4) rather than Capacity (8).
	waitUntil(t, 5*time.Second, "node-a synced into coordinator", func() bool {
		nodes, listErr := coord.ListNodes(ctx)
		return listErr == nil && len(nodes) == 1 && nodes[0].TotalGPUs == 4 && nodes[0].State == domain.NodeReady
	})

	// 2. Submit and schedule task -> Job created -> Active updates K8sPhase -> Complete frees slots and keeps Job.
	sub1, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{
			Name:           "train-complete",
			GPUCount:       2,
			Flavor:         "gpu-4x",
			RunDurationSec: intPtr(15),
		},
	})
	if err != nil {
		t.Fatalf("SubmitTask 1: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("RunScheduleOnce 1: %v", err)
	}

	jobName1, err := domain.FormatJobName(sub1.Task.TaskID, 1)
	if err != nil {
		t.Fatalf("FormatJobName 1: %v", err)
	}

	var job1 *batchv1.Job
	waitUntil(t, 5*time.Second, "job 1 created in K8s", func() bool {
		j, getErr := client.BatchV1().Jobs("miniacp-workloads").Get(ctx, jobName1, metav1.GetOptions{})
		if getErr != nil {
			return false
		}
		job1 = j
		return true
	})

	if job1.Spec.Template.Annotations[k8sbridge.AnnotationRunDuration] != "15s" {
		t.Fatalf("job1 run-duration annotation = %q, want 15s", job1.Spec.Template.Annotations[k8sbridge.AnnotationRunDuration])
	}

	job1.Status.Active = 1
	if _, err := client.BatchV1().Jobs("miniacp-workloads").UpdateStatus(ctx, job1, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus Active: %v", err)
	}
	// Active=1 alone (while Pod is still Pending) must NOT misreport K8sPhase="Running";
	// creating a Running Pod transitions K8sPhase to "Running".
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName1 + "-pod",
			Namespace: "miniacp-workloads",
			Labels: map[string]string{
				k8sbridge.LabelManagedBy:       k8sbridge.ManagedByValue,
				"batch.kubernetes.io/job-name": jobName1,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if _, err := client.CoreV1().Pods("miniacp-workloads").Create(ctx, pod1, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create Running Pod: %v", err)
	}
	waitUntil(t, 5*time.Second, "attempt 1 K8sPhase updated to Running", func() bool {
		detail, getErr := coord.GetTask(ctx, sub1.Task.TaskID)
		return getErr == nil && len(detail.Attempts) == 1 && detail.Attempts[0].K8sPhase == "Running"
	})

	job1.Status.Active = 0
	job1.Status.Succeeded = 1
	job1.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if _, err := client.BatchV1().Jobs("miniacp-workloads").UpdateStatus(ctx, job1, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus Complete: %v", err)
	}
	waitUntil(t, 5*time.Second, "task 1 marked COMPLETED", func() bool {
		detail, getErr := coord.GetTask(ctx, sub1.Task.TaskID)
		return getErr == nil && detail.Status == domain.TaskCompleted
	})

	// Naturally completed Job must remain for ttlSecondsAfterFinished cleanup.
	time.Sleep(250 * time.Millisecond)
	if _, err := client.BatchV1().Jobs("miniacp-workloads").Get(ctx, jobName1, metav1.GetOptions{}); err != nil {
		t.Fatalf("expected naturally completed job to stay for TTL cleanup, got %v", err)
	}

	// 3. JobFailed triggers FailOrRetryAttempt, requeuing task and deleting failed Job.
	sub2, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "train-fail", GPUCount: 2, RunDurationSec: intPtr(30)},
	})
	if err != nil {
		t.Fatalf("SubmitTask 2: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("RunScheduleOnce 2: %v", err)
	}
	jobName2, _ := domain.FormatJobName(sub2.Task.TaskID, 1)
	var job2 *batchv1.Job
	waitUntil(t, 5*time.Second, "job 2 created", func() bool {
		j, getErr := client.BatchV1().Jobs("miniacp-workloads").Get(ctx, jobName2, metav1.GetOptions{})
		if getErr != nil {
			return false
		}
		job2 = j
		return true
	})

	job2.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "BackoffLimitExceeded", Message: "pod evicted"},
	}
	if _, err := client.BatchV1().Jobs("miniacp-workloads").UpdateStatus(ctx, job2, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus Failed: %v", err)
	}
	waitUntil(t, 5*time.Second, "task 2 requeued and failed job deleted", func() bool {
		detail, getErr := coord.GetTask(ctx, sub2.Task.TaskID)
		if getErr != nil || detail.Status != domain.TaskQueued || len(detail.Attempts) != 1 || detail.Attempts[0].Status != domain.AttemptEvicted {
			return false
		}
		_, jErr := client.BatchV1().Jobs("miniacp-workloads").Get(ctx, jobName2, metav1.GetOptions{})
		return apierrors.IsNotFound(jErr)
	})

	// 4. Cancel running task -> orphan Job immediately deleted.
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("RunScheduleOnce 2b: %v", err)
	}
	jobName2Att2, _ := domain.FormatJobName(sub2.Task.TaskID, 2)
	waitUntil(t, 5*time.Second, "job 2 attempt 2 created", func() bool {
		_, getErr := client.BatchV1().Jobs("miniacp-workloads").Get(ctx, jobName2Att2, metav1.GetOptions{})
		return getErr == nil
	})
	if _, err := coord.CancelTask(ctx, sub2.Task.TaskID); err != nil {
		t.Fatalf("CancelTask 2: %v", err)
	}
	waitUntil(t, 5*time.Second, "canceled job deleted in K8s", func() bool {
		_, getErr := client.BatchV1().Jobs("miniacp-workloads").Get(ctx, jobName2Att2, metav1.GetOptions{})
		return apierrors.IsNotFound(getErr)
	})

	// 5. Deleting Node in K8s marks node DOWN with TotalGPUs=0 in Coordinator.
	if err := client.CoreV1().Nodes().Delete(ctx, "node-a", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete node-a: %v", err)
	}
	waitUntil(t, 5*time.Second, "deleted node marked DOWN with 0 GPUs", func() bool {
		nodes, listErr := coord.ListNodes(ctx)
		return listErr == nil && len(nodes) == 1 && nodes[0].State == domain.NodeDown && nodes[0].TotalGPUs == 0
	})

	if obs.count("node_sync") == 0 || obs.count("reconcile_jobs") == 0 || obs.count("node_delete") == 0 {
		t.Errorf("expected observer callbacks recorded, got node_sync=%d reconcile_jobs=%d node_delete=%d",
			obs.count("node_sync"), obs.count("reconcile_jobs"), obs.count("node_delete"))
	}
	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants: %v", err)
	}
}

func TestBridgeFakeClientStaleReadFenceAndAdminNonFighting(t *testing.T) {
	coord := newTestCoordinator(t)
	ctx := context.Background()

	// Seed node-a as READY in PostgreSQL, but DOWN (node-state=down) in Kubernetes before starting Bridge.
	// Schedule a task while DB believes node-a is READY, then verify Bridge's pre-create stale-read fence
	// refuses to create a zombie Job against a down K8s Node.
	if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{
		NodeID:          "node-a",
		Flavor:          "gpu-4x",
		GPUModel:        "NVIDIA-A100-80GB",
		TotalGPUs:       4,
		K8sState:        domain.NodeReady,
		ResourceVersion: 1,
	}); err != nil {
		t.Fatalf("seed node-a: %v", err)
	}

	sub, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "fenced-job", GPUCount: 2, RunDurationSec: intPtr(30)},
	})
	if err != nil {
		t.Fatalf("SubmitTask: %v", err)
	}
	if _, err := coord.RunScheduleOnce(ctx); err != nil {
		t.Fatalf("RunScheduleOnce: %v", err)
	}

	// K8s has node-a already marked down at RV=2, and node-b externally cordoned (no admin-managed annotation).
	downNode := newFakeGPUNode("node-a", "gpu-4x", "NVIDIA-A100-80GB", "4", "4", "2")
	downNode.Annotations[k8sbridge.AnnotationNodeState] = k8sbridge.NodeStateDownAnnotationValue
	downNode.Status.Conditions[0].Status = corev1.ConditionFalse

	extCordoned := newFakeGPUNode("node-b", "gpu-2x", "NVIDIA-L4-24GB", "2", "2", "2")
	extCordoned.Spec.Unschedulable = true

	client := fake.NewClientset(downNode, extCordoned)
	var createdJobs atomic.Int32
	client.PrependReactor("create", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		createdJobs.Add(1)
		return false, nil, nil
	})

	bridge, err := k8sbridge.New(client, coord, k8sbridge.Config{
		WorkloadNamespace: "miniacp-workloads",
		ReconcileInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("k8sbridge.New: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- bridge.Run(runCtx)
	}()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("bridge.Run: %v", err)
		}
	}()

	// Wait for Bridge to observe node-a DOWN and evict the attempt, and node-b CORDONED.
	waitUntil(t, 4*time.Second, "node-a DOWN and task evicted, node-b CORDONED", func() bool {
		detail, getErr := coord.GetTask(ctx, sub.Task.TaskID)
		if getErr != nil || detail.Status != domain.TaskQueued {
			return false
		}
		nodes, listErr := coord.ListNodes(ctx)
		if listErr != nil || len(nodes) != 2 {
			return false
		}
		return nodes[0].State == domain.NodeDown && nodes[1].State == domain.NodeCordoned
	})

	if createdJobs.Load() != 0 {
		t.Fatalf("expected 0 Jobs created for stale down-node attempt, got %d", createdJobs.Load())
	}

	// Verify Bridge did NOT overwrite external kubectl cordon on node-b.
	gotNodeB, err := client.CoreV1().Nodes().Get(ctx, "node-b", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get node-b: %v", err)
	}
	if !gotNodeB.Spec.Unschedulable || gotNodeB.Annotations[k8sbridge.AnnotationAdminManaged] != "" {
		t.Fatalf("Bridge unexpectedly mutated externally cordoned node-b: unsched=%v ann=%v", gotNodeB.Spec.Unschedulable, gotNodeB.Annotations)
	}

	// Admin CORDONED -> READY roundtrip on externally-cordoned node-b preserves pre-existing operator cordon!
	if _, err := coord.SetNodeAdminState(ctx, "node-b", domain.NodeCordoned); err != nil {
		t.Fatalf("SetNodeAdminState CORDONED: %v", err)
	}
	waitUntil(t, 4*time.Second, "admin-managed and prev-unschedulable set on node-b", func() bool {
		n, gErr := client.CoreV1().Nodes().Get(ctx, "node-b", metav1.GetOptions{})
		return gErr == nil &&
			n.Annotations[k8sbridge.AnnotationAdminManaged] == "true" &&
			n.Annotations[k8sbridge.AnnotationPrevUnschedulable] == "true" &&
			n.Spec.Unschedulable
	})
	if _, err := coord.SetNodeAdminState(ctx, "node-b", domain.NodeReady); err != nil {
		t.Fatalf("SetNodeAdminState READY: %v", err)
	}
	waitUntil(t, 4*time.Second, "admin-managed cleared while pre-existing operator cordon on node-b is preserved", func() bool {
		n, gErr := client.CoreV1().Nodes().Get(ctx, "node-b", metav1.GetOptions{})
		return gErr == nil && n.Annotations[k8sbridge.AnnotationAdminManaged] == "" && n.Spec.Unschedulable
	})

	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants: %v", err)
	}
}

func TestBridgeReviewHardeningRegressions(t *testing.T) {
	coord := newTestCoordinator(t)
	ctx := context.Background()

	// Seed ghost node-ghost in PostgreSQL (simulating node deleted while Bridge was offline).
	if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{
		NodeID: "node-ghost", Flavor: "gpu-2x", GPUModel: "L4", TotalGPUs: 2, K8sState: domain.NodeReady, ResourceVersion: 10,
	}); err != nil {
		t.Fatalf("seed node-ghost: %v", err)
	}

	preExistingNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "miniacp-workloads"}}
	nodeLive := newFakeGPUNode("node-live", "gpu-4x", "A100", "4", "4", "10")
	client := fake.NewClientset(preExistingNS, nodeLive)

	// Enforce least-privilege RBAC: forbid Namespaces().Create when namespace already exists!
	client.PrependReactor("create", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("namespaces"), "miniacp-workloads", errors.New("forbidden"))
	})

	bridge, err := k8sbridge.New(client, coord, k8sbridge.Config{
		WorkloadNamespace: "miniacp-workloads",
		ReconcileInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("k8sbridge.New: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- bridge.Run(runCtx)
	}()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("bridge.Run: %v", err)
		}
	}()

	// 1. Downtime-deleted node-ghost must converge to DOWN with 0 GPUs while node-live is READY.
	waitUntil(t, 4*time.Second, "node-ghost marked DOWN and node-live READY", func() bool {
		nodes, listErr := coord.ListNodes(ctx)
		if listErr != nil || len(nodes) != 2 {
			return false
		}
		return nodes[0].NodeID == "node-ghost" && nodes[0].State == domain.NodeDown && nodes[0].TotalGPUs == 0 &&
			nodes[1].NodeID == "node-live" && nodes[1].State == domain.NodeReady && nodes[1].TotalGPUs == 4
	})

	// 2. Removing miniacp.io/managed-gpu-node label from live node-live must transition it to DOWN (0 GPUs).
	liveObj, err := client.CoreV1().Nodes().Get(ctx, "node-live", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get node-live: %v", err)
	}
	unlabeled := liveObj.DeepCopy()
	delete(unlabeled.Labels, k8sbridge.LabelManagedGPUNode)
	unlabeled.ResourceVersion = "11"
	if _, err := client.CoreV1().Nodes().Update(ctx, unlabeled, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("unlabel node-live: %v", err)
	}

	waitUntil(t, 4*time.Second, "unlabeled node-live marked DOWN with 0 GPUs", func() bool {
		nodes, listErr := coord.ListNodes(ctx)
		return listErr == nil && len(nodes) == 2 && nodes[1].State == domain.NodeDown && nodes[1].TotalGPUs == 0
	})

	if err := coord.AssertInvariants(ctx); err != nil {
		t.Fatalf("AssertInvariants: %v", err)
	}
}

func intPtr(v int) *int {
	return &v
}
