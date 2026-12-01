package k8sbridge_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/Chends123/mini-acp/deploy/kwok"
	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/k8sbridge"
)

const defaultKWOKClusterImage = "registry.k8s.io/kwok/cluster:v0.8.0-k8s.v1.34.8"

func kwokClusterImage() string {
	if v := strings.TrimSpace(os.Getenv("KWOK_CLUSTER_IMAGE")); v != "" {
		return v
	}
	return defaultKWOKClusterImage
}

func startEphemeralKWOK(t *testing.T) kubernetes.Interface {
	t.Helper()

	image := kwokClusterImage()
	ensureDockerImage(t, image)

	stagesBytes, err := fs.ReadFile(kwok.FS, "stages.yaml")
	if err != nil {
		t.Fatalf("read embedded stages.yaml: %v", err)
	}
	stagesPath := filepath.Join(t.TempDir(), "stages.yaml")
	if err := os.WriteFile(stagesPath, stagesBytes, 0o600); err != nil {
		t.Fatalf("write temp stages.yaml: %v", err)
	}

	// Create container, copy curated stages.yaml into /tmp/stages.yaml (portable across local/remote Docker),
	// then start with -c /tmp/stages.yaml so kwokctl replaces all built-in stages (disabling 0s pod-complete).
	var createStderr bytes.Buffer
	//nolint:gosec // image comes from default constant or test env override.
	createCmd := exec.Command(
		"docker", "create", "--rm",
		"-p", "127.0.0.1::8080",
		image,
		"-c", "/tmp/stages.yaml",
	)
	createCmd.Stderr = &createStderr
	createStdout, err := createCmd.Output()
	if err != nil {
		t.Fatalf("docker create kwok failed: %v (%s)", err, strings.TrimSpace(createStderr.String()))
	}
	containerID := strings.TrimSpace(string(createStdout))
	t.Cleanup(func() {
		removeDockerContainer(containerID)
	})

	//nolint:gosec // stagesPath and containerID are created within this test helper.
	if out, err := exec.Command("docker", "cp", stagesPath, containerID+":/tmp/stages.yaml").CombinedOutput(); err != nil {
		t.Fatalf("docker cp stages.yaml failed: %v (%s)", err, strings.TrimSpace(string(out)))
	}

	//nolint:gosec // containerID was returned by our own docker create invocation.
	if out, err := exec.Command("docker", "start", containerID).CombinedOutput(); err != nil {
		t.Fatalf("docker start kwok failed: %v (%s)", err, strings.TrimSpace(string(out)))
	}

	//nolint:gosec // containerID was returned by our own docker create invocation.
	portOut, err := exec.Command("docker", "port", containerID, "8080/tcp").CombinedOutput()
	if err != nil {
		t.Fatalf("docker port kwok 8080 failed: %v (%s)", err, strings.TrimSpace(string(portOut)))
	}
	line := strings.Split(strings.TrimSpace(string(portOut)), "\n")[0]
	_, port, err := net.SplitHostPort(strings.TrimSpace(line))
	if err != nil {
		t.Fatalf("parse kwok port %q: %v", line, err)
	}

	restCfg := &rest.Config{
		Host:  "http://127.0.0.1:" + port,
		QPS:   50,
		Burst: 100,
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("kubernetes.NewForConfig: %v", err)
	}

	waitForKWOKReady(t, client, containerID, 60*time.Second)
	return client
}

func ensureDockerImage(t *testing.T, image string) {
	t.Helper()
	//nolint:gosec // image is controlled by test configuration.
	if err := exec.Command("docker", "image", "inspect", image).Run(); err == nil {
		return
	}
	//nolint:gosec // image is controlled by test configuration.
	if out, err := exec.Command("docker", "pull", "-q", image).CombinedOutput(); err != nil {
		t.Fatalf("docker pull %s failed: %v (%s)", image, err, strings.TrimSpace(string(out)))
	}
}

func waitForKWOKReady(t *testing.T, client kubernetes.Interface, containerID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, verErr := client.Discovery().ServerVersion()
		var saErr error
		if verErr == nil {
			_, saErr = client.CoreV1().ServiceAccounts("default").Get(ctx, "default", metav1.GetOptions{})
		}
		cancel()
		if verErr == nil && saErr == nil {
			return
		}
		if verErr != nil {
			lastErr = verErr
		} else {
			lastErr = saErr
		}
		time.Sleep(250 * time.Millisecond)
	}
	//nolint:gosec // containerID was created by startEphemeralKWOK.
	logs, _ := exec.Command("docker", "logs", "--tail", "40", containerID).CombinedOutput()
	t.Fatalf("KWOK cluster not ready after %s: %v\nlogs:\n%s", timeout, lastErr, string(logs))
}

func resetManagedNodes(t *testing.T, client kubernetes.Interface, manifestFile string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	existing, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		LabelSelector: k8sbridge.LabelManagedGPUNode + "=true",
	})
	if err != nil {
		t.Fatalf("list managed nodes for reset: %v", err)
	}
	for _, n := range existing.Items {
		if delErr := client.CoreV1().Nodes().Delete(ctx, n.Name, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
			t.Fatalf("delete node %s: %v", n.Name, delErr)
		}
	}
	waitUntil(t, 10*time.Second, "old managed nodes deleted", func() bool {
		list, listErr := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{
			LabelSelector: k8sbridge.LabelManagedGPUNode + "=true",
		})
		return listErr == nil && len(list.Items) == 0
	})

	raw, err := fs.ReadFile(kwok.FS, manifestFile)
	if err != nil {
		t.Fatalf("read %s: %v", manifestFile, err)
	}
	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	var appliedNames []string
	for {
		var node corev1.Node
		err := dec.Decode(&node)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode node from %s: %v", manifestFile, err)
		}
		if node.Name == "" {
			continue
		}
		desiredStatus := node.Status
		created, err := client.CoreV1().Nodes().Create(ctx, &node, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("create node %s: %v", node.Name, err)
		}
		if _, hasGPU := created.Status.Allocatable[k8sbridge.ResourceNvidiaGPU]; !hasGPU {
			ensureNodeGPUStatus(ctx, t, client, node.Name, desiredStatus)
		}
		appliedNames = append(appliedNames, node.Name)
	}

	// Wait for KWOK node-initialize stage to mark all applied nodes Ready=True.
	waitUntil(t, 15*time.Second, "KWOK nodes initialized Ready=True", func() bool {
		for _, name := range appliedNames {
			n, getErr := client.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
			if getErr != nil || !nodeConditionReadyTrue(n) {
				return false
			}
		}
		return true
	})
}

func ensureNodeGPUStatus(ctx context.Context, t *testing.T, client kubernetes.Interface, name string, desired corev1.NodeStatus) {
	t.Helper()
	for i := 0; i < 5; i++ {
		latest, err := client.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get node %s for status update: %v", name, err)
		}
		updated := latest.DeepCopy()
		updated.Status.Capacity = desired.Capacity
		updated.Status.Allocatable = desired.Allocatable
		_, err = client.CoreV1().Nodes().UpdateStatus(ctx, updated, metav1.UpdateOptions{})
		if err == nil {
			return
		}
		if !apierrors.IsConflict(err) {
			t.Fatalf("update status for node %s: %v", name, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("failed to update status for node %s after retries", name)
}

func nodeConditionReadyTrue(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func waitForDefaultServiceAccount(t *testing.T, client kubernetes.Interface, namespace string) {
	t.Helper()
	waitUntil(t, 10*time.Second, "default ServiceAccount in "+namespace, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := client.CoreV1().ServiceAccounts(namespace).Get(ctx, "default", metav1.GetOptions{})
		return err == nil
	})
}

func startSchedulerLoop(ctx context.Context, coord *coordinator.Coordinator) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		wakeCh, err := coord.SubscribeWake(ctx, coordinator.WakeScheduler)
		if err != nil {
			return
		}
		_, _ = coord.RunScheduleOnce(ctx)
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-wakeCh:
				if !ok {
					return
				}
				_, _ = coord.RunScheduleOnce(ctx)
			}
		}
	}()
	return done
}

func startBridgeAndScheduler(
	t *testing.T,
	client kubernetes.Interface,
	coord *coordinator.Coordinator,
	workloadNS string,
) func() {
	t.Helper()
	bridge, err := k8sbridge.New(client, coord, k8sbridge.Config{
		WorkloadNamespace:          workloadNS,
		ReconcileInterval:          200 * time.Millisecond,
		ResyncPeriod:               15 * time.Second,
		JobTTLSecondsAfterFinished: 60,
	})
	if err != nil {
		t.Fatalf("k8sbridge.New: %v", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	bridgeDone := make(chan error, 1)
	go func() {
		bridgeDone <- bridge.Run(runCtx)
	}()
	schedDone := startSchedulerLoop(runCtx, coord)

	waitUntil(t, 15*time.Second, "bridge ready in "+workloadNS, func() bool {
		ctx, c := context.WithTimeout(context.Background(), 2*time.Second)
		defer c()
		return bridge.IsLeader() && bridge.CheckReadiness(ctx) == nil
	})
	waitForDefaultServiceAccount(t, client, workloadNS)

	return func() {
		cancel()
		<-schedDone
		if runErr := <-bridgeDone; runErr != nil {
			t.Errorf("bridge.Run returned error: %v", runErr)
		}
	}
}

func findJobPod(ctx context.Context, client kubernetes.Interface, namespace, jobName string) (*corev1.Pod, bool) {
	pods, err := client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil || len(pods.Items) == 0 {
		return nil, false
	}
	return &pods.Items[0], true
}

func TestKWOKIntegrationSuite(t *testing.T) {
	client := startEphemeralKWOK(t)

	t.Run("1_Dynamic6Node28GPUDiscovery", func(t *testing.T) {
		resetManagedNodes(t, client, "nodes-6x-default.yaml")
		coord := newTestCoordinator(t)
		stop := startBridgeAndScheduler(t, client, coord, "miniacp-kwok-s1")
		defer stop()

		ctx := context.Background()
		waitUntil(t, 15*time.Second, "all 6 nodes / 28 GPUs synced READY", func() bool {
			summary, err := coord.GetClusterSummary(ctx)
			return err == nil &&
				summary.TotalNodes == 6 &&
				summary.ReadyNodes == 6 &&
				summary.TotalGPUs == 28 &&
				summary.FreeGPUs == 28 &&
				summary.MaxSingleNodeGPUs == 8
		})

		nodes, err := coord.ListNodes(ctx)
		if err != nil {
			t.Fatalf("ListNodes: %v", err)
		}
		byFlavor := make(map[domain.FlavorName]domain.GPUCount)
		for _, n := range nodes {
			if n.State != domain.NodeReady {
				t.Errorf("node %s state = %s, want READY", n.NodeID, n.State)
			}
			byFlavor[n.Flavor] += n.TotalGPUs
		}
		if byFlavor["gpu-8x"] != 16 || byFlavor["gpu-4x"] != 8 || byFlavor["gpu-2x"] != 4 {
			t.Fatalf("unexpected GPU distribution by flavor: %+v", byFlavor)
		}

		if err := coord.AssertInvariants(ctx); err != nil {
			t.Fatalf("AssertInvariants: %v", err)
		}
	})

	t.Run("2_AuthenticTimedJobExecutionAndAutoRescheduling", func(t *testing.T) {
		resetManagedNodes(t, client, "nodes-2x-mandatory.yaml")
		coord := newTestCoordinator(t)
		const ns = "miniacp-kwok-s2"
		stop := startBridgeAndScheduler(t, client, coord, ns)
		defer stop()

		ctx := context.Background()
		waitUntil(t, 15*time.Second, "2 nodes synced READY", func() bool {
			s, err := coord.GetClusterSummary(ctx)
			return err == nil && s.ReadyNodes == 2 && s.TotalGPUs == 6
		})

		sub1, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: "timed-4gpu-first", GPUCount: 4, RunDurationSec: intPtr(4)},
		})
		if err != nil {
			t.Fatalf("SubmitTask 1: %v", err)
		}
		sub2, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: "timed-4gpu-second", GPUCount: 4, RunDurationSec: intPtr(2)},
		})
		if err != nil {
			t.Fatalf("SubmitTask 2: %v", err)
		}

		jobName1, _ := domain.FormatJobName(sub1.Task.TaskID, 1)
		waitUntil(t, 15*time.Second, "task 1 pod reaches Running on node-a", func() bool {
			pod, ok := findJobPod(ctx, client, ns, jobName1)
			return ok && pod.Status.Phase == corev1.PodRunning && pod.Spec.NodeName == "node-a"
		})
		runningAt := time.Now()

		// Prove built-in 0s/1s pod-complete is NOT firing prematurely: at +1.5s, task 1 MUST still be Running!
		time.Sleep(1500 * time.Millisecond)
		podMid, ok := findJobPod(ctx, client, ns, jobName1)
		if !ok || podMid.Status.Phase != corev1.PodRunning {
			t.Fatalf("at +1.5s expected task 1 pod STILL Running, got ok=%v phase=%v", ok, podMid)
		}
		t1Mid, err := coord.GetTask(ctx, sub1.Task.TaskID)
		if err != nil || t1Mid.Status != domain.TaskRunning {
			t.Fatalf("at +1.5s expected task 1 RUNNING in DB, got status=%s err=%v", t1Mid.Status, err)
		}
		t2Mid, err := coord.GetTask(ctx, sub2.Task.TaskID)
		if err != nil || t2Mid.Status != domain.TaskQueued {
			t.Fatalf("at +1.5s expected task 2 QUEUED in DB, got status=%s err=%v", t2Mid.Status, err)
		}

		// Task 1 completes naturally around +4s via pod-timed-complete, freeing node-a for Task 2.
		waitUntil(t, 15*time.Second, "task 1 naturally completes in PostgreSQL", func() bool {
			d, gErr := coord.GetTask(ctx, sub1.Task.TaskID)
			return gErr == nil && d.Status == domain.TaskCompleted
		})
		if elapsed := time.Since(runningAt); elapsed < 3*time.Second {
			t.Fatalf("task 1 completed too early (%s < 3s); default pod-complete may still be active", elapsed)
		}

		jobName2, _ := domain.FormatJobName(sub2.Task.TaskID, 1)
		waitUntil(t, 15*time.Second, "task 2 auto-schedules onto node-a and completes", func() bool {
			d, gErr := coord.GetTask(ctx, sub2.Task.TaskID)
			if gErr != nil || d.Status != domain.TaskCompleted {
				return false
			}
			j, jErr := client.BatchV1().Jobs(ns).Get(ctx, jobName2, metav1.GetOptions{})
			return jErr == nil && j.Status.Succeeded == 1
		})

		if err := coord.AssertInvariants(ctx); err != nil {
			t.Fatalf("AssertInvariants: %v", err)
		}
	})

	t.Run("3_EarlyCompleteAndCancelImmediateGPURelease", func(t *testing.T) {
		resetManagedNodes(t, client, "nodes-2x-mandatory.yaml")
		coord := newTestCoordinator(t)
		const ns = "miniacp-kwok-s3"
		stop := startBridgeAndScheduler(t, client, coord, ns)
		defer stop()

		ctx := context.Background()
		waitUntil(t, 15*time.Second, "2 nodes synced READY", func() bool {
			s, err := coord.GetClusterSummary(ctx)
			return err == nil && s.ReadyNodes == 2
		})

		// Early Complete releases all 4 GPUs on node-a immediately so replacement Pod runs within seconds.
		subA, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: "long-4gpu-early-complete", GPUCount: 4, RunDurationSec: intPtr(300)},
		})
		if err != nil {
			t.Fatalf("SubmitTask A: %v", err)
		}
		jobA, _ := domain.FormatJobName(subA.Task.TaskID, 1)
		waitUntil(t, 15*time.Second, "task A pod Running on node-a", func() bool {
			pod, ok := findJobPod(ctx, client, ns, jobA)
			return ok && pod.Status.Phase == corev1.PodRunning && pod.Spec.NodeName == "node-a"
		})

		if _, err := coord.CompleteTask(ctx, subA.Task.TaskID, nil); err != nil {
			t.Fatalf("early CompleteTask A: %v", err)
		}
		subB, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: "replacement-4gpu-after-complete", GPUCount: 4, RunDurationSec: intPtr(300)},
		})
		if err != nil {
			t.Fatalf("SubmitTask B: %v", err)
		}
		jobB, _ := domain.FormatJobName(subB.Task.TaskID, 1)

		waitUntil(t, 15*time.Second, "old job A deleted and replacement job B pod Running on node-a", func() bool {
			_, jErr := client.BatchV1().Jobs(ns).Get(ctx, jobA, metav1.GetOptions{})
			if !apierrors.IsNotFound(jErr) {
				return false
			}
			pod, ok := findJobPod(ctx, client, ns, jobB)
			return ok && pod.Status.Phase == corev1.PodRunning && pod.Spec.NodeName == "node-a"
		})

		// Cancel releases all 4 GPUs on node-a immediately so Task C runs and completes.
		if _, err := coord.CancelTask(ctx, subB.Task.TaskID); err != nil {
			t.Fatalf("CancelTask B: %v", err)
		}
		subC, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: "replacement-4gpu-after-cancel", GPUCount: 4, RunDurationSec: intPtr(2)},
		})
		if err != nil {
			t.Fatalf("SubmitTask C: %v", err)
		}
		waitUntil(t, 15*time.Second, "canceled job B deleted and task C completes", func() bool {
			_, jErr := client.BatchV1().Jobs(ns).Get(ctx, jobB, metav1.GetOptions{})
			if !apierrors.IsNotFound(jErr) {
				return false
			}
			d, gErr := coord.GetTask(ctx, subC.Task.TaskID)
			return gErr == nil && d.Status == domain.TaskCompleted
		})

		if err := coord.AssertInvariants(ctx); err != nil {
			t.Fatalf("AssertInvariants: %v", err)
		}
	})

	t.Run("4_AdminDownFailoverAndTaintCleanRecovery", func(t *testing.T) {
		resetManagedNodes(t, client, "nodes-2x-mandatory.yaml")
		coord := newTestCoordinator(t)
		const ns = "miniacp-kwok-s4"
		stop := startBridgeAndScheduler(t, client, coord, ns)
		defer stop()

		ctx := context.Background()
		waitUntil(t, 15*time.Second, "2 nodes synced READY", func() bool {
			s, err := coord.GetClusterSummary(ctx)
			return err == nil && s.ReadyNodes == 2
		})

		// 2-GPU task with empty flavor binpacks onto node-b (2/2 = 1.0 > 2/4 = 0.5) and can fail over to node-a.
		sub1, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: "failover-2gpu", GPUCount: 2, RunDurationSec: intPtr(300)},
		})
		if err != nil {
			t.Fatalf("SubmitTask failover: %v", err)
		}
		jobAtt1, _ := domain.FormatJobName(sub1.Task.TaskID, 1)
		waitUntil(t, 15*time.Second, "attempt 1 pod Running on node-b", func() bool {
			pod, ok := findJobPod(ctx, client, ns, jobAtt1)
			return ok && pod.Status.Phase == corev1.PodRunning && pod.Spec.NodeName == "node-b"
		})

		// Mark node-b DOWN via Coordinator admin override.
		if _, err := coord.SetNodeAdminState(ctx, "node-b", domain.NodeDown); err != nil {
			t.Fatalf("SetNodeAdminState node-b DOWN: %v", err)
		}

		jobAtt2, _ := domain.FormatJobName(sub1.Task.TaskID, 2)
		waitUntil(t, 15*time.Second, "attempt 1 evicted/deleted, attempt 2 Running on node-a, K8s node-b Ready=False", func() bool {
			d, gErr := coord.GetTask(ctx, sub1.Task.TaskID)
			if gErr != nil || d.Status != domain.TaskRunning || d.CurrentAttempt != 2 || d.AssignedNodeID == nil || *d.AssignedNodeID != "node-a" {
				return false
			}
			if len(d.Attempts) < 1 || d.Attempts[0].Status != domain.AttemptEvicted {
				return false
			}
			_, oldJobErr := client.BatchV1().Jobs(ns).Get(ctx, jobAtt1, metav1.GetOptions{})
			if !apierrors.IsNotFound(oldJobErr) {
				return false
			}
			pod2, ok := findJobPod(ctx, client, ns, jobAtt2)
			if !ok || pod2.Status.Phase != corev1.PodRunning || pod2.Spec.NodeName != "node-a" {
				return false
			}
			nodeB, nErr := client.CoreV1().Nodes().Get(ctx, "node-b", metav1.GetOptions{})
			return nErr == nil && !nodeConditionReadyTrue(nodeB)
		})

		// Ensure node.kubernetes.io/not-ready:NoExecute taint is present on node-b (simulating
		// kube-controller-manager's 25s node-monitor-period window) before bringing node-b back to READY.
		addNotReadyTaintIfAbsent(t, client, "node-b")

		// Recover node-b back to READY via Coordinator admin override.
		if _, err := coord.SetNodeAdminState(ctx, "node-b", domain.NodeReady); err != nil {
			t.Fatalf("SetNodeAdminState node-b READY: %v", err)
		}

		waitUntil(t, 15*time.Second, "node-b taint-clean Ready=True in K8s and READY in PostgreSQL", func() bool {
			nodeB, nErr := client.CoreV1().Nodes().Get(ctx, "node-b", metav1.GetOptions{})
			if nErr != nil || !nodeConditionReadyTrue(nodeB) || nodeB.Spec.Unschedulable {
				return false
			}
			for _, taint := range nodeB.Spec.Taints {
				if taint.Effect == corev1.TaintEffectNoExecute {
					return false
				}
			}
			nodes, lErr := coord.ListNodes(ctx)
			if lErr != nil {
				return false
			}
			for _, n := range nodes {
				if n.NodeID == "node-b" {
					return n.State == domain.NodeReady && n.K8sState == domain.NodeReady && n.AdminState == nil
				}
			}
			return false
		})

		// Also verify late-arriving not-ready:NoExecute taint on already Ready=True node (without
		// admin-managed annotation) is actively stripped without causing a spurious DOWN epoch bump.
		epochBeforeLateTaint := snapshotNodeEpochs(t, coord)["node-b"]
		addNotReadyTaintIfAbsent(t, client, "node-b")
		waitUntil(t, 10*time.Second, "late not-ready taint stripped and node-b back to READY", func() bool {
			nodeB, nErr := client.CoreV1().Nodes().Get(ctx, "node-b", metav1.GetOptions{})
			if nErr != nil {
				return false
			}
			for _, taint := range nodeB.Spec.Taints {
				if taint.Effect == corev1.TaintEffectNoExecute {
					return false
				}
			}
			nodes, lErr := coord.ListNodes(ctx)
			if lErr != nil {
				return false
			}
			for _, n := range nodes {
				if n.NodeID == "node-b" {
					return n.State == domain.NodeReady
				}
			}
			return false
		})
		if gotEpoch := snapshotNodeEpochs(t, coord)["node-b"]; gotEpoch != epochBeforeLateTaint {
			t.Fatalf("late recovery taint caused spurious node_epoch bump: before=%d after=%d", epochBeforeLateTaint, gotEpoch)
		}

		// Submit a new 2-GPU backoffLimit=0 task targeting gpu-2x (node-b): must run and complete without taint-kill!
		subRec, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: "post-recovery-node-b", GPUCount: 2, Flavor: "gpu-2x", RunDurationSec: intPtr(2)},
		})
		if err != nil {
			t.Fatalf("SubmitTask post-recovery: %v", err)
		}
		jobRec, _ := domain.FormatJobName(subRec.Task.TaskID, 1)
		waitUntil(t, 15*time.Second, "post-recovery job runs on node-b and completes cleanly", func() bool {
			d, gErr := coord.GetTask(ctx, subRec.Task.TaskID)
			if gErr != nil || d.Status != domain.TaskCompleted || d.CurrentAttempt != 1 {
				return false
			}
			j, jErr := client.BatchV1().Jobs(ns).Get(ctx, jobRec, metav1.GetOptions{})
			return jErr == nil && j.Status.Succeeded == 1
		})

		// Cleanly cancel long-running failover task and wait for Job deletion.
		if _, err := coord.CancelTask(ctx, sub1.Task.TaskID); err != nil {
			t.Fatalf("CancelTask failover: %v", err)
		}
		waitUntil(t, 10*time.Second, "failover job cleaned up", func() bool {
			_, gErr := client.BatchV1().Jobs(ns).Get(ctx, jobAtt2, metav1.GetOptions{})
			return apierrors.IsNotFound(gErr)
		})

		if err := coord.AssertInvariants(ctx); err != nil {
			t.Fatalf("AssertInvariants: %v", err)
		}
	})

	t.Run("5_LeaderElectionMutualExclusionAndCleanHandoff", func(t *testing.T) {
		resetManagedNodes(t, client, "nodes-2x-mandatory.yaml")
		coord := newTestCoordinator(t)
		const (
			workloadNS = "miniacp-kwok-s5"
			leaseNS    = "miniacp-lease-s5"
			leaseName  = "miniacp-controller-manager"
		)

		makeElectedBridge := func(identity string) *k8sbridge.Bridge {
			b, err := k8sbridge.New(client, coord, k8sbridge.Config{
				WorkloadNamespace:          workloadNS,
				LeaseNamespace:             leaseNS,
				LeaseName:                  leaseName,
				HolderIdentity:             identity,
				EnableLeaderElection:       true,
				LeaseDuration:              4 * time.Second,
				RenewDeadline:              2 * time.Second,
				RetryPeriod:                500 * time.Millisecond,
				ReconcileInterval:          200 * time.Millisecond,
				ResyncPeriod:               15 * time.Second,
				JobTTLSecondsAfterFinished: 60,
			})
			if err != nil {
				t.Fatalf("k8sbridge.New(%s): %v", identity, err)
			}
			return b
		}

		bridgeA := makeElectedBridge("controller-a")
		bridgeB := makeElectedBridge("controller-b")

		ctxA, cancelA := context.WithCancel(context.Background())
		doneA := make(chan error, 1)
		go func() { doneA <- bridgeA.Run(ctxA) }()

		ctxB, cancelB := context.WithCancel(context.Background())
		doneB := make(chan error, 1)
		go func() { doneB <- bridgeB.Run(ctxB) }()

		schedCtx, cancelSched := context.WithCancel(context.Background())
		schedDone := startSchedulerLoop(schedCtx, coord)

		defer func() {
			cancelSched()
			<-schedDone
			cancelA()
			cancelB()
			if err := <-doneA; err != nil {
				t.Errorf("bridgeA.Run: %v", err)
			}
			if err := <-doneB; err != nil {
				t.Errorf("bridgeB.Run: %v", err)
			}
		}()

		// Wait until exactly one bridge acquires leadership and syncs both nodes.
		waitUntil(t, 15*time.Second, "exactly one leader elected and nodes synced", func() bool {
			aLead := bridgeA.IsLeader()
			bLead := bridgeB.IsLeader()
			if aLead == bLead {
				return false
			}
			s, err := coord.GetClusterSummary(context.Background())
			return err == nil && s.ReadyNodes == 2
		})

		var (
			firstLeader   *k8sbridge.Bridge
			standby       *k8sbridge.Bridge
			cancelLeader  context.CancelFunc
			firstLeaderCh chan error
		)
		if bridgeA.IsLeader() {
			firstLeader, standby, cancelLeader, firstLeaderCh = bridgeA, bridgeB, cancelA, doneA
		} else {
			firstLeader, standby, cancelLeader, firstLeaderCh = bridgeB, bridgeA, cancelB, doneB
		}

		// Both active leader and standby waiting on Lease must pass CheckReadiness.
		checkCtx := context.Background()
		if err := firstLeader.CheckReadiness(checkCtx); err != nil {
			t.Fatalf("active leader CheckReadiness: %v", err)
		}
		if err := standby.CheckReadiness(checkCtx); err != nil {
			t.Fatalf("standby CheckReadiness must succeed while waiting on Lease: %v", err)
		}
		waitForDefaultServiceAccount(t, client, workloadNS)

		epochsBefore := snapshotNodeEpochs(t, coord)
		if epochsBefore["node-a"] != 1 || epochsBefore["node-b"] != 1 {
			t.Fatalf("expected initial node epochs = 1, got %+v", epochsBefore)
		}

		// Terminate first leader cleanly; ReleaseOnCancel hands Lease to standby with zero duplicate node_epoch bumps.
		cancelLeader()
		if err := <-firstLeaderCh; err != nil {
			t.Fatalf("firstLeader.Run on cancel: %v", err)
		}
		// Replace drained channel so defer does not block trying to receive twice.
		firstLeaderCh <- nil

		waitUntil(t, 15*time.Second, "standby acquires leadership and becomes ready", func() bool {
			return standby.IsLeader() && standby.CheckReadiness(checkCtx) == nil
		})

		epochsAfterHandoff := snapshotNodeEpochs(t, coord)
		if epochsAfterHandoff["node-a"] != 1 || epochsAfterHandoff["node-b"] != 1 {
			t.Fatalf("unexpected node_epoch bump during leader handoff: before=%+v after=%+v", epochsBefore, epochsAfterHandoff)
		}

		// Verify new leader drives a task to completion and handles a single clean node DOWN epoch increment.
		sub, err := coord.SubmitTask(checkCtx, coordinator.SubmitParams{
			Input: domain.RawSubmissionInput{Name: "post-handoff-task", GPUCount: 2, RunDurationSec: intPtr(2)},
		})
		if err != nil {
			t.Fatalf("SubmitTask post-handoff: %v", err)
		}
		waitUntil(t, 15*time.Second, "new leader completes post-handoff task", func() bool {
			d, gErr := coord.GetTask(checkCtx, sub.Task.TaskID)
			return gErr == nil && d.Status == domain.TaskCompleted
		})

		if _, err := coord.SetNodeAdminState(checkCtx, "node-b", domain.NodeDown); err != nil {
			t.Fatalf("SetNodeAdminState node-b DOWN under new leader: %v", err)
		}
		waitUntil(t, 15*time.Second, "node-b marked Ready=False in K8s under new leader", func() bool {
			n, gErr := client.CoreV1().Nodes().Get(checkCtx, "node-b", metav1.GetOptions{})
			return gErr == nil && !nodeConditionReadyTrue(n)
		})

		epochsAfterDown := snapshotNodeEpochs(t, coord)
		if epochsAfterDown["node-b"] != 2 || epochsAfterDown["node-a"] != 1 {
			t.Fatalf("expected node-b epoch=2 (no duplicate bumps) and node-a=1, got %+v", epochsAfterDown)
		}

		if err := coord.AssertInvariants(checkCtx); err != nil {
			t.Fatalf("AssertInvariants: %v", err)
		}
	})
}

func addNotReadyTaintIfAbsent(t *testing.T, client kubernetes.Interface, nodeName string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < 5; i++ {
		node, err := client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get node %s for taint injection: %v", nodeName, err)
		}
		for _, taint := range node.Spec.Taints {
			if taint.Key == k8sbridge.TaintKeyNotReady && taint.Effect == corev1.TaintEffectNoExecute {
				return
			}
		}
		updated := node.DeepCopy()
		updated.Spec.Taints = append(updated.Spec.Taints, corev1.Taint{
			Key:    k8sbridge.TaintKeyNotReady,
			Effect: corev1.TaintEffectNoExecute,
		})
		_, err = client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		if err == nil {
			return
		}
		if !apierrors.IsConflict(err) {
			t.Fatalf("inject not-ready taint on %s: %v", nodeName, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("failed to inject not-ready taint on %s after retries", nodeName)
}

func snapshotNodeEpochs(t *testing.T, coord *coordinator.Coordinator) map[domain.NodeID]int64 {
	t.Helper()
	nodes, err := coord.ListNodes(context.Background())
	if err != nil {
		t.Fatalf("ListNodes for epoch snapshot: %v", err)
	}
	out := make(map[domain.NodeID]int64, len(nodes))
	for _, n := range nodes {
		out[n.NodeID] = n.NodeEpoch
	}
	return out
}
