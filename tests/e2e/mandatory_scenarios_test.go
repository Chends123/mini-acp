package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Chends123/mini-acp/internal/apiserver"
	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/metrics"
	"github.com/Chends123/mini-acp/internal/runtime"
	"github.com/Chends123/mini-acp/internal/testpg"
)

var pgHarness *testpg.Harness

func TestMain(m *testing.M) {
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	var err error
	pgHarness, err = testpg.NewHarness()
	if err != nil {
		fmt.Fprintf(os.Stderr, "init testpg harness: %v\n", err)
		return 1
	}
	defer pgHarness.Close()
	return m.Run()
}

type e2eEnv struct {
	t      *testing.T
	coord  *coordinator.Coordinator
	reg    *metrics.Registry
	server *httptest.Server
	client *http.Client
}

// newMandatoryEnv starts a real PostgreSQL Coordinator, the production background
// scheduler loop, and an httptest.Server running apiserver.NewHandler on the exact
// mandatory 2-node topology (node-a: 4 GPUs, node-b: 2 GPUs).
func newMandatoryEnv(t *testing.T) *e2eEnv {
	t.Helper()

	coord, _ := pgHarness.NewCoordinator(t, "e2e", coordinator.Config{
		FallbackPollInterval: 100 * time.Millisecond,
	})

	ctx := context.Background()
	for _, obs := range []coordinator.NodeObservation{
		{
			NodeID:          "node-a",
			Flavor:          "gpu-4x",
			GPUModel:        "NVIDIA-A100-80GB",
			TotalGPUs:       4,
			K8sState:        domain.NodeReady,
			ResourceVersion: 1,
		},
		{
			NodeID:          "node-b",
			Flavor:          "gpu-2x",
			GPUModel:        "NVIDIA-L4-24GB",
			TotalGPUs:       2,
			K8sState:        domain.NodeReady,
			ResourceVersion: 1,
		},
	} {
		if err := coord.SyncNodeFromK8s(ctx, obs); err != nil {
			t.Fatalf("seed mandatory node %s: %v", obs.NodeID, err)
		}
	}

	reg := metrics.NewRegistry(coord)
	silentLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	schedCtx, cancelSched := context.WithCancel(context.Background())
	schedDone := make(chan error, 1)
	go func() {
		schedDone <- runtime.RunSchedulerLoop(schedCtx, coord, reg, silentLogger)
	}()

	ts := httptest.NewServer(apiserver.NewHandler(coord, reg, apiserver.Options{
		Logger: silentLogger,
	}))

	t.Cleanup(func() {
		ts.Close()
		cancelSched()
		select {
		case err := <-schedDone:
			if err != nil {
				t.Errorf("background scheduler exited with error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("timed out waiting for background scheduler shutdown")
		}
	})

	return &e2eEnv{
		t:      t,
		coord:  coord,
		reg:    reg,
		server: ts,
		client: ts.Client(),
	}
}

func TestMandatoryAcceptanceScenarios(t *testing.T) {
	t.Run("Scenario1_SubmitAndPack", func(t *testing.T) {
		env := newMandatoryEnv(t)

		t2 := env.submitTaskCreated(`{"name":"pack-2gpu","gpu_count":2}`, nil)
		t4 := env.submitTaskCreated(`{"name":"pack-4gpu","gpu_count":4}`, nil)

		t2Run := env.waitTaskRunning(t2.TaskID)
		t4Run := env.waitTaskRunning(t4.TaskID)

		if t2Run.AssignedNodeID == nil || *t2Run.AssignedNodeID != "node-b" {
			t.Fatalf("expected 2-GPU task packed onto node-b, got %+v", t2Run.AssignedNodeID)
		}
		if !slices.Equal(t2Run.GPUIndices, []int{0, 1}) {
			t.Fatalf("expected 2-GPU task on slots [0,1], got %v", t2Run.GPUIndices)
		}
		if t4Run.AssignedNodeID == nil || *t4Run.AssignedNodeID != "node-a" {
			t.Fatalf("expected 4-GPU task packed onto node-a, got %+v", t4Run.AssignedNodeID)
		}
		if !slices.Equal(t4Run.GPUIndices, []int{0, 1, 2, 3}) {
			t.Fatalf("expected 4-GPU task on slots [0,1,2,3], got %v", t4Run.GPUIndices)
		}

		// Verify GET /api/v1/nodes reflects exact per-slot ownership.
		nodes := env.listNodes()
		if len(nodes) != 2 {
			t.Fatalf("expected 2 nodes, got %d", len(nodes))
		}
		nodeByID := mapNodesByID(nodes)

		nodeA := nodeByID["node-a"]
		if nodeA.AllocatedGPUs != 4 || nodeA.FreeGPUs != 0 || len(nodeA.Slots) != 4 {
			t.Fatalf("unexpected node-a allocation: %+v", nodeA)
		}
		for i, slot := range nodeA.Slots {
			if slot.SlotIndex != i || slot.TaskID == nil || *slot.TaskID != t4.TaskID {
				t.Fatalf("unexpected node-a slot %d: %+v", i, slot)
			}
		}

		nodeB := nodeByID["node-b"]
		if nodeB.AllocatedGPUs != 2 || nodeB.FreeGPUs != 0 || len(nodeB.Slots) != 2 {
			t.Fatalf("unexpected node-b allocation: %+v", nodeB)
		}
		for i, slot := range nodeB.Slots {
			if slot.SlotIndex != i || slot.TaskID == nil || *slot.TaskID != t2.TaskID {
				t.Fatalf("unexpected node-b slot %d: %+v", i, slot)
			}
		}

		// Verify GET /api/v1/cluster/summary.
		summary := env.getClusterSummary()
		if summary.TotalNodes != 2 || summary.ReadyNodes != 2 ||
			summary.TotalGPUs != 6 || summary.AllocatedGPUs != 6 || summary.FreeGPUs != 0 ||
			summary.MaxReadyNodeFreeGPUs != 0 || summary.MaxSingleNodeGPUs != 4 ||
			summary.RunningTasks != 2 || summary.QueuedTasks != 0 {
			t.Fatalf("unexpected cluster summary after pack: %+v", summary)
		}

		env.assertInvariants()
	})

	t.Run("Scenario2And3_NonSplittableQueueAndAutoRescheduleOnRelease", func(t *testing.T) {
		env := newMandatoryEnv(t)

		// Occupy 2 GPUs on node-b and 2 GPUs on node-a, then release node-b so the cluster has
		// 4 total free GPUs split 2 (node-a) + 2 (node-b), with max single-node free = 2.
		fillB := env.submitTaskCreated(`{"name":"fill-node-b","gpu_count":2}`, nil)
		fillBRun := env.waitTaskRunning(fillB.TaskID)
		if fillBRun.AssignedNodeID == nil || *fillBRun.AssignedNodeID != "node-b" {
			t.Fatalf("expected fill-node-b on node-b, got %+v", fillBRun.AssignedNodeID)
		}

		fillA := env.submitTaskCreated(`{"name":"fill-node-a","gpu_count":2}`, nil)
		fillARun := env.waitTaskRunning(fillA.TaskID)
		if fillARun.AssignedNodeID == nil || *fillARun.AssignedNodeID != "node-a" {
			t.Fatalf("expected fill-node-a on node-a, got %+v", fillARun.AssignedNodeID)
		}

		completedB := env.completeTaskOK(fillB.TaskID)
		if completedB.Status != domain.TaskCompleted {
			t.Fatalf("expected fill-node-b COMPLETED, got %s", completedB.Status)
		}

		preSummary := env.getClusterSummary()
		if preSummary.FreeGPUs != 4 || preSummary.MaxReadyNodeFreeGPUs != 2 {
			t.Fatalf("expected 4 total free GPUs (2+2 split), got %+v", preSummary)
		}

		// Scenario 2: Submit a 4-GPU task; it MUST remain QUEUED and NEVER split 2+2 across nodes.
		big4 := env.submitTaskCreated(`{"name":"non-splittable-4gpu","gpu_count":4}`, nil)
		time.Sleep(300 * time.Millisecond)

		big4Queued := env.getTask(big4.TaskID)
		if big4Queued.Status != domain.TaskQueued {
			t.Fatalf("4-GPU task must stay QUEUED when free GPUs are split 2+2, got %s on %+v", big4Queued.Status, big4Queued.AssignedNodeID)
		}
		if big4Queued.AssignedNodeID != nil || len(big4Queued.GPUIndices) != 0 {
			t.Fatalf("queued 4-GPU task must not hold any node/slots: %+v", big4Queued)
		}
		if !strings.HasPrefix(big4Queued.WaitReason, "DRAINING_RESERVED_NODE:node-a") {
			t.Fatalf("expected drain reservation wait_reason on node-a, got %q", big4Queued.WaitReason)
		}

		midSummary := env.getClusterSummary()
		if midSummary.FreeGPUs != 4 || midSummary.MaxReadyNodeFreeGPUs != 2 || midSummary.QueuedTasks != 1 || midSummary.RunningTasks != 1 {
			t.Fatalf("unexpected cluster summary while 4-GPU task queued: %+v", midSummary)
		}
		env.assertInvariants()

		// Scenario 3: Release node-a's 2-GPU task via POST /complete; background scheduler must
		// automatically transition the queued 4-GPU task to RUNNING on node-a within < 2s.
		releaseStart := time.Now()
		completedA := env.completeTaskOK(fillA.TaskID)
		if completedA.Status != domain.TaskCompleted {
			t.Fatalf("expected fill-node-a COMPLETED, got %s", completedA.Status)
		}

		big4Run := env.waitTaskRunning(big4.TaskID)
		if elapsed := time.Since(releaseStart); elapsed >= 2*time.Second {
			t.Fatalf("auto-reschedule exceeded 2s budget: %s", elapsed)
		}
		if big4Run.AssignedNodeID == nil || *big4Run.AssignedNodeID != "node-a" {
			t.Fatalf("expected promoted 4-GPU task on node-a, got %+v", big4Run.AssignedNodeID)
		}
		if !slices.Equal(big4Run.GPUIndices, []int{0, 1, 2, 3}) {
			t.Fatalf("expected promoted 4-GPU task on slots [0,1,2,3], got %v", big4Run.GPUIndices)
		}

		postSummary := env.getClusterSummary()
		if postSummary.AllocatedGPUs != 4 || postSummary.FreeGPUs != 2 || postSummary.QueuedTasks != 0 || postSummary.RunningTasks != 1 || postSummary.CompletedTasks != 2 {
			t.Fatalf("unexpected cluster summary after auto-reschedule: %+v", postSummary)
		}
		env.assertInvariants()
	})

	t.Run("Scenario4_InvalidAndOverSingleNodeCapacityRejection", func(t *testing.T) {
		env := newMandatoryEnv(t)

		// Invalid gpu_count (0 and -1) -> 400.
		for _, body := range []string{
			`{"name":"zero-gpu","gpu_count":0}`,
			`{"name":"neg-gpu","gpu_count":-1}`,
		} {
			res := env.do(http.MethodPost, "/api/v1/tasks", body, nil)
			env.assertError(res, http.StatusBadRequest, "INVALID_INPUT")
		}

		// Over single-node capacity (8 GPUs, and 5 GPUs despite 6 total cluster GPUs) -> 422.
		for _, body := range []string{
			`{"name":"over-cluster-8gpu","gpu_count":8}`,
			`{"name":"over-single-node-5gpu","gpu_count":5}`,
		} {
			res := env.do(http.MethodPost, "/api/v1/tasks", body, nil)
			env.assertError(res, http.StatusUnprocessableEntity, "INADMISSIBLE")
		}

		// Ensure no invalid tasks were persisted.
		list := env.listTasks("")
		if list.Total != 0 || len(list.Items) != 0 {
			t.Fatalf("expected 0 persisted tasks after rejections, got %+v", list)
		}
		env.assertInvariants()
	})

	t.Run("Scenario5_CancelQueuedAndRunningTasks", func(t *testing.T) {
		env := newMandatoryEnv(t)

		// Fill both nodes: 4-GPU on node-a, 2-GPU on node-b.
		run4 := env.submitTaskCreated(`{"name":"running-4gpu","gpu_count":4}`, nil)
		run2 := env.submitTaskCreated(`{"name":"running-2gpu","gpu_count":2}`, nil)
		env.waitTaskRunning(run4.TaskID)
		env.waitTaskRunning(run2.TaskID)

		// Submit two queued 4-GPU tasks.
		queuedCancel := env.submitTaskCreated(`{"name":"queued-to-cancel","gpu_count":4,"priority":2}`, nil)
		queuedPromote := env.submitTaskCreated(`{"name":"queued-to-promote","gpu_count":4,"priority":1}`, nil)

		if env.getTask(queuedCancel.TaskID).Status != domain.TaskQueued || env.getTask(queuedPromote.TaskID).Status != domain.TaskQueued {
			t.Fatalf("expected both waiting 4-GPU tasks to be QUEUED")
		}

		// Cancel QUEUED task -> CANCELED.
		canceledQueued := env.cancelTaskOK(queuedCancel.TaskID)
		if canceledQueued.Status != domain.TaskCanceled || canceledQueued.FinishedAt == nil {
			t.Fatalf("expected queued task CANCELED with finished_at, got %+v", canceledQueued)
		}

		// Cancel RUNNING 4-GPU task on node-a -> CANCELED, immediate slot release, queued-to-promote starts.
		cancelStart := time.Now()
		canceledRunning := env.cancelTaskOK(run4.TaskID)
		if canceledRunning.Status != domain.TaskCanceled || canceledRunning.FinishedAt == nil {
			t.Fatalf("expected running task CANCELED with finished_at, got %+v", canceledRunning)
		}

		promoted := env.waitTaskRunning(queuedPromote.TaskID)
		if elapsed := time.Since(cancelStart); elapsed >= 2*time.Second {
			t.Fatalf("promotion after running cancel exceeded 2s budget: %s", elapsed)
		}
		if promoted.AssignedNodeID == nil || *promoted.AssignedNodeID != "node-a" {
			t.Fatalf("expected queued-to-promote on node-a, got %+v", promoted.AssignedNodeID)
		}

		canceledList := env.listTasks("?status=CANCELED")
		if canceledList.Total != 2 {
			t.Fatalf("expected 2 canceled tasks, got %d", canceledList.Total)
		}
		env.assertInvariants()
	})

	t.Run("Scenario6_IdempotencyAndInvalidStateTransitions", func(t *testing.T) {
		env := newMandatoryEnv(t)

		// 1. Idempotency-Key: 201 create -> 200 replay -> 409 payload mismatch.
		headers := map[string]string{"Idempotency-Key": "e2e-idem-key-1"}
		first := env.submitTaskCreated(`{"name":"idem-task","gpu_count":2}`, headers)

		replayRes := env.do(http.MethodPost, "/api/v1/tasks", `{"name":"idem-task","gpu_count":2}`, headers)
		if replayRes.status != http.StatusOK {
			t.Fatalf("expected 200 on Idempotency-Key replay, got %d: %s", replayRes.status, string(replayRes.body))
		}
		var replayed coordinator.TaskView
		mustUnmarshal(t, replayRes.body, &replayed)
		if replayed.TaskID != first.TaskID {
			t.Fatalf("replayed task_id=%s != original %s", replayed.TaskID, first.TaskID)
		}

		mismatchRes := env.do(http.MethodPost, "/api/v1/tasks", `{"name":"idem-task","gpu_count":4}`, headers)
		env.assertError(mismatchRes, http.StatusConflict, "IDEMPOTENCY_MISMATCH")

		// 2. Duplicate POST /complete is idempotent (200 -> 200); POST /cancel on COMPLETED -> 409.
		env.waitTaskRunning(first.TaskID)
		c1 := env.completeTaskOK(first.TaskID)
		c2 := env.completeTaskOK(first.TaskID)
		if c1.Status != domain.TaskCompleted || c2.Status != domain.TaskCompleted {
			t.Fatalf("expected COMPLETED on both complete calls, got %s and %s", c1.Status, c2.Status)
		}
		cancelCompletedRes := env.do(http.MethodPost, "/api/v1/tasks/"+first.TaskID.String()+"/cancel", "", nil)
		env.assertError(cancelCompletedRes, http.StatusConflict, "STATE_CONFLICT")

		// 3. Occupy cluster so a task remains QUEUED:
		//    POST /complete on QUEUED -> 409; duplicate POST /cancel -> 200 -> 200; POST /complete on CANCELED -> 409.
		occA := env.submitTaskCreated(`{"name":"occ-a","gpu_count":4}`, nil)
		occB := env.submitTaskCreated(`{"name":"occ-b","gpu_count":2}`, nil)
		env.waitTaskRunning(occA.TaskID)
		env.waitTaskRunning(occB.TaskID)

		queuedTask := env.submitTaskCreated(`{"name":"queued-transitions","gpu_count":2}`, nil)
		completeQueuedRes := env.do(http.MethodPost, "/api/v1/tasks/"+queuedTask.TaskID.String()+"/complete", "", nil)
		env.assertError(completeQueuedRes, http.StatusConflict, "STATE_CONFLICT")

		x1 := env.cancelTaskOK(queuedTask.TaskID)
		x2 := env.cancelTaskOK(queuedTask.TaskID)
		if x1.Status != domain.TaskCanceled || x2.Status != domain.TaskCanceled {
			t.Fatalf("expected CANCELED on both cancel calls, got %s and %s", x1.Status, x2.Status)
		}
		completeCanceledRes := env.do(http.MethodPost, "/api/v1/tasks/"+queuedTask.TaskID.String()+"/complete", "", nil)
		env.assertError(completeCanceledRes, http.StatusConflict, "STATE_CONFLICT")

		// Verify /metrics reflects real placements and live cluster gauges.
		metricsRes := env.do(http.MethodGet, "/metrics", "", nil)
		if metricsRes.status != http.StatusOK {
			t.Fatalf("expected 200 from /metrics, got %d", metricsRes.status)
		}
		mBody := string(metricsRes.body)
		for _, want := range []string{
			"miniacp_gpu_slots_total 6",
			"miniacp_gpu_slots_allocated 6",
			"miniacp_gpu_slots_free 0",
			`miniacp_tasks_by_status{status="RUNNING"} 2`,
			`miniacp_tasks_by_status{status="COMPLETED"} 1`,
			`miniacp_tasks_by_status{status="CANCELED"} 1`,
			"miniacp_metrics_scrape_errors_total 0",
		} {
			if !strings.Contains(mBody, want) {
				t.Fatalf("expected /metrics to contain %q, got:\n%s", want, mBody)
			}
		}

		env.assertInvariants()
	})
}

type httpResponse struct {
	status int
	body   []byte
}

func (e *e2eEnv) do(method, path, body string, headers map[string]string) httpResponse {
	e.t.Helper()
	var bodyReader io.Reader
	if body != "" {
		bodyReader = bytes.NewBufferString(body)
	}
	req, err := http.NewRequest(method, e.server.URL+path, bodyReader)
	if err != nil {
		e.t.Fatalf("new request %s %s: %v", method, path, err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		e.t.Fatalf("do request %s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatalf("read response %s %s: %v", method, path, err)
	}
	return httpResponse{status: resp.StatusCode, body: b}
}

func (e *e2eEnv) submitTaskCreated(payload string, headers map[string]string) coordinator.TaskView {
	e.t.Helper()
	res := e.do(http.MethodPost, "/api/v1/tasks", payload, headers)
	if res.status != http.StatusCreated {
		e.t.Fatalf("POST /api/v1/tasks expected 201, got %d: %s", res.status, string(res.body))
	}
	var task coordinator.TaskView
	mustUnmarshal(e.t, res.body, &task)
	return task
}

func (e *e2eEnv) getTask(id domain.TaskID) coordinator.TaskDetailView {
	e.t.Helper()
	res := e.do(http.MethodGet, "/api/v1/tasks/"+id.String(), "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("GET /api/v1/tasks/%s expected 200, got %d: %s", id, res.status, string(res.body))
	}
	var detail coordinator.TaskDetailView
	mustUnmarshal(e.t, res.body, &detail)
	return detail
}

func (e *e2eEnv) listTasks(query string) coordinator.TaskListView {
	e.t.Helper()
	res := e.do(http.MethodGet, "/api/v1/tasks"+query, "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("GET /api/v1/tasks%s expected 200, got %d: %s", query, res.status, string(res.body))
	}
	var list coordinator.TaskListView
	mustUnmarshal(e.t, res.body, &list)
	return list
}

func (e *e2eEnv) completeTaskOK(id domain.TaskID) coordinator.TaskView {
	e.t.Helper()
	res := e.do(http.MethodPost, "/api/v1/tasks/"+id.String()+"/complete", "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("POST /api/v1/tasks/%s/complete expected 200, got %d: %s", id, res.status, string(res.body))
	}
	var task coordinator.TaskView
	mustUnmarshal(e.t, res.body, &task)
	return task
}

func (e *e2eEnv) cancelTaskOK(id domain.TaskID) coordinator.TaskView {
	e.t.Helper()
	res := e.do(http.MethodPost, "/api/v1/tasks/"+id.String()+"/cancel", "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("POST /api/v1/tasks/%s/cancel expected 200, got %d: %s", id, res.status, string(res.body))
	}
	var task coordinator.TaskView
	mustUnmarshal(e.t, res.body, &task)
	return task
}

func (e *e2eEnv) listNodes() []coordinator.NodeView {
	e.t.Helper()
	res := e.do(http.MethodGet, "/api/v1/nodes", "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("GET /api/v1/nodes expected 200, got %d: %s", res.status, string(res.body))
	}
	var list apiserver.NodeListResponse
	mustUnmarshal(e.t, res.body, &list)
	return list.Items
}

func (e *e2eEnv) getClusterSummary() coordinator.ClusterSummaryView {
	e.t.Helper()
	res := e.do(http.MethodGet, "/api/v1/cluster/summary", "", nil)
	if res.status != http.StatusOK {
		e.t.Fatalf("GET /api/v1/cluster/summary expected 200, got %d: %s", res.status, string(res.body))
	}
	var summary coordinator.ClusterSummaryView
	mustUnmarshal(e.t, res.body, &summary)
	return summary
}

func (e *e2eEnv) waitTaskRunning(id domain.TaskID) coordinator.TaskDetailView {
	e.t.Helper()
	const timeout = 2 * time.Second
	deadline := time.Now().Add(timeout)
	var last coordinator.TaskDetailView
	for time.Now().Before(deadline) {
		last = e.getTask(id)
		if last.Status == domain.TaskRunning {
			return last
		}
		time.Sleep(25 * time.Millisecond)
	}
	e.t.Fatalf("timed out after %s waiting for task %s status=RUNNING (last=%+v)", timeout, id, last)
	return coordinator.TaskDetailView{}
}

func (e *e2eEnv) assertError(res httpResponse, wantStatus int, wantCode string) {
	e.t.Helper()
	if res.status != wantStatus {
		e.t.Fatalf("expected HTTP %d, got %d: %s", wantStatus, res.status, string(res.body))
	}
	var errResp apiserver.ErrorResponse
	mustUnmarshal(e.t, res.body, &errResp)
	if errResp.Code != wantCode || strings.TrimSpace(errResp.Message) == "" {
		e.t.Fatalf("expected error code %q, got %+v", wantCode, errResp)
	}
}

func (e *e2eEnv) assertInvariants() {
	e.t.Helper()
	if err := e.coord.AssertInvariants(context.Background()); err != nil {
		e.t.Fatalf("AssertInvariants failed: %v", err)
	}
}

func mapNodesByID(nodes []coordinator.NodeView) map[domain.NodeID]coordinator.NodeView {
	out := make(map[domain.NodeID]coordinator.NodeView, len(nodes))
	for _, n := range nodes {
		out[n.NodeID] = n
	}
	return out
}

func mustUnmarshal(t *testing.T, data []byte, dst any) {
	t.Helper()
	if err := json.Unmarshal(data, dst); err != nil {
		t.Fatalf("unmarshal %s: %v", string(data), err)
	}
}
