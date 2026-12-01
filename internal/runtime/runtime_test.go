package runtime_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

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

func TestOpenCoordinatorValidation(t *testing.T) {
	t.Parallel()

	if _, _, err := runtime.OpenCoordinator(context.Background(), "   ", coordinator.Config{}); err == nil {
		t.Fatalf("expected error for empty database URL")
	}
}

func TestServeHTTPListenerGracefulShutdown(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- runtime.ServeHTTPListener(ctx, ln, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		}), nil)
	}()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+"/ping", nil)
	if err != nil {
		cancel()
		t.Fatalf("new request: %v", err)
	}
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if err != nil {
		cancel()
		t.Fatalf("http get: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK || string(body) != "ok" {
		cancel()
		t.Fatalf("unexpected response: status=%d body=%q err=%v", resp.StatusCode, string(body), err)
	}

	cancel()
	select {
	case serveErr := <-errCh:
		if serveErr != nil {
			t.Fatalf("ServeHTTPListener returned error on graceful shutdown: %v", serveErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for HTTP server shutdown")
	}
}

func TestRunSchedulerLoopImmediateBootAndWakeMetrics(t *testing.T) {
	coord, _ := pgHarness.NewCoordinator(t, "runtime", coordinator.Config{
		FallbackPollInterval: 5 * time.Second,
	})
	ctx := context.Background()

	if err := coord.SyncNodeFromK8s(ctx, coordinator.NodeObservation{
		NodeID:          "node-a",
		Flavor:          "gpu-4x",
		GPUModel:        "NVIDIA-A100-80GB",
		TotalGPUs:       4,
		K8sState:        domain.NodeReady,
		ResourceVersion: 1,
	}); err != nil {
		t.Fatalf("SyncNodeFromK8s: %v", err)
	}

	// Submit task1 BEFORE scheduler starts to verify immediate boot tick places it without waiting 5s fallback.
	sub1, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "pre-boot", GPUCount: 2},
	})
	if err != nil {
		t.Fatalf("SubmitTask pre-boot: %v", err)
	}

	reg := metrics.NewRegistry(coord)
	loopCtx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan error, 1)
	go func() {
		loopDone <- runtime.RunSchedulerLoop(loopCtx, coord, reg, nil)
	}()

	waitForTaskStatus(t, coord, sub1.Task.TaskID, domain.TaskRunning, 2*time.Second)

	// Submit task2 AFTER boot and verify LISTEN/NOTIFY triggers immediate placement well under 5s fallback.
	sub2, err := coord.SubmitTask(ctx, coordinator.SubmitParams{
		Input: domain.RawSubmissionInput{Name: "post-boot", GPUCount: 2},
	})
	if err != nil {
		cancel()
		t.Fatalf("SubmitTask post-boot: %v", err)
	}
	waitForTaskStatus(t, coord, sub2.Task.TaskID, domain.TaskRunning, 2*time.Second)

	cancel()
	select {
	case err := <-loopDone:
		if err != nil {
			t.Fatalf("RunSchedulerLoop returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for scheduler loop shutdown")
	}

	// Verify schedule placement metrics were recorded.
	mfs, err := reg.PrometheusRegistry().Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	foundPlacements := false
	for _, mf := range mfs {
		if mf.GetName() == "miniacp_schedule_placements_total" {
			if got := mf.GetMetric()[0].GetCounter().GetValue(); got != 2 {
				t.Fatalf("expected miniacp_schedule_placements_total=2, got %v", got)
			}
			foundPlacements = true
		}
	}
	if !foundPlacements {
		t.Fatalf("miniacp_schedule_placements_total not found in gathered metrics")
	}

	if err := runtime.RunSchedulerLoop(context.Background(), nil, reg, nil); err == nil {
		t.Fatalf("expected error for nil coordinator")
	}
}

func waitForTaskStatus(t *testing.T, coord *coordinator.Coordinator, id domain.TaskID, want domain.TaskStatus, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		detail, err := coord.GetTask(context.Background(), id)
		if err == nil && detail.Status == want {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for task %s to reach status %s", id, want)
}
