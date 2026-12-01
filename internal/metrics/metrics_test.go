package metrics_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/metrics"
)

type stubSummaryProvider struct {
	mu      sync.Mutex
	summary coordinator.ClusterSummaryView
	err     error
	delay   time.Duration
}

func (s *stubSummaryProvider) GetClusterSummary(ctx context.Context) (coordinator.ClusterSummaryView, error) {
	s.mu.Lock()
	delay := s.delay
	summary := s.summary
	err := s.err
	s.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return coordinator.ClusterSummaryView{}, ctx.Err()
		}
	}
	return summary, err
}

func TestRegistryIsolatedAndLiveSnapshotMetrics(t *testing.T) {
	t.Parallel()

	provider := &stubSummaryProvider{
		summary: coordinator.ClusterSummaryView{
			TotalNodes:     4,
			ReadyNodes:     2,
			CordonedNodes:  1,
			DownNodes:      1,
			TotalGPUs:      16,
			AllocatedGPUs:  6,
			FreeGPUs:       10,
			QueuedTasks:    3,
			RunningTasks:   2,
			CompletedTasks: 7,
			CanceledTasks:  1,
			FailedTasks:    4,
		},
	}

	reg1 := metrics.NewRegistry(nil, metrics.WithSummaryProvider(provider))
	reg2 := metrics.NewRegistry(nil, metrics.WithSummaryProvider(provider))

	reg1.ObserveHTTP("GET", "/api/v1/tasks/{taskId}", http.StatusOK, 25*time.Millisecond)
	reg1.ObserveHTTP("GET", "", http.StatusNotFound, 5*time.Millisecond)
	reg1.ObserveHTTP("PROPFIND", "/api/v1/tasks", http.StatusMethodNotAllowed, 2*time.Millisecond)
	reg1.ObserveHTTP("FUZZMETHOD01", "", http.StatusMethodNotAllowed, 1*time.Millisecond)
	reg1.ObserveScheduleRun(2, 12*time.Millisecond, nil)
	reg1.ObserveScheduleRun(0, 3*time.Millisecond, nil)
	reg1.ObserveScheduleRun(0, 4*time.Millisecond, errors.New("lock timeout"))
	reg1.OnReconcile("reconcile_all", 18*time.Millisecond, nil)
	reg1.OnReconcile("sync_node", 9*time.Millisecond, errors.New("api error"))

	// reg2 must remain completely isolated from reg1 and from global DefaultGatherer.
	mfs1 := mustGather(t, reg1.PrometheusRegistry())
	mfs2 := mustGather(t, reg2.PrometheusRegistry())

	assertGauge(t, mfs1, "miniacp_gpu_slots_total", nil, 16)
	assertGauge(t, mfs1, "miniacp_gpu_slots_allocated", nil, 6)
	assertGauge(t, mfs1, "miniacp_gpu_slots_free", nil, 10)
	assertGauge(t, mfs1, "miniacp_nodes_by_state", map[string]string{"state": "READY"}, 2)
	assertGauge(t, mfs1, "miniacp_nodes_by_state", map[string]string{"state": "CORDONED"}, 1)
	assertGauge(t, mfs1, "miniacp_nodes_by_state", map[string]string{"state": "DOWN"}, 1)
	assertGauge(t, mfs1, "miniacp_tasks_by_status", map[string]string{"status": "QUEUED"}, 3)
	assertGauge(t, mfs1, "miniacp_tasks_by_status", map[string]string{"status": "RUNNING"}, 2)
	assertGauge(t, mfs1, "miniacp_tasks_by_status", map[string]string{"status": "COMPLETED"}, 7)
	assertGauge(t, mfs1, "miniacp_tasks_by_status", map[string]string{"status": "CANCELED"}, 1)
	assertGauge(t, mfs1, "miniacp_tasks_by_status", map[string]string{"status": "FAILED"}, 4)
	assertCounter(t, mfs1, "miniacp_metrics_scrape_errors_total", nil, 0)

	assertCounter(t, mfs1, "miniacp_http_requests_total", map[string]string{"method": "GET", "route": "/api/v1/tasks/{taskId}", "status": "200"}, 1)
	assertCounter(t, mfs1, "miniacp_http_requests_total", map[string]string{"method": "GET", "route": metrics.UnmatchedRouteLabel, "status": "404"}, 1)
	assertCounter(t, mfs1, "miniacp_http_requests_total", map[string]string{"method": metrics.OtherHTTPMethodLabel, "route": "/api/v1/tasks", "status": "405"}, 1)
	assertCounter(t, mfs1, "miniacp_http_requests_total", map[string]string{"method": metrics.OtherHTTPMethodLabel, "route": metrics.UnmatchedRouteLabel, "status": "405"}, 1)
	assertHistogramCount(t, mfs1, "miniacp_http_request_duration_seconds", map[string]string{"method": "GET", "route": "/api/v1/tasks/{taskId}"}, 1)

	assertCounter(t, mfs1, "miniacp_schedule_runs_total", map[string]string{"outcome": "placed"}, 1)
	assertCounter(t, mfs1, "miniacp_schedule_runs_total", map[string]string{"outcome": "idle"}, 1)
	assertCounter(t, mfs1, "miniacp_schedule_runs_total", map[string]string{"outcome": "error"}, 1)
	assertCounter(t, mfs1, "miniacp_schedule_placements_total", nil, 2)
	assertHistogramCount(t, mfs1, "miniacp_schedule_duration_seconds", nil, 3)

	assertCounter(t, mfs1, "miniacp_reconcile_total", map[string]string{"component": "reconcile_all", "outcome": "success"}, 1)
	assertCounter(t, mfs1, "miniacp_reconcile_total", map[string]string{"component": "sync_node", "outcome": "error"}, 1)
	assertCounter(t, mfs1, "miniacp_reconcile_errors_total", map[string]string{"component": "reconcile_all"}, 0)
	assertCounter(t, mfs1, "miniacp_reconcile_errors_total", map[string]string{"component": "sync_node"}, 1)
	assertHistogramCount(t, mfs1, "miniacp_reconcile_duration_seconds", map[string]string{"component": "reconcile_all"}, 1)

	// Verify reg2 did not see reg1's operational metrics.
	assertCounter(t, mfs2, "miniacp_schedule_placements_total", nil, 0)
	if _, exists := mfs2["miniacp_http_requests_total"]; exists {
		t.Fatalf("expected isolated reg2 to have no http requests recorded")
	}

	// Verify global default registry was not polluted.
	defaultMFs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather default registry: %v", err)
	}
	for _, mf := range defaultMFs {
		if strings.HasPrefix(mf.GetName(), "miniacp_") {
			t.Fatalf("global prometheus default registry polluted with %s", mf.GetName())
		}
	}
}

func TestRegistryScrapeResilienceOnNilCoordAndDBErrors(t *testing.T) {
	t.Parallel()

	// Case 1: nil coordinator still serves HTTP 200 and increments scrape errors.
	nilReg := metrics.NewRegistry(nil)
	nilReg.ObserveScheduleRun(1, 5*time.Millisecond, nil)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	nilReg.Handler().ServeHTTP(rec, req)

	resp := rec.Result()
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from /metrics with nil coord, got %d", resp.StatusCode)
	}
	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	body := string(bodyBytes)
	if !strings.Contains(body, "miniacp_metrics_scrape_errors_total 1") {
		t.Fatalf("expected miniacp_metrics_scrape_errors_total 1, got:\n%s", body)
	}
	if !strings.Contains(body, "miniacp_schedule_placements_total 1") {
		t.Fatalf("expected operational counters to remain exposed during scrape error, got:\n%s", body)
	}

	// Case 2: DB query error and timeout both keep HTTP 200 and increment error counter.
	provider := &stubSummaryProvider{err: errors.New("connection refused")}
	errReg := metrics.NewRegistry(
		nil,
		metrics.WithSummaryProvider(provider),
		metrics.WithScrapeTimeout(40*time.Millisecond),
	)

	mfs := mustGather(t, errReg.PrometheusRegistry())
	assertCounter(t, mfs, "miniacp_metrics_scrape_errors_total", nil, 1)
	if _, hasTotal := mfs["miniacp_gpu_slots_total"]; hasTotal {
		t.Fatalf("expected live GPU gauges to be omitted on failed scrape")
	}

	// Trigger timeout failure.
	provider.mu.Lock()
	provider.err = nil
	provider.delay = 250 * time.Millisecond
	provider.mu.Unlock()

	mfsTimeout := mustGather(t, errReg.PrometheusRegistry())
	assertCounter(t, mfsTimeout, "miniacp_metrics_scrape_errors_total", nil, 2)

	// Recover DB: gauges appear again and scrape error counter remains monotonically 2.
	provider.mu.Lock()
	provider.delay = 0
	provider.summary = coordinator.ClusterSummaryView{TotalGPUs: 6, FreeGPUs: 6, ReadyNodes: 2}
	provider.mu.Unlock()

	mfsRecovered := mustGather(t, errReg.PrometheusRegistry())
	assertCounter(t, mfsRecovered, "miniacp_metrics_scrape_errors_total", nil, 2)
	assertGauge(t, mfsRecovered, "miniacp_gpu_slots_total", nil, 6)
	assertGauge(t, mfsRecovered, "miniacp_nodes_by_state", map[string]string{"state": "READY"}, 2)
}

func TestRegistryNilSafety(t *testing.T) {
	t.Parallel()

	var reg *metrics.Registry
	reg.ObserveHTTP("GET", "/healthz", 200, -1*time.Second)
	reg.ObserveScheduleRun(1, -1*time.Second, nil)
	reg.OnReconcile("", -1*time.Second, nil)

	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from nil registry handler, got %d", rec.Code)
	}
}

func mustGather(t *testing.T, reg *prometheus.Registry) map[string]*dto.MetricFamily {
	t.Helper()
	list, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	out := make(map[string]*dto.MetricFamily, len(list))
	for _, mf := range list {
		out[mf.GetName()] = mf
	}
	return out
}

func findMetric(t *testing.T, mfs map[string]*dto.MetricFamily, name string, labels map[string]string) *dto.Metric {
	t.Helper()
	mf, ok := mfs[name]
	if !ok {
		t.Fatalf("metric family %q not found", name)
	}
	for _, m := range mf.GetMetric() {
		if matchLabels(m.GetLabel(), labels) {
			return m
		}
	}
	t.Fatalf("metric %q with labels %v not found", name, labels)
	return nil
}

func matchLabels(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, p := range pairs {
		if val, ok := want[p.GetName()]; !ok || val != p.GetValue() {
			return false
		}
	}
	return true
}

func assertGauge(t *testing.T, mfs map[string]*dto.MetricFamily, name string, labels map[string]string, want float64) {
	t.Helper()
	m := findMetric(t, mfs, name, labels)
	if got := m.GetGauge().GetValue(); got != want {
		t.Fatalf("gauge %s%v = %v, want %v", name, labels, got, want)
	}
}

func assertCounter(t *testing.T, mfs map[string]*dto.MetricFamily, name string, labels map[string]string, want float64) {
	t.Helper()
	m := findMetric(t, mfs, name, labels)
	if got := m.GetCounter().GetValue(); got != want {
		t.Fatalf("counter %s%v = %v, want %v", name, labels, got, want)
	}
}

func assertHistogramCount(t *testing.T, mfs map[string]*dto.MetricFamily, name string, labels map[string]string, want uint64) {
	t.Helper()
	m := findMetric(t, mfs, name, labels)
	if got := m.GetHistogram().GetSampleCount(); got != want {
		t.Fatalf("histogram %s%v sample_count = %d, want %d", name, labels, got, want)
	}
}
