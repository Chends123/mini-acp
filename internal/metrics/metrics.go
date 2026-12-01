// Package metrics defines Mini-ACP's isolated Prometheus registry, live cluster
// snapshot collector, and process-level HTTP, scheduler, and reconciliation metrics.
package metrics

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

const (
	// DefaultScrapeTimeout bounds live cluster summary queries during Prometheus scrapes.
	DefaultScrapeTimeout = 2 * time.Second

	// UnmatchedRouteLabel is the bounded route label used for requests that do not match a router pattern.
	UnmatchedRouteLabel = "unmatched"

	// OtherHTTPMethodLabel is the bounded method label used for unrecognized HTTP methods.
	OtherHTTPMethodLabel = "OTHER"

	scheduleOutcomePlaced = "placed"
	scheduleOutcomeIdle   = "idle"
	scheduleOutcomeError  = "error"

	reconcileOutcomeSuccess = "success"
	reconcileOutcomeError   = "error"
)

// SummaryProvider supplies aggregated cluster counts on Prometheus scrape.
type SummaryProvider interface {
	GetClusterSummary(ctx context.Context) (coordinator.ClusterSummaryView, error)
}

type registryOptions struct {
	scrapeTimeout time.Duration
	provider      SummaryProvider
	hasProvider   bool
}

// Option customizes a Registry created by NewRegistry.
type Option func(*registryOptions)

// WithScrapeTimeout sets the timeout applied to live cluster summary queries during scrape.
func WithScrapeTimeout(timeout time.Duration) Option {
	return func(o *registryOptions) {
		if timeout > 0 {
			o.scrapeTimeout = timeout
		}
	}
}

// WithSummaryProvider overrides the SummaryProvider queried during scrape.
func WithSummaryProvider(provider SummaryProvider) Option {
	return func(o *registryOptions) {
		o.provider = provider
		o.hasProvider = true
	}
}

// Registry owns an isolated *prometheus.Registry and all Mini-ACP metrics.
// It satisfies k8sbridge.Observer without importing internal/k8sbridge or k8s.io/*.
type Registry struct {
	reg *prometheus.Registry

	httpRequestsTotal *prometheus.CounterVec
	httpDurationSec   *prometheus.HistogramVec

	scheduleRunsTotal       *prometheus.CounterVec
	schedulePlacementsTotal prometheus.Counter
	scheduleDurationSec     prometheus.Histogram

	reconcileTotal       *prometheus.CounterVec
	reconcileErrorsTotal *prometheus.CounterVec
	reconcileDurationSec *prometheus.HistogramVec
}

// NewRegistry creates an isolated Prometheus registry (never touching the global default
// registry) containing operational metrics and a live cluster snapshot collector.
// Passing coord == nil is safe: scrapes continue returning HTTP 200 while incrementing
// miniacp_metrics_scrape_errors_total.
func NewRegistry(coord *coordinator.Coordinator, opts ...Option) *Registry {
	cfg := registryOptions{
		scrapeTimeout: DefaultScrapeTimeout,
	}
	if coord != nil {
		cfg.provider = coord
		cfg.hasProvider = true
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	reg := prometheus.NewRegistry()

	r := &Registry{
		reg: reg,
		httpRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "miniacp_http_requests_total",
			Help: "Total HTTP requests handled by Mini-ACP, labeled by method, Chi route pattern, and status code.",
		}, []string{"method", "route", "status"}),
		httpDurationSec: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "miniacp_http_request_duration_seconds",
			Help:    "HTTP request handling latency in seconds, labeled by method and Chi route pattern.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),
		scheduleRunsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "miniacp_schedule_runs_total",
			Help: "Total scheduler ticks by outcome (placed, idle, error).",
		}, []string{"outcome"}),
		schedulePlacementsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "miniacp_schedule_placements_total",
			Help: "Total tasks transitioned from QUEUED to RUNNING by the scheduler.",
		}),
		scheduleDurationSec: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "miniacp_schedule_duration_seconds",
			Help:    "Latency in seconds of each RunScheduleOnce tick.",
			Buckets: prometheus.DefBuckets,
		}),
		reconcileTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "miniacp_reconcile_total",
			Help: "Total Kubernetes bridge reconciliation executions by component and outcome.",
		}, []string{"component", "outcome"}),
		reconcileErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "miniacp_reconcile_errors_total",
			Help: "Total failed Kubernetes bridge reconciliation executions by component.",
		}, []string{"component"}),
		reconcileDurationSec: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "miniacp_reconcile_duration_seconds",
			Help:    "Latency in seconds of Kubernetes bridge reconciliation executions by component.",
			Buckets: prometheus.DefBuckets,
		}, []string{"component"}),
	}

	// Pre-initialize bounded schedule outcome series so zero values are visible at startup.
	r.scheduleRunsTotal.WithLabelValues(scheduleOutcomePlaced)
	r.scheduleRunsTotal.WithLabelValues(scheduleOutcomeIdle)
	r.scheduleRunsTotal.WithLabelValues(scheduleOutcomeError)

	var provider SummaryProvider
	if cfg.hasProvider {
		provider = cfg.provider
	}

	reg.MustRegister(
		newClusterSnapshotCollector(provider, cfg.scrapeTimeout),
		r.httpRequestsTotal,
		r.httpDurationSec,
		r.scheduleRunsTotal,
		r.schedulePlacementsTotal,
		r.scheduleDurationSec,
		r.reconcileTotal,
		r.reconcileErrorsTotal,
		r.reconcileDurationSec,
	)

	return r
}

// Handler returns an http.Handler serving Prometheus exposition format for this isolated registry.
func (r *Registry) Handler() http.Handler {
	if r == nil {
		return promhttp.HandlerFor(prometheus.NewRegistry(), promhttp.HandlerOpts{})
	}
	return promhttp.HandlerFor(r.reg, promhttp.HandlerOpts{})
}

// PrometheusRegistry returns the underlying isolated *prometheus.Registry.
func (r *Registry) PrometheusRegistry() *prometheus.Registry {
	if r == nil {
		return nil
	}
	return r.reg
}

// ObserveHTTP records HTTP request count and duration using bounded HTTP method and Chi route labels.
func (r *Registry) ObserveHTTP(method, routePattern string, statusCode int, duration time.Duration) {
	if r == nil {
		return
	}
	method = normalizeHTTPMethod(method)
	route := normalizeRoutePattern(routePattern)
	status := strconv.Itoa(statusCode)

	r.httpRequestsTotal.WithLabelValues(method, route, status).Inc()
	r.httpDurationSec.WithLabelValues(method, route).Observe(nonNegSeconds(duration))
}

// ObserveScheduleRun records metrics for one RunScheduleOnce execution.
func (r *Registry) ObserveScheduleRun(placements int, duration time.Duration, err error) {
	if r == nil {
		return
	}
	r.scheduleDurationSec.Observe(nonNegSeconds(duration))
	switch {
	case err != nil:
		r.scheduleRunsTotal.WithLabelValues(scheduleOutcomeError).Inc()
	case placements > 0:
		r.scheduleRunsTotal.WithLabelValues(scheduleOutcomePlaced).Inc()
		r.schedulePlacementsTotal.Add(float64(placements))
	default:
		r.scheduleRunsTotal.WithLabelValues(scheduleOutcomeIdle).Inc()
	}
}

// OnReconcile records reconciliation metrics and implements k8sbridge.Observer.
func (r *Registry) OnReconcile(component string, duration time.Duration, err error) {
	if r == nil {
		return
	}
	comp := normalizeLabel(component, "unknown")
	errCounter := r.reconcileErrorsTotal.WithLabelValues(comp)
	outcome := reconcileOutcomeSuccess
	if err != nil {
		outcome = reconcileOutcomeError
		errCounter.Inc()
	}
	r.reconcileTotal.WithLabelValues(comp, outcome).Inc()
	r.reconcileDurationSec.WithLabelValues(comp).Observe(nonNegSeconds(duration))
}

type clusterSnapshotCollector struct {
	provider SummaryProvider
	timeout  time.Duration

	scrapeErrors atomic.Uint64

	gpuTotalDesc      *prometheus.Desc
	gpuAllocatedDesc  *prometheus.Desc
	gpuFreeDesc       *prometheus.Desc
	nodesByStateDesc  *prometheus.Desc
	tasksByStatusDesc *prometheus.Desc
	scrapeErrorsDesc  *prometheus.Desc
}

func newClusterSnapshotCollector(provider SummaryProvider, timeout time.Duration) *clusterSnapshotCollector {
	return &clusterSnapshotCollector{
		provider: provider,
		timeout:  timeout,
		gpuTotalDesc: prometheus.NewDesc(
			"miniacp_gpu_slots_total",
			"Total managed GPU slots across all known cluster nodes.",
			nil, nil,
		),
		gpuAllocatedDesc: prometheus.NewDesc(
			"miniacp_gpu_slots_allocated",
			"Currently allocated GPU slots across all cluster nodes.",
			nil, nil,
		),
		gpuFreeDesc: prometheus.NewDesc(
			"miniacp_gpu_slots_free",
			"Currently free GPU slots across all cluster nodes.",
			nil, nil,
		),
		nodesByStateDesc: prometheus.NewDesc(
			"miniacp_nodes_by_state",
			"Current number of managed GPU nodes grouped by effective state.",
			[]string{"state"}, nil,
		),
		tasksByStatusDesc: prometheus.NewDesc(
			"miniacp_tasks_by_status",
			"Current number of tasks grouped by lifecycle status.",
			[]string{"status"}, nil,
		),
		scrapeErrorsDesc: prometheus.NewDesc(
			"miniacp_metrics_scrape_errors_total",
			"Total live cluster snapshot errors encountered while scraping /metrics.",
			nil, nil,
		),
	}
}

func (c *clusterSnapshotCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.gpuTotalDesc
	ch <- c.gpuAllocatedDesc
	ch <- c.gpuFreeDesc
	ch <- c.nodesByStateDesc
	ch <- c.tasksByStatusDesc
	ch <- c.scrapeErrorsDesc
}

func (c *clusterSnapshotCollector) Collect(ch chan<- prometheus.Metric) {
	if c.provider == nil {
		totalErrs := c.scrapeErrors.Add(1)
		ch <- prometheus.MustNewConstMetric(c.scrapeErrorsDesc, prometheus.CounterValue, float64(totalErrs))
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	summary, err := c.provider.GetClusterSummary(ctx)
	if err != nil {
		totalErrs := c.scrapeErrors.Add(1)
		ch <- prometheus.MustNewConstMetric(c.scrapeErrorsDesc, prometheus.CounterValue, float64(totalErrs))
		return
	}

	ch <- prometheus.MustNewConstMetric(c.gpuTotalDesc, prometheus.GaugeValue, float64(summary.TotalGPUs))
	ch <- prometheus.MustNewConstMetric(c.gpuAllocatedDesc, prometheus.GaugeValue, float64(summary.AllocatedGPUs))
	ch <- prometheus.MustNewConstMetric(c.gpuFreeDesc, prometheus.GaugeValue, float64(summary.FreeGPUs))

	ch <- prometheus.MustNewConstMetric(c.nodesByStateDesc, prometheus.GaugeValue, float64(summary.ReadyNodes), string(domain.NodeReady))
	ch <- prometheus.MustNewConstMetric(c.nodesByStateDesc, prometheus.GaugeValue, float64(summary.CordonedNodes), string(domain.NodeCordoned))
	ch <- prometheus.MustNewConstMetric(c.nodesByStateDesc, prometheus.GaugeValue, float64(summary.DownNodes), string(domain.NodeDown))

	ch <- prometheus.MustNewConstMetric(c.tasksByStatusDesc, prometheus.GaugeValue, float64(summary.QueuedTasks), string(domain.TaskQueued))
	ch <- prometheus.MustNewConstMetric(c.tasksByStatusDesc, prometheus.GaugeValue, float64(summary.RunningTasks), string(domain.TaskRunning))
	ch <- prometheus.MustNewConstMetric(c.tasksByStatusDesc, prometheus.GaugeValue, float64(summary.CompletedTasks), string(domain.TaskCompleted))
	ch <- prometheus.MustNewConstMetric(c.tasksByStatusDesc, prometheus.GaugeValue, float64(summary.CanceledTasks), string(domain.TaskCanceled))
	ch <- prometheus.MustNewConstMetric(c.tasksByStatusDesc, prometheus.GaugeValue, float64(summary.FailedTasks), string(domain.TaskFailed))

	ch <- prometheus.MustNewConstMetric(c.scrapeErrorsDesc, prometheus.CounterValue, float64(c.scrapeErrors.Load()))
}

func normalizeHTTPMethod(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case http.MethodGet:
		return http.MethodGet
	case http.MethodHead:
		return http.MethodHead
	case http.MethodPost:
		return http.MethodPost
	case http.MethodPut:
		return http.MethodPut
	case http.MethodPatch:
		return http.MethodPatch
	case http.MethodDelete:
		return http.MethodDelete
	case http.MethodOptions:
		return http.MethodOptions
	default:
		return OtherHTTPMethodLabel
	}
}

func normalizeRoutePattern(pattern string) string {
	trimmed := strings.TrimSpace(pattern)
	if trimmed == "" {
		return UnmatchedRouteLabel
	}
	return trimmed
}

func normalizeLabel(raw, fallback string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	return trimmed
}

func nonNegSeconds(d time.Duration) float64 {
	if d < 0 {
		return 0
	}
	return d.Seconds()
}
