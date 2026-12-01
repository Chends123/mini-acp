// Package apiserver provides Mini-ACP's stateless HTTP REST API and probe handlers.
// It communicates exclusively with internal/coordinator and internal/metrics, with
// zero imports of Kubernetes client-go or internal/k8sbridge.
package apiserver

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/metrics"
)

const (
	// DefaultMaxBodyBytes bounds JSON request payload sizes (64 KiB).
	DefaultMaxBodyBytes int64 = 64 << 10
	// DefaultReadinessTimeout bounds /readyz dependency checks.
	DefaultReadinessTimeout = 2 * time.Second
	// DefaultAllowedOrigin is the default Access-Control-Allow-Origin header value.
	DefaultAllowedOrigin = "*"

	contentTypeJSON = "application/json; charset=utf-8"
)

// Options configures optional HTTP server middleware and request limits.
type Options struct {
	AllowedOrigin    string
	ReadinessTimeout time.Duration
	MaxBodyBytes     int64
	Logger           *slog.Logger
}

// ErrorResponse matches the OpenAPI ErrorResponse schema.
type ErrorResponse struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

// HealthResponse matches the OpenAPI HealthResponse schema.
type HealthResponse struct {
	Status string `json:"status"`
}

// NodeListResponse matches the OpenAPI NodeListResponse schema.
type NodeListResponse struct {
	Items []coordinator.NodeView `json:"items"`
}

type server struct {
	coord *coordinator.Coordinator
	reg   *metrics.Registry
	opts  Options
}

// NewHandler constructs the full Mini-ACP REST API, probe, and Prometheus metrics handler.
func NewHandler(coord *coordinator.Coordinator, reg *metrics.Registry, opts Options) http.Handler {
	normOpts := normalizeOptions(opts)
	if reg == nil {
		reg = metrics.NewRegistry(coord)
	}

	s := &server{
		coord: coord,
		reg:   reg,
		opts:  normOpts,
	}

	r := chi.NewRouter()
	r.Use(metricsMiddleware(reg))
	r.Use(recoverMiddleware(normOpts.Logger))
	r.Use(corsMiddleware(normOpts.AllowedOrigin))

	r.NotFound(handleNotFound)
	r.MethodNotAllowed(newMethodNotAllowedHandler(r, true))

	r.Get("/healthz", handleHealthz)
	r.Get("/readyz", s.handleReadyz)
	r.Method(http.MethodGet, "/metrics", reg.Handler())

	r.Post("/api/v1/tasks", s.handleCreateTask)
	r.Get("/api/v1/tasks", s.handleListTasks)
	r.Get("/api/v1/tasks/{taskId}", s.handleGetTask)
	r.Post("/api/v1/tasks/{taskId}/complete", s.handleCompleteTask)
	r.Post("/api/v1/tasks/{taskId}/cancel", s.handleCancelTask)
	r.Get("/api/v1/nodes", s.handleListNodes)
	r.Get("/api/v1/cluster/summary", s.handleGetClusterSummary)
	r.Patch("/api/v1/admin/nodes/{nodeId}/state", s.handleUpdateNodeState)

	return r
}

// NewProbeHandler constructs a lightweight HTTP handler exposing only /healthz,
// /readyz, and /metrics for non-API worker processes (scheduler and controller-manager).
func NewProbeHandler(readiness func(context.Context) error, reg *metrics.Registry) http.Handler {
	if reg == nil {
		reg = metrics.NewRegistry(nil)
	}
	logger := slog.Default()

	r := chi.NewRouter()
	r.Use(recoverMiddleware(logger))

	r.NotFound(handleNotFound)
	r.MethodNotAllowed(newMethodNotAllowedHandler(r, false))

	r.Get("/healthz", handleHealthz)
	r.Get("/readyz", func(w http.ResponseWriter, req *http.Request) {
		serveReadyz(w, req, readiness, DefaultReadinessTimeout)
	})
	r.Method(http.MethodGet, "/metrics", reg.Handler())

	return r
}

func normalizeOptions(opts Options) Options {
	if strings.TrimSpace(opts.AllowedOrigin) == "" {
		opts.AllowedOrigin = DefaultAllowedOrigin
	}
	if opts.ReadinessTimeout <= 0 {
		opts.ReadinessTimeout = DefaultReadinessTimeout
	}
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return opts
}

func serveReadyz(
	w http.ResponseWriter,
	r *http.Request,
	readiness func(context.Context) error,
	timeout time.Duration,
) {
	if readiness == nil {
		writeError(w, http.StatusServiceUnavailable, "NOT_READY", "readiness check is not configured")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	if err := readiness(ctx); err != nil {
		msg := err.Error()
		if errors.Is(err, context.DeadlineExceeded) {
			msg = "readiness check timed out"
		}
		writeError(w, http.StatusServiceUnavailable, "NOT_READY", msg)
		return
	}
	writeJSON(w, http.StatusOK, HealthResponse{Status: "ready"})
}
