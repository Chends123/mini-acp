package apiserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
)

var probeCandidateMethods = []string{
	http.MethodGet,
	http.MethodHead,
	http.MethodPost,
	http.MethodPut,
	http.MethodPatch,
	http.MethodDelete,
}

func handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, HealthResponse{Status: "ok"})
}

func handleNotFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "NOT_FOUND", "route not found")
}

func newMethodNotAllowedHandler(router chi.Routes, allowCORSOptions bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		routePath := r.URL.RawPath
		if routePath == "" {
			routePath = r.URL.Path
		}

		var (
			allowed        []string
			matchedPattern string
		)
		for _, m := range probeCandidateMethods {
			tctx := chi.NewRouteContext()
			if router.Match(tctx, m, routePath) {
				allowed = append(allowed, m)
				if matchedPattern == "" {
					matchedPattern = tctx.RoutePattern()
				}
			}
		}

		if matchedPattern != "" {
			if rctx := chi.RouteContext(r.Context()); rctx != nil && rctx.RoutePattern() == "" {
				rctx.RoutePatterns = append(rctx.RoutePatterns, matchedPattern)
			}
		}

		if allowCORSOptions && len(allowed) > 0 {
			allowed = append(allowed, http.MethodOptions)
		}
		if len(allowed) > 0 {
			w.Header().Set("Allow", strings.Join(allowed, ", "))
		}

		if allowCORSOptions && r.Method == http.MethodOptions && len(allowed) > 0 {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
	}
}

func (s *server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.coord == nil {
		writeError(w, http.StatusServiceUnavailable, "NOT_READY", "coordinator is not initialized")
		return
	}
	serveReadyz(w, r, s.coord.CheckReadiness, s.opts.ReadinessTimeout)
}

func (s *server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireCoordinator(w) {
		return
	}

	idempKey, err := parseIdempotencyHeader(r)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}

	var req createTaskRequest
	if err := decodeStrictJSON(w, r, s.opts.MaxBodyBytes, createTaskAllowedKeys, &req); err != nil {
		s.writeDomainError(w, err)
		return
	}
	if !req.Name.Set {
		writeError(w, http.StatusBadRequest, "INVALID_INPUT", "name is required")
		return
	}
	if !req.GPUCount.Set {
		writeError(w, http.StatusBadRequest, "INVALID_INPUT", "gpu_count is required")
		return
	}

	rawInput := domain.RawSubmissionInput{
		Name:     req.Name.Value,
		GPUCount: req.GPUCount.Value,
		Flavor:   req.Flavor.Value,
	}
	if req.Priority.Set {
		p := req.Priority.Value
		rawInput.Priority = &p
	}
	if req.RunDurationSec.Set {
		d := req.RunDurationSec.Value
		rawInput.RunDurationSec = &d
	}

	res, err := s.coord.SubmitTask(r.Context(), coordinator.SubmitParams{
		IdempotencyKey: idempKey,
		Input:          rawInput,
	})
	if err != nil {
		s.writeDomainError(w, err)
		return
	}

	status := http.StatusOK
	if res.Created {
		status = http.StatusCreated
	}
	writeJSON(w, status, res.Task)
}

func (s *server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	if !s.requireCoordinator(w) {
		return
	}

	filter, err := parseListTasksQuery(r.URL.RawQuery)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}

	list, err := s.coord.ListTasks(r.Context(), filter)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	if list.Items == nil {
		list.Items = []coordinator.TaskView{}
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireCoordinator(w) {
		return
	}

	rawTaskID, err := pathParam(r, "taskId")
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	taskID, err := domain.ParseTaskID(rawTaskID)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}

	detail, err := s.coord.GetTask(r.Context(), taskID)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *server) handleCompleteTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireCoordinator(w) {
		return
	}

	rawTaskID, err := pathParam(r, "taskId")
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	taskID, err := domain.ParseTaskID(rawTaskID)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}

	task, err := s.coord.CompleteTask(r.Context(), taskID, nil)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *server) handleCancelTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireCoordinator(w) {
		return
	}

	rawTaskID, err := pathParam(r, "taskId")
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	taskID, err := domain.ParseTaskID(rawTaskID)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}

	task, err := s.coord.CancelTask(r.Context(), taskID)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	if !s.requireCoordinator(w) {
		return
	}

	nodes, err := s.coord.ListNodes(r.Context())
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	if nodes == nil {
		nodes = []coordinator.NodeView{}
	}
	writeJSON(w, http.StatusOK, NodeListResponse{Items: nodes})
}

func (s *server) handleGetClusterSummary(w http.ResponseWriter, r *http.Request) {
	if !s.requireCoordinator(w) {
		return
	}

	summary, err := s.coord.GetClusterSummary(r.Context())
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

func (s *server) handleUpdateNodeState(w http.ResponseWriter, r *http.Request) {
	if !s.requireCoordinator(w) {
		return
	}

	rawNodeID, err := pathParam(r, "nodeId")
	if err != nil {
		s.writeDomainError(w, err)
		return
	}

	nodeID, err := domain.ParseNodeID(rawNodeID)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}

	var req updateNodeStateRequest
	if err := decodeStrictJSON(w, r, s.opts.MaxBodyBytes, updateNodeStateAllowedKeys, &req); err != nil {
		s.writeDomainError(w, err)
		return
	}
	if !req.State.Set {
		writeError(w, http.StatusBadRequest, "INVALID_INPUT", "state is required")
		return
	}
	if !req.State.Value.IsValid() {
		writeError(w, http.StatusBadRequest, "INVALID_INPUT", fmt.Sprintf("invalid node state %q", req.State.Value))
		return
	}

	node, err := s.coord.SetNodeAdminState(r.Context(), nodeID, req.State.Value)
	if err != nil {
		s.writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, node)
}

func (s *server) requireCoordinator(w http.ResponseWriter) bool {
	if s.coord == nil {
		writeError(w, http.StatusServiceUnavailable, "NOT_READY", "coordinator is not initialized")
		return false
	}
	return true
}

func pathParam(r *http.Request, key string) (string, error) {
	raw := chi.URLParam(r, key)
	if r.URL.RawPath != "" {
		unescaped, err := url.PathUnescape(raw)
		if err != nil {
			return "", fmt.Errorf("%w: invalid URL-encoded %s", domain.ErrInvalidInput, key)
		}
		return unescaped, nil
	}
	return raw, nil
}

func (s *server) writeDomainError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		writeError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds size limit")
		return
	}
	if errors.Is(err, errUnsupportedMediaType) {
		writeError(w, http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE", err.Error())
		return
	}

	switch {
	case errors.Is(err, domain.ErrInvalidInput):
		writeError(w, http.StatusBadRequest, "INVALID_INPUT", err.Error())
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, domain.ErrIdempotencyMismatch):
		writeError(w, http.StatusConflict, "IDEMPOTENCY_MISMATCH", err.Error())
	case errors.Is(err, domain.ErrStateConflict):
		writeError(w, http.StatusConflict, "STATE_CONFLICT", err.Error())
	case errors.Is(err, domain.ErrInadmissible):
		writeError(w, http.StatusUnprocessableEntity, "INADMISSIBLE", err.Error())
	default:
		s.opts.Logger.Error("unhandled api error", "err", err)
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
	}
}

func parseIdempotencyHeader(r *http.Request) (string, error) {
	vals := r.Header.Values("Idempotency-Key")
	if len(vals) == 0 {
		return "", nil
	}
	if len(vals) > 1 {
		return "", fmt.Errorf("%w: multiple Idempotency-Key headers are not allowed", domain.ErrInvalidInput)
	}
	if vals[0] == "" {
		return "", fmt.Errorf("%w: Idempotency-Key header must not be empty", domain.ErrInvalidInput)
	}
	return domain.ParseIdempotencyKey(vals[0])
}

func parseListTasksQuery(rawQuery string) (coordinator.ListTasksFilter, error) {
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return coordinator.ListTasksFilter{}, fmt.Errorf("%w: malformed query string", domain.ErrInvalidInput)
	}

	filter := coordinator.ListTasksFilter{
		Limit: coordinator.DefaultListLimit,
	}

	if q.Has("status") {
		raw, err := singleQueryParam(q, "status")
		if err != nil {
			return coordinator.ListTasksFilter{}, err
		}
		st := domain.TaskStatus(raw)
		if !st.IsValid() {
			return coordinator.ListTasksFilter{}, fmt.Errorf("%w: invalid status %q", domain.ErrInvalidInput, raw)
		}
		filter.Status = &st
	}

	if q.Has("limit") {
		raw, err := singleQueryParam(q, "limit")
		if err != nil {
			return coordinator.ListTasksFilter{}, err
		}
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > coordinator.MaxListLimit {
			return coordinator.ListTasksFilter{}, fmt.Errorf(
				"%w: limit must be an integer between 1 and %d",
				domain.ErrInvalidInput,
				coordinator.MaxListLimit,
			)
		}
		filter.Limit = v
	}

	if q.Has("offset") {
		raw, err := singleQueryParam(q, "offset")
		if err != nil {
			return coordinator.ListTasksFilter{}, err
		}
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			return coordinator.ListTasksFilter{}, fmt.Errorf("%w: offset must be an integer >= 0", domain.ErrInvalidInput)
		}
		filter.Offset = v
	}

	if q.Has("flavor") {
		raw, err := singleQueryParam(q, "flavor")
		if err != nil {
			return coordinator.ListTasksFilter{}, err
		}
		filter.Flavor = raw
	}

	if q.Has("q") {
		raw, err := singleQueryParam(q, "q")
		if err != nil {
			return coordinator.ListTasksFilter{}, err
		}
		filter.Query = raw
	}

	return filter, nil
}

func singleQueryParam(q url.Values, key string) (string, error) {
	vals := q[key]
	if len(vals) > 1 {
		return "", fmt.Errorf("%w: query parameter %q must not be repeated", domain.ErrInvalidInput, key)
	}
	if len(vals) == 0 {
		return "", nil
	}
	return vals[0], nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", contentTypeJSON)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"code":"INTERNAL_ERROR","message":"failed to encode response"}`))
		return
	}
	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, ErrorResponse{
		Code:    code,
		Message: message,
	})
}
