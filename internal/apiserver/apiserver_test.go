package apiserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Chends123/mini-acp/internal/apiserver"
	"github.com/Chends123/mini-acp/internal/coordinator"
	"github.com/Chends123/mini-acp/internal/domain"
	"github.com/Chends123/mini-acp/internal/metrics"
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

func TestNoKubernetesImports(t *testing.T) {
	t.Parallel()

	for _, pkg := range []string{
		"github.com/Chends123/mini-acp/internal/apiserver",
		"github.com/Chends123/mini-acp/internal/metrics",
	} {
		//nolint:gosec // pkg comes from the fixed internal package list above.
		cmd := exec.Command("go", "list", "-f", "{{range .Deps}}{{.}}\n{{end}}", pkg)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list deps for %s: %v (%s)", pkg, err, strings.TrimSpace(string(out)))
		}
		for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			dep = strings.TrimSpace(dep)
			if strings.HasPrefix(dep, "k8s.io/") || strings.Contains(dep, "/internal/k8sbridge") {
				t.Fatalf("package %s violates import isolation by depending on %q", pkg, dep)
			}
		}
	}
}

func TestCreateTaskValidationAndIdempotency(t *testing.T) {
	coord, _ := setupCluster(t)
	reg := metrics.NewRegistry(coord)
	ts := httptest.NewServer(apiserver.NewHandler(coord, reg, apiserver.Options{}))
	defer ts.Close()

	// 1. Valid task creation -> 201 with OpenAPI defaults.
	res := doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks", `{"name":"train-1","gpu_count":2}`, map[string]string{
		"Idempotency-Key": "idem-create-1",
	})
	assertStatus(t, res, http.StatusCreated)
	assertJSONContentType(t, res)

	var created coordinator.TaskView
	mustUnmarshal(t, res.body, &created)
	if created.Name != "train-1" || created.GPUCount != 2 || created.Priority != domain.PriorityNormal || created.RunDurationSec != 30 {
		t.Fatalf("unexpected created task defaults: %+v", created)
	}
	if created.Status != domain.TaskQueued {
		t.Fatalf("expected QUEUED status, got %s", created.Status)
	}

	// 2. Identical replay -> 200 OK with same task_id.
	res = doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks", `{"name":"train-1","gpu_count":2,"priority":1,"run_duration_sec":30}`, map[string]string{
		"Idempotency-Key": "idem-create-1",
	})
	assertStatus(t, res, http.StatusOK)
	var replayed coordinator.TaskView
	mustUnmarshal(t, res.body, &replayed)
	if replayed.TaskID != created.TaskID {
		t.Fatalf("replay task_id mismatch: got %s, want %s", replayed.TaskID, created.TaskID)
	}

	// 3. Mutated payload with same Idempotency-Key -> 409 Conflict.
	res = doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks", `{"name":"train-1","gpu_count":4}`, map[string]string{
		"Idempotency-Key": "idem-create-1",
	})
	assertErrorResponse(t, res, http.StatusConflict, "IDEMPOTENCY_MISMATCH")

	// 4. Explicit priority: 0 (Low) must not be defaulted to Normal.
	res = doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks", `{"name":"low-prio","gpu_count":1,"priority":0,"run_duration_sec":15}`, nil)
	assertStatus(t, res, http.StatusCreated)
	var lowPrio coordinator.TaskView
	mustUnmarshal(t, res.body, &lowPrio)
	if lowPrio.Priority != domain.PriorityLow || lowPrio.RunDurationSec != 15 {
		t.Fatalf("expected priority=0 and run_duration_sec=15, got %+v", lowPrio)
	}

	// 5. Strict 400 validation cases.
	badPayloads := []struct {
		name string
		body string
	}{
		{"empty body", ``},
		{"top-level null", `null`},
		{"missing name", `{"gpu_count":1}`},
		{"missing gpu_count", `{"name":"x"}`},
		{"unknown field", `{"name":"x","gpu_count":1,"unknown_field":true}`},
		{"trailing garbage", `{"name":"x","gpu_count":1} garbage`},
		{"two json objects", `{"name":"x","gpu_count":1}{"name":"y","gpu_count":1}`},
		{"null name", `{"name":null,"gpu_count":1}`},
		{"null gpu_count", `{"name":"x","gpu_count":null}`},
		{"null flavor", `{"name":"x","gpu_count":1,"flavor":null}`},
		{"null priority", `{"name":"x","gpu_count":1,"priority":null}`},
		{"null run_duration_sec", `{"name":"x","gpu_count":1,"run_duration_sec":null}`},
		{"zero gpu_count", `{"name":"x","gpu_count":0}`},
		{"negative gpu_count", `{"name":"x","gpu_count":-1}`},
		{"float gpu_count", `{"name":"x","gpu_count":1.5}`},
		{"invalid priority", `{"name":"x","gpu_count":1,"priority":3}`},
		{"invalid run_duration_sec", `{"name":"x","gpu_count":1,"run_duration_sec":0}`},
		{"whitespace name", `{"name":"   ","gpu_count":1}`},
		{"uppercase keys", `{"NAME":"x","GPU_COUNT":1}`},
		{"mixedcase optional key", `{"name":"x","gpu_count":1,"PRIORITY":2}`},
		{"duplicate key", `{"name":"first","name":"second","gpu_count":1}`},
		{"duplicate null then valid key", `{"name":"x","gpu_count":1,"priority":null,"priority":2}`},
	}
	for _, tc := range badPayloads {
		t.Run("bad_payload_"+tc.name, func(t *testing.T) {
			r := doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks", tc.body, map[string]string{
				"Content-Type": "application/json",
			})
			assertErrorResponse(t, r, http.StatusBadRequest, "INVALID_INPUT")
		})
	}

	// 5b. Unsupported or missing Content-Type -> 415 UNSUPPORTED_MEDIA_TYPE.
	for _, tc := range []struct {
		name    string
		headers map[string]string
	}{
		{"missing_content_type", nil},
		{"text_plain", map[string]string{"Content-Type": "text/plain"}},
		{"form_urlencoded", map[string]string{"Content-Type": "application/x-www-form-urlencoded"}},
	} {
		t.Run("bad_media_type_"+tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/tasks", strings.NewReader(`{"name":"x","gpu_count":1}`))
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rawResp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatalf("do request: %v", err)
			}
			defer func() { _ = rawResp.Body.Close() }()
			r := captureResponse(t, rawResp)
			assertErrorResponse(t, r, http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE")
		})
	}

	// 6. Invalid Idempotency-Key headers -> 400 (whitespace, empty, >128 chars, duplicate headers).
	for _, tc := range []struct {
		name   string
		values []string
	}{
		{"whitespace_only", []string{"   "}},
		{"empty_header", []string{""}},
		{"too_long", []string{strings.Repeat("a", 129)}},
		{"duplicate_headers", []string{"k1", "k2"}},
	} {
		t.Run("bad_idemp_"+tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/tasks", strings.NewReader(`{"name":"x","gpu_count":1}`))
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			for _, v := range tc.values {
				req.Header.Add("Idempotency-Key", v)
			}
			rawResp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatalf("do request: %v", err)
			}
			defer func() { _ = rawResp.Body.Close() }()
			r := captureResponse(t, rawResp)
			assertErrorResponse(t, r, http.StatusBadRequest, "INVALID_INPUT")
		})
	}

	// 7. Oversized body (> 64 KiB) -> 413 Payload Too Large with Connection: close.
	bigBody := `{"name":"` + strings.Repeat("a", 70*1024) + `","gpu_count":1}`
	bigReq, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/tasks", strings.NewReader(bigBody))
	if err != nil {
		t.Fatalf("new big request: %v", err)
	}
	bigReq.Header.Set("Content-Type", "application/json")
	bigRawResp, err := ts.Client().Do(bigReq)
	if err != nil {
		t.Fatalf("do big request: %v", err)
	}
	defer func() { _ = bigRawResp.Body.Close() }()
	res = captureResponse(t, bigRawResp)
	assertErrorResponse(t, res, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE")
	if !bigRawResp.Close && !strings.EqualFold(res.header.Get("Connection"), "close") {
		t.Fatalf("expected HTTP/1.1 server to signal Connection: close on 413, got Close=%v Connection=%q", bigRawResp.Close, res.header.Get("Connection"))
	}

	// 8. Inadmissible GPU count (8 > max single node 4) -> 422.
	res = doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks", `{"name":"too-big","gpu_count":8}`, nil)
	assertErrorResponse(t, res, http.StatusUnprocessableEntity, "INADMISSIBLE")
}

func TestListTasksQueryValidationAndFiltering(t *testing.T) {
	coord, _ := setupCluster(t)
	ts := httptest.NewServer(apiserver.NewHandler(coord, metrics.NewRegistry(coord), apiserver.Options{}))
	defer ts.Close()

	// Create tasks with distinct flavors and names (including spaces inside names).
	for _, payload := range []string{
		`{"name":"alpha job","gpu_count":1,"flavor":"gpu-4x"}`,
		`{"name":"beta   job","gpu_count":1,"flavor":"gpu-2x"}`,
		`{"name":"gamma","gpu_count":1,"flavor":"gpu-4x"}`,
	} {
		res := doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks", payload, nil)
		assertStatus(t, res, http.StatusCreated)
	}

	// Filter by flavor + pagination.
	res := doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/tasks?flavor=gpu-4x&limit=1&offset=0", "", nil)
	assertStatus(t, res, http.StatusOK)
	var page coordinator.TaskListView
	mustUnmarshal(t, res.body, &page)
	if page.Total != 2 || len(page.Items) != 1 {
		t.Fatalf("expected total=2, len(items)=1, got total=%d len=%d", page.Total, len(page.Items))
	}

	// Literal substring q with whitespace must NOT be trimmed.
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/tasks?q=BETA+++", "", nil)
	assertStatus(t, res, http.StatusOK)
	var qRes coordinator.TaskListView
	mustUnmarshal(t, res.body, &qRes)
	if qRes.Total != 1 || qRes.Items[0].Name != "beta   job" {
		t.Fatalf("expected literal case-insensitive substring match for 'BETA   ', got %+v", qRes)
	}

	// Invalid query parameters -> 400.
	badQueries := []string{
		"?status=",
		"?status=BOGUS",
		"?limit=0",
		"?limit=-5",
		"?limit=201",
		"?limit=abc",
		"?limit=",
		"?offset=-1",
		"?offset=abc",
		"?limit=10&limit=20",
		"?status=QUEUED&status=RUNNING",
		"?q=%ZZ",
	}
	for _, q := range badQueries {
		t.Run("bad_query_"+q, func(t *testing.T) {
			r := doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/tasks"+q, "", nil)
			assertErrorResponse(t, r, http.StatusBadRequest, "INVALID_INPUT")
		})
	}
}

func TestTaskLifecycleAndNodeAdminEndpoints(t *testing.T) {
	coord, _ := setupCluster(t)
	ts := httptest.NewServer(apiserver.NewHandler(coord, metrics.NewRegistry(coord), apiserver.Options{}))
	defer ts.Close()

	// Invalid UUID -> 400; missing UUID -> 404.
	missingID := domain.NewTaskID().String()
	for _, tc := range []struct {
		method string
		path   string
		status int
		code   string
	}{
		{http.MethodGet, "/api/v1/tasks/not-a-uuid", http.StatusBadRequest, "INVALID_INPUT"},
		{http.MethodGet, "/api/v1/tasks/" + missingID, http.StatusNotFound, "NOT_FOUND"},
		{http.MethodPost, "/api/v1/tasks/not-a-uuid/complete", http.StatusBadRequest, "INVALID_INPUT"},
		{http.MethodPost, "/api/v1/tasks/" + missingID + "/complete", http.StatusNotFound, "NOT_FOUND"},
		{http.MethodPost, "/api/v1/tasks/not-a-uuid/cancel", http.StatusBadRequest, "INVALID_INPUT"},
		{http.MethodPost, "/api/v1/tasks/" + missingID + "/cancel", http.StatusNotFound, "NOT_FOUND"},
	} {
		r := doRequest(t, ts.Client(), tc.method, ts.URL+tc.path, "", nil)
		assertErrorResponse(t, r, tc.status, tc.code)
	}

	// Create a task and verify 409 when trying to complete while QUEUED.
	res := doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks", `{"name":"lifecycle","gpu_count":2}`, nil)
	assertStatus(t, res, http.StatusCreated)
	var task coordinator.TaskView
	mustUnmarshal(t, res.body, &task)

	res = doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks/"+task.TaskID.String()+"/complete", "", nil)
	assertErrorResponse(t, res, http.StatusConflict, "STATE_CONFLICT")

	// Schedule task -> RUNNING -> GET detail shows attempt -> complete -> 200 -> cancel -> 409.
	if placed, err := coord.RunScheduleOnce(context.Background()); err != nil || placed != 1 {
		t.Fatalf("RunScheduleOnce: placed=%d err=%v", placed, err)
	}

	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/tasks/"+task.TaskID.String(), "", nil)
	assertStatus(t, res, http.StatusOK)
	var detail coordinator.TaskDetailView
	mustUnmarshal(t, res.body, &detail)
	if detail.Status != domain.TaskRunning || len(detail.Attempts) != 1 {
		t.Fatalf("expected RUNNING detail with 1 attempt, got %+v", detail)
	}

	// Percent-encoded taskId (%2D for '-') must unescape cleanly on GET, /complete, and /cancel.
	encodedID := strings.Replace(task.TaskID.String(), "-", "%2D", 1)
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/tasks/"+encodedID, "", nil)
	assertStatus(t, res, http.StatusOK)

	res = doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks/"+encodedID+"/complete", "", nil)
	assertStatus(t, res, http.StatusOK)
	mustUnmarshal(t, res.body, &task)
	if task.Status != domain.TaskCompleted {
		t.Fatalf("expected COMPLETED, got %s", task.Status)
	}

	res = doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/api/v1/tasks/"+encodedID+"/cancel", "", nil)
	assertErrorResponse(t, res, http.StatusConflict, "STATE_CONFLICT")

	// GET /api/v1/nodes and /api/v1/cluster/summary.
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/nodes", "", nil)
	assertStatus(t, res, http.StatusOK)
	var nodeList apiserver.NodeListResponse
	mustUnmarshal(t, res.body, &nodeList)
	if len(nodeList.Items) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(nodeList.Items))
	}

	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/cluster/summary", "", nil)
	assertStatus(t, res, http.StatusOK)
	var summary coordinator.ClusterSummaryView
	mustUnmarshal(t, res.body, &summary)
	if summary.TotalNodes != 2 || summary.TotalGPUs != 6 || summary.CompletedTasks != 1 {
		t.Fatalf("unexpected cluster summary: %+v", summary)
	}

	// PATCH /api/v1/admin/nodes/{nodeId}/state: valid CORDONED/READY + error cases.
	res = doRequest(t, ts.Client(), http.MethodPatch, ts.URL+"/api/v1/admin/nodes/node-a/state", `{"state":"CORDONED"}`, nil)
	assertStatus(t, res, http.StatusOK)
	var updatedNode coordinator.NodeView
	mustUnmarshal(t, res.body, &updatedNode)
	if updatedNode.State != domain.NodeCordoned || updatedNode.AdminState == nil || *updatedNode.AdminState != domain.NodeCordoned {
		t.Fatalf("expected CORDONED node, got %+v", updatedNode)
	}

	res = doRequest(t, ts.Client(), http.MethodPatch, ts.URL+"/api/v1/admin/nodes/node-a/state", `{"state":"READY"}`, nil)
	assertStatus(t, res, http.StatusOK)
	mustUnmarshal(t, res.body, &updatedNode)
	if updatedNode.State != domain.NodeReady || updatedNode.AdminState != nil {
		t.Fatalf("expected READY node with nil admin_state, got %+v", updatedNode)
	}

	for _, tc := range []struct {
		name   string
		nodeID string
		body   string
		status int
		code   string
	}{
		{"null state", "node-a", `{"state":null}`, http.StatusBadRequest, "INVALID_INPUT"},
		{"missing state", "node-a", `{}`, http.StatusBadRequest, "INVALID_INPUT"},
		{"invalid state", "node-a", `{"state":"INVALID"}`, http.StatusBadRequest, "INVALID_INPUT"},
		{"unknown field", "node-a", `{"state":"DOWN","extra":1}`, http.StatusBadRequest, "INVALID_INPUT"},
		{"uppercase state key", "node-a", `{"STATE":"DOWN"}`, http.StatusBadRequest, "INVALID_INPUT"},
		{"duplicate state key", "node-a", `{"state":"READY","state":"DOWN"}`, http.StatusBadRequest, "INVALID_INPUT"},
		{"whitespace nodeId", "%20%20", `{"state":"DOWN"}`, http.StatusBadRequest, "INVALID_INPUT"},
		{"missing node", "node-missing", `{"state":"DOWN"}`, http.StatusNotFound, "NOT_FOUND"},
	} {
		t.Run("patch_node_"+tc.name, func(t *testing.T) {
			r := doRequest(t, ts.Client(), http.MethodPatch, ts.URL+"/api/v1/admin/nodes/"+tc.nodeID+"/state", tc.body, nil)
			assertErrorResponse(t, r, tc.status, tc.code)
		})
	}
}

func TestProbesCORSBoundedMetricsAndOutageIsolation(t *testing.T) {
	coord, pool := setupCluster(t)
	reg := metrics.NewRegistry(coord, metrics.WithScrapeTimeout(300*time.Millisecond))
	ts := httptest.NewServer(apiserver.NewHandler(coord, reg, apiserver.Options{
		ReadinessTimeout: 300 * time.Millisecond,
	}))
	defer ts.Close()

	// CORS preflight OPTIONS on registered route -> 204 with Allow + CORS headers and matched route label.
	res := doRequest(t, ts.Client(), http.MethodOptions, ts.URL+"/api/v1/tasks", "", nil)
	assertStatus(t, res, http.StatusNoContent)
	if got := res.header.Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("expected Access-Control-Allow-Origin *, got %q", got)
	}
	if got := res.header.Get("Access-Control-Allow-Methods"); !strings.Contains(got, "PATCH") {
		t.Fatalf("expected PATCH in Access-Control-Allow-Methods, got %q", got)
	}
	if got := res.header.Get("Access-Control-Allow-Headers"); !strings.Contains(got, "Idempotency-Key") {
		t.Fatalf("expected Idempotency-Key in Access-Control-Allow-Headers, got %q", got)
	}
	if got := res.header.Get("Allow"); got != "GET, POST, OPTIONS" {
		t.Fatalf("expected Allow header 'GET, POST, OPTIONS', got %q", got)
	}

	// OPTIONS on nonexistent path -> 404 NOT_FOUND; disallowed methods -> 405 with Allow and bounded method label.
	res = doRequest(t, ts.Client(), http.MethodOptions, ts.URL+"/does/not/exist", "", nil)
	assertErrorResponse(t, res, http.StatusNotFound, "NOT_FOUND")

	res = doRequest(t, ts.Client(), http.MethodDelete, ts.URL+"/api/v1/tasks/"+domain.NewTaskID().String(), "", nil)
	assertErrorResponse(t, res, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
	if got := res.header.Get("Allow"); got != "GET, OPTIONS" {
		t.Fatalf("expected Allow header 'GET, OPTIONS' on 405, got %q", got)
	}

	res = doRequest(t, ts.Client(), "PROPFIND", ts.URL+"/healthz", "", nil)
	assertErrorResponse(t, res, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")

	// Healthy probes.
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/healthz", "", nil)
	assertStatus(t, res, http.StatusOK)
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/readyz", "", nil)
	assertStatus(t, res, http.StatusOK)

	// Hit /api/v1/tasks/{taskId} with two distinct UUIDs and an unmatched path to verify bounded Prometheus labels.
	id1 := domain.NewTaskID().String()
	id2 := domain.NewTaskID().String()
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/tasks/"+id1, "", nil)
	assertStatus(t, res, http.StatusNotFound)
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/tasks/"+id2, "", nil)
	assertStatus(t, res, http.StatusNotFound)
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/unknown/"+id1, "", nil)
	assertStatus(t, res, http.StatusNotFound)

	// Scrape /metrics while DB is healthy -> live gauges + bounded Chi route pattern.
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/metrics", "", nil)
	assertStatus(t, res, http.StatusOK)
	metricsText := string(res.body)

	for _, want := range []string{
		"miniacp_gpu_slots_total 6",
		"miniacp_gpu_slots_allocated 0",
		"miniacp_gpu_slots_free 6",
		`miniacp_nodes_by_state{state="READY"} 2`,
		`miniacp_http_requests_total{method="GET",route="/api/v1/tasks/{taskId}",status="404"} 2`,
		`miniacp_http_requests_total{method="GET",route="unmatched",status="404"} 1`,
		`miniacp_http_requests_total{method="OPTIONS",route="/api/v1/tasks",status="204"} 1`,
		`miniacp_http_requests_total{method="DELETE",route="/api/v1/tasks/{taskId}",status="405"} 1`,
		`miniacp_http_requests_total{method="OTHER",route="/healthz",status="405"} 1`,
		"miniacp_metrics_scrape_errors_total 0",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("expected /metrics to contain %q, got:\n%s", want, metricsText)
		}
	}
	if strings.Contains(metricsText, id1) || strings.Contains(metricsText, id2) {
		t.Fatalf("metrics output leaked raw UUID path into Prometheus labels:\n%s", metricsText)
	}

	// Simulate PostgreSQL outage by closing the pool:
	// - /healthz MUST still return 200 (never touches PostgreSQL!)
	// - /readyz MUST return 503 NOT_READY
	// - /metrics MUST still return 200 and increment miniacp_metrics_scrape_errors_total
	pool.Close()

	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/healthz", "", nil)
	assertStatus(t, res, http.StatusOK)
	if !strings.Contains(string(res.body), `"status":"ok"`) {
		t.Fatalf("expected ok liveness body, got %s", string(res.body))
	}

	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/readyz", "", nil)
	assertErrorResponse(t, res, http.StatusServiceUnavailable, "NOT_READY")

	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/metrics", "", nil)
	assertStatus(t, res, http.StatusOK)
	outageMetrics := string(res.body)
	if !strings.Contains(outageMetrics, "miniacp_metrics_scrape_errors_total 1") {
		t.Fatalf("expected miniacp_metrics_scrape_errors_total 1 during DB outage, got:\n%s", outageMetrics)
	}
	if !strings.Contains(outageMetrics, `miniacp_http_requests_total{method="GET",route="/readyz",status="503"} 1`) {
		t.Fatalf("expected HTTP metrics to keep working during DB outage, got:\n%s", outageMetrics)
	}
}

func TestProbeHandler(t *testing.T) {
	t.Parallel()

	ready := true
	reg := metrics.NewRegistry(nil)
	handler := apiserver.NewProbeHandler(func(_ context.Context) error {
		if !ready {
			return errors.New("leader caches not synced")
		}
		return nil
	}, reg)
	ts := httptest.NewServer(handler)
	defer ts.Close()

	res := doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/healthz", "", nil)
	assertStatus(t, res, http.StatusOK)

	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/readyz", "", nil)
	assertStatus(t, res, http.StatusOK)

	ready = false
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/readyz", "", nil)
	assertErrorResponse(t, res, http.StatusServiceUnavailable, "NOT_READY")

	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/metrics", "", nil)
	assertStatus(t, res, http.StatusOK)

	// Non-probe API routes are not mounted on NewProbeHandler.
	res = doRequest(t, ts.Client(), http.MethodGet, ts.URL+"/api/v1/tasks", "", nil)
	assertErrorResponse(t, res, http.StatusNotFound, "NOT_FOUND")

	// Method not allowed returns 405 JSON ErrorResponse with Allow: GET.
	res = doRequest(t, ts.Client(), http.MethodPost, ts.URL+"/healthz", "", nil)
	assertErrorResponse(t, res, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
	if got := res.header.Get("Allow"); got != "GET" {
		t.Fatalf("expected Allow: GET on probe 405, got %q", got)
	}

	// Nil coordinator on NewHandler degrades safely: /healthz=200, /readyz=503, API=503.
	nilTS := httptest.NewServer(apiserver.NewHandler(nil, nil, apiserver.Options{}))
	defer nilTS.Close()

	res = doRequest(t, nilTS.Client(), http.MethodGet, nilTS.URL+"/healthz", "", nil)
	assertStatus(t, res, http.StatusOK)
	res = doRequest(t, nilTS.Client(), http.MethodGet, nilTS.URL+"/readyz", "", nil)
	assertErrorResponse(t, res, http.StatusServiceUnavailable, "NOT_READY")
	res = doRequest(t, nilTS.Client(), http.MethodGet, nilTS.URL+"/api/v1/nodes", "", nil)
	assertErrorResponse(t, res, http.StatusServiceUnavailable, "NOT_READY")
}

type httpResult struct {
	status int
	header http.Header
	body   []byte
}

func setupCluster(t *testing.T) (*coordinator.Coordinator, *pgxpool.Pool) {
	t.Helper()
	coord, pool := pgHarness.NewCoordinator(t, "apiserver", coordinator.Config{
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
			t.Fatalf("SyncNodeFromK8s(%s): %v", obs.NodeID, err)
		}
	}
	return coord, pool
}

func doRequest(
	t *testing.T,
	client *http.Client,
	method, url, body string,
	headers map[string]string,
) httpResult {
	t.Helper()
	var bodyReader io.Reader
	if body != "" {
		bodyReader = bytes.NewBufferString(body)
	}
	req, err := http.NewRequest(method, url, bodyReader)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	return captureResponse(t, resp)
}

func captureResponse(t *testing.T, resp *http.Response) httpResult {
	t.Helper()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return httpResult{
		status: resp.StatusCode,
		header: resp.Header.Clone(),
		body:   b,
	}
}

func assertStatus(t *testing.T, res httpResult, want int) {
	t.Helper()
	if res.status != want {
		t.Fatalf("expected HTTP %d, got %d; body=%s", want, res.status, string(res.body))
	}
}

func assertJSONContentType(t *testing.T, res httpResult) {
	t.Helper()
	if got := res.header.Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("expected Content-Type application/json; charset=utf-8, got %q", got)
	}
}

func assertErrorResponse(t *testing.T, res httpResult, wantStatus int, wantCode string) {
	t.Helper()
	assertStatus(t, res, wantStatus)
	assertJSONContentType(t, res)
	var errResp apiserver.ErrorResponse
	mustUnmarshal(t, res.body, &errResp)
	if errResp.Code != wantCode || strings.TrimSpace(errResp.Message) == "" {
		t.Fatalf("expected error code %q with non-empty message, got %+v", wantCode, errResp)
	}
}

func mustUnmarshal(t *testing.T, data []byte, dst any) {
	t.Helper()
	if err := json.Unmarshal(data, dst); err != nil {
		t.Fatalf("unmarshal %s: %v", string(data), err)
	}
}
