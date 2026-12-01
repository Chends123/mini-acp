package api_test

import (
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/Chends123/mini-acp/api"
)

type openAPIDoc struct {
	OpenAPI    string                          `yaml:"openapi"`
	Paths      map[string]map[string]openAPIOp `yaml:"paths"`
	Components openAPIComponents               `yaml:"components"`
}

type openAPIOp struct {
	Parameters []map[string]any `yaml:"parameters"`
	Responses  map[string]any   `yaml:"responses"`
}

type openAPIComponents struct {
	Schemas map[string]openAPISchema `yaml:"schemas"`
}

type openAPISchema struct {
	Type       string           `yaml:"type"`
	Properties map[string]any   `yaml:"properties"`
	AllOf      []map[string]any `yaml:"allOf"`
}

func TestOpenAPIContractValid(t *testing.T) {
	var doc openAPIDoc
	if err := yaml.Unmarshal(api.OpenAPISpec, &doc); err != nil {
		t.Fatalf("unmarshal openapi.yaml: %v", err)
	}

	if doc.OpenAPI != "3.0.3" {
		t.Fatalf("expected openapi version 3.0.3, got %q", doc.OpenAPI)
	}

	expectedOps := map[string]map[string][]string{
		"/api/v1/tasks": {
			"post": {"201", "200", "400", "409", "422"},
			"get":  {"200"},
		},
		"/api/v1/tasks/{taskId}": {
			"get": {"200", "400", "404"},
		},
		"/api/v1/tasks/{taskId}/complete": {
			"post": {"200", "400", "404", "409"},
		},
		"/api/v1/tasks/{taskId}/cancel": {
			"post": {"200", "400", "404", "409"},
		},
		"/api/v1/nodes": {
			"get": {"200"},
		},
		"/api/v1/cluster/summary": {
			"get": {"200"},
		},
		"/api/v1/admin/nodes/{nodeId}/state": {
			"patch": {"200", "400", "404"},
		},
		"/healthz": {"get": {"200"}},
		"/readyz":  {"get": {"200"}},
		"/metrics": {"get": {"200"}},
	}

	for path, methods := range expectedOps {
		ops, ok := doc.Paths[path]
		if !ok {
			t.Errorf("missing required path %q", path)
			continue
		}
		for method, statuses := range methods {
			op, ok := ops[method]
			if !ok {
				t.Errorf("path %q missing required method %q", path, method)
				continue
			}
			for _, status := range statuses {
				if _, ok := op.Responses[status]; !ok {
					t.Errorf("%s %s missing response status %s", method, path, status)
				}
			}
		}
	}

	createOp := doc.Paths["/api/v1/tasks"]["post"]
	hasIdempotencyHeader := false
	for _, p := range createOp.Parameters {
		if p["name"] == "Idempotency-Key" && p["in"] == "header" {
			hasIdempotencyHeader = true
		}
	}
	if !hasIdempotencyHeader {
		t.Error("POST /api/v1/tasks missing Idempotency-Key header parameter")
	}

	requiredSchemas := []string{
		"Priority",
		"TaskStatus",
		"AttemptStatus",
		"NodeState",
		"CreateTaskRequest",
		"Task",
		"TaskAttempt",
		"TaskDetail",
		"TaskListResponse",
		"GPUSlot",
		"Node",
		"NodeListResponse",
		"UpdateNodeStateRequest",
		"ClusterSummary",
		"HealthResponse",
		"ErrorResponse",
	}
	for _, name := range requiredSchemas {
		if _, ok := doc.Components.Schemas[name]; !ok {
			t.Errorf("missing required schema %q", name)
		}
	}

	assertSchemaFields(t, doc.Components.Schemas, "ClusterSummary", []string{
		"total_nodes",
		"ready_nodes",
		"cordoned_nodes",
		"down_nodes",
		"total_gpus",
		"allocated_gpus",
		"free_gpus",
		"max_ready_node_free_gpus",
		"max_single_node_gpus",
		"queued_tasks",
		"running_tasks",
		"completed_tasks",
		"canceled_tasks",
		"failed_tasks",
	})

	assertSchemaFields(t, doc.Components.Schemas, "Node", []string{
		"node_id",
		"flavor",
		"gpu_model",
		"total_gpus",
		"allocated_gpus",
		"free_gpus",
		"state",
		"admin_state",
		"k8s_state",
		"node_epoch",
		"reserved_for_task_id",
		"slots",
	})

	assertSchemaFields(t, doc.Components.Schemas, "GPUSlot", []string{
		"slot_index",
		"task_id",
		"task_name",
		"attempt_no",
		"updated_at",
	})
}

func assertSchemaFields(t *testing.T, schemas map[string]openAPISchema, schemaName string, fields []string) {
	t.Helper()
	props := schemas[schemaName].Properties
	for _, field := range fields {
		if _, ok := props[field]; !ok {
			t.Errorf("%s missing required field %q", schemaName, field)
		}
	}
}
