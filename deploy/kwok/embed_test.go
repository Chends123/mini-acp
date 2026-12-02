package kwok_test

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"strconv"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/Chends123/mini-acp/deploy/kwok"
)

type rawStageDoc struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		Delay struct {
			DurationFrom struct {
				ExpressionFrom string `yaml:"expressionFrom"`
			} `yaml:"durationFrom"`
		} `yaml:"delay"`
	} `yaml:"spec"`
}

type rawNodeDoc struct {
	APIVersion string `yaml:"apiVersion"`
	Kind       string `yaml:"kind"`
	Metadata   struct {
		Name        string            `yaml:"name"`
		Labels      map[string]string `yaml:"labels"`
		Annotations map[string]string `yaml:"annotations"`
	} `yaml:"metadata"`
	Spec struct {
		ProviderID string `yaml:"providerID"`
		Taints     []struct {
			Key    string `yaml:"key"`
			Value  string `yaml:"value"`
			Effect string `yaml:"effect"`
		} `yaml:"taints"`
	} `yaml:"spec"`
	Status struct {
		Capacity    map[string]string `yaml:"capacity"`
		Allocatable map[string]string `yaml:"allocatable"`
	} `yaml:"status"`
}

func decodeYAMLStream[T any](t *testing.T, data []byte) []T {
	t.Helper()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var out []T
	for {
		var item T
		err := dec.Decode(&item)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode YAML stream: %v", err)
		}
		out = append(out, item)
	}
	return out
}

func TestEmbeddedStagesManifest(t *testing.T) {
	raw, err := fs.ReadFile(kwok.FS, "stages.yaml")
	if err != nil {
		t.Fatalf("read stages.yaml: %v", err)
	}

	docs := decodeYAMLStream[rawStageDoc](t, raw)
	expectedNames := []string{
		"node-initialize",
		"node-heartbeat-with-lease",
		"node-down",
		"pod-ready",
		"pod-timed-complete",
		"pod-delete",
	}
	if len(docs) != len(expectedNames) {
		t.Fatalf("expected %d stages, got %d", len(expectedNames), len(docs))
	}

	seen := make(map[string]rawStageDoc, len(docs))
	for _, doc := range docs {
		if doc.APIVersion != "kwok.x-k8s.io/v1alpha1" || doc.Kind != "Stage" {
			t.Fatalf("unexpected stage header: %s/%s (%s)", doc.APIVersion, doc.Kind, doc.Metadata.Name)
		}
		if doc.Metadata.Name == "pod-complete" {
			t.Fatal("stages.yaml must not include immediate pod-complete stage")
		}
		seen[doc.Metadata.Name] = doc
	}
	for _, name := range expectedNames {
		if _, ok := seen[name]; !ok {
			t.Errorf("missing expected stage %q", name)
		}
	}

	timed := seen["pod-timed-complete"]
	const wantExpr = `.metadata.annotations["miniacp.io/run-duration"]`
	if timed.Spec.Delay.DurationFrom.ExpressionFrom != wantExpr {
		t.Errorf("pod-timed-complete expressionFrom = %q, want %q", timed.Spec.Delay.DurationFrom.ExpressionFrom, wantExpr)
	}
}

func TestEmbeddedNodeManifests(t *testing.T) {
	type expectedNode struct {
		flavor string
		model  string
		gpus   int
	}

	cases := []struct {
		file      string
		wantGPUs  int
		wantNodes map[string]expectedNode
	}{
		{
			file:     "nodes-6x-default.yaml",
			wantGPUs: 28,
			wantNodes: map[string]expectedNode{
				"node-h100-01": {flavor: "gpu-8x", model: "NVIDIA-H100-80GB", gpus: 8},
				"node-h100-02": {flavor: "gpu-8x", model: "NVIDIA-H100-80GB", gpus: 8},
				"node-a":       {flavor: "gpu-4x", model: "NVIDIA-A100-80GB", gpus: 4},
				"node-a-02":    {flavor: "gpu-4x", model: "NVIDIA-A100-80GB", gpus: 4},
				"node-b":       {flavor: "gpu-2x", model: "NVIDIA-L4-24GB", gpus: 2},
				"node-b-02":    {flavor: "gpu-2x", model: "NVIDIA-L4-24GB", gpus: 2},
			},
		},
		{
			file:     "nodes-2x-mandatory.yaml",
			wantGPUs: 6,
			wantNodes: map[string]expectedNode{
				"node-a": {flavor: "gpu-4x", model: "NVIDIA-A100-80GB", gpus: 4},
				"node-b": {flavor: "gpu-2x", model: "NVIDIA-L4-24GB", gpus: 2},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			raw, err := fs.ReadFile(kwok.FS, tc.file)
			if err != nil {
				t.Fatalf("read %s: %v", tc.file, err)
			}
			docs := decodeYAMLStream[rawNodeDoc](t, raw)
			if len(docs) != len(tc.wantNodes) {
				t.Fatalf("expected %d nodes, got %d", len(tc.wantNodes), len(docs))
			}

			totalGPUs := 0
			for _, doc := range docs {
				if doc.APIVersion != "v1" || doc.Kind != "Node" {
					t.Fatalf("unexpected node header: %s/%s (%s)", doc.APIVersion, doc.Kind, doc.Metadata.Name)
				}
				want, ok := tc.wantNodes[doc.Metadata.Name]
				if !ok {
					t.Fatalf("unexpected node %q in %s", doc.Metadata.Name, tc.file)
				}
				if doc.Metadata.Labels["type"] != "kwok" ||
					doc.Metadata.Labels["miniacp.io/managed-gpu-node"] != "true" ||
					doc.Metadata.Labels["miniacp.io/flavor"] != want.flavor ||
					doc.Metadata.Labels["nvidia.com/gpu.product"] != want.model ||
					doc.Metadata.Labels["kubernetes.io/hostname"] != doc.Metadata.Name ||
					doc.Metadata.Labels["node.kubernetes.io/exclude-from-external-load-balancers"] != "true" {
					t.Errorf("node %s has unexpected labels: %v", doc.Metadata.Name, doc.Metadata.Labels)
				}
				if doc.Metadata.Annotations["kwok.x-k8s.io/node"] != "fake" {
					t.Errorf("node %s missing kwok.x-k8s.io/node=fake annotation", doc.Metadata.Name)
				}
				if wantPID := "kwok://" + doc.Metadata.Name; doc.Spec.ProviderID != wantPID {
					t.Errorf("node %s providerID = %q, want %q", doc.Metadata.Name, doc.Spec.ProviderID, wantPID)
				}
				if len(doc.Spec.Taints) != 2 {
					t.Errorf("node %s expected 2 taints, got %d", doc.Metadata.Name, len(doc.Spec.Taints))
				}
				capGPU, err := strconv.Atoi(doc.Status.Capacity["nvidia.com/gpu"])
				if err != nil || capGPU != want.gpus {
					t.Errorf("node %s capacity nvidia.com/gpu = %q, want %d", doc.Metadata.Name, doc.Status.Capacity["nvidia.com/gpu"], want.gpus)
				}
				allocGPU, err := strconv.Atoi(doc.Status.Allocatable["nvidia.com/gpu"])
				if err != nil || allocGPU != want.gpus {
					t.Errorf("node %s allocatable nvidia.com/gpu = %q, want %d", doc.Metadata.Name, doc.Status.Allocatable["nvidia.com/gpu"], want.gpus)
				}
				totalGPUs += allocGPU
			}
			if totalGPUs != tc.wantGPUs {
				t.Errorf("%s total GPUs = %d, want %d", tc.file, totalGPUs, tc.wantGPUs)
			}
		})
	}
}

type rawConfigMapDoc struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Data map[string]string `yaml:"data"`
}

func TestK8sKWOKBootstrapConfigMapInSync(t *testing.T) {
	const k8sPath = "../k8s/base/kwok.yaml"
	rawK8s, err := os.ReadFile(k8sPath)
	if err != nil {
		t.Fatalf("read %s: %v", k8sPath, err)
	}

	docs := decodeYAMLStream[rawConfigMapDoc](t, rawK8s)
	var found *rawConfigMapDoc
	for i := range docs {
		if docs[i].Kind == "ConfigMap" && docs[i].Metadata.Name == "kwok-bootstrap-manifests" {
			found = &docs[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("ConfigMap kwok-bootstrap-manifests not found in %s", k8sPath)
	}

	for _, key := range []string{"stages.yaml", "nodes-6x-default.yaml"} {
		wantBytes, err := fs.ReadFile(kwok.FS, key)
		if err != nil {
			t.Fatalf("read embedded %s: %v", key, err)
		}
		got, ok := found.Data[key]
		if !ok {
			t.Fatalf("ConfigMap kwok-bootstrap-manifests missing key %q", key)
		}
		if got != string(wantBytes) {
			t.Errorf("ConfigMap kwok-bootstrap-manifests[%q] drifted from deploy/kwok/%s", key, key)
		}
	}
}
