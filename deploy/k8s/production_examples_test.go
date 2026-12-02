package k8s_test

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"

	"github.com/Chends123/mini-acp/internal/domain"
)

const (
	productionExamplesDir = "production-gpu-examples"
	nvidiaResourcePrefix  = "nvidia.com/"
	nvidiaGPUResource     = corev1.ResourceName("nvidia.com/gpu")
	nvidiaMIG1g10gb       = corev1.ResourceName("nvidia.com/mig-1g.10gb")
)

// devicePluginConfigV1 mirrors the NVIDIA k8s-device-plugin api/config/v1 schema
// used in ConfigMap/time-slicing-config so invalid sharing blocks (such as replicas < 2)
// or unknown fields are caught deterministically in unit tests.
type devicePluginConfigV1 struct {
	Version string `yaml:"version"`
	Flags   struct {
		MIGStrategy string `yaml:"migStrategy"`
	} `yaml:"flags"`
	Sharing *struct {
		TimeSlicing *struct {
			RenameByDefault            bool `yaml:"renameByDefault"`
			FailRequestsGreaterThanOne bool `yaml:"failRequestsGreaterThanOne"`
			Resources                  []struct {
				Name     string `yaml:"name"`
				Replicas int    `yaml:"replicas"`
			} `yaml:"resources"`
		} `yaml:"timeSlicing"`
	} `yaml:"sharing"`
}

// migPartedConfigV1 mirrors the NVIDIA mig-parted v1 schema used in ConfigMap/mig-parted-config.
type migPartedConfigV1 struct {
	Version    string                      `yaml:"version"`
	MIGConfigs map[string][]migSpecEntryV1 `yaml:"mig-configs"`
}

type migSpecEntryV1 struct {
	Devices    any            `yaml:"devices"`
	MIGEnabled bool           `yaml:"mig-enabled"`
	MIGDevices map[string]int `yaml:"mig-devices"`
}

func decodeStrictYAML(t *testing.T, contextLabel string, raw string, out any) {
	t.Helper()
	dec := yaml.NewDecoder(strings.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(out); err != nil {
		t.Fatalf("%s: strict YAML decode failed: %v", contextLabel, err)
	}
}

func validateDevicePluginProfile(t *testing.T, key string, raw string) devicePluginConfigV1 {
	t.Helper()
	var cfg devicePluginConfigV1
	decodeStrictYAML(t, "time-slicing-config["+key+"]", raw, &cfg)
	if cfg.Version != "v1" {
		t.Errorf("time-slicing-config[%s]: version = %q, want v1", key, cfg.Version)
	}
	switch cfg.Flags.MIGStrategy {
	case "none", "single", "mixed":
	default:
		t.Errorf("time-slicing-config[%s]: invalid migStrategy %q", key, cfg.Flags.MIGStrategy)
	}
	if cfg.Sharing != nil && cfg.Sharing.TimeSlicing != nil {
		ts := cfg.Sharing.TimeSlicing
		if len(ts.Resources) == 0 {
			t.Errorf("time-slicing-config[%s]: sharing.timeSlicing.resources must not be empty", key)
		}
		for _, r := range ts.Resources {
			if strings.TrimSpace(r.Name) == "" {
				t.Errorf("time-slicing-config[%s]: resource name must not be empty", key)
			}
			// Upstream NVIDIA k8s-device-plugin api/config/v1 rejects replicas < 2.
			if r.Replicas < 2 {
				t.Errorf("time-slicing-config[%s]: resource %s replicas = %d, upstream requires >= 2", key, r.Name, r.Replicas)
			}
		}
	}
	return cfg
}

func decodeK8sDocuments(t *testing.T, relFile string) []runtime.Object {
	t.Helper()

	raw, err := fs.ReadFile(os.DirFS(productionExamplesDir), relFile)
	if err != nil {
		t.Fatalf("read %s: %v", filepath.Join(productionExamplesDir, relFile), err)
	}

	decoder := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	universal := scheme.Codecs.UniversalDeserializer()

	var objs []runtime.Object
	for {
		var rawExt runtime.RawExtension
		err := decoder.Decode(&rawExt)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("split YAML document in %s: %v", relFile, err)
		}
		if len(bytes.TrimSpace(rawExt.Raw)) == 0 {
			continue
		}

		obj, gvk, err := universal.Decode(rawExt.Raw, nil, nil)
		if err != nil {
			t.Fatalf("decode Kubernetes object in %s: %v", relFile, err)
		}
		if gvk == nil || gvk.Kind == "" || gvk.Version == "" {
			t.Fatalf("decoded object in %s missing apiVersion/kind: %#v", relFile, gvk)
		}
		objs = append(objs, obj)
	}
	if len(objs) == 0 {
		t.Fatalf("%s decoded zero Kubernetes objects", relFile)
	}
	return objs
}

func assertValidGPUWorkloadPodSpec(
	t *testing.T,
	label string,
	podSpec corev1.PodSpec,
	wantResource corev1.ResourceName,
	wantCount int64,
) {
	t.Helper()

	if podSpec.RuntimeClassName == nil || *podSpec.RuntimeClassName != "nvidia" {
		t.Errorf("%s: expected runtimeClassName=nvidia, got %v", label, podSpec.RuntimeClassName)
	}

	hasGPUToleration := false
	for _, tol := range podSpec.Tolerations {
		if tol.Key != "nvidia.com/gpu" || tol.Effect != corev1.TaintEffectNoSchedule {
			continue
		}
		if tol.Operator == corev1.TolerationOpExists ||
			((tol.Operator == "" || tol.Operator == corev1.TolerationOpEqual) && tol.Value == "present") {
			hasGPUToleration = true
			break
		}
	}
	if !hasGPUToleration {
		t.Errorf("%s: missing matching nvidia.com/gpu=present:NoSchedule toleration", label)
	}

	if len(podSpec.Containers) == 0 {
		t.Fatalf("%s: expected at least one container", label)
	}

	foundTargetResource := false
	for _, c := range podSpec.Containers {
		for resName, reqQty := range c.Resources.Requests {
			if !strings.HasPrefix(string(resName), nvidiaResourcePrefix) {
				continue
			}
			limQty, hasLimit := c.Resources.Limits[resName]
			if !hasLimit {
				t.Errorf("%s container %s: missing limit for extended resource %s", label, c.Name, resName)
				continue
			}
			if reqQty.Cmp(limQty) != 0 {
				t.Errorf("%s container %s: %s request (%s) != limit (%s)", label, c.Name, resName, reqQty.String(), limQty.String())
			}
			if reqQty.MilliValue()%1000 != 0 || reqQty.Value() <= 0 {
				t.Errorf("%s container %s: %s must be a positive integer, got %s", label, c.Name, resName, reqQty.String())
			}
			if resName == wantResource && reqQty.Value() == wantCount {
				foundTargetResource = true
			}
		}
		for resName := range c.Resources.Limits {
			if !strings.HasPrefix(string(resName), nvidiaResourcePrefix) {
				continue
			}
			if _, hasReq := c.Resources.Requests[resName]; !hasReq {
				t.Errorf("%s container %s: missing request for extended resource %s", label, c.Name, resName)
			}
		}
	}
	if !foundTargetResource {
		t.Errorf("%s: no container requested %s=%d", label, wantResource, wantCount)
	}
}

func TestProductionGPUOperatorAndSharingConfig(t *testing.T) {
	objs := decodeK8sDocuments(t, "01-gpu-operator-and-sharing-config.yaml")
	if len(objs) != 4 {
		t.Fatalf("expected 4 objects in 01-gpu-operator-and-sharing-config.yaml, got %d", len(objs))
	}

	var (
		hasRuntimeClass bool
		hasTimeSlicing  bool
		hasMIGParted    bool
		hasNode         bool
		profiles        map[string]devicePluginConfigV1
		exampleNode     *corev1.Node
	)

	for _, obj := range objs {
		switch res := obj.(type) {
		case *nodev1.RuntimeClass:
			if !domain.IsValidDNS1123Label(res.Name) {
				t.Errorf("RuntimeClass name %q is not a valid RFC 1123 label", res.Name)
			}
			if res.Name != "nvidia" || res.Handler != "nvidia" {
				t.Errorf("unexpected RuntimeClass %s (handler=%q)", res.Name, res.Handler)
			}
			hasRuntimeClass = true

		case *corev1.ConfigMap:
			if !domain.IsValidDNS1123Label(res.Name) {
				t.Errorf("ConfigMap name %q is not a valid RFC 1123 label", res.Name)
			}
			switch res.Name {
			case "time-slicing-config":
				profiles = make(map[string]devicePluginConfigV1, len(res.Data))
				for key, raw := range res.Data {
					profiles[key] = validateDevicePluginProfile(t, key, raw)
				}
				anyCfg, ok := profiles["any"]
				if !ok {
					t.Fatalf("time-slicing-config missing 'any' profile")
				}
				if anyCfg.Flags.MIGStrategy != "none" || anyCfg.Sharing != nil {
					t.Errorf("time-slicing-config[any] must use migStrategy=none with nil sharing, got %+v", anyCfg)
				}
				migMixedCfg, ok := profiles["mig-mixed"]
				if !ok {
					t.Fatalf("time-slicing-config missing 'mig-mixed' profile")
				}
				if migMixedCfg.Flags.MIGStrategy != "mixed" || migMixedCfg.Sharing != nil {
					t.Errorf("time-slicing-config[mig-mixed] must use migStrategy=mixed with nil sharing, got %+v", migMixedCfg)
				}
				l4Cfg, ok := profiles["l4-inference"]
				if !ok {
					t.Fatalf("time-slicing-config missing 'l4-inference' profile")
				}
				if l4Cfg.Sharing == nil || l4Cfg.Sharing.TimeSlicing == nil || !l4Cfg.Sharing.TimeSlicing.FailRequestsGreaterThanOne {
					t.Errorf("time-slicing-config[l4-inference] must set failRequestsGreaterThanOne=true")
				}
				if len(l4Cfg.Sharing.TimeSlicing.Resources) != 1 || l4Cfg.Sharing.TimeSlicing.Resources[0].Replicas != 4 {
					t.Errorf("time-slicing-config[l4-inference] expected 4 replicas, got %+v", l4Cfg.Sharing.TimeSlicing.Resources)
				}
				hasTimeSlicing = true

			case "mig-parted-config":
				var migCfg migPartedConfigV1
				decodeStrictYAML(t, "mig-parted-config[config.yaml]", res.Data["config.yaml"], &migCfg)
				if migCfg.Version != "v1" {
					t.Errorf("mig-parted-config[config.yaml] version = %q, want v1", migCfg.Version)
				}
				for _, wantProfile := range []string{"all-disabled", "all-1g.10gb", "all-3g.40gb", "mixed-a100-80gb"} {
					entries := migCfg.MIGConfigs[wantProfile]
					if len(entries) == 0 {
						t.Errorf("mig-parted-config missing %q profile", wantProfile)
						continue
					}
					for _, entry := range entries {
						if entry.MIGEnabled && len(entry.MIGDevices) == 0 {
							t.Errorf("mig-parted-config[%s] has mig-enabled=true with empty mig-devices", wantProfile)
						}
					}
				}
				hasMIGParted = true

			default:
				t.Errorf("unexpected ConfigMap %q", res.Name)
			}

		case *corev1.Node:
			if !domain.IsValidDNS1123Label(res.Name) {
				t.Errorf("Node name %q is not a valid RFC 1123 label", res.Name)
			}
			for _, labelKey := range []string{
				"miniacp.io/managed-gpu-node",
				"miniacp.io/flavor",
				"nvidia.com/gpu.product",
				"nvidia.com/gpu.memory",
				"nvidia.com/mig.capable",
				"nvidia.com/device-plugin.config",
			} {
				if strings.TrimSpace(res.Labels[labelKey]) == "" {
					t.Errorf("Node %s missing required label %s", res.Name, labelKey)
				}
			}
			if strategy, hasStrategy := res.Labels["nvidia.com/mig.strategy"]; hasStrategy && strategy != "none" {
				t.Errorf("exclusive whole-GPU Node %s should not advertise mig.strategy=%q", res.Name, strategy)
			}
			capQty := res.Status.Capacity[nvidiaGPUResource]
			allocQty := res.Status.Allocatable[nvidiaGPUResource]
			if capQty.Value() <= 0 || allocQty.Cmp(capQty) != 0 {
				t.Errorf("Node %s expected matching positive capacity/allocatable nvidia.com/gpu, got cap=%s alloc=%s", res.Name, capQty.String(), allocQty.String())
			}
			hasTaint := false
			for _, taint := range res.Spec.Taints {
				if taint.Key == "nvidia.com/gpu" && taint.Value == "present" && taint.Effect == corev1.TaintEffectNoSchedule {
					hasTaint = true
					break
				}
			}
			if !hasTaint {
				t.Errorf("Node %s missing nvidia.com/gpu=present:NoSchedule taint", res.Name)
			}
			exampleNode = res
			hasNode = true

		default:
			t.Errorf("unexpected object type %T in 01-gpu-operator-and-sharing-config.yaml", obj)
		}
	}

	if !hasRuntimeClass || !hasTimeSlicing || !hasMIGParted || !hasNode {
		t.Fatalf(
			"incomplete 01-gpu-operator-and-sharing-config.yaml: runtimeClass=%v timeSlicing=%v migParted=%v node=%v",
			hasRuntimeClass, hasTimeSlicing, hasMIGParted, hasNode,
		)
	}

	dpKey := exampleNode.Labels["nvidia.com/device-plugin.config"]
	if _, exists := profiles[dpKey]; !exists {
		t.Errorf("Node %s selects device-plugin.config=%q not present in time-slicing-config", exampleNode.Name, dpKey)
	}
}

func TestProductionExclusive4GPUTrainingJob(t *testing.T) {
	nodeObjs := decodeK8sDocuments(t, "01-gpu-operator-and-sharing-config.yaml")
	var exclusiveNode *corev1.Node
	for _, obj := range nodeObjs {
		if n, ok := obj.(*corev1.Node); ok {
			exclusiveNode = n
		}
	}
	if exclusiveNode == nil {
		t.Fatalf("missing example Node in 01-gpu-operator-and-sharing-config.yaml")
	}

	objs := decodeK8sDocuments(t, "02-exclusive-4gpu-training-job.yaml")
	if len(objs) != 1 {
		t.Fatalf("expected 1 object in 02-exclusive-4gpu-training-job.yaml, got %d", len(objs))
	}

	job, ok := objs[0].(*batchv1.Job)
	if !ok {
		t.Fatalf("expected *batchv1.Job, got %T", objs[0])
	}
	if !domain.IsValidDNS1123Label(job.Name) {
		t.Errorf("Job name %q is not a valid RFC 1123 label", job.Name)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
		t.Errorf("job/%s expected backoffLimit=0, got %v", job.Name, job.Spec.BackoffLimit)
	}

	podSpec := job.Spec.Template.Spec
	if podSpec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("job/%s expected restartPolicy=Never, got %s", job.Name, podSpec.RestartPolicy)
	}
	assertValidGPUWorkloadPodSpec(t, "job/"+job.Name, podSpec, nvidiaGPUResource, 4)

	// Verify Guaranteed QoS (whole-integer CPU and equal CPU/memory requests and limits).
	trainer := podSpec.Containers[0]
	cpuReq, hasCPUReq := trainer.Resources.Requests[corev1.ResourceCPU]
	cpuLim, hasCPULim := trainer.Resources.Limits[corev1.ResourceCPU]
	if !hasCPUReq || !hasCPULim || cpuReq.Cmp(cpuLim) != 0 || cpuReq.MilliValue()%1000 != 0 || cpuReq.Value() <= 0 {
		t.Errorf("job/%s container %s must request equal positive whole-integer CPU for Guaranteed QoS + static CPUManager (req=%s lim=%s)", job.Name, trainer.Name, cpuReq.String(), cpuLim.String())
	}
	memReq, hasMemReq := trainer.Resources.Requests[corev1.ResourceMemory]
	memLim, hasMemLim := trainer.Resources.Limits[corev1.ResourceMemory]
	if !hasMemReq || !hasMemLim || memReq.Cmp(memLim) != 0 || memReq.Value() <= 0 {
		t.Errorf("job/%s container %s must request equal positive memory for Guaranteed QoS (req=%s lim=%s)", job.Name, trainer.Name, memReq.String(), memLim.String())
	}

	if podSpec.Affinity == nil ||
		podSpec.Affinity.NodeAffinity == nil ||
		podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("job/%s missing required nodeAffinity", job.Name)
	}

	// Verify the Job's required nodeAffinity matches the exclusive A100 Node in 01-gpu-operator-and-sharing-config.yaml.
	matchedNode := false
	for _, term := range podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		termMatches := len(term.MatchExpressions) > 0
		for _, expr := range term.MatchExpressions {
			if expr.Operator != corev1.NodeSelectorOpIn {
				termMatches = false
				break
			}
			nodeVal := exclusiveNode.Labels[expr.Key]
			found := false
			for _, v := range expr.Values {
				if v == nodeVal {
					found = true
					break
				}
			}
			if !found {
				termMatches = false
				break
			}
		}
		if termMatches {
			matchedNode = true
			break
		}
	}
	if !matchedNode {
		t.Errorf("job/%s required nodeAffinity does not match example Node %s labels %v", job.Name, exclusiveNode.Name, exclusiveNode.Labels)
	}

	minSHM := resource.MustParse("1Gi")
	var shmSize *resource.Quantity
	for _, vol := range podSpec.Volumes {
		if vol.Name == "dshm" && vol.EmptyDir != nil && vol.EmptyDir.Medium == corev1.StorageMediumMemory {
			shmSize = vol.EmptyDir.SizeLimit
			break
		}
	}
	if shmSize == nil {
		t.Fatalf("job/%s missing memory-backed emptyDir volume with explicit sizeLimit for /dev/shm", job.Name)
	}
	if shmSize.Cmp(minSHM) < 0 || shmSize.Cmp(memLim) > 0 {
		t.Errorf("job/%s /dev/shm sizeLimit (%s) must be >= 1Gi and <= container memory limit (%s)", job.Name, shmSize.String(), memLim.String())
	}

	hasSHMMount := false
	hasNCCLDebug := false
	for _, mount := range trainer.VolumeMounts {
		if mount.Name == "dshm" && mount.MountPath == "/dev/shm" {
			hasSHMMount = true
		}
	}
	for _, env := range trainer.Env {
		if env.Name == "NCCL_DEBUG" && env.Value == "INFO" {
			hasNCCLDebug = true
		}
	}
	if !hasSHMMount {
		t.Errorf("job/%s container missing /dev/shm mount", job.Name)
	}
	if !hasNCCLDebug {
		t.Errorf("job/%s container missing NCCL_DEBUG=INFO", job.Name)
	}
}

func TestProductionMIGAndTimeSlicedInference(t *testing.T) {
	objs := decodeK8sDocuments(t, "03-mig-and-timesliced-inference.yaml")
	if len(objs) != 2 {
		t.Fatalf("expected 2 objects in 03-mig-and-timesliced-inference.yaml, got %d", len(objs))
	}

	var (
		hasMIG       bool
		hasTimeSlice bool
	)

	for _, obj := range objs {
		dep, ok := obj.(*appsv1.Deployment)
		if !ok {
			t.Fatalf("expected *appsv1.Deployment, got %T", obj)
		}
		if !domain.IsValidDNS1123Label(dep.Name) {
			t.Errorf("Deployment name %q is not a valid RFC 1123 label", dep.Name)
		}
		if dep.Spec.Selector == nil || len(dep.Spec.Selector.MatchLabels) == 0 {
			t.Fatalf("deployment/%s missing spec.selector.matchLabels", dep.Name)
		}
		for k, v := range dep.Spec.Selector.MatchLabels {
			if dep.Spec.Template.Labels[k] != v {
				t.Errorf("deployment/%s selector %s=%s missing from pod template labels %v", dep.Name, k, v, dep.Spec.Template.Labels)
			}
		}

		podSpec := dep.Spec.Template.Spec
		switch dep.Name {
		case "vllm-mig-inference":
			assertValidGPUWorkloadPodSpec(t, "deployment/"+dep.Name, podSpec, nvidiaMIG1g10gb, 1)
			if podSpec.NodeSelector["nvidia.com/mig.capable"] != "true" {
				t.Errorf("deployment/%s missing nvidia.com/mig.capable=true nodeSelector", dep.Name)
			}
			if podSpec.NodeSelector["nvidia.com/mig.strategy"] != "mixed" {
				t.Errorf("deployment/%s requesting mig-1g.10gb must select nvidia.com/mig.strategy=mixed", dep.Name)
			}
			if podSpec.NodeSelector["nvidia.com/device-plugin.config"] != "mig-mixed" {
				t.Errorf("deployment/%s missing nvidia.com/device-plugin.config=mig-mixed nodeSelector", dep.Name)
			}
			hasMIG = true
		case "embedding-timesliced-inference":
			assertValidGPUWorkloadPodSpec(t, "deployment/"+dep.Name, podSpec, nvidiaGPUResource, 1)
			// With renameByDefault=false and replicas=4, GPU Feature Discovery labels shared L4 nodes as NVIDIA-L4-SHARED.
			if podSpec.NodeSelector["nvidia.com/gpu.product"] != "NVIDIA-L4-SHARED" {
				t.Errorf("deployment/%s expected nvidia.com/gpu.product=NVIDIA-L4-SHARED for time-sliced L4 pool, got %q", dep.Name, podSpec.NodeSelector["nvidia.com/gpu.product"])
			}
			if podSpec.NodeSelector["nvidia.com/device-plugin.config"] != "l4-inference" {
				t.Errorf("deployment/%s missing nvidia.com/device-plugin.config=l4-inference nodeSelector", dep.Name)
			}
			hasTimeSlice = true
		default:
			t.Errorf("unexpected Deployment %q", dep.Name)
		}
	}

	if !hasMIG || !hasTimeSlice {
		t.Fatalf("expected both MIG and time-sliced Deployments: mig=%v timeSlice=%v", hasMIG, hasTimeSlice)
	}
}
