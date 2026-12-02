# Production Kubernetes GPU Scheduling Design

This document specifies how Kubernetes schedules physical NVIDIA GPUs in production clusters and how Mini-ACP maps its KWOK simulation onto physical GPU node pools. All configuration examples are stored under [deploy/k8s/production-gpu-examples](../deploy/k8s/production-gpu-examples) and validated against typed Kubernetes and NVIDIA plugin schemas in [production_examples_test.go](../deploy/k8s/production_examples_test.go) .

## Table of Contents

- [1. Production GPU Node Stack](#1-production-gpu-node-stack)
- [2. Single-Node Non-Splittable GPU Scheduling and Hardware Affinity](#2-single-node-non-splittable-gpu-scheduling-and-hardware-affinity)
- [3. GPU Sharing and Partitioning Mechanisms](#3-gpu-sharing-and-partitioning-mechanisms)
- [4. Production Failure Modes, Detection, and Self-Healing](#4-production-failure-modes-detection-and-self-healing)
- [5. Mapping Mini-ACP KWOK Simulation to Physical GPU Node Pools](#5-mapping-mini-acp-kwok-simulation-to-physical-gpu-node-pools)
- [6. Validated Reference Manifests](#6-validated-reference-manifests)

![Production Kubernetes GPU Stack and Mini-ACP Control Plane](assets/k8s-gpu-stack.svg)

## 1. Production GPU Node Stack

Running GPU workloads on Kubernetes requires coordinated kernel, container runtime, device advertisement, node labeling, and hardware telemetry layers. In production clusters, the **NVIDIA GPU Operator** manages these components as DaemonSets on nodes labeled with PCI vendor ID `10de` (or cloud provider equivalents on GKE GPU node pools).

| Component | Deployment Form | Responsibility | Interface to Kubernetes |
| --- | --- | --- | --- |
| **NVIDIA GPU Driver** | Privileged DaemonSet or host-installed kernel module ( `nvidia.ko` ) | Exposes `/dev/nvidia*` character devices, CUDA driver API, NVSwitch Fabric Manager, and MIG instance configuration. | Host kernel + `/run/nvidia` shared mounts |
| **NVIDIA Container Toolkit** | DaemonSet + `node.k8s.io/v1` `RuntimeClass` `nvidia` | Configures `containerd` with the `nvidia` OCI runtime handler so containers receive `/dev/nvidia*` , user-space CUDA libraries, and `NVIDIA_VISIBLE_DEVICES` . | `spec.runtimeClassName: nvidia` |
| **NVIDIA device plugin** ( `k8s-device-plugin` ) | DaemonSet | Discovers physical GPUs, time-sliced replicas, or MIG partitions via NVML and exposes them to `kubelet` over a Unix domain socket. | Device Plugin gRPC ( `ListAndWatch` , `Allocate` ) -> `status.allocatable["nvidia.com/gpu"]` |
| **GPU Feature Discovery (GFD)** | DaemonSet (paired with Node Feature Discovery) | Inspects GPU hardware attributes and writes structured node labels for model, VRAM, sharing suffix, and MIG capability. | Node labels: `nvidia.com/gpu.product` , `nvidia.com/gpu.memory` , `nvidia.com/gpu.count` , `nvidia.com/mig.capable` |
| **DCGM Exporter** | DaemonSet | Collects NVML and DCGM hardware counters (SM utilization, framebuffer memory, NVLink bandwidth, temperature, power, Xid and ECC errors). | Prometheus `/metrics` + health signal input for `NodeProblemDetector` and node remediation controllers |

### Device Plugin Registration and Allocation Sequence

1. **Discovery** : `k8s-device-plugin` connects to the `kubelet` registration socket ( `/var/lib/kubelet/device-plugins/kubelet.sock` ) and exposes its plugin socket ( `/var/lib/kubelet/device-plugins/nvidia-gpu.sock` ).
2. **Inventory Stream** : `kubelet` opens a `ListAndWatch` gRPC stream. The plugin returns healthy device IDs for `nvidia.com/gpu` (or `nvidia.com/mig-*` when mixed MIG is enabled). `kubelet` updates `node.status.capacity` and `node.status.allocatable` on the API server.
3. **Pod Admission** : After `kube-scheduler` binds a Pod to the node, `kubelet` invokes `TopologyManager` to select aligned device IDs and calls `Allocate(deviceIDs)` on `k8s-device-plugin` .
4. **Container Launch** : `Allocate` returns device paths, host mounts, environment variables ( `NVIDIA_VISIBLE_DEVICES` ), or Container Device Interface (CDI) specs. `containerd` invokes the `nvidia` runtime handler to inject only the allocated GPUs into the container namespace.

See [01-gpu-operator-and-sharing-config.yaml](../deploy/k8s/production-gpu-examples/01-gpu-operator-and-sharing-config.yaml) for the `RuntimeClass` , sharing `ConfigMap` definitions, and representative physical GPU `Node` metadata.

## 2. Single-Node Non-Splittable GPU Scheduling and Hardware Affinity

Kubernetes models GPUs as opaque extended resources rather than divisible compute units like CPU millicores.

### Extended Resource Accounting Rules

- **Whole-integer quantities** : Kubernetes rejects fractional values (for example `0.5` ) on extended resources such as `nvidia.com/gpu` and `nvidia.com/mig-1g.10gb` . While the Kubernetes API accepts `0` as a no-op resource entry, any GPU-consuming container must request a positive whole integer `>= 1` (enforced at task admission by Mini-ACP).
- **Equal requests and limits** : Every container requesting an extended resource must satisfy `resources.requests["nvidia.com/gpu"] == resources.limits["nvidia.com/gpu"]` (specifying `limits` alone causes Kubernetes to default `requests` to `limits` ; specifying `requests` without `limits` or unequal values is rejected). Overcommitment is prohibited.
- **Single-Pod, single-Node placement** : `kube-scheduler` binds one Pod to exactly one Node. A Pod requesting `nvidia.com/gpu: 4` requires at least 4 unallocated GPUs on a single host and cannot be split across two 2-GPU nodes.
- **Multi-node distributed training** : Workloads requiring more GPUs than a single host provides must run as coordinated multi-Pod jobs rather than one Pod. Production clusters pair workload operators—such as **Kubeflow Training Operator** ( `PyTorchJob` ) or **LeaderWorkerSet** —with a gang scheduler ( **Kueue** or **Volcano** ) so all worker Pods admit atomically and avoid partial-allocation deadlocks.

### Hardware Locality, NUMA, and Shared Memory

On multi-socket servers (for example 8-GPU A100 SXM4 or H100 SXM5 nodes), crossing QPI/UPI inter-socket links degrades PCIe and RDMA throughput.

- **Kubelet TopologyManager** : Pair `CPUManager` `static` policy with Guaranteed QoS pods (equal `requests` and `limits` with whole-integer CPU cores) to enforce hardware locality:
  - `single-numa-node` : Requires GPUs, CPUs, and NICs to align on one NUMA node; rejects multi-NUMA placements with `TopologyAffinityError` . Recommended for 1–4 GPU latency-sensitive training within a single socket.
  - `restricted` : Rejects unaligned allocations when a single-NUMA placement exists for the requested count, while still admitting full-node 8-GPU jobs whose minimal topological hint spans two sockets.
  - `best-effort` : Prefers aligned hints without rejecting unaligned pods; suited to mixed inference pools maximizing utilization.
- **NVLink and PCIe ordering** : Set `CUDA_DEVICE_ORDER=PCI_BUS_ID` and `NCCL_DEBUG=INFO` so NCCL topology detection logs link paths deterministically.
- **Shared memory** ( `/dev/shm` ) : Container runtimes default `/dev/shm` to 64 MiB, causing `SIGBUS` errors during PyTorch DataLoader IPC and NCCL shared-memory collectives. Production training Pods mount a memory-backed `emptyDir` volume ( `medium: Memory` with an explicit `sizeLimit` ) at `/dev/shm` ; memory written to `/dev/shm` counts toward the container's memory cgroup limit.

### Dedicated GPU Node Isolation (Affinity, Taints, and Tolerations)

GPU nodes carry high hourly cost and must not host CPU-only system or application Pods.

- **Node taints** : Provision GPU node pools with `nvidia.com/gpu=present:NoSchedule` .
- **Workload tolerations** : GPU Pods declare a matching `NoSchedule` toleration on `nvidia.com/gpu` .
- **Hardware affinity** : Workloads select exact GPU tiers via `nodeSelector` or `nodeAffinity` against GFD labels such as `nvidia.com/gpu.product: NVIDIA-A100-SXM4-80GB` and `nvidia.com/mig.capable: "true"` .

See [02-exclusive-4gpu-training-job.yaml](../deploy/k8s/production-gpu-examples/02-exclusive-4gpu-training-job.yaml) for a validated 4-GPU training `batch/v1` `Job` incorporating Guaranteed QoS (32 whole-integer CPUs, 256 GiB memory), `runtimeClassName: nvidia` , GFD `nodeAffinity` , GPU `tolerations` , `NCCL_DEBUG=INFO` , and a 32 GiB memory-backed `/dev/shm` mount.

## 3. GPU Sharing and Partitioning Mechanisms

Production clusters match GPU isolation mechanisms to workload latency, memory footprint, and multi-tenant fault boundaries.

| Mechanism | Compute Isolation | Memory and Fault Isolation | Supported Architectures | Kubernetes Resource Naming | Target Workload Profiles |
| --- | --- | --- | --- | --- | --- |
| **Exclusive (Whole GPU)** | Dedicated SMs and copy engines per container | Full hardware memory and fault isolation per physical GPU | All NVIDIA GPUs (T4, L4, A100, H100) | `nvidia.com/gpu: N` ( `N >= 1` , `sharing` block omitted in device-plugin config) | Single-node multi-GPU training, large LLM fine-tuning, high-throughput FP8/BF16 serving |
| **Time-Slicing** | Preemptive context switching across shared SMs; noisy-neighbor latency variance | **None** ; shared VRAM and fault domain (one OOM or fatal kernel error affects co-located Pods) | All NVIDIA GPUs (commonly L4, T4, A10G) | `nvidia.com/gpu: 1` (over-advertised via `replicas >= 2` in device-plugin `ConfigMap` ) | Low-duty-cycle inference, embedding models, interactive notebooks, CI tests |
| **MIG (Multi-Instance GPU)** | Hardware-partitioned SM slices, L2 cache, and memory controllers | **Full hardware isolation** ; dedicated HBM slice and isolated fault domain per instance | Ampere and newer datacenter SXM/PCIe (A100, A30, H100, H200); **not supported on L4** | `nvidia.com/mig-1g.10gb` , `nvidia.com/mig-3g.40gb` (mixed strategy) or `nvidia.com/gpu` (single strategy) | Multi-tenant production LLM/vision inference requiring predictable tail latency |
| **MPS (Multi-Process Service)** | Concurrent CUDA kernel execution on shared SMs via `nvidia-cuda-mps-control` daemon; configurable SM percentage | Weak isolation; configurable per-client pinned VRAM cap, requires `hostIPC: true` across consumer Pods, and fatal MPS daemon faults disrupt co-located clients | Volta and newer (T4, L4, A100, H100) | `nvidia.com/gpu: 1` (configured via GPU Operator `sharing.mps` ) | Trusted single-tenant inference microservices with small kernels that under-utilize SMs |

### Configuration Guardrails and Activation Workflow

- **Exclusive vs. time-sliced `k8s-device-plugin` profiles** : In `NVIDIA/k8s-device-plugin` `v1` configs (see `ConfigMap/time-slicing-config` in [01-gpu-operator-and-sharing-config.yaml](../deploy/k8s/production-gpu-examples/01-gpu-operator-and-sharing-config.yaml) ), exclusive whole-GPU pools ( `any` ) omit the `sharing` block so multi-GPU jobs can request `nvidia.com/gpu: 4` or `8` . Time-sliced pools ( `l4-inference` ) require `replicas >= 2` and set `failRequestsGreaterThanOne: true` so a Pod cannot request `nvidia.com/gpu: 2` and receive two virtual handles backed by the same physical GPU. When `renameByDefault: false` is combined with `replicas >= 2` , GFD appends `-SHARED` to `nvidia.com/gpu.product` (for example `NVIDIA-L4-SHARED` ), which workload `nodeSelector` rules must match.
- **MIG activation and strategy selection** :
  1. Wire `migManager.config.name: mig-parted-config` and `devicePlugin.config.name: time-slicing-config` in the GPU Operator `ClusterPolicy` .
  2. Label target nodes with the desired partition profile and plugin mode—for example `nvidia.com/mig.config=mixed-a100-80gb` and `nvidia.com/device-plugin.config=mig-mixed` —and wait for `nvidia-mig-manager` to report `nvidia.com/mig.config.state=success` .
  3. Select `migStrategy: single` when every GPU on a node exposes identical slices (advertised as `nvidia.com/gpu` with a `-MIG-<profile>` product suffix), or `migStrategy: mixed` when heterogeneous profiles coexist on one node and Pods explicitly request `nvidia.com/mig-1g.10gb` or `nvidia.com/mig-3g.40gb` alongside `nvidia.com/mig.strategy: mixed` .
- **Co-locating pools** : Keep exclusive training pools, MIG inference pools, and time-sliced L4 pools in separate node pools selected by `nvidia.com/gpu.product` , `nvidia.com/mig.strategy` , and `nvidia.com/device-plugin.config` .

See [03-mig-and-timesliced-inference.yaml](../deploy/k8s/production-gpu-examples/03-mig-and-timesliced-inference.yaml) for validated `apps/v1` `Deployment` manifests covering `nvidia.com/mig-1g.10gb: 1` mixed-MIG inference and `NVIDIA-L4-SHARED` time-sliced replica sharing.

## 4. Production Failure Modes, Detection, and Self-Healing

GPU clusters fail in distinct control-plane and hardware modes. Reliable recovery requires deterministic detection, capacity withdrawal, and fenced rescheduling.

### Failure Mode Matrix

| Failure Mode | Kubernetes Symptom | Root Cause | Detection and Control-Plane Response |
| --- | --- | --- | --- |
| **Scheduling saturation or fragmentation** | Pod remains `Pending` with `Insufficient nvidia.com/gpu` | Cluster GPUs occupied, fragmented across nodes (for example 2 free GPUs on each of two nodes for a 4-GPU task), or incompatible taint/affinity | Mini-ACP rejects statically inadmissible requests at submission (HTTP `422` ) and prevents multi-GPU starvation with per-tier sticky drain reservation ( `DRAINING_RESERVED_NODE:<node_id>` ). |
| **Pod admission race or NUMA mismatch** ( `TopologyAffinityError` / `UnexpectedAdmissionError` ) | Pod fails immediately on the bound node before container start | `TopologyManager` alignment rejected the Pod ( `TopologyAffinityError` ) or a device failed health check between `kube-scheduler` bind and `kubelet` `Allocate` ( `UnexpectedAdmissionError` ) | `batch/v1` `Job` (with `backoffLimit: 0` ) transitions to `JobFailed` . Mini-ACP `controller-manager` calls `FailOrRetryAttempt` fenced by `attempt_no` , releasing slots and requeuing the task. |
| **Double-Bit ECC Error** ( `Xid 48` ) | CUDA `cudaErrorECCUncorrectable` ; container exits non-zero | Uncorrectable memory error in GPU HBM; pages retired up to row-remapper limit | `k8s-device-plugin` marks the faulted GPU unhealthy on `ListAndWatch` , shrinking `status.allocatable["nvidia.com/gpu"]` ; if row-remapper reset is required, a node remediation controller cordons the node. |
| **GPU Fallen Off the Bus** ( `Xid 79` ) | Kernel `NVRM: Xid 79` ; `nvidia-smi` hangs or drops GPU | Fatal PCIe/NVLink link loss, power event, or board fault | `NodeProblemDetector` sets `KernelDeadlock` / `GPUProblem` condition; GKE Node Auto-Repair (or `draino` / `node-problem-detector` remediation controller) cordons and marks the node `Ready=False` for reset or instance replacement. |
| **Contained ECC Error** ( `Xid 94` ) | Affected CUDA process terminates; sibling processes on healthy GPUs continue | Hardware-contained uncorrectable ECC fault confined to one application context (Ampere/Hopper) | Single occurrence fails only the affected `Job` ( `JobFailed` -> `FailOrRetryAttempt` ); exceeding a rolling DCGM `Xid 94` counter threshold (for example `>= 3` events in 24h) triggers automated node cordon ( `spec.unschedulable=true` ) for maintenance. |

### Mini-ACP Self-Healing and Fencing Pipeline

`NodeProblemDetector` and `DCGM Exporter` emit metrics and node conditions rather than mutating Mini-ACP state directly; Mini-ACP's `SyncNodeFromK8s` reacts once `k8s-device-plugin` , `kubelet` , or the cluster's node remediation controller updates `NodeReady` , `spec.unschedulable` , or `status.allocatable["nvidia.com/gpu"]` :

1. **Kubernetes State Transition** : `kubelet` or the node remediation controller marks the node `Ready=False` or `spec.unschedulable=true` , or `k8s-device-plugin` reduces `status.allocatable["nvidia.com/gpu"]` .
2. **Informer Ingestion** : The elected `controller-manager` leader receives the `core/v1` `Node` update via its `SharedIndexInformer` and calls `Coordinator.SyncNodeFromK8s` under PostgreSQL advisory lock `1001` . Monotonic `last_k8s_rv` fencing ignores duplicate or stale `ResourceVersion` updates.
3. **Epoch Bump and Atomic Eviction** :
   - On transition to `DOWN` ( `NodeReady != True` or `miniacp.io/node-state=down` ), `SyncNodeFromK8s` increments `nodes.node_epoch` , deletes any `node_reservations` row for that node, transitions running attempts on that node to `EVICTED` ( `evict_reason = NODE_FAILURE` ), clears `gpu_slots` , and requeues tasks with `current_attempt <= max_retries` ( `wait_reason = REQUEUED_AFTER_NODE_FAILURE` ) or marks exhausted tasks `FAILED` ( `MAX_RETRIES_EXCEEDED` ).
   - On partial GPU loss while the node stays `READY` ( `status.allocatable["nvidia.com/gpu"]` shrinks), `SyncNodeFromK8s` evicts attempts holding slot indices `>= new_total` ( `NODE_CAPACITY_SHRANK` ) and deletes removed `gpu_slots` rows without incrementing `node_epoch` or disturbing lower-indexed healthy slots.
   - On Pod-level failure without node failure ( `TopologyAffinityError` , `UnexpectedAdmissionError` , `Xid 94` , or container OOM), the Job Informer observes `JobFailed` and invokes `Coordinator.FailOrRetryAttempt(taskID, attemptNo, reason)` .
4. **Fenced Rescheduling and Orphan Cleanup** : `SyncNodeFromK8s` and `FailOrRetryAttempt` emit `NOTIFY miniacp_wake` (payload `both` ). `scheduler` runs `RunScheduleOnce` under lock `1001` and places the requeued task onto a healthy `READY` node as `attempt_no + 1` carrying the target node's current `node_epoch` . `controller-manager` creates the new `batch/v1` `Job` and deletes the orphaned `Job` from the evicted attempt. Late completion or failure callbacks from the evicted attempt fail the `attempt_no == current_attempt` check and become idempotent no-ops.

## 5. Mapping Mini-ACP KWOK Simulation to Physical GPU Node Pools

Mini-ACP uses KWOK virtual nodes in local Docker Compose and GKE demo deployments so the full scheduling, failover, and Kubernetes reconciliation pipeline runs without billing physical GPUs during development and CI.

### Scope of Zero-Code Compatibility and Dedicated Pool Preconditions

- **Exclusive whole-GPU pools** : Mini-ACP's `Coordinator` and `internal/k8sbridge` natively track `status.allocatable["nvidia.com/gpu"]` as discrete whole-GPU slots ( `[0..total_gpus-1]` ). Exclusive physical GPU pools ( `nvidia.com/device-plugin.config: any` , or homogeneous `migStrategy: single` pools advertising uniform `nvidia.com/gpu` slices with `gpu_count=1` ) work without changing `internal/policy` or `internal/coordinator` .
- **Direct Kubernetes workloads vs. Mini-ACP tasks** : Mixed-MIG resources ( `nvidia.com/mig-1g.10gb` ) and time-sliced pools with `failRequestsGreaterThanOne: true` in [03-mig-and-timesliced-inference.yaml](../deploy/k8s/production-gpu-examples/03-mig-and-timesliced-inference.yaml) target direct Kubernetes `Deployment` workloads on separate node pools. Managing `nvidia.com/mig-*` slices inside Mini-ACP tasks requires parameterizing the tracked resource name per flavor in `internal/k8sbridge` , and managing time-sliced pools requires restricting that flavor tier to `gpu_count = 1` .
- **Dedicated node pool ownership** : Nodes labeled `miniacp.io/managed-gpu-node=true` must be dedicated exclusively to Mini-ACP (enforced via taint `nvidia.com/gpu=present:NoSchedule` plus admission or namespace RBAC), because `status.allocatable["nvidia.com/gpu"]` reflects total node capacity rather than dynamic free count and external unmanaged GPU Pods would bypass PostgreSQL's `gpu_slots` ledger.

| Subsystem | KWOK Simulation (Current Deployment) | Physical GKE Exclusive GPU Pools ( `g2-standard-*` L4, `a2-ultragpu-*` A100 80GB, `a3-highgpu-*` H100 ) | Go Code Changes Required |
| --- | --- | --- | --- |
| **Scheduling Policy** ( `internal/policy` ) | Pure `Plan` over `NodeSnapshot` , `QueuedTask` , and `Reservations` | Identical: evaluates `Flavor` , `TotalGPUs` , `FreeGPUs` , `State` | **Zero** |
| **ACID State Store** ( `internal/coordinator` ) | Advisory lock `1001` , `gpu_slots` , `node_epoch` , `last_k8s_rv` , `LISTEN/NOTIFY` | Identical: `SyncNodeFromK8s` , `RunScheduleOnce` , `CompleteTask` , `FailOrRetryAttempt` , `AssertInvariants` | **Zero** |
| **Node Discovery** ( `internal/k8sbridge` ) | Watches `miniacp.io/managed-gpu-node=true` ; reads `status.allocatable["nvidia.com/gpu"]` and `nvidia.com/gpu.product` | Identical for exclusive `nvidia.com/gpu` pools: physical nodes carry `nvidia.com/gpu.product` from GFD and `status.allocatable["nvidia.com/gpu"]` from `k8s-device-plugin` | **Zero** (for exclusive `nvidia.com/gpu` pools) |
| **Leader Election & Job Reconciliation** ( `internal/k8sbridge` ) | `coordination.k8s.io/v1` `Lease` ( `miniacp-controller-manager` ); reconciles `batch/v1` `Job` pinned via `NodeAffinity` on `metadata.name` with matching `nvidia.com/gpu` requests/limits and `nvidia.com/gpu:NoSchedule` toleration | Identical reconciliation loop; `NodeAffinity` on `metadata.name` preserves `kube-scheduler` predicate and extended-resource checks rather than bypassing them with `spec.nodeName` | **Zero** for control-plane reconciliation |
| **Node Driver & Pod Execution Layer** | `deploy/k8s/base/kwok.yaml` ( `kwok-controller` + `Stage` CRDs advancing `registry.k8s.io/pause:3.10` via `miniacp.io/run-duration` ) | Install **NVIDIA GPU Operator** (or GKE-managed NVIDIA drivers + device plugin) on physical GPU pools | Without `kwok-controller` `Stage` CRDs, default `pause:3.10` jobs stay `Running` until `POST /complete` ; parameterize `buildJobSpec` in [internal/k8sbridge/spec.go](../internal/k8sbridge/spec.go) with user image, command, `runtimeClassName: nvidia` , and `/dev/shm` for real training images |

### Migration Checklist for GKE Physical GPU Pools

1. **Retire KWOK resources (in-place migration only)** : On an existing KWOK-backed cluster, removing `kwok.yaml` from `kustomization.yaml` and re-running `kubectl apply -k` does not delete existing cluster objects. Explicitly remove the simulator and virtual nodes, then verify Mini-ACP's inventory is empty before enabling physical pools:
   ```bash
   kubectl delete -f deploy/k8s/base/kwok.yaml --ignore-not-found
   kubectl delete node -l kwok.x-k8s.io/node=fake --ignore-not-found
   kubectl get nodes -l miniacp.io/managed-gpu-node=true
   ```
   (Skip this step when deploying directly to a greenfield cluster with a physical overlay that omits `kwok.yaml` .)
2. **Provision dedicated GPU node pools** : Create GKE node pools (for example `g2-standard-24` with 2x L4, `a2-ultragpu-4g` / `a2-ultragpu-8g` with 4x or 8x A100 80GB—or `a2-highgpu-*` for A100 40GB—and `a3-highgpu-8g` with 8x H100) labeled `miniacp.io/managed-gpu-node=true` and `miniacp.io/flavor=<gpu-2x|gpu-4x|gpu-8x>` with taint `nvidia.com/gpu=present:NoSchedule` .
3. **Install NVIDIA GPU Operator** : Deploy the `NVIDIA GPU Operator` Helm chart (or GKE automatic driver + device-plugin installation) so `RuntimeClass` `nvidia` , `k8s-device-plugin` , GFD, `DCGM Exporter` , and node health remediation run on every GPU node.
4. **Update controller RBAC node scope** : In [deploy/k8s/base/rbac.yaml](../deploy/k8s/base/rbac.yaml) , update `ClusterRole/miniacp-controller-manager` `nodes` update/patch rules to match the managed physical GPU node names (or gate mutations through a label-checking admission policy when autoscaling node pools).
5. **Parameterize workload execution spec** : Extend `buildJobSpec` in [internal/k8sbridge/spec.go](../internal/k8sbridge/spec.go) to inject user container images, entrypoint commands, `runtimeClassName: nvidia` , and memory-backed `/dev/shm` mounts while omitting the `kwok.x-k8s.io/node=fake` toleration and `miniacp.io/run-duration` annotation.

## 6. Validated Reference Manifests

All reference manifests in [deploy/k8s/production-gpu-examples](../deploy/k8s/production-gpu-examples) decode cleanly against `k8s.io/api` schemas, strict `NVIDIA/k8s-device-plugin` `v1` and `mig-parted` `v1` schemas, and GPU extended-resource / Guaranteed-QoS invariants:

- [01-gpu-operator-and-sharing-config.yaml](../deploy/k8s/production-gpu-examples/01-gpu-operator-and-sharing-config.yaml) : `RuntimeClass` `nvidia` , `time-slicing-config` ( `any` exclusive, `mig-mixed` , and `l4-inference` 4x shared) and `mig-parted-config` `ConfigMap` definitions, and a representative 8-GPU A100 80GB `Node` specification.
- [02-exclusive-4gpu-training-job.yaml](../deploy/k8s/production-gpu-examples/02-exclusive-4gpu-training-job.yaml) : Guaranteed-QoS 4-GPU exclusive `batch/v1` `Job` with `runtimeClassName: nvidia` , GFD `nodeAffinity` , GPU `tolerations` , `NCCL_DEBUG=INFO` , and 32 GiB memory-backed `/dev/shm` .
- [03-mig-and-timesliced-inference.yaml](../deploy/k8s/production-gpu-examples/03-mig-and-timesliced-inference.yaml) : `apps/v1` `Deployment` manifests comparing `nvidia.com/mig-1g.10gb: 1` mixed-MIG inference ( `Qwen/Qwen2.5-3B-Instruct` ) against `NVIDIA-L4-SHARED` time-sliced replica sharing.

Run offline typed schema and invariant tests (no cluster required), or run strict server-side admission validation against a reachable Kubernetes / KWOK API server with `gpu-operator` and `miniacp-workloads` namespaces created:

```bash
# Offline typed K8s + NVIDIA config + QoS invariant suite (no cluster needed)
go test -race -count=1 ./deploy/k8s/...

# Strict server-side dry-run against an active cluster or local KWOK API server
kubectl apply --dry-run=server --validate=strict -f deploy/k8s/production-gpu-examples/
```
