# Production Kubernetes GPU Scheduling Design

This document specifies how Kubernetes schedules physical NVIDIA GPUs in production clusters and how Mini-ACP maps its KWOK simulation onto physical GPU node pools. All configuration examples are stored under [deploy/k8s/production-gpu-examples](../deploy/k8s/production-gpu-examples) and validated against typed Kubernetes API schemas in [production_examples_test.go](../deploy/k8s/production_examples_test.go) .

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
| **GPU Feature Discovery (GFD)** | DaemonSet (paired with Node Feature Discovery) | Inspects GPU hardware attributes and writes structured node labels for model, VRAM, architecture, and MIG capability. | Node labels: `nvidia.com/gpu.product` , `nvidia.com/gpu.memory` , `nvidia.com/gpu.count` , `nvidia.com/mig.capable` |
| **DCGM Exporter** | DaemonSet | Collects NVML and DCGM hardware counters (SM utilization, framebuffer memory, NVLink bandwidth, temperature, power, Xid and ECC errors). | Prometheus `/metrics` + health signal input for `NodeProblemDetector` |

### Device Plugin Registration and Allocation Sequence

1. **Discovery** : `k8s-device-plugin` connects to the `kubelet` registration socket ( `/var/lib/kubelet/device-plugins/kubelet.sock` ) and exposes its plugin socket ( `/var/lib/kubelet/device-plugins/nvidia-gpu.sock` ).
2. **Inventory Stream** : `kubelet` opens a `ListAndWatch` gRPC stream. The plugin returns the list of healthy device IDs for `nvidia.com/gpu` (or `nvidia.com/mig-*` when MIG is enabled). `kubelet` updates `node.status.capacity` and `node.status.allocatable` on the API server.
3. **Pod Admission** : After `kube-scheduler` binds a Pod to the node, `kubelet` invokes `TopologyManager` to select aligned device IDs and calls `Allocate(deviceIDs)` on `k8s-device-plugin` .
4. **Container Launch** : `Allocate` returns device paths, host mounts, environment variables ( `NVIDIA_VISIBLE_DEVICES` ), or Container Device Interface (CDI) specs. `containerd` invokes the `nvidia` runtime handler to inject only the allocated GPUs into the container namespace.

See [01-gpu-operator-and-sharing-config.yaml](../deploy/k8s/production-gpu-examples/01-gpu-operator-and-sharing-config.yaml) for the `RuntimeClass` , sharing `ConfigMap` definitions, and representative physical GPU `Node` metadata.

## 2. Single-Node Non-Splittable GPU Scheduling and Hardware Affinity

Kubernetes models GPUs as opaque extended resources rather than divisible compute units like CPU millicores.

### Extended Resource Accounting Rules

- **Integer-only quantities** : Requests for `nvidia.com/gpu` (and MIG resources such as `nvidia.com/mig-1g.10gb` ) must be positive whole integers. Fractional values (for example `0.5` ) are rejected by API validation.
- **Equal requests and limits** : Every container requesting an extended resource must satisfy `resources.requests["nvidia.com/gpu"] == resources.limits["nvidia.com/gpu"]` . Overcommitment is prohibited.
- **Single-Pod, single-Node placement** : `kube-scheduler` binds one Pod to exactly one Node. A Pod requesting `nvidia.com/gpu: 4` requires at least 4 unallocated GPUs on a single host and cannot be split across two 2-GPU nodes.
- **Multi-node distributed training** : Workloads requiring more GPUs than a single host provides must run as coordinated multi-Pod jobs rather than one Pod. Production clusters pair workload operators—such as **Kubeflow Training Operator** ( `PyTorchJob` ) or **LeaderWorkerSet** —with a gang scheduler ( **Kueue** or **Volcano** ) so all worker Pods admit atomically and avoid partial-allocation deadlocks.

### Hardware Locality, NUMA, and Shared Memory

On multi-socket servers (for example 8-GPU A100 SXM4 or H100 SXM5 nodes), crossing QPI/UPI inter-socket links degrades PCIe and RDMA throughput.

- **Kubelet TopologyManager** : Set `--topology-manager-policy=single-numa-node` (paired with `CPUManager` `static` policy and Guaranteed QoS pods where CPU and memory `requests == limits` ) for latency-sensitive multi-GPU training so GPUs, CPU cores, and NICs align on the same NUMA domain. Use `best-effort` on mixed inference pools where strict NUMA rejection would reduce utilization.
- **NVLink and PCIe ordering** : Set `CUDA_DEVICE_ORDER=PCI_BUS_ID` and `NCCL_DEBUG=INFO` so NCCL topology detection logs link paths deterministically.
- **Shared memory** ( `/dev/shm` ) : Container runtimes default `/dev/shm` to 64 MiB, which causes `SIGBUS` failures during PyTorch DataLoader IPC and NCCL shared-memory collectives. Production training Pods mount a memory-backed `emptyDir` volume ( `medium: Memory` with an explicit `sizeLimit` ) at `/dev/shm` .

### Dedicated GPU Node Isolation (Affinity, Taints, and Tolerations)

GPU nodes carry high hourly cost and must not host CPU-only system or application Pods.

- **Node taints** : Provision GPU node pools with `nvidia.com/gpu=present:NoSchedule` .
- **Workload tolerations** : GPU Pods declare a matching `NoSchedule` toleration on `nvidia.com/gpu` .
- **Hardware affinity** : Workloads select exact GPU tiers via `nodeSelector` or `nodeAffinity` against GFD labels such as `nvidia.com/gpu.product: NVIDIA-A100-SXM4-80GB` and `nvidia.com/mig.capable: "true"` .

See [02-exclusive-4gpu-training-job.yaml](../deploy/k8s/production-gpu-examples/02-exclusive-4gpu-training-job.yaml) for a validated 4-GPU training `batch/v1` `Job` incorporating Guaranteed QoS, `runtimeClassName: nvidia` , GFD `nodeAffinity` , GPU `tolerations` , `NCCL_DEBUG=INFO` , and a 32 GiB memory-backed `/dev/shm` mount.

## 3. GPU Sharing and Partitioning Mechanisms

Production clusters match GPU isolation mechanisms to workload latency, memory footprint, and multi-tenant fault boundaries.

| Mechanism | Compute Isolation | Memory and Fault Isolation | Supported Architectures | Kubernetes Resource Naming | Target Workload Profiles |
| --- | --- | --- | --- | --- | --- |
| **Exclusive (Whole GPU)** | Dedicated SMs and copy engines per container | Full hardware memory and fault isolation per physical GPU | All NVIDIA GPUs (T4, L4, A100, H100) | `nvidia.com/gpu: N` ( `N >= 1` ) | Single-node multi-GPU training, large LLM fine-tuning, high-throughput FP8/BF16 serving |
| **Time-Slicing** | Preemptive context switching across shared SMs; noisy-neighbor latency variance | **None** ; shared VRAM and fault domain (one OOM or fatal kernel error affects co-located Pods) | All NVIDIA GPUs (commonly L4, T4, A10G) | `nvidia.com/gpu: 1` (over-advertised via `replicas` in device-plugin `ConfigMap` ) | Low-duty-cycle inference, embedding models, interactive notebooks, CI tests |
| **MIG (Multi-Instance GPU)** | Hardware-partitioned SM slices, L2 cache, and memory controllers | **Full hardware isolation** ; dedicated HBM slice and isolated fault domain per instance | Ampere and newer datacenter SXM/PCIe (A100, A30, H100, H200); **not supported on L4** | `nvidia.com/mig-1g.10gb` , `nvidia.com/mig-3g.40gb` (mixed strategy) or `nvidia.com/gpu` (single strategy) | Multi-tenant production LLM/vision inference requiring predictable tail latency |
| **MPS (Multi-Process Service)** | Concurrent CUDA kernel execution on shared SMs via `nvidia-cuda-mps-control` daemon; configurable SM percentage | Weak isolation; configurable per-client pinned VRAM cap, but fatal fault in MPS server disrupts co-located clients | Volta and newer (T4, L4, A100, H100) | `nvidia.com/gpu: 1` (configured via GPU Operator `sharing.mps` ) | Trusted single-tenant inference microservices with small kernels that under-utilize SMs |

### Configuration Guardrails

- **Time-slicing multi-replica safety** : Set `failRequestsGreaterThanOne: true` in `time-slicing-config` (see [01-gpu-operator-and-sharing-config.yaml](../deploy/k8s/production-gpu-examples/01-gpu-operator-and-sharing-config.yaml) ) so a Pod cannot request `nvidia.com/gpu: 2` and receive two virtual handles pointing to the same physical GPU.
- **MIG strategy selection** : Use `migStrategy: single` when every GPU on a node exposes identical slices (advertised as `nvidia.com/gpu` ), or `migStrategy: mixed` when heterogeneous profiles coexist on one node and Pods explicitly request `nvidia.com/mig-1g.10gb` or `nvidia.com/mig-3g.40gb` .
- **Co-locating pools** : Keep exclusive training pools, MIG inference pools, and time-sliced L4 pools in distinct node pools selected by `nvidia.com/gpu.product` , `nvidia.com/mig.capable` , and `nvidia.com/device-plugin.config` .

See [03-mig-and-timesliced-inference.yaml](../deploy/k8s/production-gpu-examples/03-mig-and-timesliced-inference.yaml) for validated `apps/v1` `Deployment` manifests covering `nvidia.com/mig-1g.10gb: 1` hardware-isolated inference and `l4-inference` time-sliced replica sharing.

## 4. Production Failure Modes, Detection, and Self-Healing

GPU clusters fail in distinct control-plane and hardware modes. Reliable recovery requires deterministic detection, capacity withdrawal, and fenced rescheduling.

### Failure Mode Matrix

| Failure Mode | Kubernetes Symptom | Root Cause | Detection and Control-Plane Response |
| --- | --- | --- | --- |
| **Scheduling saturation or fragmentation** | Pod remains `Pending` with `Insufficient nvidia.com/gpu` | Cluster GPUs occupied, fragmented across nodes (for example 2 free GPUs on each of two nodes for a 4-GPU task), or incompatible taint/affinity | Mini-ACP rejects statically inadmissible requests at submission (HTTP `422` ) and prevents multi-GPU starvation with per-tier sticky drain reservation ( `DRAINING_RESERVED_NODE:<node_id>` ). |
| **Pod admission race** ( `UnexpectedAdmissionError` ) | Pod fails immediately on the bound node before container start | A GPU failed health check or `TopologyManager` `single-numa-node` alignment failed between `kube-scheduler` bind and `kubelet` `Allocate` | `batch/v1` `Job` (with `backoffLimit: 0` ) transitions to `JobFailed` . Mini-ACP `controller-manager` calls `FailOrRetryAttempt` fenced by `attempt_no` , releasing slots and requeuing the task. |
| **Double-Bit ECC Error** ( `Xid 48` ) | CUDA `cudaErrorECCUncorrectable` ; container exits non-zero | Uncorrectable memory error in GPU HBM; pages retired up to row-remapper limit | `DCGM Exporter` / `NodeProblemDetector` reports unhealthy GPU; `k8s-device-plugin` removes device from `Allocatable` or node transitions to `CORDONED` / `NotReady` . |
| **GPU Fallen Off the Bus** ( `Xid 79` ) | Kernel `NVRM: Xid 79` ; `nvidia-smi` hangs or drops GPU | Fatal PCIe/NVLink link loss, power event, or board fault | `NodeProblemDetector` sets `NodeReady=False` (or node health controller cordons and drains the host). Node requires reset or cloud instance replacement. |
| **Contained ECC Error** ( `Xid 94` ) | Affected CUDA process terminates; sibling processes on healthy GPUs continue | Hardware-contained uncorrectable ECC fault confined to one application context (Ampere/Hopper) | Immediate attempt fails with `JobFailed` ; repeated `Xid 94` occurrences on the same device trigger DCGM threshold cordon and node maintenance. |

### Mini-ACP Self-Healing and Fencing Pipeline

When a physical GPU fault or node outage reaches the Kubernetes API server, Mini-ACP executes an atomic recovery path in `internal/k8sbridge` and `internal/coordinator` :

1. **Kubernetes State Transition** : `NodeProblemDetector` , DCGM health monitor, or `kubelet` marks the node `Ready=False` (or `k8s-device-plugin` reduces `status.allocatable["nvidia.com/gpu"]` ).
2. **Informer Ingestion** : The elected `controller-manager` leader receives the `core/v1` `Node` update via its `SharedIndexInformer` and calls `Coordinator.SyncNodeFromK8s` under PostgreSQL advisory lock `1001` . Monotonic `last_k8s_rv` fencing discards out-of-order or stale events.
3. **Epoch Bump and Atomic Eviction** :
   - On transition to `DOWN` ( `NodeReady != True` or `miniacp.io/node-state=down` ), `SyncNodeFromK8s` increments `nodes.node_epoch` , deletes any `node_reservations` row for that node, transitions running attempts on that node to `EVICTED` ( `evict_reason = NODE_FAILURE` ), clears `gpu_slots` , and requeues tasks with `current_attempt <= max_retries` ( `wait_reason = REQUEUED_AFTER_NODE_FAILURE` ) or marks exhausted tasks `FAILED` ( `MAX_RETRIES_EXCEEDED` ).
   - On partial GPU loss while the node stays `READY` ( `status.allocatable["nvidia.com/gpu"]` shrinks), `SyncNodeFromK8s` evicts attempts holding slot indices `>= new_total` ( `NODE_CAPACITY_SHRANK` ) and deletes removed `gpu_slots` rows without disturbing unaffected slots.
   - On Pod-level failure without node failure ( `UnexpectedAdmissionError` , `Xid 94` , or container OOM), the Job Informer observes `JobFailed` and invokes `Coordinator.FailOrRetryAttempt(taskID, attemptNo, reason)` .
4. **Fenced Rescheduling and Orphan Cleanup** : `SyncNodeFromK8s` and `FailOrRetryAttempt` emit `NOTIFY miniacp_wake` (payload `both` ). `scheduler` runs `RunScheduleOnce` under lock `1001` and places the requeued task onto a healthy `READY` node as `attempt_no + 1` carrying the target node's current `node_epoch` . `controller-manager` creates the new `batch/v1` `Job` and deletes the orphaned `Job` from the evicted attempt. Late completion or failure callbacks from the evicted attempt fail the `attempt_no == current_attempt` check and become idempotent no-ops.

## 5. Mapping Mini-ACP KWOK Simulation to Physical GPU Node Pools

Mini-ACP uses KWOK virtual nodes in local Docker Compose and GKE demo deployments so the full scheduling, failover, and Kubernetes reconciliation pipeline runs without billing physical GPUs during development and CI. Moving to physical GPU node pools preserves the scheduling policy, PostgreSQL ACID coordinator, and informer state machine.

| Subsystem | KWOK Simulation (Current Deployment) | Physical GKE GPU Node Pools ( `g2-standard-*` L4, `a2-highgpu-*` A100, `a3-highgpu-*` H100 ) | Go Code Changes Required |
| --- | --- | --- | --- |
| **Scheduling Policy** ( `internal/policy` ) | Pure `Plan` over `NodeSnapshot` , `QueuedTask` , and `Reservations` | Identical: evaluates `Flavor` , `TotalGPUs` , `FreeGPUs` , `State` | **Zero** |
| **ACID State Store** ( `internal/coordinator` ) | Advisory lock `1001` , `gpu_slots` , `node_epoch` , `last_k8s_rv` , `LISTEN/NOTIFY` | Identical: `SyncNodeFromK8s` , `RunScheduleOnce` , `CompleteTask` , `FailOrRetryAttempt` , `AssertInvariants` | **Zero** |
| **Node Discovery** ( `internal/k8sbridge` ) | Watches `miniacp.io/managed-gpu-node=true` ; reads `status.allocatable["nvidia.com/gpu"]` and `nvidia.com/gpu.product` | Identical: physical GPU nodes carry `nvidia.com/gpu.product` from GFD and `status.allocatable["nvidia.com/gpu"]` from `k8s-device-plugin` ; add `miniacp.io/managed-gpu-node=true` and `miniacp.io/flavor=<tier>` pool labels | **Zero** |
| **Leader Election & Job Reconciliation** ( `internal/k8sbridge` ) | `coordination.k8s.io/v1` `Lease` ( `miniacp-controller-manager` ); reconciles `batch/v1` `Job` pinned via `NodeAffinity` on `metadata.name` with matching `nvidia.com/gpu` requests/limits and `nvidia.com/gpu:NoSchedule` toleration | Identical reconciliation loop; `NodeAffinity` on `metadata.name` preserves `kube-scheduler` predicate and extended-resource checks rather than bypassing them with `spec.nodeName` | **Zero** for control-plane reconciliation |
| **Node Driver & Pod Execution Layer** | `deploy/k8s/base/kwok.yaml` ( `kwok-controller` + `Stage` CRDs advancing `registry.k8s.io/pause:3.10` via `miniacp.io/run-duration` ) | Swap `deploy/k8s/base/kwok.yaml` for the **NVIDIA GPU Operator** Helm release (or GKE-managed NVIDIA drivers + device plugin) | Swap manifests only for control-plane validation; parameterize Pod image, command, `runtimeClassName: nvidia` , `/dev/shm` , and drop the `kwok.x-k8s.io/node=fake` toleration and `miniacp.io/run-duration` annotation in `internal/k8sbridge/spec.go` when running user training/inference images |

### Migration Checklist for GKE Physical GPU Pools

1. **Provision GPU node pools** : Create GKE node pools (for example `g2-standard-24` with 2x L4, `a2-highgpu-4g` with 4x A100, or `a3-highgpu-8g` with 8x H100) with node labels `miniacp.io/managed-gpu-node=true` and `miniacp.io/flavor=<gpu-2x|gpu-4x|gpu-8x>` and taint `nvidia.com/gpu=present:NoSchedule` .
2. **Swap KWOK for NVIDIA GPU Operator** : Remove `kwok.yaml` from the Kustomize overlay resources and install the `NVIDIA GPU Operator` Helm chart (or GKE automatic driver installation) so `RuntimeClass` `nvidia` , `k8s-device-plugin` , GFD, and `DCGM Exporter` run on every GPU node.
3. **Update controller RBAC node scope** : In [deploy/k8s/base/rbac.yaml](../deploy/k8s/base/rbac.yaml) , replace the static KWOK `resourceNames` list under `ClusterRole/miniacp-controller-manager` `nodes` update/patch rules with the managed GPU pool node names or a label-enforced admission policy.
4. **Configure runtime injection** : Either set `nvidia` as the default containerd runtime on GPU nodes (or apply a mutating policy adding `runtimeClassName: nvidia` ) for zero-code control-plane testing, or extend `buildJobSpec` in [internal/k8sbridge/spec.go](../internal/k8sbridge/spec.go) to accept user container images, commands, `runtimeClassName: nvidia` , and `/dev/shm` mounts while omitting the `kwok.x-k8s.io/node=fake` toleration and `miniacp.io/run-duration` annotation.

## 6. Validated Reference Manifests

All reference manifests in [deploy/k8s/production-gpu-examples](../deploy/k8s/production-gpu-examples) decode cleanly against `k8s.io/api` schemas and satisfy GPU extended-resource invariants:

- [01-gpu-operator-and-sharing-config.yaml](../deploy/k8s/production-gpu-examples/01-gpu-operator-and-sharing-config.yaml) : `RuntimeClass` `nvidia` , `time-slicing-config` and `mig-parted-config` `ConfigMap` definitions, and a representative 8-GPU A100 `Node` specification.
- [02-exclusive-4gpu-training-job.yaml](../deploy/k8s/production-gpu-examples/02-exclusive-4gpu-training-job.yaml) : Guaranteed-QoS 4-GPU exclusive `batch/v1` `Job` with `runtimeClassName: nvidia` , GFD `nodeAffinity` , GPU `tolerations` , `NCCL_DEBUG=INFO` , and memory-backed `/dev/shm` .
- [03-mig-and-timesliced-inference.yaml](../deploy/k8s/production-gpu-examples/03-mig-and-timesliced-inference.yaml) : `apps/v1` `Deployment` manifests comparing `nvidia.com/mig-1g.10gb: 1` hardware-isolated inference against time-sliced L4 `nvidia.com/gpu: 1` replica sharing.

Run schema and invariant verification locally:

```bash
go test -race -count=1 ./deploy/k8s/...
kubectl apply --dry-run=client -f deploy/k8s/production-gpu-examples/
```
