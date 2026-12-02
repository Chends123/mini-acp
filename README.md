# Mini-ACP (Mini AI Computing Platform)

Mini-ACP is a GPU task management and single-node multi-GPU scheduling control plane built in Go, PostgreSQL 16, React 19, and Kubernetes. It enforces strict single-node non-splittable GPU allocation, atomic per-GPU slot accounting, automatic queue draining and rescheduling, node failover eviction, and live `batch/v1` `Job` reconciliation.

## Table of Contents

- [Capabilities and Default Cluster Topology](#capabilities-and-default-cluster-topology)
- [Architecture and Design Decisions](#architecture-and-design-decisions)
- [Scheduling Policy and State Lifecycle](#scheduling-policy-and-state-lifecycle)
- [Quickstart: Local Docker Compose and Development](#quickstart-local-docker-compose-and-development)
- [Cloud Deployment: Google Kubernetes Engine (GKE Standard)](#cloud-deployment-google-kubernetes-engine-gke-standard)
- [REST API, CLI Flags, and Prometheus Metrics Reference](#rest-api-cli-flags-and-prometheus-metrics-reference)
- [Verification Suite and Engineering Workflow](#verification-suite-and-engineering-workflow)

## Capabilities and Default Cluster Topology

- **Single-node non-splittable GPU scheduling** : Every task requesting `N` GPUs binds to `N` discrete slots on a single node; cross-node GPU splitting and over-allocation are impossible by transaction and invariant verification.
- **Pluggable pure-Go scheduling policy** : 128-bit exact-ratio `Binpack` BestFit placement, uncapped linear wait-time aging, and per-tier sticky drain reservations prevent multi-GPU starvation without holding database locks inside policy logic.
- **High-availability multi-replica control plane** : Runs 2x `api-server` , 2x `scheduler` , 2x `controller-manager` , and 2x `web` pods with zero-downtime leader failover and ACID state convergence.
- **Interactive workbench and live telemetry** : React 19 + Ant Design 5 + TanStack Query UI displays cluster KPIs, per-GPU slot grids, task submission, task lifecycle controls, and per-attempt timelines backed by OpenAPI 3.0.3 typed clients and Prometheus `/metrics` .
- **Production Kubernetes GPU evolution** : Reconciles real Kubernetes `core/v1` `Node` and `batch/v1` `Job` objects; see [docs/kubernetes-gpu-design.md](docs/kubernetes-gpu-design.md) for the physical NVIDIA GPU Operator architecture and validated manifests.

### Default 6-Node / 28-GPU Topology

The default KWOK topology ( [deploy/kwok/nodes-6x-default.yaml](deploy/kwok/nodes-6x-default.yaml) ) provisions 6 heterogeneous GPU nodes totaling 28 GPUs. A 2-node / 6-GPU fixture ( [deploy/kwok/nodes-2x-mandatory.yaml](deploy/kwok/nodes-2x-mandatory.yaml) : `node-a` 4x A100 + `node-b` 2x L4) is embedded for mandatory 2-node integration tests.

| Node ID | Flavor ( `miniacp.io/flavor` ) | GPU Model ( `nvidia.com/gpu.product` ) | Allocatable `nvidia.com/gpu` |
| --- | --- | --- | --- |
| `node-h100-01` , `node-h100-02` | `gpu-8x` | `NVIDIA-H100-80GB` | `8` each (16 total) |
| `node-a` , `node-a-02` | `gpu-4x` | `NVIDIA-A100-80GB` | `4` each (8 total) |
| `node-b` , `node-b-02` | `gpu-2x` | `NVIDIA-L4-24GB` | `2` each (4 total) |

## Architecture and Design Decisions

![Mini-ACP Control-Plane and Data-Plane Architecture](docs/assets/architecture.svg)

### Deep Package Boundaries

Mini-ACP isolates domain logic, PostgreSQL state ownership, and Kubernetes API access into three deep Go packages compiled into one `miniacp` binary ( [cmd/miniacp](cmd/miniacp) ):

1. **Scheduling policy** ( `internal/policy` , [internal/policy/policy.go](internal/policy/policy.go) ) : Pure scheduling planner with zero I/O, zero locks, and dependencies restricted to the Go standard library and `internal/domain` . Computes deterministic `PlanResult` placements, reservation diffs, and `wait_reason` diagnostics from an immutable `ClusterSnapshot` .
2. **PostgreSQL coordinator** ( `internal/coordinator` , [internal/coordinator/coordinator.go](internal/coordinator/coordinator.go) ) : Sole owner of PostgreSQL 16 schema migrations ( [migrations/001_init.sql](migrations/001_init.sql) ), ACID state transitions, `LISTEN/NOTIFY` wakeups, and invariant checks across five tables ( `nodes` , `gpu_slots` , `node_reservations` , `tasks` , `task_attempts` ).
3. **Kubernetes bridge** ( `internal/k8sbridge` , [internal/k8sbridge/bridge.go](internal/k8sbridge/bridge.go) ) : Sole owner of `k8s.io/client-go` calls. Runs `SharedIndexInformer` watches for managed GPU `Node` resources ( `miniacp.io/managed-gpu-node=true` ) and workload `batch/v1` `Job` / `Pod` objects in `miniacp-workloads` , guarded by `coordination.k8s.io/v1` `Lease` leader election ( `miniacp-controller-manager` in `miniacp-system` ).

### Runtime Processes

| Subcommand | Default Port | Replicas (Compose / K8s) | Role and Isolation Boundary |
| --- | --- | --- | --- |
| `miniacp api-server` | `:8080` | 2 | Stateless Chi REST API, `/healthz` , `/readyz` , `/metrics` . Imports neither `client-go` nor `internal/k8sbridge` and holds no Kubernetes ServiceAccount token. |
| `miniacp scheduler` | `:8081` | 2 | Executes `RunScheduleOnce` on coalesced `LISTEN miniacp_wake` signals and fallback timer ticks. Serialized by non-blocking `pg_try_advisory_xact_lock(1001)` . |
| `miniacp controller-manager` | `:8082` | 2 (active/standby) | Elected `Lease` holder synchronizes Kubernetes `Node` inventory, creates/deletes `batch/v1` `Job` objects, and reports `JobComplete` / `JobFailed` callbacks. |
| `miniacp check-invariants` | CLI exit code | One-shot | Runs `Coordinator.AssertInvariants` inside a single `REPEATABLE READ READ ONLY` snapshot and prints `{"status":"ok"}` on pass. |

### Key Consistency Mechanisms

- **Advisory lock discipline** : Schema migrations acquire blocking transaction advisory locks `1000` then `1001` . State mutations ( `SyncNodeFromK8s` , `SetNodeAdminState` , `CompleteTask` , `CancelTask` , `FailOrRetryAttempt` , `UpdateAttemptK8sPhase` ) acquire blocking lock `1001` with `SET LOCAL lock_timeout = '3000ms'` . `SubmitTask` locks `nodes FOR SHARE` without lock `1001` so ingress scales under scheduler load. `RunScheduleOnce` uses non-blocking `pg_try_advisory_xact_lock(1001)` so contended scheduler replicas skip immediately rather than queuing behind locks.
- **Coalesced wake notifications** ( `LISTEN/NOTIFY` ) : Committed mutations notify channel `miniacp_wake` with payloads `sched` , `k8s` , or `both` . Subscribers coalesce notifications into a buffered-1 channel with exponential reconnect backoff ( `100ms` to `2s` ) and a fallback polling ticker so missed notifications during disconnects still converge.
- **Zero physical foreign keys with invariant verification** : Tables link logically and rely on ACID coordinator transactions plus `AssertInvariants` ( [internal/coordinator/invariants.go](internal/coordinator/invariants.go) ) to verify four cross-table guarantees: node-to-slot contiguity `[0..total_gpus-1]` , zero split-node allocations, strict `RUNNING` bijection across `tasks` , `task_attempts` , and `gpu_slots` , and valid per-tier reservation caps.
- **Monotonic fencing** ( `last_k8s_rv` , `node_epoch` , `attempt_no` ) : `SyncNodeFromK8s` rejects positive Kubernetes `ResourceVersion` regressions against `nodes.last_k8s_rv` . Every transition to `DOWN` increments `nodes.node_epoch` and records it on newly scheduled attempts. Bridge callbacks ( `CompleteTask` , `FailOrRetryAttempt` ) fence on `attempt_no == tasks.current_attempt` , turning late callbacks from evicted attempts into idempotent no-ops.

## Scheduling Policy and State Lifecycle

![Mini-ACP Task and TaskAttempt State Machine](docs/assets/task-lifecycle.svg)

### Admission and Placement Rules

1. **Static admission check** : `SubmitTask` validates input constraints and verifies `gpu_count` does not exceed the maximum `total_gpus` of any flavor-compatible node in cluster inventory (returning HTTP `422` when inadmissible). Requests remain admissible when compatible nodes are temporarily `CORDONED` or `DOWN` so queued work resumes once nodes recover.
2. **Idempotent submission and actions** : Supplying `Idempotency-Key` (1–128 chars) stores a SHA-256 hash over the normalized submission payload. Replaying the same key and payload returns HTTP `200` with the original task; reusing the key with a different payload returns HTTP `409` . `POST /complete` on `COMPLETED` and `POST /cancel` on `CANCELED` return HTTP `200` idempotently.
3. **Uncapped linear wait-time aging** : Queued tasks sort by `EffectiveScore DESC` , then `created_at ASC` , then `task_id ASC` :
   ```text
   EffectiveScore = (Priority * PriorityStepSec) + max(0, Now - CreatedAt)
   ```
   With the default `PriorityStepSec = 60` , a `Low` ( `0` ) task overtakes a newly submitted `Normal` ( `1` ) task after 60 seconds and a `High` ( `2` ) task after 120 seconds, bounding wait times without starving lower tiers.
4. **128-bit exact-ratio Binpack BestFit** : Among unreserved `READY` compatible nodes with `free_gpus >= gpu_count` , `policy.Plan` selects the node maximizing post-placement utilization `(total - free + req) / total` using exact 128-bit cross-multiplication ( `math/bits.Mul64` ) to eliminate floating-point rounding drift. Tie-breakers prefer smaller `total_gpus` (preserving larger multi-GPU nodes for larger jobs), then `node_id ASC` .
5. **Per-tier sticky drain reservation** : When a high-scoring queued task cannot fit immediately, `policy.Plan` reserves at most `MaxReservedPerTier` (default `1` ) unreserved `READY` compatible node per `(flavor, total_gpus)` tier (choosing smallest `total_gpus` , highest `free_gpus` , `node_id ASC` ). No other task may place onto a reserved node while it drains ( `wait_reason = DRAINING_RESERVED_NODE:<node_id>` ). If another node frees enough GPUs first, the task places early, releases its reservation, and restarts the fixed-point placement pass so higher-scored waiting tasks claim unlocked GPUs immediately.

## Quickstart: Local Docker Compose and Development

### Prerequisites

- Docker Engine with Docker Compose v2
- `curl` and `python3` (for demo and E2E scripts)
- Go 1.25+, `golangci-lint` v2, Node.js 22+, and `pnpm` 11+ (for local development and test suites)

### Multi-Replica Docker Compose Stack

Launch PostgreSQL 16, KWOK, 2x `api-server` , 2x `scheduler` , 2x `controller-manager` , and the Nginx + React workbench on `http://127.0.0.1:18080` :

```bash
make up
```

Open `http://127.0.0.1:18080` in a browser to inspect the 6-node / 28-GPU cluster, submit tasks, and watch live slot allocations and attempt transitions.

Exercise node maintenance, live failover eviction, recovery, and the full end-to-end suite:

```bash
make demo-cordon     # Cordon node-a (stops new placements, existing tasks drain)
make demo-failover   # Mark node-a DOWN (evicts running attempts and reschedules)
make demo-recover    # Restore node-a to READY
make e2e             # Run scripts/e2e-compose.sh + miniacp check-invariants
make down            # Stop containers and remove volumes
```

Override the local port with `MINIACP_PORT=19080 make up` .

### Local Development Workflow

```bash
# Run Go linters, Go tests (with race detector), and frontend typecheck/lint/test/build
make check

# Run PostgreSQL-backed coordinator, API, and mandatory E2E Go tests
TEST_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:5432/miniacp?sslmode=disable" \
  go test -race -count=1 -cover ./...

# Build the Go CLI binary (bin/miniacp)
make build

# Run frontend dev server and regenerate OpenAPI TypeScript types
pnpm --dir web generate:api
pnpm --dir web dev
```

## Cloud Deployment: Google Kubernetes Engine (GKE Standard)

Kubernetes manifests are organized under [deploy/k8s](deploy/k8s) using Kustomize:

- [deploy/k8s/base](deploy/k8s/base) : Namespaces ( `miniacp-system` , `miniacp-workloads` ), least-privilege RBAC, `kwok-controller` + bootstrap `Job` , PostgreSQL 16 `StatefulSet` , and 2x replica Deployments for `api-server` , `scheduler` , `controller-manager` , and `web` .
- [deploy/k8s/overlays/local](deploy/k8s/overlays/local) : Local cluster overlay using `imagePullPolicy: IfNotPresent` and `NodePort` `30080` .
- [deploy/k8s/overlays/gke](deploy/k8s/overlays/gke) : GKE overlay pinning Artifact Registry images, `standard-rwo` 10 GiB PostgreSQL PVC, external `LoadBalancer` Service on port `80` , and `ALLOW_ADMIN_PROXY=false` on the public Nginx ingress.

### Live Verified GKE Topology and Admin Security Boundary

Mini-ACP is verified on a live **GKE Standard** cluster ( `miniacp-gke` in `asia-east1-b` , project `project-2caf212c-849b-4b92-a78` ) serving the public workbench and REST API at `http://35.221.214.242` with 6 Ready virtual KWOK GPU nodes (28 GPUs) alongside GKE worker nodes.

To prevent unauthenticated cluster node mutations from the public internet:

- The GKE overlay sets `ALLOW_ADMIN_PROXY=false` in [patch-web-loadbalancer.yaml](deploy/k8s/overlays/gke/patch-web-loadbalancer.yaml) , causing Nginx ( [web/nginx.conf](web/nginx.conf) ) to reject all public `/api/v1/admin/*` requests with HTTP `403` .
- Operators and [scripts/e2e-gke.sh](scripts/e2e-gke.sh) mutate node states exclusively over an authenticated cluster-internal `kubectl port-forward` tunnel to `svc/api-server:8080` .

Deploy, verify against live GKE, and tear down when finished:

```bash
kubectl apply -k deploy/k8s/overlays/gke
./scripts/e2e-gke.sh
kubectl exec -n miniacp-system deploy/api-server -- /usr/local/bin/miniacp check-invariants
make gke-down
```

`./scripts/e2e-gke.sh` checks public HTTP `403` admin blocking, establishes an ephemeral `kubectl port-forward` admin channel, executes all 7 E2E scenarios in [scripts/e2e-verify.sh](scripts/e2e-verify.sh) (including live `batch/v1` `Job` and `Running` `Pod` inspection in `miniacp-workloads` ), and runs `miniacp check-invariants` against GKE PostgreSQL.

## REST API, CLI Flags, and Prometheus Metrics Reference

### REST API Endpoints ( [api/openapi.yaml](api/openapi.yaml) )

| Method | Path | Behavior | Key Status Codes |
| --- | --- | --- | --- |
| `POST` | `/api/v1/tasks` | Submit a GPU task (optional `Idempotency-Key` header; 64 KiB JSON body limit). | `201` created, `200` idempotent replay, `400` , `409` payload mismatch, `413` , `415` , `422` inadmissible |
| `GET` | `/api/v1/tasks` | List tasks filtered by `status` , `flavor` , `q` (name/ID substring), `limit` (1..200, default 50), `offset` (>= 0). | `200` , `400` |
| `GET` | `/api/v1/tasks/{taskId}` | Fetch `TaskDetail` including ordered `attempts` history. | `200` , `400` , `404` |
| `POST` | `/api/v1/tasks/{taskId}/complete` | Complete a `RUNNING` task and release GPU slots (idempotent on `COMPLETED` ). | `200` , `400` , `404` , `409` |
| `POST` | `/api/v1/tasks/{taskId}/cancel` | Cancel a `QUEUED` or `RUNNING` task, releasing reservations or GPU slots (idempotent on `CANCELED` ). | `200` , `400` , `404` , `409` |
| `GET` | `/api/v1/nodes` | List managed GPU nodes with effective `state` , `admin_state` , `k8s_state` , `node_epoch` , `reserved_for_task_id` , and per-slot `slots` . | `200` |
| `GET` | `/api/v1/cluster/summary` | Return cluster totals, node counts by state, task counts by status, `max_ready_node_free_gpus` , and `max_single_node_gpus` . | `200` |
| `PATCH` | `/api/v1/admin/nodes/{nodeId}/state` | Set node admin override ( `READY` clears override; `CORDONED` / `DOWN` applies override). Blocked with `403` on public GKE Nginx. | `200` , `400` , `403` (public GKE), `404` , `413` , `415` |
| `GET` | `/healthz` , `/readyz` , `/metrics` | Liveness probe, dependency readiness probe ( `503` when degraded), and Prometheus exposition endpoint. | `200` , `503` |

### CLI Subcommands, Flags, and Environment Variables ( [cmd/miniacp](cmd/miniacp) )

Explicit CLI flags take precedence over environment variables.

| Subcommand | Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- | --- |
| All subcommands | `--database-url` | `DATABASE_URL` | *(required)* | PostgreSQL connection URL. |
| `api-server` | `--http-addr` | `HTTP_ADDR` | `:8080` | HTTP listen address for REST API, probes, and metrics. |
| `api-server` | `--cors-origin` | `CORS_ORIGIN` | `*` | `Access-Control-Allow-Origin` response header value. |
| `scheduler` | `--probe-addr` | `PROBE_ADDR` | `:8081` | Probe and Prometheus `/metrics` listen address. |
| `scheduler` | `--priority-step-sec` | `PRIORITY_STEP_SEC` | `60` | Linear wait-time aging seconds per priority tier. |
| `scheduler` | `--max-reserved-per-tier` | `MAX_RESERVED_PER_TIER` | `1` | Maximum simultaneous drain reservations per `(flavor, total_gpus)` tier. |
| `scheduler` | `--poll-interval` | `POLL_INTERVAL` | `500ms` ( `2s` in Compose/K8s) | Fallback scheduler tick interval alongside `LISTEN miniacp_wake` . |
| `controller-manager` | `--kubeconfig` | `KUBECONFIG` | `""` (in-cluster config) | Path to kubeconfig file; falls back to in-cluster credentials when empty. |
| `controller-manager` | `--probe-addr` | `PROBE_ADDR` | `:8082` | Probe and Prometheus `/metrics` listen address. |
| `controller-manager` | `--workload-namespace` | `WORKLOAD_NAMESPACE` | `miniacp-workloads` | Kubernetes namespace for reconciled `batch/v1` `Job` objects. |
| `controller-manager` | `--lease-namespace` | `LEASE_NAMESPACE` | `miniacp-system` | Kubernetes namespace for the leader-election `Lease` . |
| `controller-manager` | `--lease-name` | `LEASE_NAME` | `miniacp-controller-manager` | Kubernetes `Lease` object name. |
| `controller-manager` | `--enable-leader-election` | `ENABLE_LEADER_ELECTION` | `true` | Enable `coordination.k8s.io/v1` `Lease` leader election. |
| `controller-manager` | `--reconcile-interval` | `RECONCILE_INTERVAL` | `2s` | Periodic forward-reconciliation fallback interval. |
| `controller-manager` | `--max-reserved-per-tier` | `MAX_RESERVED_PER_TIER` | `1` | Per-tier reservation cap applied during node sync reconciliation. |

### Prometheus Metrics ( [internal/metrics/metrics.go](internal/metrics/metrics.go) )

Every `miniacp` service exposes an isolated Prometheus registry at `/metrics` with bounded label cardinality and a live cluster snapshot collector (2-second scrape timeout):

| Metric Name | Type | Labels | Description |
| --- | --- | --- | --- |
| `miniacp_gpu_slots_total` | Gauge | — | Total managed GPU slots across all known cluster nodes. |
| `miniacp_gpu_slots_allocated` | Gauge | — | Currently allocated GPU slots across all cluster nodes. |
| `miniacp_gpu_slots_free` | Gauge | — | Currently free GPU slots across all cluster nodes. |
| `miniacp_nodes_by_state` | Gauge | `state` ( `READY` , `CORDONED` , `DOWN` ) | Managed GPU node count grouped by effective state. |
| `miniacp_tasks_by_status` | Gauge | `status` ( `QUEUED` , `RUNNING` , `COMPLETED` , `CANCELED` , `FAILED` ) | Task count grouped by lifecycle status. |
| `miniacp_metrics_scrape_errors_total` | Counter | — | Live cluster snapshot query errors during `/metrics` scrapes. |
| `miniacp_http_requests_total` | Counter | `method` , `route` , `status` | Total HTTP requests labeled by bounded method, Chi route pattern, and status code. |
| `miniacp_http_request_duration_seconds` | Histogram | `method` , `route` | HTTP request handling latency in seconds. |
| `miniacp_schedule_runs_total` | Counter | `outcome` ( `placed` , `idle` , `error` ) | Scheduler tick outcomes. |
| `miniacp_schedule_placements_total` | Counter | — | Total tasks transitioned from `QUEUED` to `RUNNING` . |
| `miniacp_schedule_duration_seconds` | Histogram | — | Latency of each `RunScheduleOnce` tick in seconds. |
| `miniacp_reconcile_total` | Counter | `component` , `outcome` ( `success` , `error` ) | Kubernetes bridge reconciliation executions ( `node_sync` , `node_delete` , `job_sync` , `reconcile_nodes` , `reconcile_jobs` , `leader_loop` ). |
| `miniacp_reconcile_errors_total` | Counter | `component` | Failed Kubernetes bridge reconciliation executions. |
| `miniacp_reconcile_duration_seconds` | Histogram | `component` | Latency of Kubernetes bridge reconciliation executions in seconds. |

## Verification Suite and Engineering Workflow

### Automated Verification Gates

| Check | Command | Coverage |
| --- | --- | --- |
| Go lint, unit, race, and frontend checks | `make check` | `golangci-lint` v2, `go test -race -count=1 -cover ./...` (domain, policy, PostgreSQL coordinator + chaos tests, `k8sbridge` , `apiserver` , `metrics` , `cmd/miniacp` , production GPU manifest schema tests), plus TypeScript typecheck, ESLint, Vitest behavioral suite, and Vite production build. |
| Local multi-replica E2E | `make e2e` | Spins up multi-replica Docker Compose, verifies 2 replicas per control-plane service, tests probes/SPA/metrics, `Idempotency-Key` ( `201` -> `200` -> `409` ), `422` over-capacity rejection, BestFit binpacking, drain reservation anti-starvation, live `node-a` failover ( `EVICTED` -> rescheduled `COMPLETED` ), recovery, and `miniacp check-invariants` . |
| Live GKE E2E | `./scripts/e2e-gke.sh` | Verifies public `/api/v1/admin/*` HTTP `403` protection, authenticated `port-forward` admin channel, live Kubernetes `Job` and `Running` `Pod` objects in `miniacp-workloads` , all 7 E2E scenarios, and in-cluster `miniacp check-invariants` . |
| Manifest and SVG validation | `kubectl kustomize` + CI `deploy-manifests` | Validates shell scripts ( `bash -n` , `shellcheck` ), `docker compose config` , Kustomize `base` / `local` / `gke` overlays, production GPU example manifests, and strict XML parsing for `docs/assets/*.svg` . |

### Production GPU Design Documentation

For the full production NVIDIA GPU node stack design (GPU Operator, `k8s-device-plugin` gRPC protocol, `TopologyManager` NUMA/NVLink locality, `Exclusive` vs. `Time-Slicing` vs. `MIG` vs. `MPS` comparison, `Xid` hardware fault self-healing, and KWOK-to-GKE physical GPU pool migration), see [docs/kubernetes-gpu-design.md](docs/kubernetes-gpu-design.md) and the validated manifests in [deploy/k8s/production-gpu-examples](deploy/k8s/production-gpu-examples) .

### Engineering Delivery Workflow

Mini-ACP is structured and verified through a disciplined vertical delivery workflow:

- **Stacked vertical PRs** ( `pstack` ) : Delivered in independent reviewable layers—domain and scheduling policy, PostgreSQL ACID coordinator, Kubernetes `client-go` bridge, REST API/CLI/metrics, React 19 workbench, multi-replica Docker Compose and GKE manifests, and production GPU design documentation—keeping every slice independently testable on CI.
- **Reduced-principles implementation** ( `$ub-mode` ) : Each layer establishes clean data shapes and domain boundaries before logic, pins behavior with failing tests first, isolates single writers for shared mutable state, and enforces cross-table invariants continuously.
- **Dual-model verification** ( `/interrogate` ) : Architectural specifications and completed implementations undergo adversarial cross-model review against concurrency races, Kubernetes reconciliation edge cases, security boundaries, and specification drift before merge.
