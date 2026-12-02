# Mini-ACP

Mini-ACP 是一个面向单节点多卡场景的 GPU 任务管理与资源调度平台。用户通过 Web 界面或 REST 接口提交计算任务，系统根据节点空闲卡数自动安排任务运行或进入队列等待，并将运行任务同步为 Kubernetes `batch/v1` `Job` 。当任务完成、取消或所在节点发生故障时，系统自动回收 GPU 卡槽并重新调度等待中的任务。

## 目录

- [功能特性](#功能特性)
- [技术栈与目录结构](#技术栈与目录结构)
- [快速开始](#快速开始)
- [测试与验证](#测试与验证)
- [接口、命令行参数与监控指标](#接口命令行参数与监控指标)
- [已知限制](#已知限制)

## 功能特性

- **单节点整机分配** ：申请 `N` 张 GPU 的任务固定分配在同一台节点的 `N` 个独立卡槽上，不做跨节点拆分，也不会将同一张卡同时分配给多个运行任务。
- **队列优先级与防饿死调度** ：综合任务优先级与排队等待时长计算调度顺序，采用最佳适配（Best-Fit）减少节点碎片，并通过节点排空预留防止小卡任务持续插队阻塞多卡任务。
- **节点排空与故障自动迁移** ：支持将节点设为 `READY` 、 `CORDONED` （排空维护）或 `DOWN` （离线故障）。运行节点离线时，系统自动驱逐受影响的任务尝试并在健康节点上重新拉起。
- **Web 算力工作台** ：实时展示集群 GPU 使用概况、各节点单卡占用状态、排队原因说明、运行进度以及单任务多次尝试的迁移记录。
- **多副本部署与可观测性** ：API 服务、调度器与控制器均支持双副本部署，内置存活探针 `/healthz` 、就绪探针 `/readyz` 、Prometheus `/metrics` 指标以及数据一致性检查命令 `miniacp check-invariants` 。

![系统组件与数据流架构](docs/assets/architecture.svg)

完整的组件交互、数据库锁机制、调度规则推导以及接入物理 Kubernetes GPU 集群的设计说明见 [系统架构文档](docs/architecture.md) 。

## 技术栈与目录结构

| 层次 | 技术选型 | 说明 |
| --- | --- | --- |
| 后端服务 | Go 1.25 + `chi/v5` + `cobra` | 编译为单一二进制 `miniacp` ，通过子命令启动 `api-server` 、 `scheduler` 、 `controller-manager` 与 `check-invariants` 。 |
| 状态存储 | PostgreSQL 16 + `pgx/v5` | 存储节点、单卡槽位、排空预留、任务与尝试记录，使用事务咨询锁与 `LISTEN/NOTIFY` 实现并发控制和实时唤醒。 |
| 集群适配 | `k8s.io/client-go` + `KWOK v0.8.0` | 通过 Informer 与 `Lease` 选主同步节点和 `batch/v1` `Job` ；默认使用 `KWOK` 模拟 `6` 台共 `28` 卡的异构 GPU 集群（ `2` 台 `8` 卡 H100、 `2` 台 `4` 卡 A100、 `2` 台 `2` 卡 L4）。 |
| 前端界面 | React 19 + TypeScript + Ant Design 5 + TanStack Query | 根据 [api/openapi.yaml](api/openapi.yaml) 自动生成前端接口类型，由 Nginx 容器托管静态资源并反向代理后端接口。 |

仓库主要目录如下：

- [api/openapi.yaml](api/openapi.yaml) ：REST 接口的 OpenAPI 3.0.3 规范。
- [migrations/001_init.sql](migrations/001_init.sql) ：PostgreSQL 表结构与索引定义。
- [cmd/miniacp](cmd/miniacp) ：服务进程与运维校验子命令入口。
- [internal/domain](internal/domain) ：核心状态枚举、值类型与参数校验。
- [internal/policy](internal/policy) ：纯内存调度规划模块（优先级加权、Best-Fit 选点、节点排空预留）。
- [internal/coordinator](internal/coordinator) ：PostgreSQL 事务协调、咨询锁、通知订阅与跨表一致性检查。
- [internal/k8sbridge](internal/k8sbridge) ：Kubernetes 节点与 `Job` 监听同步及 `Lease` 选主。
- [internal/apiserver](internal/apiserver) 与 [internal/metrics](internal/metrics) ：HTTP 路由处理与 Prometheus 指标采集。
- [web](web) ：React 单页工作台源码与 Nginx 代理配置。
- [deploy](deploy) 与 [scripts](scripts) ： `KWOK` 拓扑配置、Kustomize 部署清单、物理 GPU 参考 YAML 与端到端验收脚本。
- [docs/architecture.md](docs/architecture.md) ：系统架构与 Kubernetes GPU 集群接入设计文档。

## 快速开始

### 环境要求

- 容器化一键运行：Docker Engine 与 Docker Compose v2、 `curl` 、 `python3`
- 本地源码开发与单测：Go 1.25+、 `golangci-lint` v2、Node.js 22+、 `pnpm` 11+

### 使用 Docker Compose 本地运行

1. 在仓库根目录构建并启动全部服务：
   ```bash
   make up
   ```
   命令返回时，PostgreSQL 16、 `KWOK` 集群与 `6` 台虚拟 GPU 节点、双副本后端服务及 Nginx 前端容器均已启动并通过健康检查。

2. 用浏览器访问 `http://127.0.0.1:18080` 提交任务、查看单卡占用状态与尝试记录。若默认端口被占用，可指定端口启动： `MINIACP_PORT=19080 make up` 。

3. 模拟节点排空维护、节点离线迁移与恢复：
   ```bash
   make demo-cordon     # 将 node-a 设为 CORDONED（停止分派新任务，存量任务继续运行）
   make demo-failover   # 将 node-a 设为 DOWN（驱逐运行中任务并自动迁移至其他健康节点）
   make demo-recover    # 将 node-a 恢复为 READY
   ```

4. 停止服务并清理数据卷：
   ```bash
   make down
   ```

### 本地源码构建与前端调试

```bash
# 编译后端二进制至 bin/miniacp
make build

# 根据 api/openapi.yaml 同步生成前端 TypeScript 类型
pnpm --dir web generate:api

# 启动前端开发服务器（监听 :5173，将 /api 代理至 localhost:8080）
pnpm --dir web dev
```

### Kubernetes 与 GKE 部署

Kustomize 部署清单位于 [deploy/k8s](deploy/k8s) ：

- [deploy/k8s/base](deploy/k8s/base) ：命名空间、RBAC、 `kwok-controller` 与初始化 Job、PostgreSQL `StatefulSet` 及各服务双副本 Deployment。
- [deploy/k8s/overlays/local](deploy/k8s/overlays/local) ：本地集群覆盖层，通过 `NodePort` `30080` 暴露前端服务。
- [deploy/k8s/overlays/gke](deploy/k8s/overlays/gke) ：GKE Standard 覆盖层，配置持久化存储卷与外部 `LoadBalancer` Service，并通过 `ALLOW_ADMIN_PROXY=false` 在公网网关拦截 `/api/v1/admin/*` （返回 HTTP `403` ），运维操作通过认证后的 `kubectl port-forward svc/api-server 8080:8080` 执行。
- [deploy/k8s/production-gpu-examples](deploy/k8s/production-gpu-examples) ：面向真实物理显卡集群的 `RuntimeClass` 、设备插件共享配置、多卡独占训练 `Job` 与 `MIG` 推理服务参考清单。

部署并验证当前 `kubectl` 上下文指向的 GKE 集群：

```bash
kubectl apply -k deploy/k8s/overlays/gke
./scripts/e2e-gke.sh
kubectl exec -n miniacp-system deploy/api-server -- /usr/local/bin/miniacp check-invariants
```

> **注意** ： `Makefile` 中的 `make gke-down` 会调用 `gcloud container clusters delete --quiet` 删除 `GKE_CLUSTER` （默认 `miniacp-gke` ）指定的整座 GKE 集群，仅在确认销毁云端环境时执行。

## 测试与验证

```bash
# 运行 Go 静态检查、竞态单测及前端类型/单测/构建检查
make check

# 指定 PostgreSQL 连接串运行包含并发压测与端到端回归的完整 Go 测试
TEST_DATABASE_URL="postgres://postgres:postgres@127.0.0.1:5432/miniacp?sslmode=disable" \
  go test -race -count=1 -cover ./...

# 启动 Docker Compose 多副本环境并执行 7 步全链路验收与数据一致性检查
make e2e
```

主要测试模块包括：

- **策略单测与随机仿真** （ [policy_test.go](internal/policy/policy_test.go) ）：测试单节点分配约束、Best-Fit 装箱、等待时间老化反超、多规格排空预留、提前解锁重扫及多轮随机任务流仿真。
- **数据库并发与一致性测试** （ [chaos_test.go](internal/coordinator/chaos_test.go) ）：在真实 PostgreSQL 16 上启动 `50` 个并发协程混合执行提交、调度、完成、取消与节点离线操作，结束时调用 `AssertInvariants` 校验全表状态自洽。
- **Kubernetes 控制器与选主测试** （ [bridge_kwok_test.go](internal/k8sbridge/bridge_kwok_test.go) ）：拉起真实 `KWOK` API Server，测试节点发现、定时 `Job` 完成补位、取消回收、节点离线迁移重跑及双实例 `Lease` 主备切换。
- **核心调度回归测试** （ [mandatory_scenarios_test.go](tests/e2e/mandatory_scenarios_test.go) ）：在 `4` 卡 `node-a` 与 `2` 卡 `node-b` 双节点环境上验证满载分配、不可拆分排队、释放后自动重调度、超单机容量返回 `422` 、排队与运行态取消及幂等操作。
- **前端组件测试** （ [前端测试目录](web/src/__tests__) ）：使用 Vitest 测试节点卡槽渲染、请求幂等键复用、筛选分页与多次尝试时间线展示。

## 接口、命令行参数与监控指标

### REST API 路由表 ( [api/openapi.yaml](api/openapi.yaml) )

| 方法 | 路径 | 功能说明 | 主要状态码 |
| --- | --- | --- | --- |
| `POST` | `/api/v1/tasks` | 提交计算任务（可选 `Idempotency-Key` 请求头，请求体上限 `64 KiB` ） | `201` 创建成功， `200` 幂等重放， `400` 参数错误， `409` 幂等键冲突， `413` 超长， `415` 类型错误， `422` 超过单机最大容量 |
| `GET` | `/api/v1/tasks` | 分页查询任务列表，支持按 `status` 、 `flavor` 、关键词 `q` 、 `limit` （ `1..200` ）、 `offset` 过滤 | `200` ， `400` |
| `GET` | `/api/v1/tasks/{taskId}` | 查询单个任务详情及其全部历史尝试列表 `attempts` | `200` ， `400` ， `404` |
| `POST` | `/api/v1/tasks/{taskId}/complete` | 将 `RUNNING` 任务标记为已完成并释放卡槽（对 `COMPLETED` 任务幂等返回 `200` ） | `200` ， `400` ， `404` ， `409` |
| `POST` | `/api/v1/tasks/{taskId}/cancel` | 取消 `QUEUED` 或 `RUNNING` 任务并释放预留或卡槽（对 `CANCELED` 任务幂等返回 `200` ） | `200` ， `400` ， `404` ， `409` |
| `GET` | `/api/v1/nodes` | 查询全部受管 GPU 节点状态、预留归属与逐卡槽位占用明细 | `200` |
| `GET` | `/api/v1/cluster/summary` | 查询集群节点数、总卡数、已分配与空闲卡数以及各状态任务统计 | `200` |
| `PATCH` | `/api/v1/admin/nodes/{nodeId}/state` | 设置节点运维状态（ `READY` 清除覆盖， `CORDONED` 排空， `DOWN` 离线）；公网 GKE 网关默认返回 `403` | `200` ， `400` ， `403` ， `404` |
| `GET` | `/healthz` 、 `/readyz` 、 `/metrics` | 进程存活探针、依赖就绪探针（未就绪返回 `503` ）与 Prometheus 指标接口 | `200` ， `503` |

### 命令行参数与环境变量 ( [cmd/miniacp](cmd/miniacp) )

显式传入的命令行参数优先级高于同名环境变量：

| 适用子命令 | 命令行参数 | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| 全部子命令 | `--database-url` | `DATABASE_URL` | 必填 | PostgreSQL 连接串 |
| `api-server` | `--http-addr` | `HTTP_ADDR` | `:8080` | HTTP 监听地址 |
| `api-server` | `--cors-origin` | `CORS_ORIGIN` | `*` | `Access-Control-Allow-Origin` 响应头 |
| `scheduler` | `--probe-addr` | `PROBE_ADDR` | `:8081` | 探针与 `/metrics` 监听地址 |
| `scheduler` | `--priority-step-sec` | `PRIORITY_STEP_SEC` | `60` | 相邻优先级档位折算的等待秒数 |
| `scheduler` | `--max-reserved-per-tier` | `MAX_RESERVED_PER_TIER` | `1` | 每个 `(flavor, total_gpus)` 层级允许同时锁定的最大预留节点数 |
| `scheduler` | `--poll-interval` | `POLL_INTERVAL` | `500ms` （容器部署设为 `2s` ） | 定时轮询兜底间隔 |
| `controller-manager` | `--kubeconfig` | `KUBECONFIG` | 空（使用集群内配置） | kubeconfig 文件路径，支持多路径拼接 |
| `controller-manager` | `--probe-addr` | `PROBE_ADDR` | `:8082` | 探针与 `/metrics` 监听地址 |
| `controller-manager` | `--workload-namespace` | `WORKLOAD_NAMESPACE` | `miniacp-workloads` | 创建任务 `Job` 的目标命名空间 |
| `controller-manager` | `--lease-namespace` | `LEASE_NAMESPACE` | `miniacp-system` | 选主 `Lease` 所在命名空间 |
| `controller-manager` | `--lease-name` | `LEASE_NAME` | `miniacp-controller-manager` | 选主 `Lease` 资源名称 |
| `controller-manager` | `--enable-leader-election` | `ENABLE_LEADER_ELECTION` | `true` | 是否开启 `Lease` 主备选举 |
| `controller-manager` | `--reconcile-interval` | `RECONCILE_INTERVAL` | `2s` | 周期性全量对账兜底间隔 |
| `controller-manager` | `--max-reserved-per-tier` | `MAX_RESERVED_PER_TIER` | `1` | 节点容量同步时使用的每层级预留上限 |

### Prometheus 监控指标 ( [metrics.go](internal/metrics/metrics.go) )

| 指标名称 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `miniacp_gpu_slots_total` | Gauge | `-` | 受管节点的总 GPU 卡槽数 |
| `miniacp_gpu_slots_allocated` | Gauge | `-` | 当前已分配的 GPU 卡槽数 |
| `miniacp_gpu_slots_free` | Gauge | `-` | 当前空闲的 GPU 卡槽数 |
| `miniacp_nodes_by_state` | Gauge | `state` | 按 `READY` 、 `CORDONED` 、 `DOWN` 分组的节点数量 |
| `miniacp_tasks_by_status` | Gauge | `status` | 按 `QUEUED` 、 `RUNNING` 、 `COMPLETED` 、 `CANCELED` 、 `FAILED` 分组的任务数量 |
| `miniacp_metrics_scrape_errors_total` | Counter | `-` | 抓取 `/metrics` 查询数据库快照失败的次数 |
| `miniacp_http_requests_total` | Counter | `method` , `route` , `status` | HTTP 请求总数 |
| `miniacp_http_request_duration_seconds` | Histogram | `method` , `route` | HTTP 请求处理耗时分布（秒） |
| `miniacp_schedule_runs_total` | Counter | `outcome` | 调度轮次计数（ `placed` 、 `idle` 、 `error` ） |
| `miniacp_schedule_placements_total` | Counter | `-` | 成功从 `QUEUED` 调度为 `RUNNING` 的任务累计数量 |
| `miniacp_schedule_duration_seconds` | Histogram | `-` | 单轮 `RunScheduleOnce` 执行耗时分布（秒） |
| `miniacp_reconcile_total` | Counter | `component` , `outcome` | Kubernetes 各同步环节执行次数 |
| `miniacp_reconcile_errors_total` | Counter | `component` | Kubernetes 各同步环节失败次数 |
| `miniacp_reconcile_duration_seconds` | Histogram | `component` | Kubernetes 各同步环节耗时分布（秒） |

## 已知限制

1. **模拟执行容器** ：默认部署使用 `KWOK` 虚拟节点与 `Stage` 规则驱动 `pause:3.10` 容器模拟任务耗时；接入物理 GPU 节点池时需按 [系统架构文档](docs/architecture.md) 扩展容器镜像、启动命令与 `/dev/shm` 参数。
2. **单机任务边界** ：当前版本面向单节点单卡或多卡任务，不支持单个任务跨多台机器的成组调度；多机分布式训练需结合 `PyTorchJob` 或 `LeaderWorkerSet` 与成组调度组件扩展。
3. **身份认证与多租户配额** ：当前版本未内置用户登录与部门配额隔离；公网部署通过网关禁用 `/api/v1/admin/*` 限制管理写操作，多团队共享环境需在网关侧接入统一鉴权与租户配额校验。
4. **GPU 资源粒度** ：数据库卡槽按整卡资源名 `nvidia.com/gpu` 建模；如需在平台内直接纳管异构 `MIG` 实例（如 `nvidia.com/mig-1g.10gb` ），需按规格扩展资源名映射。
