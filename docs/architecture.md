# Mini-ACP 系统架构设计

本文说明 Mini-ACP 的服务划分、数据库模型与并发控制、调度策略与任务生命周期，以及与 Kubernetes GPU 集群的对接方式。

## 目录

- [1. 整体架构与组件职责](#1-整体架构与组件职责)
- [2. 数据模型与并发控制](#2-数据模型与并发控制)
- [3. 调度策略与任务生命周期](#3-调度策略与任务生命周期)
- [4. Kubernetes 集群对接与物理 GPU 方案](#4-kubernetes-集群对接与物理-gpu-方案)

## 1. 整体架构与组件职责

![系统组件与数据流架构](assets/architecture.svg)

后端使用 Go 编写并编译为单一二进制 `miniacp` （入口位于 [cmd/miniacp](../cmd/miniacp) ），通过子命令拆分为三个常驻服务与一个运维校验命令，配合前端 Nginx 网关运行：

- **miniacp api-server (:8080)** ：基于 `chi` 提供符合 [api/openapi.yaml](../api/openapi.yaml) 的 REST 接口，处理任务提交、查询、取消、完成、集群汇总与节点管理请求。该进程只连接 PostgreSQL，不加载 Kubernetes 客户端库，在 Kubernetes 部署时设置 `automountServiceAccountToken: false` 。
- **miniacp scheduler (:8081)** ：后台调度进程。监听 PostgreSQL 的 `miniacp_wake` 通知并配合定时轮询（默认 `2s` ），读取当前节点与排队任务快照交给纯内存策略包 [internal/policy](../internal/policy) 计算分配方案，再将结果写回数据库。
- **miniacp controller-manager (:8082)** ：Kubernetes 适配进程（ [internal/k8sbridge](../internal/k8sbridge) ）。多副本通过 `coordination.k8s.io/v1` `Lease` 选出单个主实例，监听集群内带受管标签的 GPU 节点和 `miniacp-workloads` 命名空间下的 `batch/v1` `Job` ，双向同步节点容量与任务执行状态。
- **miniacp check-invariants** ：一致性检查命令。在单个 `REPEATABLE READ READ ONLY` 只读事务快照中核对全库五张业务表的引用与卡槽占用关系，供端到端测试和线上巡检调用。
- **web 前端与网关 (:8080)** ：使用 React 19、TypeScript、Ant Design 5 和 TanStack Query 构建单页工作台，由非特权 Nginx 容器托管静态产物并反向代理 `/api/v1/*` 。容器启动脚本 [25-render-resolver.sh](../web/docker-entrypoint.d/25-render-resolver.sh) 会动态提取容器 DNS 地址配置 `resolver ... valid=5s` 与变量转发，使后端副本滚动重建换 IP 后无需重启网关即可恢复连通。公网部署时通过环境变量 `ALLOW_ADMIN_PROXY=false` 在网关侧拦截 `/api/v1/admin/*` （返回 HTTP `403` ），运维写操作仅走集群内部端口转发通道。

各常驻进程均独立暴露 `/healthz` （存活探针）、 `/readyz` （数据库或选主状态就绪探针）和 `/metrics` （Prometheus 监控指标）。

## 2. 数据模型与并发控制

### 2.1 核心表结构

PostgreSQL 表结构定义在 [migrations/001_init.sql](../migrations/001_init.sql) ，由 [internal/coordinator](../internal/coordinator) 统一读写：

| 表名 | 主键与关键索引 | 存储内容与作用 |
| --- | --- | --- |
| `nodes` | `PRIMARY KEY (node_id)` | 记录节点的规格 `flavor` 、显卡型号 `gpu_model` 、总卡数 `total_gpus` 、运维覆盖状态 `admin_state` 、集群观测状态 `k8s_state` 、实际生效状态 `state` 、故障代数 `node_epoch` 与已同步的 `last_k8s_rv` 。 |
| `gpu_slots` | `PRIMARY KEY (node_id, slot_index)` | 为每台节点的每张 GPU 维护一行记录（ `slot_index` 为 `0` 至 `total_gpus - 1` ）。占用时写入 `task_id` 与 `attempt_no` ，空闲时置为 `NULL` ，从表结构层面保证同一卡槽同一时刻只能归属一个运行任务。 |
| `node_reservations` | `PRIMARY KEY (node_id)` ， `UNIQUE (task_id)` | 记录多卡排队任务锁定的待排空节点，限制一台节点最多被一个任务锁定，一个任务也最多锁定一台节点。 |
| `tasks` | `PRIMARY KEY (task_id)` ， `UNIQUE (idempotency_key)` | 记录任务名称、申请卡数 `gpu_count` 、规格 `flavor` 、优先级 `priority` 、运行时长 `run_duration_sec` 、幂等键与规范化请求体哈希 `payload_hash` 、状态 `status` 、排队原因 `wait_reason` 、当前尝试号 `current_attempt` 与最大重试次数 `max_retries` 。 |
| `task_attempts` | `PRIMARY KEY (task_id, attempt_no)` ，条件唯一索引 `WHERE status = 'RUNNING'` | 记录每次调度尝试分配的 `node_id` 、 `node_epoch` 、占用的卡槽数组 `gpu_indices` 、对应的 Kubernetes `job_name` 、Pod 阶段 `k8s_phase` 与驱逐原因 `evict_reason` 。条件唯一索引限制每个任务最多只有一条 `RUNNING` 尝试。 |

表定义未声明数据库级 `FOREIGN KEY` 约束，以避免并发分配卡槽和更新任务状态时触发跨表隐式行锁等待。跨表关联关系全部在 `Coordinator` 事务内原子更新，并由 [invariants.go](../internal/coordinator/invariants.go) 中的 `AssertInvariants` 校验四项规则：

1. 每台节点的 `gpu_slots` 行严格连续覆盖 `0` 到 `total_gpus - 1` ；
2. 任意运行任务占用的卡槽全部位于同一台节点，且行数等于任务的 `gpu_count` ；
3. `tasks` 、 `task_attempts` 与 `gpu_slots` 三张表中的运行态记录一一对应，且尝试记录的 `node_epoch` 不大于节点当前代数；
4. 所有关联 ID 均指向有效行，且各 `(flavor, total_gpus)` 规格层级的预留节点数不超过配置上限。

### 2.2 并发锁分离与通知合并

多副本并发访问数据库时， `Coordinator` 按操作类型划分锁粒度：

- **建表迁移** ： `Migrate` 按固定顺序依次获取事务级咨询锁 `1000` 和 `1001` ，通过 `schema_migrations` 表保证多实例同时启动时幂等执行。
- **任务提交** ： `SubmitTask` 不获取全局调度锁 `1001` ，仅在事务内执行 `SELECT ... FROM nodes FOR SHARE` 读取兼容节点的最大单机卡数做准入判断，并通过 `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING` 处理并发重复请求，避免后台大批量调度阻塞前端提交通道。
- **队列调度** ： `RunScheduleOnce` 调用非阻塞 `pg_try_advisory_xact_lock(1001)` 。多个 `scheduler` 副本同时被唤醒时，未拿到锁的副本立即退出本轮，不在数据库侧排队等锁。
- **状态推进与故障回收** ： `SyncNodeFromK8s` 、 `SetNodeAdminState` 、 `CompleteTask` 、 `CancelTask` 与 `FailOrRetryAttempt` 统一设置 `SET LOCAL lock_timeout = '3000ms'` 并获取阻塞锁 `pg_advisory_xact_lock(1001)` ，保证卡槽回收、任务驱逐和状态写回严格按序完成。
- **消息合并唤醒** ：写事务提交前向 `miniacp_wake` 通道发送 `sched` 、 `k8s` 或 `both` 通知。订阅端通过容量为 `1` 的缓冲通道合并高频突发通知，断线时按 `100ms` 至 `2s` 指数退避自动重连。

## 3. 调度策略与任务生命周期

![任务生命周期与故障重试状态机](assets/task-lifecycle.svg)

### 3.1 队列排序、选点与排空预留

单纯按先进先出（FIFO）调度多卡集群容易遇到两难：若队首多卡任务因暂无整机空闲而阻塞整个队列，后面的单卡小任务即使有零散空闲卡也无法运行；若允许后续单卡任务随意跳过队首填空，多卡任务又会被持续涌入的小任务长期饿死。

[internal/policy/policy.go](../internal/policy/policy.go) 在每次调度规划时组合执行以下规则：

1. **容量准入校验** ：提交任务时，若 `gpu_count` 大于集群内同规格节点的最大单机总卡数，直接返回 HTTP `422` 拒绝；若单机总卡数满足要求，即使节点当前处于 `CORDONED` 或 `DOWN` 状态，任务仍可正常入队等待节点恢复。
2. **优先级与等待时间加权** ：排队任务按有效得分降序排列（同分时按 `created_at ASC` 、 `task_id ASC` 决胜）：
   ```text
   EffectiveScore = (Priority * PriorityStepSec) + max(0, Now - CreatedAt)
   ```
   优先级支持低（ `0` ）、普通（ `1` ）、高（ `2` ）三档，默认 `PriorityStepSec = 60` 。低优任务每多等待 `60` 秒即可追平高一档的新任务，兼顾高优任务响应速度并避免低优任务饥饿。
3. **最佳适配（Best-Fit）装箱** ：从状态为 `READY` 、未被其他任务预留、规格匹配且 `free_gpus >= gpu_count` 的节点中，选择放入后整机占卡率 `(total - free + req) / total` 最高的节点（通过 `math/bits.Mul64` 做 `128` 位整数交叉相乘比较分数，占卡率相同时优先选总卡数更小的节点）。这能将零碎小任务尽量集中填满部分机器，保留完整的空闲节点给多卡任务。
4. **节点排空预留与解锁重扫** ：
   - 当高得分多卡任务暂时没有节点能一次凑齐所需卡数时，策略会在该 `(flavor, total_gpus)` 层级挑选一台当前空闲卡最多的未预留 `READY` 节点予以锁定（默认每层级最多同时锁定 `1` 台），排队原因设为 `DRAINING_RESERVED_NODE:<node_id>` 。节点被锁定期间不再接纳其他任务，待其上原有运行任务结束后即可凑齐整卡。
   - 若等待期间另一台同规格节点先一步释放出足够空闲卡，该任务会直接前往新节点运行并立即解开原先锁定的节点；此时规划器从头重扫等待队列，使刚解开的空闲卡优先分给排队得分更高的任务。

### 3.2 状态转移与重试边界

- 任务状态包含 `QUEUED` 、 `RUNNING` 、 `COMPLETED` 、 `CANCELED` 与 `FAILED` ；每次分配节点运行生成的尝试状态包含 `RUNNING` 、 `COMPLETED` 、 `CANCELED` 与 `EVICTED` 。
- `QUEUED` 与 `RUNNING` 任务均可调用 `POST /cancel` 取消（释放预留或卡槽，对已取消任务重复调用幂等返回 `200` ）； `RUNNING` 任务可由 Kubernetes `Job` 结束自动完成，也可调用 `POST /complete` 手动完成（对已完成任务重复调用幂等返回 `200` ）。
- 当运行节点状态变为 `DOWN` 、节点上报可用卡数缩减导致高位卡槽失效（ `slot_index >= new_total` ），或底层 `Job` 运行失败时，当前尝试转为 `EVICTED` 。若 `current_attempt <= max_retries` （默认 `3` 次重试，即最多 `4` 次尝试），任务回退至 `QUEUED` 等待换机重跑；超出上限后任务进入 `FAILED` （ `MAX_RETRIES_EXCEEDED` ）。

## 4. Kubernetes 集群对接与物理 GPU 方案

![生产环境 Kubernetes GPU 节点栈与平台对接](assets/k8s-gpu-stack.svg)

### 4.1 任务尝试到 Kubernetes Job 的映射

每次任务进入 `RUNNING` 状态时， `controller-manager` 根据 `task_attempts` 记录在 `miniacp-workloads` 命名空间创建对应的 `batch/v1` `Job` （见 [internal/k8sbridge/spec.go](../internal/k8sbridge/spec.go) 中的 `buildJobSpec` ）：

- **采用批作业 Job 并关闭原地重试** ：计算任务运行结束后即退出， `Job` 提供原生的 `Complete` / `Failed` 终态条件与 `ttlSecondsAfterFinished` 自动清理能力。Pod 模板固定设置 `restartPolicy: Never` 且 `Job` 设置 `backoffLimit: 0` ，一旦容器失败或节点异常立即上报平台，由 `Coordinator` 统一回收卡槽并挑选健康节点发起新尝试，避免在故障节点上反复原地重启。
- **模拟环境与真实训练容器的参数差异** ：默认开发与演示环境使用 `KWOK` 虚拟节点和 `registry.k8s.io/pause:3.10` 容器，通过 `miniacp.io/run-duration` 注解控制运行秒数。接入物理 GPU 集群时，将 `buildJobSpec` 中的镜像与启动命令参数化为用户训练镜像（如 `torchrun` ），增加 `runtimeClassName: nvidia` 与基于内存的 `/dev/shm` 挂载卷，并移除 `kwok.x-k8s.io/node=fake` 容忍与模拟耗时注解即可（完整字段示例见 [02-exclusive-4gpu-training-job.yaml](../deploy/k8s/production-gpu-examples/02-exclusive-4gpu-training-job.yaml) ）。

### 4.2 平台调度器与 kube-scheduler 的分工

Mini-ACP 与 Kubernetes 默认 `kube-scheduler` 采用两级配合，各自承担不同职责：

- **Mini-ACP scheduler** ：负责业务侧长周期队列管理、优先级与等待时长加权、单机最大容量准入、多卡任务的节点排空预留，并选定目标节点名称与逻辑卡槽编号。
- **Kubernetes kube-scheduler 与 kubelet** ： `controller-manager` 创建 `Job` 时，通过 `NodeAffinity` 匹配目标节点的 `metadata.name` 而非直接指定 `spec.nodeName` ，从而保留 `kube-scheduler` 对节点扩展资源余量、CPU / 内存余量与污点容忍度的二次校验，再由目标节点上的 `kubelet` 调用设备插件执行具体的物理显卡分配。
- **专用节点池要求** ：Kubernetes Node 的 `status.allocatable["nvidia.com/gpu"]` 表示节点健康 GPU 总数而非实时剩余数。因此带有 `miniacp.io/managed-gpu-node=true` 标签的 GPU 节点池需添加 `nvidia.com/gpu=present:NoSchedule` 污点并专供平台调度使用，避免集群外直接创建的 Pod 占用显卡却未计入数据库 `gpu_slots` 台账。

### 4.3 状态同步与防旧事件覆盖

`controller-manager` 通过两类机制保证集群状态与数据库一致：

1. **Informer 事件监听加周期全量对账** ：主副本通过 `SharedIndexInformer` 实时监听受管 `Node` 、 `Job` 与 `Pod` 的变化（节点容量与健康条件变化调用 `SyncNodeFromK8s` ，Pod 启动更新 `k8s_phase = Running` ， `Job` 结束调用 `CompleteTask` 或 `FailOrRetryAttempt` ），同时每隔 `2s` 执行一次全量对账，补齐网络抖动期间遗漏的 `Job` 创建、孤儿 `Job` 清理或离线期间被删除节点的下线收敛。
2. **版本号与尝试号校验** ：节点同步比对 `Node.ResourceVersion` 与 `nodes.last_k8s_rv` ，忽略小于或等于已处理版本的乱序旧事件；节点排空与恢复通过 `miniacp.io/admin-managed` 注解区分平台操作与集群外部手动执行的 `kubectl cordon` ，互不覆盖； `Job` 终态回调强制核对 `attempt_no == tasks.current_attempt` ，被驱逐旧尝试迟到的事件会被直接忽略。

### 4.4 物理 GPU 节点栈、共享模式与常见故障排查

在真实物理 GPU 集群中，通常由 **NVIDIA GPU Operator** 管理节点侧的五个组件：内核驱动（ `nvidia.ko` ）、容器运行时工具包（ `nvidia-container-toolkit` ，注册 `RuntimeClass` `nvidia` ）、设备插件（ `k8s-device-plugin` ，通过 gRPC `ListAndWatch` 和 `Allocate` 向 `kubelet` 上报并分配显卡）、硬件特征发现（GFD，自动打上 `nvidia.com/gpu.product` 等标签）以及监控采集（ `DCGM Exporter` ）。

Pod 申请 GPU 扩展资源必须填写正整数且满足 `requests == limits` 。根据隔离需求，节点池可配置不同分配模式（配套清单见 [01-gpu-operator-and-sharing-config.yaml](../deploy/k8s/production-gpu-examples/01-gpu-operator-and-sharing-config.yaml) 与 [03-mig-and-timesliced-inference.yaml](../deploy/k8s/production-gpu-examples/03-mig-and-timesliced-inference.yaml) ）：

- **整卡独占（Exclusive）** ：设备插件配置省略 `sharing` 段，容器独占整卡算力与显存，适合多卡训练与高吞吐推理。多路 CPU 服务器可配合 `Guaranteed` 整核 CPU 与 `TopologyManager` （ `single-numa-node` 或 `restricted` ）保证机内多卡通信的 NUMA 亲和，并挂载内存型 `emptyDir` 到 `/dev/shm` 避免突破默认的 `64 MiB` 限制触发 `SIGBUS` 。
- **时间片共享（Time-Slicing）** ：插件配置设置 `replicas >= 2` 与 `failRequestsGreaterThanOne: true` 将单卡放大为多个共享副本（GFD 会将型号标签加后缀改为如 `NVIDIA-L4-SHARED` ）。多个容器轮流使用流处理器且共享显存与故障域，适合轻负载推理与开发调试。
- **硬件多实例（MIG）** ：仅 A100、H100 等架构支持，从硬件层面切分出独立的计算单元、显存切片与故障域（如 `nvidia.com/mig-1g.10gb` ），适合需要稳定尾延迟和多租户隔离的在线推理。
- **多进程服务（MPS）** ：通过守护进程支持多进程并发执行 CUDA 核函数，但共享故障域且容器间需开启 `hostIPC: true` ，一般仅用于单租户内部可信推理服务。

当集群中的 GPU Pod 持续处于 `Pending` 或启动异常时，按以下顺序排查：

1. 执行 `kubectl describe pod -n miniacp-workloads <pod>` 查看 `FailedScheduling` 事件：若提示 `Insufficient nvidia.com/gpu` ，检查是否有外部非受管 Pod 占卡，或对比节点 `Capacity` 与 `Allocatable` 确认设备插件是否因硬件故障剔除了坏卡；若提示未容忍污点，检查节点是否带有未知维护污点；若提示节点亲和性不匹配，使用 `kubectl get node --show-labels` 核对 `nvidia.com/gpu.product` （注意时间片共享节点的 `-SHARED` 后缀）与 `nvidia.com/mig.strategy` 标签。
2. 若 Pod 绑定节点后立即报错 `TopologyAffinityError` 或 `UnexpectedAdmissionError` ，说明节点剩余空闲卡跨了不同 NUMA 节点无法满足拓扑对齐策略，或分配瞬间设备健康检查未通过；由于 `backoffLimit: 0` ，平台会自动捕获失败并将任务放回队列换节点重排。
3. 若运行期由 `DCGM Exporter` 与 `NodeProblemDetector` 捕获到不可纠错显存错误（ `Xid 48` ）或显卡掉线（ `Xid 79` ），设备插件会下调可用卡数或由节点自愈组件将节点置为 `NotReady` / 排空， `controller-manager` 随即触发受影响任务的跨节点迁移。
