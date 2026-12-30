# QSuite 任务与算力调度架构设计

本文档定义 QSuite 控制面任务管理、分布式计算调度、Worker 资源治理及云端弹性扩缩容的目标技术方案。原有实现基线见 [qsuited 服务设计](qsuited.md) 与 [qworker 集群设计](qworker.md)；单库事务规范见 [存储架构设计](storage-architecture.md)；各业务领域语义参见 [因子治理](factor-curation.md)、[因子组合](factor-combine.md) 与 [策略回测](strategy-workbench.md)。

---

## 1. 架构目标、边界与领域模型

### 1.1 基线问题与目标收敛

以提交 `18f227c` 为基线，现有系统在任务并发控制、计算路由和容量估算三个层面存在口径分裂：

| 决策维度 | 基线实现（`18f227c`） | 目标架构 |
| --- | --- | --- |
| **任务启动并发** | 挖掘任务并发上限耦合远程 Worker 线程数；治理、种子、组合、回测各自维护独立领取循环 | 所有业务统一纳入 `TaskManager`，共享单一可配置的全局活跃任务上限，与在线 Worker 数量解耦 |
| **计算节点路由** | 存在活跃远程节点时，普通计算排除本机 Worker，仅远程优先路由 | 本机、固定远程、弹性云节点统一纳入单一算力池，基于节点能力、缓存亲和度与预计完成时间联合调度 |
| **弹性扩容依据** | 挖掘与回测按固定每任务 4 核估算，治理与种子按任务进度和机型估算，且未扣除本机容量 | 基于调度器维护的**可并行剩余工作量（核秒）**、已有/启动中节点有效容量及新机就绪耗时精确求解算力缺口 |

核心设计不变量：
1. **三层解耦**：业务任务并发上限、LLM Provider 调用配额、物理算力池容量三者正交，互不作为彼此的硬前置条件。
2. **单一算力货币**：集群内部统一使用**核秒（core-seconds）**量化工作量与供给能力。任务数、请求数与瞬时 CPU 利用率均不得单独触发扩容；等待 LLM、业务依赖或数据库提交不产生算力需求。
3. **按需扩容**：仅当现有算力无法在目标时间内消化积压，且新增实例能够缩短计算完成时间时，才触发扩容。本机算力能够满足需求时，不新增云实例。
4. **控制面与算力面隔离**：`qsuited` 独占业务编排、外部服务凭证、SQLite 单库事务、行情快照版本管理、调度决策与云主机生命周期；`qworker` 保持 100% 无状态纯计算节点，不链接 SQLite、不持有外部凭证或公网客户端、节点间不直接通信，所有本地缓存可重建。

### 1.2 系统分层拓扑

```mermaid
flowchart TB
    subgraph ControlPlane["qsuited 控制面"]
        API["HTTP API / 管理后台"]
        TM["TaskManager (全局队列 / 状态机 / 活跃名额)"]
        Exec["业务执行器 (Mining / Curation / Seed / Combine / Backtest)"]
        LLMQuota["LLM Provider 并发配额池"]
        Sched["ComputeScheduler (WFQ 公平调度 / 动态切 Chunk / 核秒计量)"]
        Cluster["WorkerCluster (会话管理 / 负载聚合 / 断线容错)"]
        Auto["CloudAutoscaler (核秒缺口求解 / 实例对账 / 缩容)"]
        DB[("SQLite 单库 (SqlitePool + IMMEDIATE write_tx)")]

        API --> TM
        API --> Sched
        API --> Auto
        TM --> Exec
        Exec --> LLMQuota
        Exec --> DB
        Exec --> Sched
        Sched --> Cluster
        Sched -.-> Auto
        Auto -.-> Cluster
        Auto --> DB
    end

    subgraph ComputePlane["qworker 算力池 (本机 + 固定远程 + 弹性云)"]
        W["qworker (ComputePool + SharedDataEngine + IncrementalMemoryGuard)"]
    end

    LLMQuota <--> ExtLLM["外部 LLM API / Codex CLI"]
    Cluster <-->|"WebSocket RPC (QSW1) + HTTP CAS"| W
    Auto -.->|"幂等 API / 标签对账"| Cloud["云厂商 ECS API"]
```

### 1.3 六层执行抽象

系统将“业务目标”至“物理执行”划分为六个层级，明确所有权与持久化边界：

| 抽象层级 | 所有者 | 持久化 | 核心语义与边界 |
| --- | --- | --- | --- |
| `Task` | `TaskManager` | 持久化（`tasks`） | 可独立调度、暂停、恢复、取消、重试和追踪的业务目标 |
| `Stage` | 业务执行器 | 随 `tasks` / `task_events` | `Task` 内部的逻辑阶段，用于进度口径隔离与检查点边界；允许跳过或循环，无独立队列 |
| `WorkItem` | 业务执行器 / 计算内核 | 业务表 / 检查点 | 逻辑工作单元（如单个因子、一组相关候选）；不生成独立 `Task` 记录 |
| `ComputeBatch` | 执行器提交，调度器管理 | 仅内存（近期保留） | 执行器提交的整块逻辑计算批次，携带强类型输入、数据快照版本、参考库版本、工作量特征与最大并行度 |
| `Chunk` | `ComputeScheduler` | 仅内存（异常写日志） | 调度器按合法拆分边界与节点储备窗口从 `ComputeBatch` 动态切分的执行分块，支持故障重派 |
| `Attempt` | `ComputeScheduler` | 仅内存 | 单个 `Chunk` 面向特定 Worker 会话的一次实际派发尝试，由唯一 `attempt_id` 标识（底层帧载荷为 `proto::ComputeRequest`） |

---

## 2. 统一任务管理（`TaskManager`）

### 2.1 生命周期状态机与并发控制

```mermaid
stateDiagram-v2
    [*] --> Queued: 事务创建 Task 与业务记录
    Queued --> Running: 原子领取名额 (run_epoch += 1)
    Queued --> Cancelled: 取消未启动任务

    Running --> Completed: 最终事务提交
    Running --> Failed: 不可恢复错误
    Running --> Pausing: 接收暂停指令
    Running --> Cancelling: 接收取消指令

    Pausing --> Paused: 安全检查点落库并释放名额
    Pausing --> Cancelling: 暂停过程中改取消
    Paused --> Queued: 恢复入队 (复用原 Task 与检查点)
    Paused --> Cancelled: 取消已暂停任务

    Cancelling --> Cancelled: 停止在途计算并释放名额
```

状态与并发不变量：
1. **原子提交与领取**：业务入口在单次 `write_tx` 内同步创建 `tasks` 与共享同一 `task_id` 主键的业务扩展表记录。`TaskManager` 按 `(priority DESC, enqueued_at ASC, task_id ASC)` 挑选 `Queued` 任务，在单次事务内校验 `active_count < max_active_tasks`，将状态置为 `Running` 并递增 `run_epoch` 与 `state_version`。集群无在线 Worker 时仍允许领取启动。首次行情绑定遇到排他锁时，调度器跳过未绑定的回测与因子评测，保留原队位，详见[快照等待与恢复](market-snapshot-lifecycle.md#首次绑定遇到排他锁)。
2. **活跃名额核算**：`Running`（含等待 LLM、数据或算力）、`Pausing`、`Cancelling` 占用全局活跃名额；`Queued`、`Paused` 及终态不占名额。运行时调低全局上限不抢占或中断已在途任务。
3. **暂停、取消与重试语义**：
   - `Pausing` / `Cancelling` 均立即停止提交新 `ComputeBatch` 并撤回未派发部分。`Pausing` 完成当前可安全提交的结果、丢弃可重建未提交计算、写入最新检查点后进入 `Paused`；`Cancelling` 下发取消指令并拒收失效响应。各业务显式声明是否支持暂停/恢复。
   - `Paused → Queued` 复用原 `task_id` 与检查点；终态任务的手动重试创建新 `Task`（写入 `source_task_id`）并保留原业务结果；Worker 故障重派仅递增 `Chunk` 的 `attempt_id`，不影响 `Task` 状态。
4. **并发与业务约束边界**：不设置按业务类型划分的并发上限，不引入通用父子任务或 DAG 前置依赖调度。Study 阶段约束、数据快照合法性与写入版本校验下沉至业务提交与结果落库事务内执行，确保并发冲突不得覆盖已提交数据。

### 2.2 执行器契约与 LLM 配额背压

所有业务均实现统一的执行器抽象，由 `TaskManager` 托管生命周期与恢复入口（首次启动传入 `Option<Checkpoint> = None`，重启或恢复复用同一入口）：

```rust
pub trait TaskExecutor: Send + Sync {
    fn kind(&self) -> TaskKind;
    fn capabilities(&self) -> TaskCapabilities; // supports_pause, supports_resume
    async fn run(&self, ctx: TaskContext, checkpoint: Option<TaskCheckpoint>) -> TaskOutcome;
}
```

`TaskContext` 向执行器提供五类受控原语：
- `update_stage(stage, progress_unit)` / `report_progress(completed, total)`：更新非恢复性的展示状态；
- `submit_compute(batch: ComputeBatch) -> ComputeHandle`：向 `ComputeScheduler` 提交计算批次并获取异步结果句柄；
- `acquire_llm_permit(provider_id) -> LlmPermit`：申请指定 Provider 的并发令牌；
- `control_signal()`：监听协作式暂停与取消信号；
- `commit_step(tx_fn)`：在控制面统一 `write_tx` 内执行代次/版本/序号校验及原子落盘。

**LLM 配额与下游背压分离**：
- 每个 LLM Provider 独立维护可配置并发上限。执行器仅在发起实际外部调用前获取 `LlmPermit`，在响应返回、错误或取消时立即释放，后续算力评估阶段不占用 LLM 额度。
- 执行器内部对“待消费候选数”与“在途计算请求数”施加背压阈值；当下游算力积压触发阈值时停止拉取新候选，待结果消费释放空间后恢复，避免无算力时持续消耗 Token。

### 2.3 状态、阶段与等待原因的正交模型

任务运行态拆分为三个正交字段：`status`（生命周期）、`stage`（业务阶段）与 `wait_reason`（阻塞原因）。例如 `Running / 因子评估 / 等待算力` 切换至 `Running / 因子评估 / 等待计算结果` 时，`stage` 保持不变。当单个 `Task` 存在多个并行 `ComputeBatch` 时，仅在所有可推进路径均阻塞时置位任务级 `wait_reason`，细粒度等待状态在批次明细中展示。

| 业务类型 | 业务阶段（`stage`） | 进度口径与停止条件 |
| --- | --- | --- |
| **因子挖掘** | `生成候选 → 校验初筛 → 评估 → 去重 → 入库 → 更新上下文`（按轮循环） | 轮次、候选数、准入数、Token 与 LLM 费用；达到目标或预算停止 |
| **因子治理** | `准备范围 → 股票域 → ETF 域 → 汇总` | 已提交因子数及各类判定统计 |
| **因子同步** | `可选治理 → 扫描候选 → 样本段评测` | 当前阶段已同步因子数 / 待同步候选总数 |
| **因子集构建** | `准备指纹 → 正交去重 → 写入集合` | 已完成正交比对候选数 / 标量达标候选总数（仅开启截面秩相关去重时生成任务） |
| **因子组合** | `样本准备 → 训练 → 评估 → 归档` | 已完成折数与模型产物 |
| **策略回测** | `准备数据 → 执行 → 保存报告` | 可获取时展示已处理交易日 |

> 总量未知时展示绝对计数与耗时；不同阶段的进度单位独立，禁止跨阶段相加。仅在业务目标、进度口径或检查点边界变化时切换 `stage`；单次 RPC、批次循环与瞬时等待仅记入执行明细。

### 2.4 流水线参考：百万级全量因子治理

全量治理 100 万因子仅创建 1 条 `Task`（用户定向治理指定因子时另建独立 `Task`），因子级进度由业务表与检查点表达。注意此处“执行器”指治理专属的业务执行器（`CurationExecutor`），而非通用框架层（`TaskManager` / `ComputeScheduler` 不解析具体业务数据结构）：
1. **固定业务块提交**：`CurationExecutor` 按固定输入规模（如每块 1,024 因子，与在线 Worker 数量解耦）从 SQLite 读取待治理因子的轻量元数据（`factor_id`、`expr_toml`、`forced`、`shortcut`，不读取行情面板数据），过滤可直接判定的项，组装 `CurateInspect` 提交至调度器。
2. **动态切分与预提交**：`ComputeScheduler` 仅依据通用拆分规则与节点空闲容量动态切出 `Chunk`，新上线节点可直接领取未分配部分；由于 `CurateInspect` 仅依赖固定行情快照 `manifest_id` 而与代表库演进无关，`CurationExecutor` 可在背压上限内提前提交后续块的 `CurateInspect`，与前序块的去重和落库形成流水线重叠。
3. **版本化去重与有序合并**：由控制面的 `CurationExecutor`（`qsuite-research`）独占权威代表集合与版本演进控制。初筛通过项携带当前 `rep_set_version`（对应协议中的 `base_revision`）提交 `CurateScreen`；`qworker` 仅校验本地缓存基线（不匹配时返回 `NeedsFullSync` 由控制面全量同步），`ComputeScheduler` 按整组约束派发而不介入业务语义。因保留、替换、重定向会修改代表集合，`CurationExecutor` 严格按业务顺序合并结果并推进版本；若判定某批比较结果基于过期版本（如并发阶段变更），由 `CurationExecutor` 以新版本重新提交 `CurateScreen`。
4. **聚合事务提交**：单次 `write_tx` 可合并提交多个请求的治理记录、指纹、代表关系、展示进度与最新检查点；仅提交成功后推进可恢复游标。

---

## 3. 状态存储、单库事务与恢复协议

### 3.1 逻辑 Schema 与表职责

`tasks` 为所有任务生命周期的唯一权威主表与全局主键来源。6 张业务扩展表（`jobs`、`background_tasks`、`study_seed_runs`、`study_factor_set_tasks`、`study_combine_runs`、`backtest_tasks`）采用**共享主键扩展模式（PK = FK）**，直接以 `task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id)` 作为主键保存各自的强类型参数、报告与产物引用，不设 `task_bindings` 中间映射表；其中 `study_factor_set_tasks(task_id, study_id, set_id, segment_seq)` 严格遵循 1:1 子表零冗余列原则，运行状态、进度与错误信息完全由父表 `tasks` 投影，避免双表状态漂移。所有业务子表（日志、轮次、治理明细等）的外键统一指向对应业务表的 `task_id`。核心逻辑表定义如下：

```sql
-- 全局任务主表（生命周期唯一真相源）
CREATE TABLE tasks (
    task_id          INTEGER PRIMARY KEY,
    kind             TEXT    NOT NULL, -- mining | curation | seed | factor_set | combine | backtest
    title            TEXT    NOT NULL,
    study_id         INTEGER,
    source_task_id   INTEGER,          -- 手动重试来源任务
    priority         INTEGER NOT NULL, -- 1=Low, 2=Normal, 4=High
    status           TEXT    NOT NULL, -- queued | running | pausing | paused | cancelling | cancelled | completed | failed
    stage            TEXT,
    wait_reason      TEXT,
    wait_started_at  TEXT,
    progress_done    INTEGER NOT NULL DEFAULT 0,
    progress_total   INTEGER,
    progress_unit    TEXT,
    run_epoch        INTEGER NOT NULL DEFAULT 0,
    state_version    INTEGER NOT NULL DEFAULT 1,
    stop_reason      TEXT,
    error_message    TEXT,
    created_at       TEXT    NOT NULL,
    enqueued_at      TEXT    NOT NULL,
    started_at       TEXT,
    finished_at      TEXT,
    updated_at       TEXT    NOT NULL
);
CREATE INDEX idx_tasks_claim ON tasks(status, priority DESC, enqueued_at ASC, task_id ASC);
CREATE INDEX idx_tasks_filter ON tasks(study_id, kind, status, task_id DESC);

-- 业务扩展表共享主键约定（不建 task_bindings 中间表）：
-- jobs / background_tasks / study_seed_runs / study_combine_runs / backtest_tasks
-- 均直接定义：task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id)
-- 各自子表（如 job_logs、挖掘轮次、治理明细等）外键统一引用 task_id。

-- 最小可恢复检查点（每任务保留最新有效记录；执行器类型由 tasks.kind 唯一决定）
CREATE TABLE task_checkpoints (
    task_id          INTEGER PRIMARY KEY REFERENCES tasks(task_id),
    schema_version   INTEGER NOT NULL,
    commit_seq       INTEGER NOT NULL, -- 严格递增提交序号
    snapshot_ref     TEXT,             -- 行情快照 / Manifest 摘要
    cursor_json      TEXT    NOT NULL, -- 恢复游标与最小状态
    artifact_refs    TEXT,             -- 已发布不可变中间产物引用
    updated_at       TEXT    NOT NULL
);
```

**Schema 拆分依据**：
- **为何将 `task_checkpoints` 做 1:1 垂直分表**：`tasks` 属于高频热表（任务列表分页扫描、调度领取、频繁刷新 `progress_done` / `wait_reason` / `updated_at`）。SQLite 更新任意列均需重写整行数据页，若将可能达数 KB 的 `cursor_json` 与 `artifact_refs` 内联进 `tasks`，高频进度更新会引发显著的整行写放大（甚至 Overflow Page I/O）并拖慢列表扫描；垂直拆表后 `tasks` 行保持极度紧凑，`task_checkpoints` 仅在提交检查点与重启恢复时按主键点查/更新，且任务进入终态（`Completed` / `Cancelled`）后可直接清理检查点记录而不影响 `tasks` 长期归档。
- **为何业务扩展表采用 `PK = FK` 而非映射表**：业务实体与 `Task` 属于 IS-A 继承关系，且无需兼容旧链接；一次性停机迁移直接收敛为全局唯一 `task_id` 后，可永久消除全链路“业务 ID vs 任务 ID”双轨心智负担与多态中间表的外键缺失问题。

其余配套存储表 DDL：

```sql
-- 任务事件流（状态/阶段/等待/恢复/操作审计，供游标分页查询）
CREATE TABLE task_events (
    event_id         INTEGER PRIMARY KEY,
    task_id          INTEGER NOT NULL REFERENCES tasks(task_id),
    run_epoch        INTEGER NOT NULL,
    event_kind       TEXT    NOT NULL, -- status_changed | stage_changed | wait_changed | checkpoint_committed | recovered | error | user_action
    actor            TEXT,             -- system 或操作者标识
    from_status      TEXT,
    to_status        TEXT,
    stage            TEXT,
    wait_reason      TEXT,
    detail_json      TEXT,
    created_at       TEXT    NOT NULL
);
CREATE INDEX idx_task_events_cursor ON task_events(task_id, event_id);

-- 任务实时统计与终态汇总（金额严格使用十进制文本表示）
CREATE TABLE task_stats (
    task_id              INTEGER PRIMARY KEY REFERENCES tasks(task_id),
    last_run_epoch       INTEGER NOT NULL DEFAULT 0,
    total_core_secs      REAL    NOT NULL DEFAULT 0.0,
    total_wall_ms        INTEGER NOT NULL DEFAULT 0,
    stage_durations_json TEXT    NOT NULL DEFAULT '{}',
    biz_counters_json    TEXT    NOT NULL DEFAULT '{}',
    llm_input_tokens     INTEGER NOT NULL DEFAULT 0,
    llm_output_tokens    INTEGER NOT NULL DEFAULT 0,
    llm_cost_usd         TEXT    NOT NULL DEFAULT '0',
    is_finalized         INTEGER NOT NULL DEFAULT 0, -- 0=实时累计, 1=终态锁定
    updated_at           TEXT    NOT NULL
);

-- 全局单位核秒统计（按计算类型与算法版本维护 EMA）
CREATE TABLE compute_cost_stats (
    compute_kind           TEXT    NOT NULL,
    cost_version           INTEGER NOT NULL,
    work_unit              TEXT    NOT NULL, -- factor | compare_pair | trade_day | fold
    sample_count           INTEGER NOT NULL DEFAULT 0,
    ema_core_secs_per_unit REAL    NOT NULL,
    updated_at             TEXT    NOT NULL,
    PRIMARY KEY (compute_kind, cost_version)
);

-- Worker 监控统一聚合表（1m 留存 1 天，1h 留存 7 天；全原子可加/峰值列，查询层计算派生比例）
-- 派生口径：覆盖率 = sample_secs / bucket_secs；加权利用率 = busy_thread_secs / capacity_thread_secs；
--          平均剩余核秒 = remaining_core_secs_weighted / sample_secs；命中率 = cache_hits / cache_requests
CREATE TABLE worker_metrics (
    granularity                  TEXT    NOT NULL, -- 1m | 1h
    worker_id                    TEXT    NOT NULL,
    bucket_utc                   TEXT    NOT NULL, -- 1m: YYYY-MM-DDTHH:MM:00Z, 1h: YYYY-MM-DDTHH:00:00Z
    worker_kind                  TEXT    NOT NULL, -- local | fixed_remote | elastic_cloud
    sample_secs                  INTEGER NOT NULL, -- 有效采样时长（秒）
    capacity_thread_secs         REAL    NOT NULL, -- 有效线程 × 采样秒（SUM 聚合）
    busy_thread_secs             REAL    NOT NULL, -- 忙碌线程 × 采样秒（SUM 聚合）
    remaining_core_secs_weighted REAL    NOT NULL, -- 剩余核秒 × 采样秒（SUM 聚合）
    inflight_chunks_peak         INTEGER NOT NULL, -- 峰值在途分块（MAX 聚合）
    memory_used_mb_peak          INTEGER NOT NULL, -- 峰值内存占用 MB（MAX 聚合）
    memory_limit_mb              INTEGER NOT NULL,
    cache_hits                   INTEGER NOT NULL DEFAULT 0, -- SUM 聚合
    cache_requests               INTEGER NOT NULL DEFAULT 0, -- SUM 聚合
    memory_wait_ms               INTEGER NOT NULL DEFAULT 0, -- SUM 聚合
    completed_core_secs          REAL    NOT NULL DEFAULT 0.0, -- SUM 聚合
    PRIMARY KEY (granularity, worker_id, bucket_utc)
);
CREATE INDEX idx_worker_metrics_cleanup ON worker_metrics(granularity, bucket_utc);

-- 自动扩缩容决策与操作审计（长期保留）
CREATE TABLE autoscaler_events (
    event_id                    INTEGER PRIMARY KEY,
    action                      TEXT    NOT NULL, -- scale_up | scale_down | drain | release | release_all | blocked | settings_changed
    reason                      TEXT    NOT NULL,
    demand_core_secs            REAL    NOT NULL,
    existing_capacity_core_secs REAL    NOT NULL,
    gap_core_secs               REAL    NOT NULL,
    gap_duration_secs           INTEGER NOT NULL,
    target_delta                INTEGER NOT NULL DEFAULT 0,
    related_task_ids_json       TEXT,
    instance_ids_json           TEXT,
    created_at                  TEXT    NOT NULL
);
CREATE INDEX idx_autoscaler_events_time ON autoscaler_events(created_at DESC);

-- 云实例幂等操作与对账记录（调用云 API 前落库）
CREATE TABLE cloud_instance_ops (
    op_id             TEXT    PRIMARY KEY, -- 全局唯一幂等键
    config_version    INTEGER NOT NULL,
    op_kind           TEXT    NOT NULL,    -- create | release
    provider          TEXT    NOT NULL,
    billing_kind      TEXT,                -- spot | pay_as_you_go
    instance_type     TEXT,
    cloud_instance_id TEXT,                -- 创建或对账后回填
    status            TEXT    NOT NULL,    -- pending | submitted | confirmed | failed | reconciled
    error_message     TEXT,
    created_at        TEXT    NOT NULL,
    updated_at        TEXT    NOT NULL
);
CREATE INDEX idx_cloud_ops_status ON cloud_instance_ops(status, updated_at);

-- 后台告警表（按对象与原因对活跃告警去重合并）
CREATE TABLE system_alerts (
    alert_id         INTEGER PRIMARY KEY,
    target_kind      TEXT    NOT NULL, -- task | worker | autoscaler
    target_id        TEXT    NOT NULL,
    alert_reason     TEXT    NOT NULL, -- task_stalled | worker_offline | capacity_capped | cloud_op_failed | high_memory_pressure | request_repeated_failure
    severity         TEXT    NOT NULL, -- warning | error
    status           TEXT    NOT NULL, -- active | resolved
    occurrence_count INTEGER NOT NULL DEFAULT 1,
    first_seen_at    TEXT    NOT NULL,
    last_seen_at     TEXT    NOT NULL,
    resolved_at      TEXT,
    detail_json      TEXT
);
CREATE UNIQUE INDEX idx_system_alerts_active_dedup
    ON system_alerts(target_kind, target_id, alert_reason) WHERE status = 'active';
CREATE INDEX idx_system_alerts_query ON system_alerts(status, last_seen_at DESC);
```

> **进度与恢复解耦约束**：`tasks.progress_*` 仅作展示用途，允许内存实时计数领先于已落库进度；重启与恢复严格以 `task_checkpoints.cursor_json` 为唯一依据，禁止以完成百分比作为恢复游标。

### 3.2 单库原子提交与幂等协议

控制面全域共享唯一 `SqlitePool`。所有跨表状态流转均由服务层在单次 `SqlitePool::write_tx`（`IMMEDIATE`）内调用各存储模块接收 `&Transaction` 的 `*_in(tx, ...)` 原语：

1. **事务外准备**：完成全部算力计算与文件 I/O。模型等大产物先落临时文件，校验完整后按内容摘要原子发布为不可变文件。
2. **事务内乐观校验**：校验 `task_id` 存在、`run_epoch` 与当前执行代次一致、`status` 允许提交、业务输入版本匹配及 `commit_seq == last_commit_seq + 1`。若命中已存在的 `commit_seq`，直接幂等返回已有结果；旧 `run_epoch` 严禁覆写新代次数据。
3. **同事务写入**：同步落盘业务结果、产物引用、`task_checkpoints`、展示进度与 `task_events`；若为最终步骤则同步置终态。任何失败整笔回滚，未引用孤儿文件由后台核对回收。
4. **事务外通知**：提交成功后唤醒等待者、释放活跃名额或推进后续步骤。**数据库事务严禁跨越 LLM 调用、Worker RPC 或云厂商 API。**

**LLM 外部副作用防重协议**：
- 发起 LLM 请求前，先在本地落库记录请求标识与输入摘要；收到响应落库后再提交下游计算。
- 挖掘轮次正常结算和重启补结算共用 `Store::record_round`。只有向 `mining_round_metrics` 插入新行时，`mining_stats` 才在同一事务内将缓存命中与未命中之和、输出量分别累加到对应的 `task_stats`。重复提交不累计。jobs v27 只补建缺失的触发器，升级前已结算的轮次不重放，历史用量缺口保留。
- 支持幂等键或服务端结果查询的 Provider，故障恢复时优先复用原请求结果。
- 进程中断后无法确认远端调用是否成功计费时，保留该请求记录并将任务置为需人工核对状态，禁止自动重复发起付费调用。所有费用金额统一使用精确十进制表示。

### 3.3 控制面重启与恢复矩阵

`qsuited` 先绑定 HTTP 端口，启动阶段到达的连接可在监听队列中等待。主调度器独占调度锁，完成任务恢复并成功绑定算力监听端口后，服务才报告就绪并开始处理 HTTP 请求。就绪无需等待算力节点上线。调度锁冲突、恢复失败或算力端口绑定失败时，服务沿用原始错误退出。

服务内提交任务只唤醒主调度器。关停时主调度器停止领取并等待在途任务收尾，随后服务关闭 HTTP。调度器取得领取事务的写权限后，在协调前置任务和领取之前复查本轮关停信号。排空开始后受理的新任务保留 `queued` 和 `run_epoch=0`，下次启动首次领取。已进入领取事务并通过复查的任务按在途任务收尾，保留已提交的进度与计量。独立使用 `TaskManager` 时保留按需派发，独立派发器和主调度器互斥。

`qsuited` 重启初始化流程：先隔离所有遗留 `run_epoch`（禁止旧代次残余写入），随后按状态分类恢复。内存中的 `ComputeBatch` 与 `Chunk` 不持久化，未提交计算由执行器基于检查点重建：
- `Queued`：保留原入队顺序等待领取；
- `Paused`：保持暂停；
- `Cancelling`：执行剩余清理并置 `Cancelled`；
- `Pausing`：回退至最近有效检查点并置 `Paused`；
- `Running`：按以下业务恢复规则重建执行：

| 业务类型 | 检查点持久化要素 | 重启恢复规则 |
| --- | --- | --- |
| **因子挖掘** | 轮次、行情快照、候选集、上下文、LLM 请求与费用 | 复用已落库 LLM 响应，从未提交步骤继续 |
| **因子治理** | 初始化标志、范围、数据域、已提交治理记录与代表集合 | 基于持久化记录重建代表库，禁止重复触发全量重置 |
| **种子生成** | 当前阶段、候选集合与已提交评估记录 | 跳过已提交项，严格维持原候选顺序 |
| **因子组合** | 输入因子、训练配置、已发布模型文件与可恢复折产物 | 仅复用通过完整性校验的完整折产物；缺失训练状态时从安全边界重跑 |
| **策略回测** | 策略构建版本、参数、行情快照版本、交易区间 | 先核对旧版已关联的归档，完整可验证时直接完成。没有结果时按原输入整次重跑，禁止按进度百分比续跑 |

若检查点版本不兼容、引用快照缺失或外部副作用无法核实，终止自动恢复、记录明确错误并释放活跃名额。当 Study 失效或进入新阶段时，沿用业务取消规则，在单次 `write_tx` 内同步更新关联 `Task` 与业务状态，提交后向执行器广播取消信号。

#### LLM 挖掘跨波恢复

挖掘检查点的 `run`、`rounds`、`waves` 分别对应作业的当前运行号、累计已结算轮数和已完成波数。结束一波时清空运行号。下一波启动时，在同一写事务中校验任务归属、执行代次、原作业状态与已有游标，绑定新运行号并同步已有检查点。切换只推进一次 `commit_seq`，保留行情快照、附件和历次累计。同一运行重入不推进序号。首波尚无检查点时仍由首次快照绑定或轮结算创建。

重启先核对检查点和未确认请求。已确认的回答沿用原运行和轮号续评，完成后只结算一次。未确认且无响应的请求保留人工核对流程。历史游标与作业不符时继续拒绝恢复，不自动改写游标、重提任务或补账。失败和取消终态保持原状。

---

## 4. 计算调度子系统（`ComputeScheduler`）

### 4.1 批次、分块、尝试模型与协议映射

解除业务执行器对在线集群线程数的依赖：原有 `target_batch_size` 中“按在线线程数放大输入并一次性切分”的职责全部上收至 `ComputeScheduler`。调度器保留尚未分配的输入范围，按节点实时储备窗口动态切分 `Chunk`。

| 层次 | 关键字段 | 生命周期 |
| --- | --- | --- |
| `ComputeBatch` | `task_id`、`run_epoch`、`batch_id`、强类型 `payload`、`submitted_at`、`manifest_id`、`ref_version`、`work_units`、`max_parallelism` | `Submitted → Queued → Running → Merging → Completed / Cancelled / Failed` |
| `Chunk` | `batch_id`、`chunk_id`、`item_range / group_key`、`est_core_secs` | `Unassigned → InFlight → Completed`（重派保持逻辑范围不变） |
| `Attempt` | `chunk_id`、`attempt_id`、`worker_session_id`、`dispatched_at`、`deadline` | 单次物理派发；仅有效 `run_epoch` 且匹配当前活跃 `attempt_id` 的响应可交付合并 |

**协议层对接**：
- 复用 [protocol.rs](../../crates/qsuite-worker-proto/src/protocol.rs) 中强类型 `proto::ComputeRequest` / `proto::ComputeResponse` 枚举作为单个 `Attempt` 的底层传输载荷；传输层 `req_id` 仅标识单条 WebSocket 连接内的一次 RPC，控制面维护 `(batch_id, chunk_id, attempt_id) ↔ (worker_session_id, req_id)` 映射。
- 响应携带结果、输入标识与性能统计。`FinalizeRound`、`InvalidateFactors`、`Cancel`、`Drain` 等控制消息走独立高优通路，不计入可扩容工作量，且不被大负载分块阻塞。
- 内存背压：按单 `Task` 与全局设置 `max_inflight_batches` 及输入/待合并结果总字节上限；触发边界时挂起生产者提交，待结果消费释放后唤醒。

**各计算内核拆分与合并约束**：

| 计算原语 | 合法拆分边界 | 合并校验与版本约束 |
| --- | --- | --- |
| `CurateInspect` / `ComputeFingerprints` / `EvalSeeds` | 按独立 `WorkItem` 自由拆分 | 依输入标识恢复原始顺序，校验输出条数、上下文与二进制偏移 |
| `EvalCandidates` | 普通评估按项拆分；探测模式须将同一候选的全部变体约束在同一组 | 同组原子合并，禁止跨节点拆散同一探测候选 |
| `CurateScreen` / `ExactDedup` | 严守参考库版本、候选间依赖与比较顺序；无法证明拆分等价时整组派发 | 目标节点缺失增量基线时先完整同步参考库 |
| `RunBacktest` | 单次连续资金/持仓回测整体派发，不允许跨节点拆分 | 允许回测内核内部多线程并行 |
| **组合训练与分段评估（新增）** | 新增强类型 Worker 计算原语；仅按独立折（Fold）或独立模型拆分 | 固定训练参数、数据快照版本与随机种子，按折序归集校验产物 |

### 4.2 核秒计量与单位成本更新模型

全局按 `(compute_kind, cost_version)` 维护历史平均单位核秒 $u_k$（本期不做跨机型算力折算）：
- **工作单元口径**：因子检查/指纹/评估按因子数；相关性筛选按实际比较对数；策略回测按交易日数。冷启动无样本时使用默认单位成本或基于输入规模的简化公式。
- **估算与 EMA 更新**（平滑系数 $\alpha = 0.1$）：

$$W = N_{\text{rem}} \cdot u_k$$

$$u_{\text{chunk}} = \frac{C_{\text{chunk}}}{N_{\text{done}}}, \qquad u_k' = (1 - \alpha)\,u_k + \alpha\,u_{\text{chunk}}$$

$$T_{\min} = \frac{W}{\min(C_{\text{eff}},\ P_{\max})}$$

其中 $W$ 为预计剩余工作量（核秒），$C_{\text{chunk}}$ 为本分块纯计算核秒，$C_{\text{eff}}$ 为集群有效线程数，$P_{\max}$ 为任务最大有效并行度。

**计量隔离规则**：
- 无可用线程时记为等待容量；零工作量直接完成；仅对有效完成且未重复采样的分块更新 $u_k$。
- 冷缓存数据加载、网络传输、内存等待与队列等待独立统计，严禁混入 $C_{\text{chunk}}$；失败重试的实际消耗计入运行统计，不得重复累加 $N_{\text{done}}$。
- 现有 [ComputePool](../../crates/qsuite-eval/src/batch.rs) 的 `worker_busy_sum_ms` 累计工作项墙钟耗时（可能含阻塞），初期标记为估算值；目标实现采集执行线程真实 CPU 时间（覆盖内部并行线程且防嵌套区间重复计入），核秒与墙钟经过时间分开展示。

### 4.3 公平调度与节点选择算法

调度器采用**加权公平队列（WFQ）**结合**最早完成时间（EFT）**节点选择。权重定义为 `High = 4`、`Normal = 2`、`Low = 1`，每个活跃 `Task` 维护加权累计服务量 $V_t$。

单轮派发决策流程：
1. **更新虚拟服务量基准**：令 $V_{\min} = \min_{t \in \mathcal{A}} V_t$（$\mathcal{A}$ 为当前有就绪工作且存在可承载节点的任务集合）。新就绪任务或长期无就绪工作后重新加入的任务，执行起点对齐 $V_t \leftarrow \max(V_t, V_{\min})$，防止通过历史空闲积累配额形成突发垄断。
2. **选择目标 Task**：从 $\mathcal{A}$ 中选取 $(V_t,\ \text{earliest\_ready\_at})$ 最小的任务 $t^*$。无竞争时单任务可耗尽集群全部容量；运行期修改优先级仅影响后续派发权重，不抢占在途批次。
3. **选择 ComputeBatch 与目标 Worker**：
   - 取 $t^*$ 中最早就绪的 `ComputeBatch`；
   - 过滤不具备对应能力、`state != Ready` 或已达储备上限的节点；
   - 对每个候选节点 $w$ 估算本次派发的预计完成时间：
     $$T_{\text{finish}}(w) = T_{\text{queue}}(w) + T_{\text{fetch}}(w, \text{manifest}, \text{fields}) + T_{\text{exec}}(w, \text{chunk})$$
     选择 $\arg\min_w T_{\text{finish}}(w)$。若当前批次无合适节点，保留该批次并继续检查后续可执行工作。
4. **动态切分 Chunk 与在途预记**：
   - 在合法分组边界内，按节点可用储备缺口与单帧协议大小上限确定 `Chunk` 规模（内存约束由 Worker 本地数据准备阶段把关）；
   - 不可拆分的长作业（如 `RunBacktest`）允许超出储备窗口，按其实际并行度占用线程；
   - 先在控制面预记在途负载并更新 $V_{t^*} \leftarrow V_{t^*} + \hat{W}_{\text{chunk}} / w_{t^*}$，再发出 RPC；发送失败立即回滚预记；`Chunk` 完成后按实际核秒 $(C_{\text{chunk}} - \hat{W}_{\text{chunk}}) / w_{t^*}$ 修正 $V_{t^*}$。

> **份额收敛性质**：2 个 Normal（权重 2）、1 个 High（权重 4）、1 个 Low（权重 1）同时持续满载时，长期核秒份额收敛至 $2/9,\ 2/9,\ 4/9,\ 1/9$。单任务提交更多 `ComputeBatch` 不改变其权重；串行回测仅消耗 1 线程配额，剩余线程立即供其他任务使用。

### 4.4 故障处理、重派与合并一致性

- **会话失效与超时**：Worker 断线或心跳超时后立即停止向该会话派发。单个 `Chunk` 超时先撤销当前 `attempt_id` 并发送 `Cancel`，在节点确认停止前仍保守计入其容量占用。
- **无损重派**：对可安全重试的 `Chunk`，保留原 `(batch_id, chunk_id, item_range, manifest_id)`，分配新 `attempt_id` 重派；同一 `ComputeBatch` 下已完成的其他 `Chunk` 完整保留。失联节点从可用容量剔除，重试分块不重复计入剩余工作量 $W$。
- **响应幂等过滤**：旧 `attempt_id`、重复响应及已取消请求的响应一律丢弃并触发资源清理。
- **错误分类与合并不变量**：按错误类型设置重试预算与退避——数据版本不符先触发重新同步，确定性输入错误立即透传失败，重试耗尽上报执行器（业务规则淘汰候选属于正常输出）。合并前严格校验每个输入分组恰好收到 1 份有效响应，任何缺失、重复或版本冲突均禁止提交。

---

## 5. Worker 执行模型、储备窗口与内存治理

### 5.1 共享线程池与节点状态机

单台 `qworker` 维护全局共享 `ComputePool`：多 `Chunk` 并发共享线程池，单 `Chunk` 可占满全部空闲线程，线程完成工作项后在就绪分块间轮转。计算内核内部并行库遵守统一线程预算，杜绝多层嵌套并行超额开线程。节点接单数同时受在途核秒储备、本地内存与安全并发上限约束。

| 节点状态 | 调度语义 |
| --- | --- |
| `Starting` | 初始化、协议/构建版本握手与能力校验；仅计入预计容量，不派发工作 |
| `Ready` | 正常接单；空闲、繁忙、满载仅作为负载观测指标 |
| `Draining` | 停止接单，继续执行已接收批次；人工触发的 `Draining` 允许恢复为 `Ready` |
| `Offline` | 退出或失联，不计容量；重连须建立新 `session_id` 并重新握手校验 |

**握手与单调负载对齐**：
- 注册时 `WorkerHello` 上报节点身份、角色（`Local` / `Remote`）、协议与构建版本（`QSUITE_BUILD_ID`）、可用逻辑核数、配置线程数、内存上限、缓存预算与支持的计算能力集（含 LightGBM 能力标记）。
- 运行中 `WorkerTelemetry` 携带 `(session_id, report_seq)` 单调递增上报有效/忙碌线程、在途批次、剩余核秒、等待原因、内存压力、缓存命中与已加载数据范围。控制面丢弃旧序号报告，计算节点实时负载时仅叠加 `dispatched_after(report_seq)` 的增量派发，消除重复计数。

### 5.2 节点计算储备窗口（5～10 秒）

调度器在未来 $[0, H_{\text{buf}}]$（$H_{\text{buf}} \in [5\text{s}, 10\text{s}]$）的短期窗口内为每台 `Ready` Worker 维护计算储备：
- 当节点可并行工作储备低于 **5 秒** 时触发补充派发，补充目标接近 **10 秒**，达到目标后暂停普通派发；
- CPU 当前满载但手头工作即将在 5 秒内完成时，允许提前补充以消除网络往返气泡；
- 储备窗口不限制不可拆分长批次的运行时长。

**窗口占用核算**：
- 充分并行工作：储备时长近似为 $W_{\text{worker}} / C_{\text{eff}}$；
- 并行度受限工作：按其在未来 10 秒窗口内实际可占用的核秒折算，多任务共享同一份线程时间。
  > **算例**：16 线程 Worker 未来 10 秒可提供 $160$ 核秒。一个尚需 100 秒的单线程回测在未来 10 秒窗口内仅占用 $1 \times 10 = 10$ 核秒，调度器仍可向该节点补充约 $150$ 核秒的可并行计算。
- 处于本地内存等待中的批次仍计入在途数量与储备窗口，防止控制面因 CPU 瞬时下降而持续超发。统计口径区分“已派发未开始”、“执行中”与“未派发”。

### 5.3 数据快照与缓存策略

| 维度 | 工程规范 |
| --- | --- |
| **快照锁定** | 因子挖掘在每轮开始固定行情快照；治理、种子、组合、回测在 `Task` 启动时固定。未锁定快照前禁止派发依赖行情的请求 |
| **版本一致性** | `manifest_id` 随请求下发，拆分、重派与断点恢复沿用同一版本；活跃任务或检查点引用的数据分片禁止 GC 回收 |
| **按需加载** | 节点按需加载、不主动预热；远程节点沿用 CAS 内容寻址、缺失流式拉取与 `SHA-256` 校验；本机节点直读同版本只读目录 |
| **跨 Task 共享** | 按 `(manifest_id, universe, date_range, fields, warmup, calc_params)` 核对兼容性，跨任务复用行情块、未来收益率、指纹及去重参考数据 |
| **隔离与淘汰** | 通用表达式中间结果限于单 `Chunk` 生命周期；参考库增量必须严格校验基线版本（缓存亲和提示不替代执行前校验）。受容量上限与实际内存压力双重约束，按 LRU 回收无引用数据；`Task` 结束释放引用但保留可复用缓存 |

### 5.4 本地增量内存闸门（`IncrementalMemoryGuard`）与资源配置

#### 1. Worker 资源配置字段与推导规则

本机（`qsuited.toml` `[worker]` 段，支持通过 `PUT /settings/site` 运行时覆盖）与远程（`qworker.toml` `[worker]` 段）统一使用以下资源配置字段：

| 配置项 | 类型 | 默认值 / 自动推导规则 | 约束说明 |
| --- | --- | --- | --- |
| `local_enabled` | `bool` | 默认 `true`（仅本机控制面配置） | 与全局 `Task` 上限解耦；`false` 时停向本机派发新分块 |
| `compute_threads` | `Option<usize>` | 本机默认 `max(cores - 1, 1)`；远程默认 `cores` | 显式配置须 `>= 1`；运行时变更先 `Draining` 再重建线程池 |
| `memory_limit_mb` | `Option<u64>` | 未配置时按 $M_{\text{host}} - M_{\text{sys\_reserve}}$ 自动推导 | 进程级总内存预算（须 `>= 512`），参与计算安全阈值 $M_{\text{safe}}$ |
| `field_cache_mb` | `Option<u64>` | 未配置时按有效 `memory_limit_mb` 比例推导（如 40%） | 行情字段缓存软上限，运行期同时受总预算 $M_{\text{safe}}$ 约束 |
| `dedup_panel_cache_mb` | `Option<u64>` | 未配置时按有效 `memory_limit_mb` 比例推导（如 25%） | 去重面板缓存软上限，运行期同时受总预算 $M_{\text{safe}}$ 约束 |
| `idle_timeout_secs` | `u64` | 本机默认 `300`；远程默认 `0`（不退出） | 本机空闲超时后自动退出，有计算需求时按需拉起 |

#### 2. 安全阈值与增量准入公式

设宿主机/容器有效物理上限为 $M_{\text{host}}$（容器环境优先取 cgroup 上限与宿主机内存较小值），系统及同机 `qsuited` 控制面预留余量为 $M_{\text{sys\_reserve}}$，计算临时解码/求值缓冲余量为 $M_{\text{scratch}}$：
- 进程有效预算：$M_{\text{cap}} = \min(M_{\text{config}},\ M_{\text{host}} - M_{\text{sys\_reserve}})$（未配置 `memory_limit_mb` 时取 $M_{\text{host}} - M_{\text{sys\_reserve}}$）；
- 静态阈值：$M_{\text{safe\_static}} = \max(0,\ M_{\text{cap}} - M_{\text{scratch}})$；
- 结合系统当前实际可用内存 $M_{\text{avail}}$（同一资源范围仅折算一次），动态安全阈值为：

$$M_{\text{safe}} = \min\!\Big(M_{\text{safe\_static}},\ M_{\text{rss}} + \max(0,\ M_{\text{avail}} - M_{\text{sys\_reserve}} - M_{\text{scratch}})\Big)$$

Worker 在准备每批新增数据前执行本地准入检查：

$$M_{\text{proj}} = M_{\text{rss}} + M_{\text{reserved}} + \Delta M_{\text{missing\_peak}} \le M_{\text{safe}}$$

执行协议：
1. **缺失增量估算**：解析本批依赖字段、区间与数据类型，仅对缓存未命中的行列规模、元素宽度及临时解码缓冲估算 $\Delta M_{\text{missing\_peak}}$；已驻留可复用数据不重复预留。
2. **临界区预留与 Single-Flight 加载**：在互斥临界区内校验不等式并原子登记预留字节，锁外执行磁盘/网络加载。相同缓存键的并发请求合并为单次加载，等待者不重复预留。加载完成后以实际占用替换预留；失败或取消时立即释放预留并唤醒等待队列。
3. **缓存回收与非阻塞等待**：若 $M_{\text{proj}} > M_{\text{safe}}$，先按 LRU 回收无引用缓存；仍不足则在节点内挂起等待资源释放或压力回落。等待期间不占用 `ComputePool` 线程，不要求控制面缩容或撤单，且持续响应 `Cancel` 与 `Drain`。
4. **高压降级与单块超限**：运行期出现高内存压力时收缩缓存并降低有效线程数。若单个 `Chunk` 在节点空闲且可回收缓存清空后仍无法满足 $M_{\text{proj}} \le M_{\text{safe}}$，立即返回 `InsufficientMemory` 供调度器改派至更大内存节点；全集群无可行节点时直接上报明确错误，禁止无限等待或死循环重试。

> **算例**：$M_{\text{rss}} = 20\text{ GB}$，$M_{\text{safe}} = 26\text{ GB}$。新批次共需 12 GB 数据，其中 10 GB 已缓存复用（临时缓冲已计入余量），仅需新增 2 GB $\Rightarrow 20 + 2 \le 26$，放行。若两个各需新增 4 GB 的批次并发到达，临界区仅放行前者（预留后 24 GB），后者原地等待释放。

---

## 6. 弹性扩缩容子系统（`CloudAutoscaler`）

### 6.1 算力池层级与策略参数

本机、固定远程与弹性云节点共享算力池，优先消费已有节点；弹性节点加入后本机仍保持调度参与。本机计算支持独立开关：开启且空闲时允许子进程退出，存在计算需求时按需拉起。固定远程节点由运维管理，`CloudAutoscaler` 仅对其托管创建的云实例执行释放操作。

| 配置参数 | 默认值 / 来源 | 约束与行为 |
| --- | --- | --- |
| 本机计算开关、线程数、内存预算 | 见 §5.4（`local_enabled` / `compute_threads` / `memory_limit_mb` 等） | 与全局 `Task` 上限解耦；支持 `PUT /settings/site` 运行时持久化覆盖 |
| 自动扩缩容开关、最大实例数 | 保留现有配置；新部署默认关闭、上限 2 台 | 达上限后持续上报缺口，严禁超额申请 |
| 扩容防抖等待时间 $T_{\text{debounce}}$ | **60 秒** | 过滤短时脉冲波动，单调时钟计时 |
| 目标积压消化时间 $T_{\text{target}}$ | **300 秒** | 全优先级共用，作为扩容缺口基准窗口 |
| 周期巡检间隔 | **20 秒** | 工作就绪、节点状态变更、配置更新同步触发事件唤醒 |
| 实例启动超时 | **420 秒** | 注册超时后按云端实例状态与重连宽限处置（不等同于预计启动耗时） |
| 空闲释放缓冲 $T_{\text{idle}}$ | **600 秒** | 过滤轮次间短暂空闲，防止频繁抖动开关机 |
| 按量付费兜底开关 | 保留现有部署配置 | 仅在开启且抢占式（Spot）库存不足时启用 |

### 6.2 需求计量与工作量归属不变量

四类核心时间指标严格区分：
- **Task 排队时间**：入队至领取全局名额，含等待前置任务、行情锁和并发名额的时间；
- **就绪工作等待时间**：满足计算依赖至开始执行（拆分为控制面排队、节点等待、数据准备三段）；
- **算力缺口持续时间**：首次出现持续缺口至缺口消失（单调时钟，供扩容防抖使用）；
- **实际计算时间**：工作项开始至完成（用于更新单位核秒与吞吐量）。

**工作量不重不漏不变量**：调度器确保每份工作量仅归属单一状态——`unassigned`（已提交未分配）、`worker_queued`（节点待执行）与 `in_flight_remaining`（执行中剩余）互不重叠。业务执行器可额外上报**同快照下尚未提交、依赖已就绪且能在 $T_{\text{target}}$ 内持续供应的独立工作量及并行上限**；正式提交时从预测口径扣减转入请求口径，过期预测自动失效（仅具远期估算总量的信息只作展示，不计入扩容缺口）。

[滚动建集](rolling-task-eta.md)按近期完整切片的墙钟耗时估算整份任务剩余时间。当前片开始初筛或完整评测时，下一片经同窗登记和缓存核实的独立缺项即可参与扩容并派发。前台与预取的预报按各自作用域抵扣，预取让行的时间不增加求解器中的排队时长。待前片确定在位成员的补评与更远窗口只影响整份任务估时。集群的积压与扩容前后耗时使用同一批可调度工作。

**非扩容需求排除规则**：
- 等待 LLM、等待业务依赖、等待事务提交均不计入算力缺口；
- 已在单节点执行且不可迁移的任务（如单次回测、GRU 训练及其分片）按预期释放时间扣减所在节点的可用线程数，自身剩余时长不计入可扩容工作量 $W$。
- 内存等待仅在确认新增节点可分流缓解时参与扩容评估。

### 6.3 串行化扩容决策与缺口求解

每轮决策读取一致的 `(requests, workers, cloud_instances)` 快照，且云实例变更在控制面严格串行执行，避免周期巡检与事件唤醒并发重复开机：

1. **无需求分支**：无待执行工作量时清零缺口计时并转入缩容检查；若自动扩容关闭或已达硬上限，记录阻止原因并不创建实例。
2. **零可执行节点冷启动分支**：优先拉起允许使用且能力匹配的本机 Worker（启动中按预计容量计入，带超时与失败处理）。若本机关闭、启动失败或硬件无法承载，且集群无可用或启动中的合适节点，**首个就绪请求立即触发申请（跳过 60 秒防抖）**，至少申请 1 台可承载实例（受开关与硬上限约束）。
3. **常规防抖分支**在现有及启动中节点能在目标时间内消化积压时清零缺口计时。可加速的缺口从首次观测起持续计时，队首任务切换或前后台预报转入实际队列均不重置仍然存在的缺口。短时无法加速时沿用 `no_speedup` 规则，只可短暂保留已有计时。达到防抖时长后基于最新剩余工作量和加机收益重算扩容规模，不从目标窗口扣除已等待时间。
4. **缺口与新增实例数求解**：
   对可充分并行的同类工作，设目标窗口 $T = 300\text{s}$、可并行剩余工作量为 $W$，已有/启动中节点 $i$ 的有效可用线程为 $c_i$（已扣除不属于 $W$ 的固定占用），尚需等待 $t_i$ 秒就绪（已就绪节点 $t_i = 0$），候选新机有效线程数为 $c_{\text{new}}$、预计开机及首次按需取数总耗时为 $t_{\text{boot}}$：

   $$C = \sum_i c_i \cdot \max(0,\ T - t_i)$$

   $$B = c_{\text{new}} \cdot \max(0,\ T - t_{\text{boot}})$$

   $$D = \max(0,\ W - C)$$

   $$N_{\text{add}} = \begin{cases} \left\lceil \dfrac{D}{B} \right\rceil & \text{if } B > 0 \text{ and } D > 0 \\ 0 & \text{if } D = 0 \end{cases}$$

   最终申请数按任务最大有效并行度、机型承载能力与剩余配额上限截断。
   - **并行度受限作业**：按“线程释放 / 节点就绪 / 工作完成”事件时间轴分段模拟，每段仅分配作业可利用的实际并行度，逐台累加候选节点，直至满足时效、无边际收益或触达上限。
   - **零贡献保护（$B = 0$，即 $t_{\text{boot}} \ge T$）**：禁止以 0 作除数；比较增加 1 台前后的预计总完工时间，仅在存在实质提速收益时先申请 1 台，后续轮次依剩余工作动态复评。

   > **数值算例**：$W = 7{,}200$ 核秒，$T = 300\text{s}$，现有 1 台 8 核就绪节点 $\Rightarrow C = 8 \times 300 = 2{,}400$ 核秒，$D = 4{,}800$ 核秒。新机 16 核且 $t_{\text{boot}} = 120\text{s} \Rightarrow B = 16 \times 180 = 2{,}880$ 核秒，需新增 $\lceil 4{,}800 / 2{,}880 \rceil = 2$ 台。若其中 1 台已提交创建且尚需 120 秒就绪，其贡献计入 $C$ 后 $D = 1{,}920$ 核秒，新增台数收敛为 1 台。

5. **幂等持久化与云端对账**：调用云 API 前先持久化决策 ID、配置版本与预期操作至 `cloud_instance_ops`。超时或进程重启后，必须先按所有权标签与幂等标识向云端对账核实已有实例，核实前严禁重复创建。对于已确认存活（`create / confirmed`）且无 `delete` / `reclaimed` 终结记录的实例，仅在全量 `DescribeInstances` 分页总数前后一致、返回条数与 `TotalCount` 吻合、无所有权异常，且距确认时间满 30 秒仍不在云端列表时，按 `(provider, cloud_instance_id, op_kind)` 幂等补记 `op_kind = 'reclaimed' / status = 'confirmed'`（优先使用 `reclaim:{instance_id}`，`INSERT OR IGNORE` 绝不覆写既有原账，遇 `op_id` 冲突自动追加后缀）并写入 `autoscaler_events`（`action = 'reclaimed'`、`reason = 'external_reclaim'`），在 API 异常或分页总数漂移时严格 fail-closed 不误记。**启动中、排空中与删除未确认的托管实例均计入硬上限**；API 错误按类型分类退避，持续失败触发告警。

### 6.4 主动缩容与人工干预保护

1. **保留集计算**：每轮计算满足 $T_{\text{target}}$ 消化目标的最小保留节点集。保留优先级：`本机与固定远程节点 > 存在在途工作或持有高频热缓存的弹性节点 > 其余弹性节点`。
2. **负载集中与空闲缓冲**：调度器将新批次集中派发至保留集，促使多余弹性节点自然排空。节点在途工作归零后开始计算空闲时长；在 $T_{\text{idle}} = 600\text{s}$ 缓冲期内若需求回升，立即恢复派发并清零空闲计时。
3. **安全释放**：持续空闲满 600 秒且确认移除后仍满足消化目标时，将节点置为 `Draining`，确认在途工作为零后释放云实例。曾连线节点异常断线且超过重连宽限期时，无需再等待满 `boot_timeout_secs`，立即移出可用算力池并排入强制释放；未曾连线的新机仍受 `boot_timeout_secs` 启动超时保护；删除失败保持配额占用并重试。
4. **人工操作保护**：
   - 调低 `max_instances` 时阻止新建并逐步排空超额节点；
   - 人工 `drain` 可随时 `resume`；人工 `release` 仅允许作用于托管云实例；
   - 执行 `release-all` 前，管理界面须明示受影响实例与在途工作，提交时自动关闭自动扩容开关以防立即重建；单纯关闭自动扩容开关仍保留对已有托管实例的状态追踪与安全回收。

---

## 7. 控制面接口、管理视图与可观测性

### 7.1 管理界面与配置热更新

| 视图 | 核心观测指标 | 管理操作 |
| --- | --- | --- |
| **全局任务中心** | 活跃数/上限、排队数、状态、阶段、进度、等待原因、耗时、累计核秒、LLM Token 与费用 | 按类型/状态/Study/优先级筛选；查看日志与业务详情；暂停、恢复、取消、重试、调整优先级 |
| **算力集群** | 节点数、有效线程、利用率、当前积压核秒与预计消化时间、单节点在途任务/批次、储备窗口、内存、缓存命中、等待与吞吐趋势 | `drain`、`resume`、`release`（托管实例） |
| **自动扩缩容** | 需求来源、在线/预计容量、持续缺口、目标时效、启动与取数估计、当前积压在扩容前后的预计耗时、实例变更与原因 | 调整策略、审阅当前判断依据、历史决策事件与关联任务 |

原有各业务页面保持入口不变，统一链接至对应全局 `Task`。运行时修改全局活跃上限、Provider 并发、本机计算资源或弹性策略时，经参数校验持久化后立即触发重调度；涉及重建线程池的资源变更，先将对应节点置为 `Draining`，待在途批次结束后重建并重新注册。

> **计费口径边界**：核秒仅用于调度与资源统计，**本期不计算、分摊或展示算力费用**；LLM 费用与预算继续遵循各业务既有精确计费规则。

### 7.2 控制面 REST API 规范

统一挂载于 `/api`，沿用现有鉴权与写操作保护。业务提交保持各自强类型入口，新增接口专注公共任务查询、调度观测与控制指令：

| Method & Path | 语义与契约 |
| --- | --- |
| `GET /tasks`、`GET /tasks/{id}` | 分页列表、各状态筛选计数、任务详情、业务实体链接、当前允许操作集与 `state_version` |
| `GET /tasks/{id}/events` | 状态、阶段、等待与恢复事件流（游标分页） |
| `POST /tasks/{id}/{action}`、`PUT /tasks/{id}/priority` | `action ∈ {pause, resume, cancel, retry}`；返回最新任务状态或新任务引用 |
| `GET /settings/site`、`PUT /settings/site` | 全局活跃任务上限与本机计算配置（Provider 并发随对应 Provider 配置维护） |
| `GET /workers`、`GET /workers/{id}/metrics` | 集群节点快照及指定时间区间的分钟/小时聚合指标 |
| `POST /workers/{id}/{action}` | `action ∈ {drain, resume, release}`；强校验会话有效性与托管实例所有权 |
| `GET /autoscaler`、`GET /autoscaler/events` | 当前缺口计算依据、最近决策快照与历史扩缩容操作 |
| `PUT /autoscaler/settings`、`POST /autoscaler/release-all` | 更新弹性策略；关闭自动扩容并安全释放全部托管实例 |
| `GET /alerts` | 按时间、状态、任务与节点维度查询后台告警 |

**一致性与安全约束**：写接口强制校验当前状态与期望 `state_version`，冲突返回 `409 Conflict` 并附带最新状态，参数非法返回字段级校验错误；重复控制指令幂等处理，重试与释放携带操作标识；HTTP 路由层仅调用服务层编排，禁止跨表分步写入；日志与事件严禁记录外部凭证或敏感请求正文。

### 7.3 监控聚合与告警规则

| 数据类别 | 留存周期 | 存储与清理机制 |
| --- | --- | --- |
| Worker 分钟级监控（`granularity = '1m'`） | **1 天** | UTC 时间桶写入 `worker_metrics`；待对应 `1h` 聚合成功落盘后清理过期 `1m` 记录 |
| Worker 小时级监控（`granularity = '1h'`） | **7 天** | 由 `1m` 原子列按 `('1h', worker_id, hour_utc)` 幂等 `SUM`/`MAX` 聚合，独立按 7 天窗口清理 |
| Task 执行记录、最终统计与扩缩容事件 | 长期保留 | 持久化至主库 |
| 计算类型单位核秒（`compute_cost_stats`） | 长期保留 | 仅保留按 `(compute_kind, cost_version)` 的聚合统计值 |
| `ComputeBatch` 明细 | 近期内存 | 默认不落库 |
| `Chunk` 明细 | 不持久化 | 仅异常事件写入结构化日志 |

- **小时聚合口径**：按 UTC 时间桶聚合，前端按本地时区展示。记录计数、时长、峰值与采样覆盖率；利用率按有效采样时长加权平均，缓存命中率按总命中数与总请求数重算；进程重启自动补齐未完成聚合桶，缺测时段保持空缺不填零。
- **后台告警矩阵**：覆盖 6 类异常——① 任务长时间无进展（**用户主动暂停不触发**）、② 节点异常离线、③ 持续算力缺口且触达实例上限、④ 云实例申请或释放失败、⑤ 节点持续高内存压力、⑥ 计算请求反复失败。按 `(target_id, alert_reason)` 去重归并，维护 `first_seen_at`、`last_seen_at`、`occurrence_count`、`resolved_at` 与关联对象引用；本期暂不接入外部通知通道。

---

## 8. 工程接入、无损迁移与验收标准

### 8.1 Crate 改造边界与接入顺序

| 模块 / Crate | 改造职责 |
| --- | --- |
| [qsuite-jobs](../../crates/qsuite-jobs/src/manager.rs) | 实现 `TaskManager` 统一领取、`TaskContext`、重启恢复与 Provider 并发配额；将挖掘、治理、种子、组合、回测的独立循环重构为 `TaskExecutor` |
| [qsuite-research](../../crates/qsuite-research/src/lib.rs) 与各业务库 | 解耦“输入生产 / 纯计算 / 事务提交”三段；移除业务输入分块对在线线程数的依赖 |
| [集群后端](../../crates/qsuite-jobs/src/cluster/backend.rs) | 落地 `ComputeScheduler` 统一队列、WFQ 公平调度与动态切分，替换远程排他路由、一次性切分及本机按任务数限流逻辑 |
| [qsuite-worker-proto](../../crates/qsuite-worker-proto/src/backend.rs) 与 [qworker](../../bins/qworker/src/main.rs) | 扩展 `WorkerHello` 能力集、`WorkerTelemetry` 增量负载与 `Attempt` 关联；新增组合训练与分段评估原语；在共享线程池与缓存体系中接入 `IncrementalMemoryGuard` |
| [Autoscaler](../../crates/qsuite-jobs/src/autoscaler/mod.rs) | 以调度器核秒缺口快照替换 `demand_cores()` 估算；保留实例接管、分类退避、排空释放与硬上限保护 |
| [qsuited HTTP](../../bins/qsuited/src/http.rs) 与 Web | 接入 `/api` 统一查询/控制契约、站点配置热更新、三大管理视图与告警事件流 |

> **关键硬约束：组合计算卸载至 Worker**
> [combine_runs.rs](../../crates/qsuite-jobs/src/manager/combine_runs.rs) 中的 `combine_attempt` 与 `evaluate_segment` 当前在控制面直接执行训练与分段评估。接入时必须拆分为 `qworker` 纯计算内核，控制面仅保留 Study 解析、输入校验、产物归档与事务提交；共享数据结构统一收口至纯契约层（`qsuite-factor-types`），确保 `qworker` 零存储库依赖。若集群无具备兼容 LightGBM 能力的节点，任务进入等待或返回明确资源错误，**禁止回退至控制面执行**。

**实施顺序**：`任务与单库事务层` → `Worker 协议与计算内核` → `公平调度与核秒统计` → `弹性扩缩容决策` → `后台 API 与前端联调`。切换上线前，使用录制的匿名负载或合成数据离线回放扩缩容决策（严禁触发真实云 API）；严禁新旧两套调度器并行领取同一任务或并发管理同一云实例池。

### 8.2 生产无损迁移与回退 SOP

1. **清点、停写与一致性备份**：盘点各表记录数、活跃任务、关联 Study、模型产物、行情快照版本与云托管实例；暂停新任务提交与自动扩容，等待在途事务到达安全提交点；制作 SQLite、配置文件与引用文件的一致性备份并校验可恢复性。
2. **全局主键重编与外键级联迁移**：在停机维护窗口内，为 5 张旧业务表存量记录统一分配全局递增 `task_id` 并写入 `tasks`，通过临时迁移表记录 `(biz_kind, old_id) → task_id`（迁移完成后丢弃，不保留至正式 Schema）：
   - 挖掘 → `jobs`
   - 治理 → `background_tasks`
   - 种子 → `study_seed_runs`
   - 组合 → `study_combine_runs`
   - 回测 → `backtest_tasks`
   - 重建上述 5 张业务表使其主键直接演进为 `task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id)`，并依据临时对照表同步级联重写所有历史子表外键（如 `job_logs`、挖掘轮次、`factor_curation_runs` 等）以及与旧 ID 绑定的磁盘目录/文件引用；隶属于既有任务的轮次与 `factor_curation_runs` 保留为执行明细不重复建 `Task`；独立治理记录按可核实归属单独分配 `task_id`；出现无法判定的孤立/歧义记录时立即中止迁移并输出差异清单。
3. **公共状态收口与约束清理**：移除各业务扩展表中与 `tasks` 重复的生命周期状态、时间戳等冗余字段，保留强类型参数、结果、十进制费用、日志与文件引用；审计旧唯一约束（如同一 Study 活动种子唯一索引），保留数据一致性约束、移除仅服务旧调度限流的约束；全站接口与路由统一使用全局 `task_id`，不保留旧链接兼容层。
4. **配置语义无损迁移**：
   - 原 `max_concurrent_jobs = 0` 必须映射为**关闭本机计算**，严禁将全局活跃 `Task` 上限初始化为 0；正值保留本机启用意图；
   - 独立初始化全局活跃上限与本机资源预算，迁移报告明示新旧值对照；
   - 保留 Provider 配置、弹性开关、实例上限、空闲缓冲与按量兜底设置；原 Codex CLI 单任务限制迁移为该 Provider 的单请求并发默认值。
5. **协议同步升级**：控制面与 Worker 同步升级 `protocol_version`，握手强制校验协议版本、构建号与能力集。按“更新云启动模板 → 重启本机与固定节点 → 核对云托管实例所有权 → 恢复自动扩缩容”顺序切换；拒绝不兼容节点接单并输出明确原因。
6. **对账校验与开放写入**：执行 `PRAGMA foreign_key_check` 校验全库零外键违规，全量比对各业务主表与子表行数、终态与活跃计数、核心结果摘要、LLM 累计金额与文件引用，确认无重复领取、无孤立记录、无重复实例申请后开放写入。
7. **回退红线**：开放写入前可直接回滚迁移事务或恢复一致性备份与对应版本二进制。开放写入后若发现异常，先停写并保全增量数据，优先向前修复；确需降级时必须执行增量反向转换并逐项对账，严禁直接覆盖新增生产数据。

### 8.3 端到端验收矩阵

| 验收项 | 验证场景与通过标准 |
| --- | --- |
| **本机单挖掘零扩容** | 本机按需拉起并在无远程 Worker 时完成单挖掘任务，云端实例创建请求为 0 |
| **纯 LLM 等待不扩容** | 全部活跃任务处于等待 LLM 状态，就绪工作量为 0，缺口计时清零，不触发扩容 |
| **零节点冷启动** | 本机关闭且集群为空时，Task 正常领取；首个就绪计算立即触发申请，启动期间重复检查不重复开机 |
| **防抖与精确扩容** | 缺口持续 59s 不扩容；满 60s 且超 300s 目标时按 6.3 节算例精确申请；中途缺口消失则重置计时 |
| **主动缩容与复用** | 负载回落后停止向多余弹性节点派发；600s 内需求恢复即刻复接；满 600s 且余量充足时仅释放托管实例 |
| **线程池复用与 WFQ 公平** | 单任务可打满共享线程池；多任务竞争长期份额趋近 4:2:1，增发请求不提升权重；串行回测不阻塞剩余线程 |
| **并发与 Provider 配额解耦** | 无 Worker 时可领取；调低上限不终止在途任务；LLM 响应后立即释放额度，下游计算不占额度 |
| **增量内存与缓存隔离** | 复现 5.4 节算例验证并发预留与 Single-Flight 加载；跨任务复用兼容数据、跨快照不误用；内存等待可取消可唤醒 |
| **跨拓扑 Bit-Exact 一致性** | 同一快照下对比单机、多机、不同切分及断线重派，校验治理代表关系、挖掘候选、种子准入、组合产物与回测交易权益序列完全一致 |
| **故障注入与幂等恢复** | 注入提交前后中断、暂停重启、断线、迟到旧响应与 LLM 状态未知，验证无漏交、无重复入库、无盲目重复调用 |
| **监控聚合与告警收敛** | 模拟时钟跨越 1 天与 7 天边界，验证分钟/小时聚合、清理与长期留存；验证异常合并与恢复；页面不展示算力费用 |
| **存量数据无损迁移** | `PRAGMA foreign_key_check` 零违规，全站统一按全局 `task_id` 查询，主子表关联、历史条数、金额、结果与文件引用 100% 核对一致 |

### 8.4 压测校准参数初值

以下参数独立于已定稿的调度权重、储备窗口、扩缩容阈值及监控留存期，供实现与压测起步使用；上线前按真实负载校准并记录参数版本：

| 参数 | 建议初值 / 校准方法 |
| --- | --- |
| 全局活跃 `Task` 上限 | 新部署默认 **32**；存量迁移前按控制面容量与历史并发核定 |
| 单位核秒 EMA 平滑系数 $\alpha$ | **0.1**；按计算类型离线回放样本，校验估算偏差与长尾误差 |
| 在途请求数与字节背压上限 | 按控制面可用内存及典型输入/输出体积设定，压测验证生产者阻塞与唤醒及时性 |
| Worker 本地内存安全余量 | 实测同机控制面、缓存未命中、解码缓冲与高并行临时峰值后留足余量，保留高压保护 |
| 重试预算与告警阈值 | 按计算类型设定超时、最大尝试次数与退避；结合各阶段正常耗时分布标定无进展与高压力阈值 |
