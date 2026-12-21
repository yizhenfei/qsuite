# 节点计算储备窗口在途剩余核秒重估与超时切分设计

- **关联设计**：[task-compute-model.md](task-compute-model.md)、[compute-accounting-and-scheduler.md](compute-accounting-and-scheduler.md)、[cluster-screen-training-stream.md](cluster-screen-training-stream.md)
- **兼容性**：零 SQLite Schema 变更、零 `QSW1` 帧结构变更、零 `PROTOCOL_VERSION` 递增

---

## 1. 背景与线上实证

生产任务 `#303`（`EvalSeeds`，待评 `9,334` 因子，`cost_version = 3`）在冷启动阶段遭遇了典型的正反馈死循环：

| 指标 | 冷启动初值 | 最终实测收敛值 | 偏差 |
| --- | ---: | ---: | --- |
| `EvalSeeds` 单位成本（核秒/因子） | `0.5`（默认） | `3.363`（`sample_count = 625`） | 低估 `6.7×` |
| 16 核单块派发规模（`WINDOW = 10s`） | `320` 因子 | `~47` 因子 | 单块过大 `6.7×` |
| 预估单块耗时 / 实际单块耗时 | `160` 核秒（`10s`） | `~1,076` 核秒（`~67s`） | 严重超期 |

线上 `worker_metrics`（Worker 363，`ecs.g8a.4xlarge`）完整复现了失效链路：
1. **剩余核秒坍缩引发超发**：`Chunk 0` 执行超过 `10s` 后，由于 `EvalSeeds` 未上报工作项进度，[scheduler.rs](../../crates/qsuite-jobs/src/cluster/scheduler.rs#L362-L363) 与 [main.rs](../../bins/qworker/src/main.rs#L88-L96) 将在途剩余核秒钳制到地板 `0.001`（`06:31`：`16 × 0.001 × 60 = 0.96`；`06:32`：`11 × 0.001 × 60 = 0.66`）。`Node::gap()` 误判节点空闲，每约 `10s` 继续追投新 `Chunk`，单机在途并发堆积至 `18` 个大块。
2. **线程池逐项轮转放大完成延迟**：`qsuite-eval::ComputePool::next`（[batch.rs](../../crates/qsuite-eval/src/batch.rs#L91-L96)）对在池批次执行跨批次逐 `WorkItem` 轮转（Processor-Sharing）。18 个大块均分 16 核使单块墙钟完成时间被拉长约 `18×`（超过 `300s`），集体触发 `min_deadline = 300s` 超时取消。
3. **超时不拆块 + 成本结算受队头阻塞**：
   - 超时重试未触发 `batch.retry_smaller`（[backend.rs](../../crates/qsuite-jobs/src/cluster/backend.rs#L586) 仅在 `InsufficientMemory` / `TooLarge` 时二分切块），导致同尺寸大块原样重排；
   - `BatchAccounting::flush()` 位于 `output.remove(&delivered)` 队头有序交付分支内（[backend.rs](../../crates/qsuite-jobs/src/cluster/backend.rs#L870-L886)），只要 `Chunk 0` 无法提交，`compute_cost_stats` 与 `task_stats` 均无法更新。
4. **自愈印证**：第 2 轮队头偶然在 `300s` 内完成后，EMA 修正至 `3.363` 核秒/因子，`CloudAutoscaler` 立即扩至 3 台节点（`372 / 373 / 374`），任务在约 15 分钟内顺利完成全部 `9,334` 因子（`progress_done = 9334 / 9334`）。

---

## 2. 既有设计盘点与边界对齐

| 维度 | 与既有设计保持一致的部分 | 本次结构性修正的部分 |
| --- | --- | --- |
| **抽象层级** | 严格沿用 [task-compute-model.md](task-compute-model.md) 六层抽象（`Task → Stage → WorkItem → ComputeBatch → Chunk → Attempt`）与单一核秒货币 | **不引入 `wave` 等跨层新概念**；直接在储备窗口原生语义内修正 `Attempt` 剩余核秒核算 |
| **储备窗口** | 保留 `REFILL = 5s`、`WINDOW = 10s` 与 `Node::gap()` 双阈值滞回机制 | 修复 `Load::remaining` 与 `qworker::update_remaining` 在超期/慢执行场景下的失真坍缩 |
| **协议与存储** | 复用既有 `WorkerTelemetry.request_progress`、`WorkerToMaster::Progress`、`ComputePool` 与 `BatchAccounting`；零 Schema 变更 | `ComputePool` 增加节流进度回调并接入单阶段池化内核；`server.rs` 同步单调更新 `telemetry.request_progress` |
| **交付语义** | 业务响应、`task_checkpoints` 与 `tasks.progress_done` 严格保持 `delivered` 队头有序提交 | 物理算力成本与核秒结算（`BatchAccounting::flush`）解耦至 `complete()` 通过后即时执行 |
| **故障重试** | 保留超时 `release_lease = false`（在 `node.pending` 未确认退出前不释放租约）与最多 4 次不可拆分退避重试 | 可拆分 `Chunk` 触发执行 `deadline` 超时时复用 `batch.retry_smaller` 二分切块 |

---

## 3. 分层数据流与架构

```mermaid
flowchart LR
    subgraph Worker["qworker 无状态算力节点"]
        Pool["ComputePool::run_batch<br/>(逐 WorkItem 计数, 250ms 节流)"]
        Est["InflightEstimate::update_remaining<br/>(速率外推 / 未决储备下界)"]
        WSOut["WorkerToMaster::Progress<br/>+ WorkerTelemetry.request_progress"]
        Pool -->|"KernelProgress (done/total)"| Est
        Pool -->|"KernelProgress"| WSOut
        Est --> WSOut
    end

    subgraph Master["qsuited 控制面"]
        Srv["cluster/server.rs<br/>(单调 clamp/max 更新 request_progress)"]
        Rem["Load::remaining<br/>(与 qworker 同构重估)"]
        Gap["Node::gap() & ComputeScheduler::next<br/>(REFILL=5s / WINDOW=10s 准入)"]
        Auto["SchedulerDemandSnapshot<br/>(供 CloudAutoscaler 求解)"]
        Comp["Dispatch::complete<br/>(即时 accounting.flush)"]
        Retry["Dispatch::retry<br/>(超时触发 retry_smaller)"]

        WSOut --> Srv
        Srv --> Rem
        Rem --> Gap
        Rem --> Auto
        Comp -.->|"更新 compute_cost_stats EMA"| Gap
        Retry -.->|"二分切小 Chunk 重排"| Gap
    end
```

---

## 4. 核心机制与形式化规范

### 4.1 `ComputePool` 工作项进度采集与单调节流上报

1. **计算池接口扩展**（`crates/qsuite-eval/src/batch.rs`）：
   - 新增 `ComputePool::evaluate_cancellable_with_progress`，原 `evaluate_cancellable` 保持签名不变并委托传入 `None`。
   - 在 `run_batch` 的完成回收循环中维护已完成工作项数 $N_{\text{done}}$（总项数 $N_{\text{total}} = \text{jobs.len()}$）。仅在未取消且满足以下任一条件时触发回调：
     - $N_{\text{done}} = 1$（首项完成立即修正速率估计）；
     - 距上次上报单调时钟间隔 $\ge 250\text{ms}$；
     - $N_{\text{done}} = N_{\text{total}}$。
   - 整数 `(done, total)` 由 `qsuite-worker-proto` 适配层换算为完成率 $f = N_{\text{done}} / N_{\text{total}} \in (0, 1]$，回调在回收线程本地执行（不持队列锁）。

2. **内核接入范围**（`crates/qsuite-worker-proto/src/kernel*.rs`）：
   - 将 `KernelSession::execute_with_progress` 的 `on_progress` 接入单阶段池化批处理内核：
     - `EvalSeeds`
     - `EvalCandidates`
     - `CurateInspect`
     - `ComputeFingerprints`
     - `RefreshFingerprints`
   - 多阶段或复杂内核（如 `ExactDedup`）本轮不接入粗略进度映射，自动落入 §4.2 未决态保底分支，避免出现非单调进度。

3. **双端单调性保护**：
   - `bins/qworker/src/main.rs` 与 `crates/qsuite-jobs/src/cluster/server.rs` 在接收 `fraction` 时均执行：
     $$f_{\text{next}} = \max\!\big(f_{\text{prev}},\ \text{clamp}(f,\ 0.0,\ 1.0)\big)$$
   - `request_running_ms`、`memory_waiters` 冻结逻辑及 `report_seq` 单调序号过滤保持不变；`accept_report` 合并新旧遥测时对仍在运行或内存等待中的请求保留更高的 `request_progress`。

### 4.2 节点储备窗口在途剩余核秒重估模型

`qsuited`（`Load::remaining`）与 `qworker`（`update_remaining`）使用严格同构的三分支剩余核秒模型。

**符号定义**：
- $E_0$：该 `Attempt` 派发时的初始预估核秒（`load.estimate` / `est.initial_est_core_secs`）
- $P_{\text{req}}$：该 `Attempt` 获分配的并发线程数（`load.threads` / `est.parallelism.max(1)`）
- $C_{\text{eff}}$：节点有效计算线程数（`node.effective_threads()`）
- $N_{\text{active}}$：当前非内存等待的活跃在途请求数
- $s = \min(C_{\text{eff}} / \max(N_{\text{active}}, 1),\ P_{\text{req}})$：当前分摊有效线程数
- $C_{\text{elapsed}}$：该 `Attempt` 自实际开算起累计消耗的估计核秒（`qworker` 按采样间隔累加 $\Delta t \cdot s$；控制面按 `request_running_ms * s / 1000` 计算）
- $H_{\text{refill}} = 5.0\text{s}$：储备窗口补单阈值（`REFILL`）
- $W_{\min} = \min(E_0,\ 0.001)$：接近完成时的物理地板
- $W_{\text{overrun}} = \min(E_0,\ P_{\text{req}} \cdot H_{\text{refill}} / 2)$：超期未决时的单请求储备下界（对满核 `Attempt` 折算为 `2.5s` 储备）

**统一计算公式**：

1. **未观测或内存等待态**（尚未收到高于派发前 `report_seq` 的报告，或处于 `memory` 等待）：
   $$W_{\text{rem}} = E_0 \quad\text{（qworker 侧冻结计时与已算核秒）}$$

2. **已知进度态**（已收到有效 $f \in (0, 1]$）：
   $$\hat{E} = \max\!\left(E_0,\ \frac{C_{\text{elapsed}}}{f}\right), \qquad W_{\text{rem}} = \max\!\left(\hat{E} \cdot (1 - f),\ W_{\min}\right)$$
   - 当实测速率慢于预估（$C_{\text{elapsed}} / f > E_0$）：$\hat{E}$ 自动抬升至实测总核秒估计，$W_{\text{rem}}$ 真实反映剩余时间，防止 `Node::gap()` 提前补单，同时向 `CloudAutoscaler` 暴露真实在途积压。
   - 当实测速率快于预估或发生早停（如 $f = 1.0$）：$W_{\text{rem}}$ 收敛至 $W_{\min}$，不阻滞后续补单。

3. **未决态**（未上报进度或尚未完成首项 $f = 0$）：
   $$W_{\text{rem}} = \max\!\left(E_0 - C_{\text{elapsed}},\ W_{\text{overrun}}\right)$$

**边界行为推演**：

| 场景 | 初始/运行参数 | 核算结果 $W_{\text{rem}}$ | 储备窗口行为 |
| --- | --- | --- | --- |
| `#303` 冷启动低估（有进度） | $E_0 = 160,\ C_{\text{eff}} = P_{\text{req}} = 16,\ t = 10\text{s},\ f = 0.22$ | $\hat{E} = 727,\ W_{\text{rem}} \approx 567$ | `reserve = 10s ≥ 5s`，停止追投；待剩余 `< 5s` 才预取下一块 |
| 满核请求超期且无进度（第 1 块） | $E_0 = 160,\ P_{\text{req}} = 16,\ t = 20\text{s},\ f = \text{None}$ | $W_{\text{rem}} = W_{\text{overrun}} = 40$ | 折算储备 `2.5s < 5s`，允许预取 1 个接续块掩盖网络往返 |
| 满核请求超期且无进度（第 2 块） | 2 个超期满核 `Attempt` 并发 | 合计 $W_{\text{rem}} = 80$ | 折算储备 `5.0s == REFILL`，`Node::gap()` 自动闭合，杜绝继续追投 |
| 单核串行请求超期且无进度 | $E_0 = 100,\ P_{\text{req}} = 1,\ t = 120\text{s},\ f = \text{None}$ | $W_{\text{rem}} = 2.5$ | 16 核节点仅占 `2.5/16 = 0.16s`，其余核心继续满载并行 |
| 早停 / 即将完成 | $f = 1.0$ | $W_{\text{rem}} = W_{\min} = 0.001$ | 立即释放储备窗口，等待回包收尾 |

### 4.3 `Chunk` 执行超时自适应二分切分

1. 在 `qsuite-jobs::cluster::backend` 中显式区分「执行 `deadline` 超时」与一般 `ProtoError::Storage`（断连或远端存储故障），避免误将网络断连也做切块放大。
2. 当 `Attempt` 因 `deadline` 超时且 `batch.input.split_point(&c.range)` 返回 `Some(mid)` 时：
   - 保持 `release_lease = false`（`lease.cancelled = true`，且 `node.pending` 保留至远端回包退出，防止在未确认停止的旧请求上重复超卖资源）；
   - 将当前 `Chunk` 沿 `mid` 调用 `batch.retry_smaller(c, mid)` 拆分为两个子 `Chunk` 重新入队，`failures` 归零；
   - 不可再拆分的单工作项（`split_point == None`）维持既有最多 4 次退避重试后上报超时错误。

### 4.4 有效分片成本样本与核秒即时结算

1. 在 `Dispatch::run` 与 `Dispatch::run_ordered` 中，当 `self.complete(...)` 完成响应校验并将 `stats` 计入 `accounting` 后，**立即在调度锁外执行 `accounting.flush()`**（不再等待 `output.remove(&delivered)` 队头有序交付）。
2. **并发与语义边界**：
   - 仅物理计量（`task_stats.total_core_secs`、`compute_cost_stats` EMA 与 `ComputeScheduler.costs` 内存缓存）提前落账；
   - 业务载荷投递（`tx.send`）、`task_checkpoints` 与 `tasks.progress_done` 仍严格等待 `delivered` 队头连续就绪；
   - 每个有效回包在 `scheduler.settle()` 中通过 `(run_epoch, attempt_id, req_id, chunk_id)` 精确去重，不存在重复累加核秒或重复采样问题。

---

## 5. 关键架构取舍（Design Rationale）

1. **为何基于储备窗口重估剩余核秒，而非新增 `wave` 波次计数上限？**
   - `task-compute-model.md` 定义的六层抽象与单一算力货币（核秒）中不存在 `wave` 层级（`wave` 在本仓已用于挖掘轮次与增量治理业务语义）。
   - `#303` 死循环的本质是 `Load::remaining` 把满载超期请求错算为 `0.001` 核秒导致储备窗口失效；修复核秒估算同时修复了派单节流与 `CloudAutoscaler` 的 `in_flight_remaining` 失真，而单纯叠加计数上限无法让扩容求解器看见真实积压。
2. **为何以 $\max(E_0, C_{\text{elapsed}} / f) \cdot (1 - f)$ 替代 `min(time_remaining, progress_remaining)`？**
   - 旧实现 `min(...)` 假设实测只会快于预估；一旦冷启动低估，`time_remaining` 迅速跌穿至 `0.001`，`min(...)` 会直接覆盖并抹除 `progress_remaining` 提供的真实信号。
   - 改用 $\max(E_0, C_{\text{elapsed}} / f) \cdot (1 - f)$ 在高估/早停时仍取 $E_0 \cdot (1 - f)$ 快速收敛，在低估时按实测速率动态抬升剩余估计，满足双边对称性。
3. **为何未决超期储备下界取 $P_{\text{req}} \cdot H_{\text{refill}} / 2$（`2.5s × threads`）而非 `0.001` 或 `5.0s × threads`？**
   - 取 `0.001` 会在无进度或首项尚未完成时打开无限超发漏洞；
   - 取 `5.0s × threads` 会使单个超期未决块完全锁死后续预取，降低网络往返重叠度；
   - 取 `2.5s × threads`（`REFILL / 2`）在数学上恰好保证：**单块超期时允许 1 块预取重叠掩盖 RPC 延迟，双块均超期未决时总储备恰好达到 `5.0s == REFILL` 闭锁停止追投**，且对单核串行请求不产生过度限制。
4. **为何成本样本结算可解耦队头屏障？**
   - 乱序先完成的有效分块已经是不可撤销的真实物理算力消耗与真实单位成本观测。若将其绑定在业务队头提交上，不仅会在慢队头场景下延迟 `compute_cost_stats` 自愈，还会在进程中断时丢失已发生核秒的实时观测。

---

## 6. 涉及模块与离线验收计划

### 6.1 代码变更清单

| 文件 | 变更内容 |
| --- | --- |
| `crates/qsuite-eval/src/batch.rs` | 新增 `ComputePool::evaluate_cancellable_with_progress` 与 250ms 单调节流进度回调 |
| `crates/qsuite-worker-proto/src/kernel.rs`、`kernel/curation.rs` | 将 `on_progress` 接入 `EvalSeeds`、`EvalCandidates`、`CurateInspect`、`ComputeFingerprints`、`RefreshFingerprints` |
| `bins/qworker/src/main.rs` | 将 `update_remaining` 改为 §4.2 同构三分支模型并更新单测断言 |
| `crates/qsuite-jobs/src/cluster/server.rs` | 处理 `WorkerToMaster::Progress` 时单调更新 `node.telemetry.request_progress` 并唤醒调度 |
| `crates/qsuite-jobs/src/cluster/scheduler.rs` | 将 `Load::remaining` 改为 §4.2 同构三分支模型 |
| `crates/qsuite-jobs/src/cluster/backend.rs` | 区分超时错误并在可拆分时触发 `batch.retry_smaller`；`complete()` 通过后立即在锁外调用 `accounting.flush()` |
| `docs/design/reserve-window-progress-and-timeout-split.md` | 落库本文档 |

### 6.2 离线回归测试用例

1. **冷启动低估 + 进度外推防追投**：模拟 `EvalSeeds` 冷启动单价 `0.5`、实际执行慢 `8×`，在 `t = 10s`、`f = 0.15` 时验证 `Load::remaining` 与 `qworker::update_remaining` 均抬升剩余核秒，`Node::gap()` 保持 `None`（不会追投第 3 个及更多分块），且 `SchedulerDemandSnapshot.in_flight_remaining` 准确反映放大后的剩余核秒。
2. **未决超期储备下界与单核兼容性**：无 `request_progress` 且超期的满核 `Attempt` 占 `2.5s` 储备（1 块允许预取、2 块闭锁 `Node::gap()`）；`load.threads = 1` 的单核串行请求在 16 核节点上仅占 `2.5` 核秒；`f = 1.0` 早停仍收敛至 `0.001`；`memory` 等待期间继续冻结计时与剩余量。
3. **超时自动二分切块**：注入可拆分 `EvalSeeds` 分块触发 `deadline` 超时，验证 `retry` 将其拆为两个半尺寸子块重新派发且旧租约在迟到回包前保持 `cancelled` 占用，最终正常完成；验证不可拆分单工作项维持最多 4 次重试上限。
4. **乱序回包即时成本结算 + 业务保序交付**：构造队头 `Chunk 0` 延迟、`Chunk 1` 先回包的场景，验证 `compute_cost_stats` 与 `task_stats.total_core_secs` 在 `Chunk 1` 完成时立即更新，同时上层流式回调仍严格按 `Chunk 0 → Chunk 1` 顺序交付。
