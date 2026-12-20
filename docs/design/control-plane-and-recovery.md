# 专题设计 3：全任务控制面收口、取消写围栏与无死路崩溃恢复设计

- **文档性质**：基于 [task-compute-model.md](./task-compute-model.md) §2–3、[study-workflow.md](./study-workflow.md) 与 [external-repo-cli.md](./external-repo-cli.md) 的控制面统一与可靠性根治设计
- **覆盖缺陷**：`F-02`、`F-11`、`F-12`、`F-13`、`F-14`、`F-17`（写事务内 Blob I/O）、`F-21`、`F-23`、`F-25`、`F-26`、`F-27`
- **关联文档**：
  - [compute-accounting-and-scheduler.md](./compute-accounting-and-scheduler.md)（专题设计 1）
  - [snapshot-isolation-and-equivalence.md](./snapshot-isolation-and-equivalence.md)（专题设计 2）

---

## 0. 核心决策与不变量

- **全量入库（A2）**：CLI `POST /api/curation/run` 合并进 `TaskKind::Curation`；`factor_evals` 正式升级为 `TaskKind::FactorEval` 并落库（`study_factor_eval_tasks` 扩展表），`TaskManager` 认领施加独立子配额上限，Web 任务中心默认隐藏已完结短耗时 `factor_eval`（提供开关显式展开）。
- **全站统一异步取消（A3）**：全部领域取消端点与 `/api/tasks/{id}/cancel` 统一为异步取消——单 `write_tx` 置 `cancelling`（若尚未运行直接置 `cancelled`）、发送取消信号并立即返回最新任务状态（移除阻塞 `wait_control().await`），由 CLI `--wait` 与 Web 轮询至终态。
- **两级写围栏（`TaskWriteFence`）**：`SqlitePool::write_tx` 保持 `ActiveMutating`（仅允许 `running`/`pausing`），新增 `SqlitePool::write_tx_finalizing`（`FinalizeOrAudit`，允许 `running`/`pausing`/`cancelling`），仅限已发生的外部副作用（已扣费 LLM 响应）、`active_ms` 累计与波次现场清理。

---

## 1. 核心设计规范

### 1.1 两级事务写围栏与原子提交收口（`F-11`、`F-17b`、`F-21`）

1. **`TaskWriteFence`**：
   - `crates/qsuite-storage/src/sqlite.rs`：`SqlitePool::write_tx` 强制 `status IN ('running', 'pausing')`；新增 `SqlitePool::write_tx_finalizing` 校验 `status IN ('running', 'pausing', 'cancelling')`。
   - `wave.rs`（`finish_child` 累加 `active_ms`、记录已收到计费 LLM `response_json`）与 `background.rs`（取消态清理）改走 `write_tx_finalizing`；取消路径不调用 `fail_*` 误标失败。
2. **挖掘单因子入库单事务与中途停止保候选（`F-21`）**：
   - `crates/qsuite-mining/src/orchestrator.rs`：`MineOrchestrator::process` 单因子入库（创建因子、保存评估、指纹、状态更新、替换旧因子与记录 `mining_attempt`）收拢进单 `write_tx`，内存 `FingerprintIndex` 仅在事务提交后更新；
   - 轮次中途命中 `stop_flag` 时保留已提交候选但不推进 `rounds_completed` 且不写残缺 `followup`，恢复后自动续算剩余候选。
3. **GRU Blob 落盘移出写事务（`F-17b`）**：
   - `crates/qsuite-research/src/gru.rs`：`persist_accepted_gru` 先在事务外完成 `put_blob` + `fsync`，事务内仅做纯 SQLite 元数据写入。

### 1.2 `SegmentEvalQueue` 键值化与全量任务收编（`F-02`、`F-14`）

1. **`SegmentEvalQueue`（`F-02`）**：
   - 将 `pending_segment_evals: VecDeque` 重构为按 `(study_id, segment_seq)` 键值化的 `BTreeMap` + `in_flight: HashMap<(i64, i32), watch::Sender<bool>>`，作废/结项时移除待执行项并向在途评估发送取消信号，彻底消除过期下标 panic 与误删。
2. **CLI `curation/run` 收编进 `TaskKind::Curation`（`F-14a`）**：
   - 移除旁路 `tokio::spawn` 与不可取消通道，`POST /api/curation/run` 直接创建托管的 `background_tasks` / `tasks(kind='curation')` 并返回可查询/可取消任务引用。
3. **`factor_evals` 入库为 `TaskKind::FactorEval`（`F-14b`）**：
   - `TaskKind` 新增 `FactorEval`（SQL `"factor_eval"`），新增 `study_factor_eval_tasks` 扩展表，彻底废弃内存 `Inner.factor_evals`；
   - `TaskManager` 认领增加 `FactorEval` 并发子上限，避免占满全局 `max_active_tasks`；
   - `advance_study` 与 `update_study(voided/completed)` 在单 `write_tx` 内取消课题活跃 `factor_eval` 任务；`FactorStore::save_factor_eval_in_study` 收紧为 `seq == current_segment_seq`（历史冻结阶段仅允许显式 `SegmentEval` 写入）；
   - `GET /api/tasks` 支持 `include_short_factor_evals`（默认 `false` 隐藏已完结 `factor_eval`，活跃/失败始终可见）。

### 1.3 课题级联补齐、守卫纠偏与无死路恢复（`F-12`、`F-13`、`F-25`）

1. **`update_study(Completed)` 取消 `jobs`（`F-12`）**：统一为 `input.status.is_some_and(|s| s != StudyStatus::Active)` 级联取消关联 `jobs`。
2. **`Mining` 未确认 LLM 请求人工对账（`F-13a`）**：
   - `mining_requests` 新增 `reconcile_status`（`pending` | `confirmed` | `discarded`）与 `updated_at`；
   - 新增 `POST /api/jobs/{task_id}/reconcile-llm-request`（支持 `discard_and_resume` / `abort`），解决断电后 `response_json IS NULL` 永久卡死问题。
3. **`FactorSet` 冻结候选池快照（`F-13b`）**：
   - 新建 `study_factor_set_inputs(task_id, seq, factor_id)`，在创建任务同一事务中固化候选清单，恢复续跑直接读取冻结快照保证 `input_digest` 100% 稳定。
4. **`Seed` 单活跃唯一索引与 `retry_checked` 校验（`F-25b`）**：
   - 新增部分唯一索引 `idx_tasks_one_active_seed_per_study`；
   - `retry_checked` 为 `Mining`/`Gru` 补齐 `PhaseKind::FactorMining` 校验，为 `Combine` 补齐同配置已完结规格去重保护。

### 1.4 统一异步取消、监控基线保护与全端契约收口（`F-23`、`F-25a`、`F-26`、`F-27`）

1. **全站统一异步取消（`F-23`）**：全部领域取消方法移除 `wait_control().await`，立即返回 `cancelling`/`cancelled`；异步 HTTP/控制路径 DB 操作统一经 `spawn_blocking`。
2. **监控基线保护与长任务心跳（`F-26`）**：`monitor.rs` 采样失败保留 `state.previous` 与 `pressure` 连续计数；长任务进度推送节流刷新 `tasks.updated_at`，且 `monitor.rs` 对 `WorkerCluster` 存在活跃心跳在途 `Attempt` 的任务不误报 `task_stalled`。
3. **CLI / HTTP / Web 一致性（`F-25a`、`F-27`）**：
   - `background_tasks` 与触发器透传 `pausing` / `cancelling`；`BackgroundTasksView.tsx` 失败态调用 `/api/tasks/{id}/retry`、运行态提供暂停与取消；
   - `study_detail` `advance_warnings` 补齐活跃 `gru`、`seed`、`factor_eval`；
   - CLI `poll` 识别 `ready`/`paused`/`pausing`，补齐 `qsuite backtest cancel <id>`；
   - Web `TaskCenter`、`JobsView`、`FactorSetsView`、`StudyBacktestsView`、`CombineJobsView` 修复 5 处深链与状态联动。

---

## 2. Schema 迁移（v18）与验收矩阵

- `study_factor_eval_tasks`、`study_factor_set_inputs`、`idx_tasks_one_active_seed_per_study`、`idx_tasks_study_active_kind`、`mining_requests.reconcile_status`、`background_tasks` 过渡态支持。
- 端到端覆盖 `AC-3.1 ~ AC-3.11` 自动化回归测试。
