# 挖掘靶场批量评测与准入导入（Mining Arena Batch Eval & Import）设计

## 设计状态、基线与姊妹设计对照

- **状态**：待评审（设计对齐阶段；确认后实施，基于最新 `origin/dev` 独立 worktree 开发，经 PR 合入 `--base dev`）
- **基线提交**：`origin/dev`（`c827f36e`；已包含 PR #337 `239ebaed` 成分股规范化指纹列投影 `FingerprintColumns`）
- **协议与 Schema 版本**：
  - `PROTOCOL_VERSION`：维持 **`51`**（**零协议变更**，无需升级 `qworker`）
  - `qsuite-factor-service` Schema：`v40` → **`v41`**（`CURRENT_DB_VERSION = 41`，`disable_foreign_keys: true`）
- **前置姊妹设计**：
  - [global-factor-mining.md](global-factor-mining.md)（挖掘靶场契约、`discovery_end_date` 水印防火墙、热表 `tasks` 不增 `mining_arena_id` 列）
  - [mining-arena-admission-and-cli.md](mining-arena-admission-and-cli.md)（`v36/v38/v39` 主周期 `ic_horizon`、`ArenaAdmissionGate`、`tighten_quality_gate`、血缘 RBAC）
  - [mining-worker-screen.md](mining-worker-screen.md)（控制面零全量 Blob 驻留、`CurateScreen` + `ExactDedup` 分片流式筛选、`accepted_expr_generation` 并发校验、`SupplyForecast`、`add_task_core_secs_in`）
  - 既有异步运行范式：`study_seed_runs`（`crates/qsuite-factor-service/src/store/curation/seed_runs.rs`、`crates/qsuite-jobs/src/manager/seed_runs.rs`）

### 与既有设计的一致性与差异对照

| 维度 | 与既有设计保持一致 | 本设计新增或收敛差异 | 已拍板决策 |
| --- | --- | --- | --- |
| **任务主表与归属投影** | 复用 `tasks` 主表（不加 `mining_arena_id` 列），`control.rs` 通过 `LEFT JOIN` 投影 `scope_kind = "mining_arena"`、`detail_route`、`ui_route` 与 `mining_arena_id` 筛选 | 新增 `TaskKind::ArenaImport`（`"arena_import"`）、`WorkloadId::ArenaImport(i64)` 及 `mining_arena_import_runs(task_id PK = FK)` | — |
| **防穿越水印防火墙** | 沿用 `discovery_end_date` 单调收紧语义（`tighten_non_null_watermark_in`），严禁放宽水印 | 靶场导入对无水印因子（`discovery_end_date IS NULL`）默认硬拦截，且筛选与入库 `write_tx` 双层校验 | — |
| **Gate 1 质量门禁** | 复用 `evaluate_quality_gate`（`cn_a`）与 `evaluate_time_series_quality_gate`（`crypto`）及 `arena.tighten_quality_gate` | `auto_flip_sign = false`（不自动翻号造新因子） | **A1 已确认**：`cn_a` 100% 对齐 LLM/GP 默认 14 项 + 靶场门槛收紧（5d 自动折算 `min_ic_periods = 40`） |
| **支持因子类型** | `FactorKind` 与 `kinds` 数组接口预留扩展性 | 一期仅开放 `kinds: ["expr"]`，传入 `"gru"` 等暂不支持类型直接返回 `400 InvalidInput` | **A2 已确认**：一期仅 `expr`，零 `PROTOCOL_VERSION` 变更（维持 `51`） |
| **拒绝沉淀与幂等跳过** | 复用 `mining_arena_rejections` 与 `ic_horizon` 隔离 | 扩展 `MiningArenaFactorOrigin` 与 `ArenaRejectionOrigin` 增加独立值 `Import => "import"` | **A3 已确认**：`record_rejections = true`、`recheck_rejected = false` 为默认，跳过已入池与已拒绝（同 `ic_horizon`） |
| **成分股指纹稳定性** | 复用 `origin/dev` PR #337（`239ebaed`）的 `FingerprintColumns`（`[eval_start - 1, eval_end]` 规范列轴） | 导入写入与在途挖掘共享完全相同的 `(fp_config_hash, security_count, sample_days)` 与 CAS 落盘时序 | — |
| **统计与血缘隔离** | `model-stats` 仅聚合 `jobs` 与 `gp_mining_runs` | `origin = 'import'` 且 `job_id = NULL`，即使通过 `recheck_rejected` 覆盖旧拒绝记录也不继承旧 LLM/GP `job_id` | — |

---

## 1. 背景痛点、设计目标与 Non-Goals

### 1.1 背景与痛点

当前 QSuite 在靶场侧仅提供单条 `POST /api/mining-arenas/{target}/factor-evals`（仅写 `factor_evals`，不执行 Gate 1 / Gate 2 准入，也不写入 `mining_arena_factors`），而课题侧 `study seed` / `factor attach` 仅面向 `Study`。新建挖掘靶场（例如从 `1d` 全市场靶场迁至 `5d` 成分股靶场 `000906.SH` / `000852.SH`）时，`mining_arena_factors` 处于冷启动空表状态：

1. **LLM 重复造轮子**：新靶场排斥圈为空，大量算力与 token 消耗在重复发现全局库已有信号的变体上；
2. **Hybrid GP 缺乏存量强种子**：`list_accepted_expr_seeds_in_arena_for_horizon` 严格从同靶场、同 `ic_horizon` 的 `accepted` 因子加载种子，无法复用既有靶场验证过的优质低换手母本。

### 1.2 设计目标

新增**「挖掘靶场批量评测与准入导入」**异步任务能力（后端存储 + 执行引擎 + `TaskManager` 调度 + HTTP API + RBAC + 远程 CLI）：支持按多维条件从全局因子库筛选存量表达式因子，按目标靶场锁定合同复用 `factor_evals` / `factor_fingerprints` 缓存或通过 `qworker` 并发补算，严格通过**防穿越水印防火墙 + Gate 1 质量门禁 + Gate 2 相关性排斥圈去重**后批量写入 `mining_arena_factors(status='accepted', origin='import', job_id=NULL)` 并落盘指纹，使其立即生效于后续 LLM/GP 挖掘的排斥圈与 GP 种子池。

### 1.3 Non-Goals（二期范围）

1. **`gru` 因子批量导入**：一期不支持 `kinds` 含 `"gru"`（需扩展 `EvalGru` 回传 `WireFingerprint`、递增 `PROTOCOL_VERSION` 并接入 `GruEvalTask::Exact`，且需额外定义 GRU 训练窗与目标靶场区间的样本内重叠防火墙）。
2. **Web 控制台导入操作界面**：本期仅同步 `web/src/api/types.ts`、`web/src/components/taskLabels.ts`、`web/src/components/ConsoleUI.tsx` 以保障全局任务中心展示正确且 `check-invariants.py` 全绿；独立交互页归入二期。
3. **自动翻号与替换既有因子**：导入流程固定 `auto_flip_sign = false`（不衍生负号新因子）且 `allow_replace = false`（不覆盖或替换目标靶场既有 `accepted` 因子）。
4. **`crypto` 靶场时序指纹相关性排斥圈**：加密靶场沿用既有 `orchestrator.rs` 的规范哈希去重 + 时序 Gate 1 口径，不引入新的跨时间序列相关性矩阵协议。

---

## 2. 领域模型、核心不变量与架构拓扑

### 2.1 分层架构拓扑

```mermaid
flowchart TB
    Client["CLI (qsuite mining-arena import*) / HTTP Client"] --> Http["HTTP Router (bins/qsuited/src/http/mining_arenas.rs)"]
    Http --> Auth["RBAC Gate (bins/qsuited/src/auth.rs)"]
    Auth --> Mgr["TaskManager (crates/qsuite-jobs/src/manager/arena_imports.rs)"]
    Mgr -->|"dry_run = true (RO + Local DataStore)"| Preview["Sync Dry-Run Preview"]
    Mgr -->|"dry_run = false (Enqueue)"| Store["FactorService (crates/qsuite-factor-service)"]
    Mgr --> Exec["ArenaImportExecutor (crates/qsuite-research/src/arena_import.rs)"]
    Exec -->|"SQLite RO/write_tx"| Store
    Exec -->|"CAS put_blob (Outside write_tx)"| Cas["Blobs CAS"]
    Exec -->|"ClusterComputeBackend (SupplyForecast + core_secs)"| Worker["qworker (PROTOCOL_VERSION = 51)"]
    Worker -->|"PrepareSeedEval / GruEvalTask::Prepare / EvalSeeds / CurateScreen / ExactDedup / EvalCryptoFactor"| Exec
```

- **职责边界**：`qsuited` / `qsuite-jobs` 仅承担鉴权、任务编排、只读预览与生命周期管理；`qsuite-research` 负责批量评测流消费、Gate 1 判定、Gate 2 分片筛选与并发重筛逻辑；`qsuite-factor-service` 独占全部 `mining_arena_*` 表写口；`qworker` 保持纯无状态算力节点定位。

### 2.2 任务与运行状态机

```mermaid
stateDiagram-v2
    [*] --> Queued: "POST /imports (dry_run=false)"
    Queued --> Selecting: "TaskManager claim"
    Selecting --> Evaluating: "Candidates frozen & items initialized"
    Evaluating --> Screening: "Eval cache + EvalSeeds / EvalCryptoFactor done"
    Screening --> Completed: "Gate 1/2 & admissions committed"
    Queued --> Cancelled: "cancel / arena archived"
    Selecting --> Cancelled: "cancel / arena archived"
    Evaluating --> Cancelled: "cancel / arena archived"
    Screening --> Cancelled: "cancel / arena archived"
    Selecting --> Failed: "Non-retryable error"
    Evaluating --> Failed: "Worker/context fatal error"
    Screening --> Failed: "Storage/consistency fatal error"
    Completed --> [*]
    Cancelled --> [*]
    Failed --> [*]
```

- `ArenaImportExecutor` 能力配置：`supports_pause = false`、`supports_resume = false`、`supports_retry = false`（重复导入天然幂等，无需断点暂停/恢复状态机；取消后直接重新提交即可跳过已处理项）。
- 任一活跃状态进入终态（`completed` / `cancelled` / `failed`）时，SQLite 触发器 `trg_tasks_sync_arena_import_active` 自动将 `mining_arena_import_runs.is_active` 置为 `0`，立即释放同靶场并发锁。

### 2.3 六项核心领域不变量（含反例验证）

1. **防穿越水印防火墙（双层硬阻断）**
   $$\text{eligible}(f, A, d_{\max}) \iff f.\text{market} = A.\text{market} \land f.\text{discovery\_end\_date} \neq \text{NULL} \land f.\text{discovery\_end\_date} \le \min(A.\text{end\_date}, d_{\max})$$
   - **参数硬校验**：若请求携带 `max_discovery_end_date` 且满足 `max_discovery_end_date > A.end_date`，立即返回 `400 InvalidInput`。
   - **双层执行**：在候选筛选 / `dry_run` 阶段过滤一次，并在逐因子准入的 `write_tx` 内再次读取 `factors.market` 与 `factors.discovery_end_date` 复核（防止入队到准入之间发生并发修改）。
   - **反例施压**：
     - (a) `2026` 靶场产出的因子试图导入 `2018-2024` 靶场：`discovery_end_date > A.end_date`，拦截并计入 `firewall_blocked_count`，不评测、不入池；
     - (b) 无水印人工因子（`discovery_end_date IS NULL`）：显式拦截并计入 `firewall_blocked_count`；
     - (c) 跨市场因子（如将 `crypto` 因子 ID 显式填入 `cn_a` 靶场的 `factor_ids`）：拦截并计入 `firewall_blocked_count`，绝不送入 A 股评测路径；
     - (d) 水印放宽：防火墙已保证 `existing <= A.end_date`，准入写口仅调用 `tighten_non_null_watermark_in`（`MIN(existing, A.end_date)`），数学上不可能放宽已有水印。

2. **Gate 1 唯一真源与多市场互斥**
   - `cn_a`：构建 `QualityGateConfig { auto_flip_sign: false, ..QualityGateConfig::default() }`，调用 `arena.tighten_quality_gate(&mut gate)`：
     - `ic_horizon = 5` 时自动将 `min_ic_periods` 由 `200` 折算为 `40`；
     - 靶场若配置 `min_rank_ic` / `min_rank_ic_ann_ir` 则替换默认基线；
     - 靶场若配置 `max_two_sided_turnover` / `min_margin_bps` / `min_rank_autocorr_1d` 则单调收紧；
     - 通过 `evaluate_quality_gate(report, universe_avg, &gate)` 执行全部 14 项检查。
   - `crypto`：构建 `TimeSeriesQualityGateConfig { auto_flip_sign: false, ..TimeSeriesQualityGateConfig::default() }`，调用 `evaluate_time_series_quality_gate(ts_report, &ts_gate)`；若请求携带 `max_abs_rank_corr`，**先于锁与冲突检查**直接返回 `400 InvalidInput` 并点名不支持字段。

3. **Gate 2 确定性排序、同批增量排斥与并发代次安全**
   - `cn_a` 候选序：Gate 1 达标集按 `(rank_ic_ann_ir DESC NULLS LAST, factor_id ASC)` 确定性排序。
   - 阈值：默认 `max_abs_rank_corr = 0.55`（可通过请求参数在 `(0.0, 1.0]` 显式覆盖）。
   - 双向排斥：既与目标靶场既有 `accepted` 因子（匹配 `arena.ic_horizon`）比对，也与**本批次先前已准入**的因子增量比对；若候选 `canonical_hash` 与既有或同批已准入因子相同，直接视作绝对相关系数 `1.0` 判为 `too_correlated`。
   - 并发代次校验：进入筛选阶段前记录 `seen_generation = arena.accepted_expr_generation`；每次准入 `write_tx` 内校验靶场仍为 `active` 且当前 `accepted_expr_generation == seen_generation`；若期间被并发 LLM/GP/人工改动推进，立即退出写事务，按增量 ID 集合调用 `RecheckShardProvider` + `ExactDedup` 复筛后重试提交（有界重试且响应取消信号）。
   - `crypto` 候选序：Gate 1 达标集按 `(net_sharpe DESC NULLS LAST, factor_id ASC)` 排序；按 `canonical_hash` 对既有 `accepted` 因子与本批已准入因子执行去重。

4. **成分股指纹上下文稳定性与事务外 CAS I/O**
   - 依赖 `origin/dev` PR #337（`239ebaed`）：`UniverseSpec::Index(_)` 的 `FactorFingerprint` 列轴已规范化为与 `warmup_days` / `decay` 无关的 `[eval_start - 1, eval_end]` 窗口轴（`FingerprintColumns`）。
   - `GruEvalTask::Prepare` 与 `EvalSeeds` 统一经 `eval.data_request(...)`（`sim_context = Some(...)`）加载面板，产出的 `(fp_config_hash, security_count, sample_days)` 与 LLM/GP 挖掘完全一致，杜绝跨 `warmup_days` 覆写触发 `fingerprint context mismatch`。
   - 所有指纹压缩块 `put_blob` 均严格在 `write_tx` **之外**完成，事务内仅执行 `write_raw_fingerprints_in` 元数据登记（符合 `check_write_tx_io_boundary()` 静态守卫）。

5. **靶场互斥、锁定与归档边界**
   - 已归档（`archived`）靶场对 `POST /api/mining-arenas/{target}/imports`（无论 `dry_run = true` 或 `false`）统一返回 `409 Conflict`。
   - 同一靶场最多存在 1 个活跃导入任务，由数据库部分唯一索引 `idx_mining_arena_import_runs_one_active` 强制保证，并发二次提交返回 `409 Conflict`。
   - 创建非 `dry_run` 导入任务即触发 `is_arena_locked_in(arena_id) == true`；`dry_run = true` 不写库、不锁定草稿态靶场。
   - 归档靶场时，`cancel_active_arena_tasks_in` 原子取消该靶场下在途的 `ArenaImport` 任务。

6. **统计零污染与血缘隔离**
   - 导入准入固定写 `mining_arena_factors(origin='import', job_id=NULL)`；拒绝记录固定写 `mining_arena_rejections(origin='import', job_id=NULL, ic_horizon=arena.ic_horizon)`。
   - 若通过 `recheck_rejected = true` 将既有 `status='rejected'` 的行晋升为 `accepted` 且 `excluded.origin = 'import'`，须同步更新 `origin = 'import'` 并清空 `job_id = NULL`，防止导入结果误继承历史 LLM/GP 任务血缘。
   - `GET /api/mining-arenas/{target}/model-stats` 仅聚合 `jobs` 与 `gp_mining_runs`，导入前后返回值逐字段不变；`list_accepted_expr_seeds_in_arena_for_horizon` 查询 `status='accepted' AND kind='expr'`，导入因子立即成为 Hybrid GP 可用种子并进入 LLM Gate 2 排斥圈。

---

## 3. 关键架构取舍（Design Rationale）

1. **为何 `cn_a` Gate 1 复用完整 `QualityGateConfig`（14 项）而非仅校验 `ArenaAdmissionGate`（5 项）？**
   - 若只检靶场显式配置的 5 项列，未配置门槛的存量靶场几乎会放行任意低覆盖、低单调性或年度高度集中的因子，导致排斥圈和 GP 种子池被低质量因子污染。与 LLM/GP 共用同一套 `QualityGateConfig`（仅关闭 `auto_flip_sign`）才能确保「导入因子与靶场自产因子质量等价」。
2. **为何一期仅支持 `kinds = ["expr"]` 并保持 `PROTOCOL_VERSION = 51`？**
   - 当前 `EvalGruRequest::Evaluate` 不回传 `WireFingerprint`，且 `gru` 跨靶场迁移涉及训练窗重叠判定（样本内拟合过拟合风险）。先行落地零协议变更的 `expr` 闭环可覆盖当前 5d 成分股靶场冷启动的核心痛点（含 GP 种子复用），API 保留 `kinds` 数组为二期无痛扩展 `gru` 留口。
3. **为何 `record_rejections = true` 且 `recheck_rejected = false` 为默认值？**
   - 将导入未通过项记入 `mining_arena_rejections(origin='import', ic_horizon=arena.ic_horizon)` 后，一方面重复执行同一批导入时无需再跑 Gate 1/2 即可达到 `skipped_existing = N`、`evaluated = 0` 的严格幂等；另一方面 LLM 挖掘的候选避坑检查可立即跳过这些已证伪的表达式，避免重复浪费 token 与算力。
4. **为何 `cn_a` 准备阶段组合复用 `PrepareSeedEval` + `GruEvalTask::Prepare` 而非新增协议 RPC？**
   - `PrepareSeedEval` 返回精确交易日历与 `resolved_start`（不接受 `ic_horizon` 参数）；`GruEvalTask::Prepare` 接收完整 `EvalConfig`（含 `arena.ic_horizon`）并返回权威 `ContextMeta`（`fp_config_hash`、`expected_dims`、`panel_scope`）、`universe_avg`、`resolved_end`、`data_latest_date` 与 `manifest_id`。组合两者配合 `cross_sectional_eval_config_hash` 可在不改动 `qworker` 线缆协议的前提下获得 100% 精确的 `eval_config_hash` 与指纹上下文。
5. **为何用 `is_active` + 部分唯一索引约束单靶场单活跃导入，而非改热表 `tasks`？**
   - 遵循 [global-factor-mining.md](global-factor-mining.md) 既定约束：不向高频更新的 `tasks` 热表新增 `mining_arena_id` 列，避免写放大与跨库耦合。通过 `mining_arena_import_runs.is_active` 部分唯一索引配合 `tasks` 状态变更触发器，同样能提供数据库级原子互斥。
6. **为何 `dry_run = true` 直接在控制面基于本地 `DataStore` 计算精确缓存命中数？**
   - 预览接口须同步返回、低延迟且零 `qworker` 调度占用。读取本地固定快照日历与 `universe` 即可精确推导 `eval_config_hash` 并查表统计 `factor_evals` 命中数与待评测数，不产生任何任务记录或靶场锁。
7. **为何所有运行列表与逐因子明细接口均强制有界分页（`1..=200`）？**
   - 单次全库导入可能覆盖数千至上万因子；无界返回 `Vec<ImportItem>` 会造成 HTTP 响应膨胀与控制面内存尖峰。通过 `(run_id, outcome, ordinal)` 与 `(run_id, ordinal)` 复合索引支持稳定分页。

---

## 4. SQLite 存储架构与 `factor v41` 迁移 DDL

### 4.1 实体关系图（ER Diagram）

```mermaid
erDiagram
    TASKS ||--o| MINING_ARENA_IMPORT_RUNS : "task_id (PK=FK)"
    MINING_ARENAS ||--o{ MINING_ARENA_IMPORT_RUNS : "mining_arena_id"
    MINING_ARENA_IMPORT_RUNS ||--o{ MINING_ARENA_IMPORT_ITEMS : "run_id"
    MINING_ARENAS ||--o{ MINING_ARENA_FACTORS : "arena_id"
    MINING_ARENAS ||--o{ MINING_ARENA_REJECTIONS : "arena_id"
    FACTORS ||--o{ MINING_ARENA_FACTORS : "factor_id"
    FACTOR_EVALS ||--o{ MINING_ARENA_FACTORS : "eval_id"
    FACTOR_EVALS ||--o{ MINING_ARENA_IMPORT_ITEMS : "eval_id (nullable)"
    FACTORS ||--o{ FACTOR_FINGERPRINTS : "factor_id"

    MINING_ARENA_IMPORT_RUNS {
        int task_id PK "FK tasks.task_id"
        int mining_arena_id FK "mining_arenas.id"
        int ic_horizon "1 | 5"
        int is_active "1 active, 0 terminal (partial UNIQUE)"
        text options_json
        int total_candidates
        int firewall_blocked_count
        int skipped_existing_count
        int eval_cache_hit_count
        int evaluated_count
        int eval_failed_count
        int quality_failed_count
        int corr_rejected_count
        int accepted_count
        text report_json
    }

    MINING_ARENA_IMPORT_ITEMS {
        int run_id PK "FK mining_arena_import_runs.task_id"
        int factor_id PK
        int ordinal
        text outcome "pending | firewall_blocked | skipped_existing | eval_failed | quality_failed | too_correlated | accepted"
        int eval_id FK "nullable"
        int eval_cache_hit "0 | 1"
        real rank_ic_mean
        real rank_ic_ann_ir
        int conflict_factor_id
        real max_abs_corr
        text detail_json
    }
```

### 4.2 迁移脚本 `crates/qsuite-factor-service/src/schema_v41.sql`

*(注：`CURRENT_DB_VERSION = 41`，`FACTOR_MIGRATIONS` 中 `version: 41, name: "mining_arena_batch_eval_import", disable_foreign_keys: true`；迁移结束后由迁移器执行 `PRAGMA foreign_key_check`。)*

```sql
-- Migration v41: mining_arena_batch_eval_import
-- 1. Rebuild mining_arena_factors to add origin='import', preserving v38 job_id, indexes, and triggers.
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_delete;

CREATE TABLE mining_arena_factors_new (
    arena_id    INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gp', 'gru', 'import')),
    job_id      INTEGER,
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (arena_id, factor_id)
);

INSERT INTO mining_arena_factors_new (
    arena_id, factor_id, eval_id, status, status_note, origin, job_id, added_at, updated_at
)
SELECT
    arena_id, factor_id, eval_id, status, status_note, origin, job_id, added_at, updated_at
FROM mining_arena_factors;

DROP TABLE mining_arena_factors;
ALTER TABLE mining_arena_factors_new RENAME TO mining_arena_factors;

CREATE INDEX idx_mining_arena_factors_status ON mining_arena_factors(arena_id, status);
CREATE INDEX idx_mining_arena_factors_factor ON mining_arena_factors(factor_id);
CREATE INDEX IF NOT EXISTS idx_mining_arena_factors_arena_job
    ON mining_arena_factors(arena_id, job_id)
    WHERE job_id IS NOT NULL;

CREATE TRIGGER trg_mining_arena_factors_accepted_expr_insert
AFTER INSERT ON mining_arena_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.arena_id;
END;

CREATE TRIGGER trg_mining_arena_factors_accepted_expr_update
AFTER UPDATE OF status ON mining_arena_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.arena_id;
END;

CREATE TRIGGER trg_mining_arena_factors_accepted_expr_delete
AFTER DELETE ON mining_arena_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = OLD.arena_id;
END;

-- 2. Rebuild mining_arena_rejections to add origin='import', preserving v38 job_id and v39 ic_horizon.
CREATE TABLE mining_arena_rejections_new (
    arena_id     INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    candidate_id INTEGER NOT NULL REFERENCES expr_candidates(id) ON DELETE CASCADE,
    origin       TEXT NOT NULL CHECK (origin IN ('llm', 'gp', 'import')),
    reason       TEXT NOT NULL CHECK (reason IN ('pathological', 'deadwood', 'quality_failed', 'too_correlated')),
    summary_json TEXT NOT NULL DEFAULT '{}',
    job_id       INTEGER,
    created_at   TEXT NOT NULL,
    ic_horizon   INTEGER CHECK (ic_horizon IS NULL OR ic_horizon IN (1, 5)),
    PRIMARY KEY (arena_id, candidate_id)
);

INSERT INTO mining_arena_rejections_new (
    arena_id, candidate_id, origin, reason, summary_json, job_id, created_at, ic_horizon
)
SELECT
    arena_id, candidate_id, origin, reason, summary_json, job_id, created_at, ic_horizon
FROM mining_arena_rejections;

DROP TABLE mining_arena_rejections;
ALTER TABLE mining_arena_rejections_new RENAME TO mining_arena_rejections;

CREATE INDEX idx_mining_arena_rejections_candidate
    ON mining_arena_rejections(candidate_id);
CREATE INDEX IF NOT EXISTS idx_mining_arena_rejections_arena_job
    ON mining_arena_rejections(arena_id, job_id)
    WHERE job_id IS NOT NULL;

-- 3. Batch eval & admission import run header table (1 active run per arena).
CREATE TABLE mining_arena_import_runs (
    task_id                INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    mining_arena_id        INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    ic_horizon             INTEGER NOT NULL CHECK (ic_horizon IN (1, 5)),
    is_active              INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    options_json           TEXT NOT NULL,
    total_candidates       INTEGER NOT NULL DEFAULT 0,
    firewall_blocked_count INTEGER NOT NULL DEFAULT 0,
    skipped_existing_count INTEGER NOT NULL DEFAULT 0,
    eval_cache_hit_count   INTEGER NOT NULL DEFAULT 0,
    evaluated_count        INTEGER NOT NULL DEFAULT 0,
    eval_failed_count      INTEGER NOT NULL DEFAULT 0,
    quality_failed_count   INTEGER NOT NULL DEFAULT 0,
    corr_rejected_count    INTEGER NOT NULL DEFAULT 0,
    accepted_count         INTEGER NOT NULL DEFAULT 0,
    report_json            TEXT,
    created_at             TEXT NOT NULL,
    updated_at             TEXT NOT NULL
);

CREATE INDEX idx_mining_arena_import_runs_arena
    ON mining_arena_import_runs(mining_arena_id, task_id DESC);
CREATE UNIQUE INDEX idx_mining_arena_import_runs_one_active
    ON mining_arena_import_runs(mining_arena_id)
    WHERE is_active = 1;

CREATE TRIGGER trg_tasks_sync_arena_import_active
AFTER UPDATE OF status ON tasks
WHEN NEW.kind = 'arena_import'
 AND NEW.status IN ('completed', 'cancelled', 'failed')
BEGIN
    UPDATE mining_arena_import_runs
       SET is_active = 0, updated_at = NEW.updated_at
     WHERE task_id = NEW.task_id AND is_active = 1;
END;

-- 4. Per-factor import audit items (bounded pagination by ordinal/outcome).
CREATE TABLE mining_arena_import_items (
    run_id             INTEGER NOT NULL REFERENCES mining_arena_import_runs(task_id) ON DELETE CASCADE,
    factor_id          INTEGER NOT NULL,
    ordinal            INTEGER NOT NULL,
    outcome            TEXT NOT NULL CHECK (outcome IN (
                           'pending', 'firewall_blocked', 'skipped_existing',
                           'eval_failed', 'quality_failed', 'too_correlated', 'accepted'
                       )),
    eval_id            INTEGER REFERENCES factor_evals(id) ON DELETE SET NULL,
    eval_cache_hit     INTEGER NOT NULL DEFAULT 0 CHECK (eval_cache_hit IN (0, 1)),
    rank_ic_mean       REAL,
    rank_ic_ann_ir     REAL,
    conflict_factor_id INTEGER,
    max_abs_corr       REAL,
    detail_json        TEXT,
    updated_at         TEXT NOT NULL,
    PRIMARY KEY (run_id, factor_id)
);

CREATE INDEX idx_mining_arena_import_items_outcome
    ON mining_arena_import_items(run_id, outcome, ordinal);
CREATE INDEX idx_mining_arena_import_items_ordinal
    ON mining_arena_import_items(run_id, ordinal);
```

### 4.3 存储体量估算与写口语义变更

- **体量估算**：`mining_arena_import_items` 单行约 150 B；单次导入 `10,000` 个因子约占 `1.5 MB`，`100` 次历史导入仅约 `150 MB`。
- **`upsert_mining_arena_factor_in` 语义调整**（处理 `recheck_rejected = true` 晋升场景）：
  ```sql
  ON CONFLICT(arena_id, factor_id) DO UPDATE SET
      eval_id = excluded.eval_id,
      status = excluded.status,
      status_note = COALESCE(excluded.status_note, mining_arena_factors.status_note),
      origin = CASE
          WHEN excluded.origin = 'import' THEN 'import'
          ELSE mining_arena_factors.origin
      END,
      job_id = CASE
          WHEN excluded.origin = 'import' THEN NULL
          ELSE COALESCE(mining_arena_factors.job_id, excluded.job_id)
      END,
      updated_at = excluded.updated_at
  ```
  *(仍保留既有 `ic_horizon` 匹配 `WHERE` 条件。)*
- **`is_arena_locked_in` 补充**：检测 `has_table(db, "mining_arena_import_runs")?` 时补充 `EXISTS(SELECT 1 FROM mining_arena_import_runs WHERE mining_arena_id=?1)`。
- **`cancel_active_arena_tasks_in` 补充**：归档靶场时原子取消 `mining_arena_import_runs JOIN tasks` 中处于 `queued / running / pausing / paused` 的任务，并将 `is_active` 同步收敛。

---

## 5. 候选筛选语义、执行流水线与算力调度

### 5.1 候选筛选组合规则

1. **范围源组合（`source_arena_ids` / `source_study_id` / `factor_ids`）**：
   - 三者均未提供：扫描全局 `factors` 表中 `market = target_arena.market` 且满足 `kinds` 的全部因子；
   - 提供一个或多个：
     - `source_arena_ids`（支持数字 ID 或靶场名）：取所列源靶场中 `status = 'accepted'` 因子 ID 的**并集**；
     - `source_study_id`（支持数字 ID 或课题名）：取该课题 `study_factors` 中 `status != 'rejected'` 的挂载因子 ID；
     - `factor_ids`：显式全局因子 ID 列表（去重保留稳定序）；
     - 同时指定多个范围源时取**交集（AND）**。
2. **属性过滤**：
   - `kinds`：默认 `["expr"]`；空数组或含非 `"expr"` 值返回 `400 InvalidInput`；
   - `exclude_sources`：按 `FactorSource` 解析，剔除命中来源的因子；
   - `exclude_field_groups`：按 `FieldGroup` 解析，优先读取 `factors.field_groups_json`，为 `NULL` 时回退编译 `expr_toml` 提取 `field_groups`；
   - `max_discovery_end_date`：可选 `YYYY-MM-DD`，须满足 `<= target_arena.end_date`（否则 `400`）；与 `target_arena.end_date` 取 `min` 作为防火墙上界。
3. **防火墙与跳过顺序（确保计数互斥不重算）**：
   - 按 `factor_id ASC` 遍历范围过滤后的候选集合：
     1. 若 `factor.market != target_arena.market` 或 `factor.discovery_end_date IS NULL` 或 `factor.discovery_end_date > cutoff` → 归入 `firewall_blocked`；
     2. 否则若目标靶场同 `ic_horizon` 下已存在 `mining_arena_factors` 记录（`accepted` 始终跳过；`rejected` 在 `recheck_rejected == false` 时跳过），或在 `recheck_rejected == false` 且 `cn_a` 下同 `ic_horizon` 已存在 `mining_arena_rejections` 记录（匹配 `oriented_canonical_hash` 或 `canonical_hash`）→ 归入 `skipped_existing`；
     3. 否则进入待评测/待门控集合（`pending`）。
   - 范围不兼容处理：`cn_a` 中 `all-etf` 靶场仅评测 `universal | etf_only`，股票池靶场仅评测 `universal | stock_only`；解析失败或资产域不兼容者记录为 `eval_failed`（原因写入 `detail_json`），不中断整批任务。

### 5.2 执行流水线（`selecting` → `evaluating` → `screening` → 终态）

1. **Stage `selecting`（冻结候选与初始化明细）**：
   - 解析目标靶场，校验 `status == Active`；
   - 按 5.1 完成候选筛选，按 `ordinal = 0..N-1` 批量写入 `mining_arena_import_items` 与 `mining_arena_import_runs` 初始计数（`total_candidates`、`firewall_blocked_count`、`skipped_existing_count`）；
   - 若待处理集为空，直接将任务收敛为 `completed`（零算力消耗）。
2. **Stage `evaluating`（上下文准备 + 缓存复用 + `qworker` 批量补算）**：
   - **`cn_a`**：
     1. 先调用 `PrepareSeedEval` 获取精确交易日历与 `resolved_start`；
     2. 按目标靶场完整合同（含 `arena.ic_horizon`）构造 `EvalConfig`，调用 `GruEvalTask::Prepare` 获取权威 `ContextMeta`（`fp_config_hash`、`expected_dims`、`panel_scope`）、`universe_avg`、`resolved_end`、`data_latest_date`、`manifest_id`；
     3. 结合 `cross_sectional_eval_config_hash` 计算目标 `eval_config_hash`；批量查 `factor_evals` 与 `factor_fingerprints`（匹配 `(fp_config_hash, security_count, sample_days)`）：
        - 命中 `factor_evals` 且有指纹 → 计入 `eval_cache_hit_count`（`eval_cache_hit = 1`），免调 worker；
        - 未命中 `factor_evals` 或缺失指纹 → 纳入 `EvalSeeds` 批次（`omit_series = true`），通过 `backend.report_supply_spec("arena_import", EvalSeeds, remaining, remaining)` 上报 `SupplyForecast` 并流式接收结果（结束或异常时 `Drop` 清零），`put_blob` 落盘指纹 CAS 后于短 `write_tx` 归档 `factor_evals` 与 `factor_fingerprints`，计入 `evaluated_count`（或缓存命中补指纹时仅更新指纹与 `eval_cache_hit_count`）；
        - 单条表达式编译或评测失败 → 记入 `eval_failed` 与 `detail_json`，继续处理其余候选。
   - **`crypto`**：
     - 复用 `build_crypto_ts_eval(&arena)` 构建 `TimeSeriesEvalConfig`；
     - 查 `factor_evals` 缓存（按 `eval_config_hash` 精确命中 `ts_metrics_json`），未命中部分经 `EvalCryptoFactor` 派发 `qworker` 执行并归档至 `factor_evals`。
3. **Stage `screening`（Gate 1 + Gate 2 + 并发代次复核 + 原子准入）**：
   - **Gate 1 判定**：
     - `cn_a`：对缓存命中者从 `factor_evals` + `detail_json`（`StoredEvalDetail`）重建 `FactorEvalReport`（包含 `rank_ic`、`portfolio`、`constraints`、`quantiles`、`yearly_breakdown`、`research.rank_autocorr_1d`）；对新评测者直接复用内存中的 `FactorEvalReport`。按 **A1** 规则执行 `evaluate_quality_gate(report, universe_avg, &gate)`；未通过者记为 `quality_failed`（若 `record_rejections = true`，通过 `save_rejected_candidate_for_horizon_in` 写入 `origin='import'` 与 `ic_horizon=arena.ic_horizon`）。
     - `crypto`：执行 `evaluate_time_series_quality_gate(ts_report, &ts_gate)`；未通过者记为 `quality_failed`。
   - **确定性排序**：
     - `cn_a`：`(rank_ic_ann_ir DESC NULLS LAST, factor_id ASC)`；
     - `crypto`：`(net_sharpe DESC NULLS LAST, factor_id ASC)`。
   - **Gate 2 去重与准入**：
     - `cn_a`：
       1. 记录 `seen_generation = arena.accepted_expr_generation`；
       2. 对 Gate 1 通过集，通过分片流式 `CurateScreen`（`domain = "arena_import"`, 阈值 `max_abs_rank_corr`）与目标靶场既有 `accepted` 因子（匹配 `arena.ic_horizon`）及同批候选做粗筛，再对嫌疑对与同批已准入因子（经 `canonical_hash` 判重 + `ExactDedup`）做精确 Spearman 核验；
       3. 按确定性序逐条进入短 `write_tx`：
          - 复核靶场 `status == Active`、防火墙 `market` + `discovery_end_date <= cutoff`；
          - 复核 `accepted_expr_generation == seen_generation`；若发生并发漂移，退出事务、拉取增量已准入 ID，经 `RecheckShardProvider` + `ExactDedup` 复筛该候选后再重试（上限 5 次）；
          - 通过者调用 `upsert_mining_arena_factor_in(..., Accepted, None, Import, None)` + `write_raw_fingerprints_in` + `tighten_non_null_watermark_in` 并更新 `mining_arena_import_items.outcome = 'accepted'`、`accepted_count += 1`，递增本地 `seen_generation` 并将该因子加入本批已准入集合供后续候选比对；
          - 冲突者更新 `outcome = 'too_correlated'`（记录 `conflict_factor_id` 与 `max_abs_corr`），若 `record_rejections = true` 写入 `mining_arena_rejections(origin='import', reason='too_correlated')`。
     - `crypto`：按 `canonical_hash` 与靶场既有 `accepted` 及本批已准入因子去重，通过者写入 `mining_arena_factors(origin='import', job_id=NULL)` 并收紧水印。
   - 实时更新 `tasks.progress_done / progress_total`（单位 `"因子"`）并响应取消标志；核秒消耗由 `ClusterComputeBackend` 自动经 `add_task_core_secs_in` 记账。

### 5.3 `TaskManager` 与 `TaskCenter` 集成

- `crates/qsuite-storage/src/tasks/types.rs`：`TaskKind::ArenaImport`（序列化为 `"arena_import"`）。
- `crates/qsuite-jobs/src/cluster/mod.rs`：`WorkloadId::ArenaImport(i64)`。
- `crates/qsuite-jobs/src/manager/tasks.rs`：注册 `ArenaImportExecutor`，`initial_stage(TaskKind::ArenaImport) => ("扫描候选", "因子")`。
- `crates/qsuite-jobs/src/manager.rs`：`TaskActor::can_cancel_task` 允许 `Research` 取消本人提交的 `TaskKind::ArenaImport`（`Admin` 可取消任意）。
- `crates/qsuite-jobs/src/manager/control.rs`：
  - `TASK_FROM` 与 `TASK` 补充 `LEFT JOIN mining_arena_import_runs mai USING(task_id)`，并将 `mai.mining_arena_id` 纳入 `coalesce(j.mining_arena_id, g.mining_arena_id, gpr.mining_arena_id, fe.mining_arena_id, mai.mining_arena_id)`；
  - `kind` 筛选白名单加入 `"arena_import"`；
  - `detail_route`：`format!("/api/mining-arenas/{rid}/imports/{task_id}")`；
  - `ui_route`：`format!("/factor-library/arenas/{rid}")`。

---

## 6. HTTP API、RBAC、CLI 与跨层契约

### 6.1 HTTP 接口定义（`bins/qsuited/src/http/mining_arenas.rs`）

所有请求体使用 `ApiJson<T>` 与 `#[serde(default, deny_unknown_fields)]`，响应错误路径精确返回 `422`；离散枚举与日期格式在入队前完成校验。

| 方法与路径 | 说明 | 状态码 |
| --- | --- | --- |
| `POST /api/mining-arenas/{target}/imports` | 提交批量评测与导入（`dry_run=true` 同步预览；`dry_run=false` 异步入队） | `200`（dry-run）/ `202`（已入队）/ `400` / `403` / `404` / `409` / `422` |
| `GET /api/mining-arenas/{target}/imports?limit=&offset=` | 分页查询靶场历史导入任务列表（`limit` 默认 `50`，范围 `1..=200`） | `200` / `400` / `403` / `404` |
| `GET /api/mining-arenas/{target}/imports/{run_id}?outcome=&items_limit=&items_offset=` | 查询单次导入详情与逐因子明细分页（`items_limit` 默认 `50`，范围 `1..=200`） | `200` / `400` / `403` / `404` |
| `POST /api/mining-arenas/{target}/imports/{run_id}/cancel` | 请求取消在途导入任务并收敛状态 | `200` / `403` / `404` / `409` |

#### 请求体：`POST /api/mining-arenas/{target}/imports`

```json
{
  "source_arena_ids": ["1", "all_stock_1d_2018_2024"],
  "source_study_id": null,
  "factor_ids": null,
  "kinds": ["expr"],
  "exclude_sources": ["manual"],
  "exclude_field_groups": ["ownership", "etf"],
  "max_discovery_end_date": "2024-12-31",
  "recheck_rejected": false,
  "record_rejections": true,
  "max_abs_rank_corr": 0.55,
  "dry_run": false
}
```

#### 响应体（`dry_run = true`，`200 OK`）

```json
{
  "dry_run": true,
  "arena_id": 12,
  "arena_name": "csi500_5d_2018_2024",
  "market": "cn_a",
  "ic_horizon": 5,
  "watermark_cutoff": "2024-12-31",
  "total_candidates": 420,
  "firewall_blocked_count": 35,
  "skipped_existing_count": 120,
  "eval_cache_hit_count": 190,
  "to_evaluate_count": 75
}
```

#### 响应体（`dry_run = false`，`202 Accepted`）

```json
{
  "run_id": 881,
  "task_id": 881,
  "arena_id": 12,
  "ic_horizon": 5,
  "status": "queued",
  "phase": "queued",
  "options": { "...": "..." },
  "total_candidates": 0,
  "firewall_blocked_count": 0,
  "skipped_existing_count": 0,
  "eval_cache_hit_count": 0,
  "evaluated_count": 0,
  "eval_failed_count": 0,
  "quality_failed_count": 0,
  "corr_rejected_count": 0,
  "accepted_count": 0,
  "error_message": null,
  "created_at": "2026-12-28T13:00:00Z",
  "started_at": null,
  "updated_at": "2026-12-28T13:00:00Z",
  "finished_at": null
}
```

### 6.2 RBAC 权限矩阵（`bins/qsuited/src/auth.rs`）

| 路由 | `readonly` | `research` | `admin` |
| --- | :---: | :---: | :---: |
| `GET /api/mining-arenas/{target}/imports` | 允许 | 允许 | 允许 |
| `GET /api/mining-arenas/{target}/imports/{run_id}` | 允许 | 允许 | 允许 |
| `POST /api/mining-arenas/{target}/imports` | 拒绝 (`403`) | 允许 | 允许 |
| `POST /api/mining-arenas/{target}/imports/{run_id}/cancel` | 拒绝 (`403`) | 允许（仅限本人提交的任务） | 允许 |

### 6.3 远程 CLI（`bins/qsuite/src/research.rs` & `bins/qsuite/src/enums.rs`）

离散参数统一使用 `clap::ValueEnum`（`ArenaFactorOriginArg` / `ArenaRejectionOriginArg` 增加 `Import => "import"`，`TaskKindArg` 增加 `ArenaImport => "arena_import"`，新增 `ArenaImportOutcomeArg`）；数值参数使用 `Option<serde_json::Number>` 防止 `NaN`/`inf` 静默丢失；`import` 默认等待终态并提供 `--no-wait`（与 `--wait` 互斥），实时进度与 ETA 输出至 `stderr`，`stdout` 保持纯净 JSON：

```bash
# 干跑预览（不建任务、不写库）
qsuite mining-arena import csi500_5d_2018_2024 \
  --source-arena all_stock_1d_2018_2024 \
  --exclude-sources manual \
  --exclude-groups ownership,etf \
  --max-abs-rank-corr 0.55 \
  --dry-run --json

# 正式异步执行并等待终态
qsuite mining-arena import csi500_5d_2018_2024 \
  --source-arena all_stock_1d_2018_2024 \
  --exclude-sources manual \
  --exclude-groups ownership,etf \
  --max-abs-rank-corr 0.55 \
  --wait --json

# 查询历史运行、详情明细与取消
qsuite mining-arena imports csi500_5d_2018_2024 --limit 20 --json
qsuite mining-arena import-show csi500_5d_2018_2024 881 --outcome accepted --items-limit 50 --json
qsuite mining-arena import-cancel csi500_5d_2018_2024 881 --json

# 按新 origin 检索已导入因子与拒绝记录
qsuite mining-arena factors csi500_5d_2018_2024 --origin import --json
qsuite mining-arena rejections csi500_5d_2018_2024 --origin import --json
```

### 6.4 跨层 Web 契约最小同步清单

- `web/src/api/types.ts`：`TaskKind` 新增 `'arena_import'`；`MiningArenaFactorOrigin` / `ArenaRejectionOrigin` 新增 `'import'`。
- `web/src/components/taskLabels.ts`：`taskKinds` 新增 `arena_import: '靶场导入'`。
- `web/src/components/ConsoleUI.tsx`：共享词典补充 `screening: '准入筛查'`（其余阶段键 `queued / selecting / evaluating / completed / cancelled / failed` 已存在）。

---

## 7. 防退化守卫与验收测试矩阵

### 7.1 静态与编译期防退化守卫（`scripts/check-invariants.py`）

1. 将 `"mining_arena_import_runs"` 与 `"mining_arena_import_items"` 加入 `FACTOR_SERVICE_OWNED_TABLES`，阻止上层 crate 裸写 SQL；
2. 将 `"mining_arena_factors": {"crates/qsuite-factor-service/src/store/mining_arenas.rs"}` 加入 `UNIQUE_TABLE_INSERT_OWNERS`，固化唯一写口；
3. 复用既有 `check_web_api_contract()`、`check_task_vocab()` 与 `check_write_tx_io_boundary()` 分别硬约束 `TaskKind::ArenaImport` 前后端一致性、`"screening"` 阶段译名完备性，以及 `put_blob` 绝不进入 `write_tx`；
4. 所有新增 lint 抑制一律使用带 `reason` 的 `#[expect(..., reason = "...")]`。

### 7.2 独立验收测试矩阵（严禁追加至巨型单文件测试）

| 独立测试文件 | 核心覆盖场景 |
| --- | --- |
| `crates/qsuite-factor-service/tests/arena_import_schema.rs` | `v40 → v41` 增量迁移无损保留行/索引/`job_id`/`ic_horizon`/7 条触发器；`origin='import'` 合法与非法枚举约束；单靶场单活跃部分唯一索引 + 终态触发器清零 `is_active`；`recheck_rejected` 晋升清空旧 `job_id`；`tighten_non_null_watermark_in` 绝不放宽水印；`list_accepted_expr_seeds_in_arena_for_horizon` 正确返回导入因子 |
| `crates/qsuite-research/tests/arena_import_pipeline.rs` | 防火墙 100% 拦截未来水印、无水印人工因子及跨市场因子；Gate 1 覆盖 `cn_a` `1d`/`5d` 周期折算及 `crypto` 时序门禁；Gate 2 覆盖确定性排序、历史排斥与同批增量排斥；`accepted_expr_generation` 并发漂移触发增量重筛；重复导入幂等（`accepted=0, skipped_existing=N, evaluated=0`）；成分股靶场导入 + 在途挖掘并发无 `fingerprint context mismatch`；取消后状态收敛不留脏记录 |
| `bins/qsuited/tests/arena_import_http.rs` | `dry_run=true` 返回 `200` 且零写库/不锁草稿靶场；`dry_run=false` 返回 `202`；归档靶场 `409`；并发第二导入 `409`；`readonly`/`research`/`admin` RBAC 全矩阵（含 `research` 仅可取消本人任务）；导入前后 `GET /api/mining-arenas/{target}/model-stats` 逐字节一致；`GET /api/tasks?mining_arena_id=` 与 `kind=arena_import` 投影校验；`items` 有界分页与 `outcome` 筛选；`crypto` 靶场传 `max_abs_rank_corr` 返回 `400` |
| `bins/qsuite/tests/remote.rs`（或独立 CLI 测试文件） | `mining-arena import/imports/import-show/import-cancel` 与 `--origin import` 参数解析、互斥校验及 HTTP 路由契约 |
