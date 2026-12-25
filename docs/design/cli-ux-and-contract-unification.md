# QSuite CLI 体验改进与规范契约统一设计

## 1. 目标与边界

本方案统一落地 4 项跨 CLI / HTTP API / Web / Store / Eval 的体验与契约升级，**不改动服务端调度器并发模型与排队稳定性机制**，直接按最优解演进（不长期保留冗余旧 API/CLI 分支），同时确保**生产 SQLite 存量数据零丢失**：

| 需求项 | 核心目标 | 关键变更层 |
|---|---|---|
| **改进 1** | 异步长任务统一默认等待 + `--no-wait` + 轮询自动重连 + `stderr` 实时进度/ETA + `tasks wait` 通用挂接 | `bins/qsuite`, `bins/qsuited`, `crates/qsuite-jobs` |
| **改进 2** | `--overrides` 局部深度合并 + 全站严格 422 精确字段路径/拼写建议 + `@path.json` 文件传参 + `combine run --dry-run` | `crates/qsuite-factor-types`, `bins/qsuited`, `bins/qsuite` |
| **改进 3** | ID 语义解耦（`backtest *` 一律按 `run_id`/`group_id`，`task_id` 收归 `tasks *`）+ `FactorEval`/`BacktestMetrics` 全栈单一规范 Schema + `clap::ValueEnum` 强类型 Help | `crates/qsuite-factor-types`, `crates/qsuite-factor-store`, `crates/qsuite-backtest-store`, `bins/qsuited`, `bins/qsuite`, `web/src` |
| **改进 4** | `factors.is_composite` 隔离合成/派生因子（Safe by Default）+ `--exclude-set` 正交二袖筛选 + `10d/20d` 完整研究指标计算与增量回填 | `crates/qsuite-eval`, `crates/qsuite-factor-types`, `crates/qsuite-factor-store`, `crates/qsuite-worker-proto`, `bins/qsuited`, `bins/qsuite`, `web/src` |

---

## 2. 总体分层架构

```mermaid
flowchart TD
    CLI["bins/qsuite (CLI)<br/>ValueEnum Help / @file Loader / Poll+Backoff+Progress(stderr)"]
    WEB["web/src (Web Console)<br/>Canonical FactorEval & BacktestMetrics / sort_by / is_composite"]
    HTTP["bins/qsuited (HTTP API)<br/>Detailed 422 Path+Suggestion / Dry-Run / Group Query / Tasks Logs"]
    JOBS["crates/qsuite-jobs<br/>TaskViewDto detail_route Fix / Unified Task Logs"]
    TYPES["crates/qsuite-factor-types<br/>Partial Default + deny_unknown_fields / Canonical Metrics / 10d+20d ResearchMetrics"]
    STORES["crates/qsuite-factor-store (v27) & qsuite-backtest-store (v11)<br/>is_composite / exclude_set_ids / phase_group_id Index / Legacy JSON Read Alias"]
    EVAL["crates/qsuite-eval + qsuite-worker-proto (v31)<br/>10d Top5/10 & 20d RankIC+Top5/10 Computation"]

    CLI --> HTTP
    WEB --> HTTP
    HTTP --> JOBS
    HTTP --> STORES
    JOBS --> STORES
    STORES --> TYPES
    EVAL --> TYPES
```

---

## 3. 分模块设计

### 3.1 改进 1：长任务等待体验统一（自动重连 + 异步挂接 + 实时进度）

- **默认等待语义**：6 个异步长命令（`combine run` / `gru start` / `factor eval` / `factor corr` / `backtest run` / `factor-set create`）统一改为**默认等待至终态**，传入 `--no-wait` 立即返回 `task_id` 与业务 ID；保留 `--wait` 为显式空操作（与 `--no-wait` 互斥）。
- **异步提交响应契约**：`StudyCombineRunRecord`、`GruMiningRunRecord`、`BacktestTaskRecord`、`StudyFactorSetDetail` 均确保暴露顶层 `task_id: i64`（`FactorEvalJobRecord` 与 `FactorCorrRecord` 既有顶层 `task_id`）。
- **自动重连状态机**（仅对只读 `GET` 轮询重试，`POST` 提交永不重试）：
  - 可重试错误：任意传输异常（断连 / 超时 / IO）或 HTTP `502` / `503` / `504`。
  - 指数退避：$\min(2^k, 30)$ 秒（2s → 4s → 8s → 16s → 30s…），连续失败上限 10 次；任意一次成功立即清零连续失败计数。
  - 超时或超限后退出并返回含 `task_id` 的 `CliError`，提示 `qsuite tasks wait <task_id>` 重新挂接。
- **`stderr` 紧凑进度与 ETA**：
  - 仅写 `stderr`，`stdout` 保持 100% 纯净最终 JSON。
  - 首次等待满 5s 后开始，每 5–10s（或在 `status / stage / wait_reason` 变化时）打印一行：`[task 801] running | 13/21 folds | elapsed 4m12s | ETA ~2m35s`。
  - [滚动建集](rolling-task-eta.md)按服务端 `estimated_remaining_secs` 显示剩余时间。等待资源或缺少完整窗口样本时省略 ETA。
  - 其他任务在 `status == "running"`、`progress_done > 0`、`progress_total > progress_done` 且活跃时长 ≥ 5s 时按进度线性估算 ETA，优先使用服务端 `started_at`。
- **通用挂接与便捷别名**：
  - 新增 `qsuite tasks wait <task_id>`：轮询 `GET /api/tasks/{task_id}`，完成后按 `TaskViewDto.detail_route` 拉取业务终态结果。
  - 修复 `TaskViewDto.detail_route` 对 `TaskKind::FactorEval` 的子类型分流（区分 `factor_corr` / `factor_score_export` / `factor_eval`）。
  - 新增别名：`qsuite combine wait <run_id>`、`qsuite gru wait <run_id>`、`qsuite backtest wait <task_id>`、`qsuite factor-set wait <set_id>`。

> **Design Rationale**：轮询统一走 `GET /api/tasks/{task_id}` 而非各业务独立轮询器，因为 `tasks` 主表已承载全类型任务的 `status / stage / wait_reason / progress_done / progress_total / progress_unit / started_at`，避免进度字段碎片化并让 `factor corr` 自动具备实时进度与 ETA。

### 3.2 改进 2：`--overrides` 局部深度合并 + 精准 422 报错 + 文件传参 + `--dry-run`

- **Partial Deep-Merge 与严格字段校验**：
  - `CombineConfig`、`TrainParams`、`LinearTrainParams`、`CreateStudyCombineRunInput`、`GruTrainConfig`、`FactorSetFilterSpec` 均启用 `default + deny_unknown_fields`。
  - 仅需传想改的嵌套字段，其余字段自动继承 `Default::default()`。
- **全站精准 422 报错**：
  - `bins/qsuited` 引入 `serde_path_to_error`，在 `ApiJson<T>` 中区分 JSON 语法错误（HTTP `400`）与 schema/字段错误（HTTP `422`）。
  - 遇到未知字段时通过 Damerau-Levenshtein 编辑距离生成拼写建议，返回结构化 `{"error": {"code", "field", "suggestion", "message"}}`。
- **`@path.json` 文件传参与 `--dry-run`**：
  - CLI `parse_json_arg` 支持 `@path.json`（上限 1 MiB，`@-` 从 `stdin` 读取）及行内 JSON，复用于 `combine run --overrides`、`factor-set create --spec`、`factor-set preview --filter`。
  - `combine run` 支持 `--overrides-file <PATH>`（与 `--overrides` 互斥）与 `--dry-run`。
  - 服务端新增 `POST /api/studies/{target}/combine-runs/dry-run`，共用完整校验链但不写库、不建任务，返回合并默认值后的 `resolved_config`。

> **Design Rationale**：通过服务端 `/dry-run` 返回 `resolved_config`，保证默认值与校验规则的唯一真源始终在服务端，避免 CLI 与服务端版本漂移。

### 3.3 改进 3：统一 ID 语义 + 单一规范 JSON Schema + 强类型 Help

- **ID 语义彻底解耦**：
  - `qsuite backtest *`（`show / logs / trades / export / report / compare`）一律按 `run_id` 解析（`report` 与 `compare` 同时接受 `group_id`）。
  - 移除 `backtest tasks`、`backtest cancel`、`backtest logs` 的 `task_id` / `--run-id` 参数与 `backtest compare --legacy-array`。
  - 新增 `GET /api/studies/{target}/backtest-groups/{group_id}`、`qsuite backtest report <run_id|group_id>`、`qsuite backtest compare <group_id>`。
  - 新增 `GET /api/tasks/{id}/logs`、`qsuite tasks logs <task_id>`（按 `TaskKind` 路由至 backtest 日志、combine 日志或结构化事件日志）。
- **单一规范 `FactorEval` Schema**：
  - `QuantileSummary` 与 `FactorEvalSummary` 的 `monotonicity_corr` 统一重命名为 `monotonicity`（读取旧 DB `factor_evals.monotonicity_corr` 列与 `detail_json` 时通过 `#[serde(alias = "monotonicity_corr")]` 透明兼容；挖掘门禁配置 `min_monotonicity_corr` 保持不变）。
  - `FactorListItem` / `FactorDetail` / `FactorFullDetail` 的 `segment_evals` 统一更名为 `segment_history`（带 `alias = "segment_evals"`）。
  - `FactorDetail` / `FactorFullDetail` 新增顶层 `eval`（study 模式下指向当前 Segment 评估，global 模式下指向最新评估）；`FactorEvalJobRecord` 同步暴露顶层 `eval`。
- **单一规范 `BacktestMetrics` Schema**：
  - 规范键名：`cagr`（alias `annualized_return`）、`sharpe`（alias `sharpe_ratio`）、`sortino`（alias `sortino_ratio`）、`volatility`（alias `annualized_volatility`）、`max_drawdown`、`calmar`（alias `calmar_ratio`）、`turnover`（alias `annualized_turnover`）、`cost_ratio`（alias `total_cost_ratio`）、`utilization`（alias `avg_utilization`）、`capacity_wan`（由 `holdings_attribution.capacity_wan` 自动透出填充）。
  - `backtest run / show / report / compare / phase_sweep_summary.phases[]` 全链路共用同一个扁平 `metrics` 对象；`YearlyMetrics` 与 Web 端同步更新。
- **强类型参数与 Help**：
  - 新增 `bins/qsuite/src/enums.rs`，全部离散参数使用 `clap::ValueEnum`，分页 `--limit` 统一约束为 `1..=200`（`factor eval-backfill --limit` 保持 `1..=100`）。

> **Design Rationale**：借助 `#[serde(alias = ...)]` 无损读取存量 SQLite `metrics_json` 与 `detail_json`，同时让新写入与 HTTP/Web/CLI 序列化 100% 输出唯一规范键名，兼顾零历史包袱与生产数据零丢失。

### 3.4 改进 4：`factor-set create` 隔离合成因子 + `--exclude-set` + `10d/20d` 指标扩展

- **`is_composite` 元数据与安全默认隔离**：
  - `factors` 表新增 `is_composite INTEGER NOT NULL DEFAULT 0 CHECK (is_composite IN (0, 1))`。
  - 迁移时为所有 `kind IN ('lgbm', 'linear', 'gru')` 与 `factor_parents` 子因子回填 `1`。
  - `combine`（`lgbm` / `linear`）与 `gru` 产出强制置 `true`；`factor create` 新增 `--composite`（存在 `--parent` 时自动置 `true`）。
  - `factor-set create / preview` 默认排除 `is_composite = true` 及 `kind ∈ {lgbm, linear, gru}`；显式传 `--include-composites` 时仅放行 `kind = 'expr' AND is_composite = true` 的复合表达式因子（模型因子二阶堆叠另立专项）。
  - 手工 `--factors` 与 `spec.include_ids` 在未传 `--include-composites` 时遇到 `is_composite = true` 会直接拒绝并列出违规因子 ID。
- **`--exclude-set` 与 `sort_by`**：
  - `FactorSetFilterSpec` 新增 `include_composites: bool`、`exclude_set_ids: Vec<i64>`，并将 `priority` 规范化为 `sort_by`（保留 `alias = "priority"` 兼容存量规格）。
  - CLI `factor-set create` 新增 `--include-composites` 与 `--exclude-set <ID,...>`。
- **`10d / 20d` 研究指标计算与增量回填**：
  - `qsuite-eval/src/research.rs` 将 RankIC 周期扩展至 `[1, 5, 10, 20]`，Top5/Top10 调仓周期扩展至 `[1, 5, 10, 20]`（`drift = h > 1`，保持 `1d` / `5d` 严格 `bit-exact`），新增 15 个指标字段。
  - `FactorSortField`、`FactorSetPriority`、`ResearchFilter` 全量接入 `10d/20d` 排序与阈值键。
  - `factor eval-backfill` 的 `missing_research_after` SQL 升级为同时识别缺失 `top5_ir_10d` 或 `rank_ic_20d` 的存量评估记录。

---

## 4. 数据库迁移与协议版本

- **`qsuite-factor-store` v27**（`CURRENT_DB_VERSION`: `26 → 27`，`schema_v27.sql`）：新增 `factors.is_composite` 列、存量回填及索引 `idx_factors_market_kind_composite`。
- **`qsuite-backtest-store` v11**（`schema_v11.sql`）：新增 `backtest_tasks.phase_group_id` 列、存量回填及部分索引 `idx_backtest_tasks_study_phase_group`。
- **`qsuite-worker-proto`**：`PROTOCOL_VERSION` 从 `30` 递增至 `31`（对齐 `origin/main` 基线，防止与旧版 `qworker` 静默失配）。
