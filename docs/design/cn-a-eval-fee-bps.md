# A 股截面评测接入 `study.fee_bps` 技术设计文档

## 1. 背景与问题定义

`studies.fee_bps` 与 `factor_evals.fee_bps` 自 Schema v22 引入以来，仅在 `crypto` 时序评测链路（`TimeSeriesEvalConfig` + `qsuite-eval::time_series`）中被读取与扣减。A 股（`cn_a`）截面评测体系存在四处系统性断链：

1. **契约结构缺失**：`EvalConfig`、`EvalSummaryConfig`、`GruMineEvalConfig`、`MineEvalConfig` 与 `PrepareSeedEvalRequest` 均无 `fee_bps` 字段；
2. **模拟引擎未扣费**：`qsuite-eval/src/sim.rs`（主组合与五分组）及 `qsuite-eval/src/research.rs`（`Top5 / Top10 / CustomHead` 与 `ScreenTop5`）均按零成本计算收益、`IR` 与 `Fitness`；
3. **哈希与缓存无费率维度**：`eval_v4`（`eval_config_hash`）未纳入 `fee_bps`，不同费率课题无法在 `factor_evals` / `factor_top5_screens` 中隔离缓存；
4. **落库硬编码为 `0.0`**：`store/eval.rs`（`upsert_eval_report`、`archive_arena_eval`）与 `FactorEvalSummary::from_report` 均硬编码 `fee_bps = 0.0`。

结果是当用户以 `--fee-bps 15` 创建 A 股研究课题时，单因子评测、`study seed`、静态/PIT/滚动因子集（含 `auto_import_global: true` 动态重算）、合成训练/分片合并/续滚评估与 GRU 训练全部落库 `eval.fee_bps = 0.0`，平台原生 `Fitness / Top5 / IR` 仍按零成本口径计算。

---

## 2. 分层架构与全链路数据流

```mermaid
flowchart TD
    S["StudyRecord / MiningArenaRecord (fee_bps: 0..=500)"] --> T1["segment_template (combine.rs)"]
    S --> T2["prepare_seed_eval_with_overrides (research/lib.rs)"]
    S --> T3["GRU / Arena / Mining EvalConfig builders"]
    S --> FS["effective_round_trip_cost_bps(study.fee_bps, spec.round_trip_cost_bps)"]

    T1 --> W1["EvalSingleFactor / RunCombine / FinalizeCombine / EvalCombine / EvalGru"]
    T2 --> W2["PrepareSeedEval (v50) -> EvalSeeds / ScreenTop5"]
    T3 --> W3["RunGruTrain / FinalizeGru / EvalBatch"]

    W1 --> E["qsuite-eval (sim.rs + research.rs + eval_v4_fee)"]
    W2 --> E
    W3 --> E

    E --> R["FactorEvalReport (config.fee_bps, eval_config_hash)"]
    R --> G["Contract Gate (gate.rs + check_holdout_eval_contract)"]
    G --> DB["SQLite: factor_evals(UNIQUE factor_id, eval_config_hash) & factor_top5_screens"]
    FS --> FSEL["FactorSet Preview / Static / PIT / Rolling Screen & Selection"]
    DB --> FSEL
```

---

## 3. 费率规范化、校验与契约类型

### 3.1 统一规范化与校验原语（`qsuite-factor-types::eval`）

- `normalize_fee_bps(fee_bps: f64) -> f64`：将 `-0.0` 规范化为 `+0.0`（其余有限值保持不变）。
- `validate_fee_bps(fee_bps: f64) -> Result<f64, EvalTypeError>`：严格要求 `fee_bps.is_finite() && (0.0..=500.0).contains(&fee_bps)`，拒绝 `NaN`、`±inf`、负值与 `> 500.0`，通过后返回 `normalize_fee_bps(fee_bps)`。

### 3.2 跨层契约扩展

| 结构体 | 所在模块 | 新增字段 | 兼容性 |
|---|---|---|---|
| `EvalConfig` | `qsuite-factor-types/src/eval.rs` | `#[serde(default)] pub fee_bps: f64` | 历史持久化 JSON/TOML 反序列化默认 `0.0` |
| `EvalSummaryConfig` | `qsuite-factor-types/src/eval.rs` | `#[serde(default)] pub fee_bps: f64` | 历史报告反序列化默认 `0.0` |
| `GruMineEvalConfig` | `qsuite-factor-types/src/gru.rs` | `#[serde(default)] pub fee_bps: f64` | 历史 GRU 挖掘配置默认 `0.0` |
| `MineEvalConfig` | `qsuite-mining/src/config.rs` | `#[serde(default)] pub fee_bps: f64` | 历史 LLM 挖掘配置默认 `0.0` |
| `PrepareSeedEvalRequest` | `qsuite-worker-proto/src/protocol.rs` | `#[serde(default)] pub fee_bps: f64` | 伴随 `PROTOCOL_VERSION: 49 -> 50` 升级 |

---

## 4. 截面评测引擎精确扣费公式（`qsuite-eval`）

设单边费率 $r = \text{normalize\_fee\_bps}(\text{fee\_bps}) / 10000$。当 $r = 0$ 时，所有模拟路径**直接短路跳过扣费分支**，确保历史 0 bps 课题 100% `bit-exact`（连浮点舍入位与 `-0.0` 均不发生漂移）。

### 4.1 主组合模拟（`sim.rs:simulate_with_timing`）

第 $t$ 个交易日，令第 $i$ 只证券的实际持仓名义额为 $\text{actual}_{t,i}$，前一日持仓名义额为 $\text{prev}_{t-1,i}$（首日 $\text{prev}_{-1,i} = 0$）。当日双边成交名义额为：

$$T_t = \sum_i |\text{actual}_{t,i} - \text{prev}_{t-1,i}|$$

当日交易成本为：

$$C_t = T_t \cdot r$$

- 首日建仓（$\text{prev}_{-1} = 0$）：若满仓 $\sum_i \text{actual}_{0,i} = B$，则 $T_0 = B$，自然扣除单边建仓费 $B \cdot r$；
- 后续调仓（$t \ge 1$）：全量换仓时买入 $B$、卖出 $B$，$T_t = 2B$，自然扣除双边换仓费 $2B \cdot r$；
- 净收益口径：$\text{raw\_pnl}_t \leftarrow \text{raw\_pnl}_t - C_t$，$\text{excess\_pnl}_t \leftarrow \text{excess\_pnl}_t - C_t$，并以此驱动 `ann_excess_return`、`ann_raw_return`、`ir`、`max_drawdown`、`calmar`、`win_days_ratio`、`margin_bps`、`fitness` 与 `yearly_breakdown`。

### 4.2 五分组模拟（`sim.rs:Quintiles::update`）

对第 $q \in \{0,1,2,3,4\}$ 组，跟踪前一日持仓名义额 $\text{pos}^{(q)}_{t-1,i}$（首日全为 $0$），令权重 $w^{(q)}_{t,i} = \text{pos}^{(q)}_{t,i} / B$，当日双边换手：

$$U^{(q)}_t = \sum_i \left|w^{(q)}_{t,i} - w^{(q)}_{t-1,i}\right| = \frac{1}{B} \sum_i \left|\text{pos}^{(q)}_{t,i} - \text{pos}^{(q)}_{t-1,i}\right|$$

当 $r > 0$ 时，分组当日净超额收益为：

$$R^{(q)}_t = \frac{\text{pnl}^{(q)}_t - \left(\sum_i |\text{pos}^{(q)}_{t,i} - \text{pos}^{(q)}_{t-1,i}|\right) \cdot r}{B} = \frac{\text{pnl}^{(q)}_t}{B} - U^{(q)}_t \cdot r$$

### 4.3 头部组合模拟（`research.rs:Head::rebalance`）

覆盖 `Top5`、`Top10`、`CustomHead` 以及滚动建集 `ScreenTop5` 初筛内核（四者共享同一 `Head::rebalance`）：

- 首期建仓（`self.previous.is_empty()`）：扣除单边建仓成本 $c_0 = 1 \cdot r$；
- 后续调仓：单边换手 $u_t = \operatorname{clamp}(1 - \sum_{i \in S_t} \min(\text{target}, w_{t-1,i}), 0, 1)$，双边换手 $2 u_t$，扣除成本 $c_t = 2 u_t \cdot r$；
- 当期净超额收益：$\Delta R_t = (\bar{R}_{S_t} - R_{\text{bench},t}) - c_t$。由此 `top5_ann_excess`、`top5_ir`、`top10_ann_excess`、`custom_head_ann_excess`、`custom_head_ir` 全部原生为净成本口径，且 `ScreenTop5` 与完整报告保持 bit-exact 一致。

---

## 5. 建集防双重扣费契约（`effective_round_trip_cost_bps`）

在 `qsuite-factor-service` 定义全仓唯一成本解析函数：

```rust
pub fn effective_round_trip_cost_bps(
    study_fee_bps: f64,
    spec_round_trip_cost_bps: Option<f64>,
) -> f64 {
    if normalize_fee_bps(study_fee_bps) > 0.0 {
        spec_round_trip_cost_bps.unwrap_or(0.0)
    } else {
        spec_round_trip_cost_bps.unwrap_or(DEFAULT_ROUND_TRIP_COST_BPS) // 35.0
    }
}
```

### Design Rationale（防双扣取舍依据）

- 当 `study.fee_bps == 0.0` 时，`top5_ann_excess` / `custom_head_ann_excess` 为零费率毛超额收益，维持历史默认 `DEFAULT_ROUND_TRIP_COST_BPS = 35.0` 的后验扣费行为，对存量课题 100% 零行为漂移；
- 当 `study.fee_bps > 0.0` 时，`Head::rebalance` 已在引擎层按往返 `2 * study.fee_bps` 原生扣费，若建集筛选再默认叠加 `35.0 bps` 会导致双重扣费；因此未显式传入 `spec.round_trip_cost_bps` 时默认归零（`0.0`），若研究侧显式传入正值则作为额外增量冲击/滑点压力成本叠加扣减；
- **CLI 使用提示**：在 `study.fee_bps > 0` 的课题上执行 `factor-set create` / `factor-set preview` 时，建议省略 `round_trip_cost_bps`（默认 `0.0` 防双扣），显式传入 `35.0` 会在已扣费净值上继续叠加后验成本。
- 静态预览、静态建集、PIT 建集、滚动 `ScreenTop5` 初筛门禁、滚动挑战者门禁、滚动在位留存门禁及所有排序路径统一调用此函数，杜绝跨路径口径漂移。

---

## 6. 零缓存失效哈希与线协议升级

### 6.1 `eval_config_hash` 条件扩展（`qsuite-eval/src/lib.rs`）

- 当 `normalize_fee_bps(c.fee_bps) == 0.0`：保持原有 `"eval_v4"` 序列化字节 **100% 不变**（历史 `factor_evals` 与 `factor_top5_screens` 缓存零失效）；
- 当 `normalize_fee_bps(c.fee_bps) > 0.0`：使用显式独立标签元组序列化后做 SHA-256：
  ```rust
  ("eval_v4_fee", base, custom_head, periods_per_year, fee_bps.to_bits())
  ```
  显式标签 `"eval_v4_fee"` 与历史 `base` / `(base, ch, ann)` 在 JSON 结构上完全正交，绝无哈希碰撞风险。

### 6.2 刻意不纳入 `fee_bps` 的哈希（Design Rationale）

- `panel_cache_scope`（`panel_v3`）与 `fingerprint_config_hash`（`fp_v2`）：行情面板、股票池、行业中性化与截面信号指纹与交易费率无关，排除 `fee_bps` 可使不同费率课题 100% 共享面板与指纹缓存；
- `combo_hash`：多因子合成模型的训练标签、特征与模型权重不依赖评测费率，排除 `fee_bps` 保持模型身份稳定；而分片断点 `compute_combine_plan_hash` 直接序列化 `eval_template: &EvalConfig`，自然随 `fee_bps` 隔离。

### 6.3 线协议升级（`PROTOCOL_VERSION: 49 -> 50`）与零 SQLite 迁移

- **为什么必须升级 `PROTOCOL_VERSION`**：虽可用 `#[serde(default)]` 保证 SQLite 历史 JSON/TOML 反序列化兼容，但在线 `qsuited ↔ qworker` 若允许 v49 Worker 接入，旧 Worker 会静默忽略 `fee_bps`、按 `0.0` 计算并返回错误净值与哈希。升至 `50` 可通过握手门禁强制旧 Worker 退出升级（`EXIT_UPGRADE_REQUIRED = 75`）。
- **零 SQLite Schema 迁移**：`factor_evals` 已包含 `fee_bps REAL NOT NULL DEFAULT 0.0` 与 `UNIQUE(factor_id, eval_config_hash)`，`factor_top5_screens` 主键为 `(factor_id, eval_config_hash, horizon)`，`study_segment_evals` 主键为 `(study_id, factor_id, segment_seq)` 仅指向 `factor_evals.id`。相同因子在 `0.0` 靶场与 `15.0` 课题中天然以不同 `eval_config_hash` 并存隔离，无需任何 DDL 迁移。

---

## 7. 控制面接线、契约锁定与 Web 展现边界

1. **全量控制面透传**：`segment_template`、`prepare_seed_eval_with_overrides`、`StartGruRun::create_in_study_combine`、`MineInput::bind_contract` 及 Arena 兄弟入口（`submit_arena_factor_eval`、`range_eval_config`、`MineOrchestrator`、`gp::build_eval_config`）全部接入 `study.fee_bps` / `range.fee_bps`。
2. **严格契约锁定**：
   - `cn_a` 的 `factor eval` 继续拒绝请求级 `overrides.fee_bps`（始终严格锁定为 `study.fee_bps` / `arena.fee_bps`）；
   - `qsuite-worker-proto::gate`、`Run::decide`、`check_holdout_eval_contract` 与 `SeedExecution::verify` 均核对返回/持久化 `fee_bps` 与课题契约一致；
   - `upsert_eval_report`、`archive_arena_eval` 与 `FactorEvalSummary::from_report` 改为写入 `report.config.fee_bps`。
3. **Web 前端极简开放**：
   - `NewStudyModal.tsx`：对 `cn_a` 课题同步开放「单边手续费率 (bps)」输入（默认 `0`，校验 `0–500` 有限非负数）；
   - `StudyWorkspaceView.tsx`：对 `cn_a` 课题概览卡片展示 `fee_bps`，草稿态（`detail.is_draft && study.status === 'active'`）支持内联修改保存，退出草稿态后自动锁定只读；
   - `FactorDrawer.tsx`：A 股评测摘要配置区当 `fee_bps > 0` 时展示费率，不增加冗余标签或装饰点缀。
4. **存量非零费率课题升级闭环与三路列表排序同源**：
   - `store/curation.rs`（`SYNC_BASE_FILTER` / `SYNC_FILTER`）判定因子是否已完成当前段同步时，校验 `COALESCE(fe.fee_bps, 0.0) = COALESCE(study.fee_bps, 0.0)`；升级后重跑 `study seed` 自动识别旧 `eval.fee_bps = 0.0` 评测并纳入补评队列，`fee_bps == 0.0` 历史课题零失效。
   - `factor eval-backfill`（`store/eval.rs`、`manager/factor_evals.rs`）对全部 `expr` / `linear` / `lgbm` / `gru` 统一按 `COALESCE(e.fee_bps, 0.0) != normalize_fee_bps(study.fee_bps)` 检出旧费率评测并支持按当前 `study.fee_bps` 分页补评归档（保留旧费率历史行、更新当前段指向），同时严格校验行情水位（`data_latest_date`）与全部非费率配置不变，补评完成后 `missing_before` 归零且幂等。
   - `study holdout-eval` / 留出段状态统计（`store/lgbm/runs.rs`：`pending_lgbm_evaluations` / `pending_gru_evaluations` / `pending_accepted_single_factors` / `enqueue_segment_eval_in`；`store/study.rs`：`holdout_eval_status`）统一按 `COALESCE(fe.fee_bps, 0.0) = normalize_fee_bps(study.fee_bps)` 判定当前段缺失评测，与 `study seed` / `eval-backfill` 保持 100% 同源口径。
   - `combine run`（`qsuite-factor-types/src/combine.rs`：`linear_config_hash_view` / `canonical_dedup_key`；`store/lgbm/runs.rs`、`store/lgbm.rs`）的入队判重与执行期 `combo_hash` 共用同一线性配置归一化函数（消除 `equal_rank` / `winsor_zscore` 携带无效 `train_window` 等参数漏判 `409`）；存量模型仅在 `segment_seq <= current_segment_seq` 已有匹配 `study.fee_bps` 评测时触发 `409 Conflict`；跨费率重跑允许显式沿用该旧模型自身原名并无碰撞复用原模型归档新费率评测，与其他已有因子/模型重名或同费率重复提交仍严格返回 `409 Conflict`。
   - `store/factor_sets.rs`（`load_best_evals`）与 `store/lgbm/runs.rs`（`best_single_factor_benchmark`）查询课题已有 `study_segment_evals` 时强制匹配 `COALESCE(v.fee_bps, 0.0) = normalize_fee_bps(study.fee_bps)`，杜绝补评前把旧零费毛收益误当净收益纳入静态预览/建集或基准比较。
   - 课题、全局、靶场三路因子列表（`store/eval.rs`、`store/mining_arenas.rs`）共用 `net_top5_excess_sql_expr` 排序表达式：按每条评测自身 `COALESCE(e.fee_bps, 0.0)` 动态决定默认后验成本（`> 0.0` 取 `0.0`，`== 0.0` 保留 `35.0 bps`），确保 5 日 / 10 日净超额排序、分页及混合 `0 bps` / `15 bps` 评测列表与 `factor-set` 预览 100% 同口径；`FactorSortField` 与 `FactorSetPriority` 统一以 `net_top5_excess_5d` / `net_top5_excess_10d` 为规范枚举名，并在反序列化层通过 `serde(alias)` 兼容 `net_top5_excess5d` / `net_top5_excess10d`。
