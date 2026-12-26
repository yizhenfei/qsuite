# 因子字段族系固有元数据与 `factor-set` 族系筛选及配额约束技术设计

本文档定义 QSuite 因子主元数据层的规范 `FieldGroup` 持久化与回填机制，以及 `factor-set`（涵盖 `preview`、静态直建、静态/PIT 精确正交与 `rolling` 多切片滚动建集）的字段族系筛选与多归属配额约束设计。

- **关联基线**：[factor-library-refactor.md](factor-library-refactor.md)、[factor-curation.md](factor-curation.md)、[multifactor-rolling-pipeline.md](multifactor-rolling-pipeline.md)、[rolling-factor-set-performance.md](rolling-factor-set-performance.md)、[factor-set-cli-correlation.md](factor-set-cli-correlation.md)
- **兼容性边界**：不改变 `max_discovery_end_date` 发现水印防火墙、`exact_orthogonal` 精确正交去重、或任何历史 `spec_json` 序列化语义；严禁在 `qsuite-factor` / `qsuite-factor-types` 引入 `rusqlite`（守卫 `qworker` 零 SQLite 红线）。

---

## 1. 背景与设计目标

1. **固有静态元数据解耦离线治理**：表达式因子引用了哪些字段族系是纯 AST 可达性分析即可确定的固有属性。此前该信息仅保存在离线 `factor_curations.field_groups` 中，未执行 `curate` 的新挖掘因子（包含大量 2026-12-22 之后接入的 `id_*` 日内高频聚合因子）返回 `"curation": null`，导致研究侧审计与下游筛选无法直接读取。
2. **字段族系筛选与结构化配额**：`factor-set preview` 与 `factor-set create --spec`（含 `rolling` 多切片模式）需原生支持按字段族系白/黑名单过滤与每切片配额约束（在 `max_factors` 内指定各族系整数或比例的 `min`/`max` 上下界），防止单一强势族系（如纯日频量价或纯日内）垄断全部席位。

---

## 2. 分层架构与核心契约

```mermaid
flowchart TB
    subgraph Domain["纯编译代数层 (零 rusqlite)"]
        QF["qsuite-factor\n• pub enum FieldGroup (13 规范变体)\n• FieldGroup::from_builtin_field\n• CheckedFactor.field_groups: Vec<FieldGroup>\n• compile_expr (可达性分析 + 词法遮蔽 + CsIndNeutralize* -> industry)"]
        QFT["qsuite-factor-types\n• 重导出 FieldGroup"]
    end

    subgraph Service["领域服务与存储层 (factor Schema v37)"]
        REG["store/register.rs::insert_factor_row_in\n• expr 落盘 factors.field_groups_json\n• 非 expr 写 NULL"]
        MIG["store/migrate_v37.rs\n• 启动迁移一次性 AST 回填\n• 遗留不可编译公式 warn + 保留 NULL"]
        SPEC["FactorSetFilterSpec + validate\n• include_field_groups / exclude_field_groups\n• field_group_quotas (整数 + 比例换算)\n• QuotaTracker / select_indices_with_quotas"]
    end

    subgraph Orchestration["研究编排层 (crates/qsuite-research)"]
        STATIC["静态 / PIT 精确正交\n• execute_exact_orthogonal + QuotaTracker\n• 波前预过滤 + 波内复核 + Deferred Backfill"]
        ROLL["rolling 多切片\n• 候选加载前置过滤 (省 ScreenTop5/Eval 算力)\n• Selection::select (Retain -> Fill -> Backfill)\n• 切片持久化 quota_shortfalls_json"]
    end

    subgraph Interface["HTTP / CLI / Web"]
        API["GET /api/factors, /factors/:id, /capabilities\nPOST /factors/check, /factor-sets/preview, /factor-sets"]
        CLI["qsuite factor show / list --field-group\nqsuite factor-set preview / create --spec"]
        WEB["web/src/api/types.ts + rollingFactorSet.ts"]
    end

    QF --> QFT --> Service --> Orchestration --> Interface
```

### 2.1 `FieldGroup` 规范枚举

将原 `crates/qsuite-factor/src/typecheck.rs` 私有 `enum Group` 提升为全仓公开 `pub enum FieldGroup`（由 `qsuite-factor` 定义，`qsuite-factor-types` 与 `qsuite-factor-service` 统一重导出）：

| 变体（按确定性排序） | `snake_case` 标识 | 触发来源 |
| --- | --- | --- |
| `Ohlcv` | `ohlcv` | 基础日频行情/状态字段 + `turnover_rate`（维持 `AssetScope::Universal`） |
| `Benchmark` | `benchmark` | `bench_open` / `bench_close` / `bench_amount` |
| `Industry` | `industry` | 算子 `cs_ind_neutralize_{sector,industry,subindustry}` |
| `CapValuation` | `cap_valuation` | `is_st`, `cap`, `circ_cap`, `free_cap`, `turnover_rate_f`, `pe*`, `pb`, `ps*`, `dv_*` |
| `Fundamental` | `fundamental` | `Dataset::FinancialReport`（`fin_*`） |
| `FlowMargin` | `flow_margin` | `Dataset::MarginTrading` + `Dataset::MoneyFlow` |
| `Intraday` | `intraday` | `Dataset::IntradayAgg`（16 个 `id_*` 字段） |
| `Ownership` | `ownership` | `Dataset::SecurityOwnership`（5 个股权属性字段） |
| `Event` | `event` | 7 类事件公告数据集（`evt_*`） |
| `Etf` | `etf` | `etf_share`（`Dataset::FundShare`） |
| `CryptoOrderflow` | `crypto_orderflow` | `taker_buy_*`, `net_taker_vol`, `trade_count` |
| `CryptoPerp` | `crypto_perp` | `mark_close`, `index_close`, `spot_*`, `perp_basis`, `funding_rate` |
| `CryptoSentiment` | `crypto_sentiment` | `open_interest*`, `top_ls_*`, `global_ls_acc_ratio`, `taker_ls_vol_ratio` |

**Design Rationale（为何定义在 `qsuite-factor` 而非 `qsuite-factor-types`）**：
Workspace 依赖方向为 `qsuite-factor-types -> qsuite-factor`（`qsuite-factor` 已直接依赖 `serde`，零 `rusqlite`）。将 `FieldGroup` 定义在 `qsuite-factor` 并由 `qsuite-factor-types` 重导出，既避免 Cargo 循环依赖，又保证 `CheckedFactor::field_groups: Vec<FieldGroup>`、`FieldGroup::from_builtin_field` 与 `/api/capabilities` 共享唯一真源。

---

## 3. SQLite Schema `factor v37` 与回填策略

```sql
-- Migration v37: factor_field_groups_and_quotas
ALTER TABLE factors ADD COLUMN field_groups_json TEXT;
ALTER TABLE study_factor_sets ADD COLUMN quota_shortfalls_json TEXT;
ALTER TABLE study_factor_set_slices ADD COLUMN quota_shortfalls_json TEXT;
```

- **唯一写口落库**：`crates/qsuite-factor-service/src/store/register.rs::insert_factor_row_in` 在 `kind == 'expr'` 时直接写入规范 JSON 数组（如 `["ohlcv","intraday"]`），非 `expr` 因子（`lgbm` / `linear` / `gru`）写入 `NULL`。
- **启动迁移回填（`store/migrate_v37.rs`）**：扫描 `SELECT id, market, expr_toml FROM factors WHERE kind = 'expr' AND field_groups_json IS NULL`，纯内存 `compile_expr` 回填；历史不可编译遗留公式记录 `tracing::warn!` 并保持 `NULL`（不中断迁移）。
- **Design Rationale（为何选用 `ALTER TABLE ADD COLUMN` + 启动同步回填）**：生产 `qsuite.db` 体积主体在 `factor_evals` 与挖掘日志，`factors` 表仅数万行；`ALTER TABLE ADD COLUMN` 为瞬时元数据操作，纯内存编译 5 万条公式耗时 `< 3s`，升级完成即全局可用，零半重构空窗期。
- **向下兼容**：`factor_curations.field_groups` 继续以同源逗号串写入；对外 API 以 `factor.field_groups` 为权威真源。

---

## 4. `FactorSetFilterSpec` 契约、校验与多归属配额求解

### 4.1 规格扩展与校验规则

```rust
pub struct FieldGroupQuota {
    pub min: Option<usize>,
    pub max: Option<usize>,
    pub min_ratio: Option<f64>,
    pub max_ratio: Option<f64>,
}

pub struct FieldGroupQuotaShortfall {
    pub field_group: FieldGroup,
    pub required_min: usize,
    pub actual_count: usize,
}
```

`FactorSetFilterSpec` 新增 `include_field_groups: Vec<FieldGroup>`、`exclude_field_groups: Vec<FieldGroup>`、`field_group_quotas: BTreeMap<FieldGroup, FieldGroupQuota>`（均带 `#[serde(default, skip_serializing_if = "...")]`，同步登记 `FACTOR_SET_SPEC_OWN_FIELDS`）。

校验规则（`store/factor_sets.rs::validate`）：
1. `include_field_groups ∩ exclude_field_groups == ∅`；
2. 每条 `FieldGroupQuota` 至少指定 4 个字段之一；
3. `min_ratio` / `max_ratio` 有限且在 `[0.0, 1.0]`，且任一比例非空时强制要求 `max_factors = Some(cap)`；
4. 有效整数界：
   - $\text{eff\_min}_g = \max(\text{min}_g \lor 0,\ \lceil \text{min\_ratio}_g \cdot \text{cap} \rceil)$
   - $\text{eff\_max}_g = \min(\text{max}_g \lor \infty,\ \lfloor \text{max\_ratio}_g \cdot \text{cap} \rfloor)$
   - 要求 $\text{eff\_min}_g \le \text{eff\_max}_g$ 且单族 $\text{eff\_min}_g \le \text{cap}$；**因多归属重叠计数，显式允许 $\sum_g \text{eff\_min}_g > \text{cap}$**；
5. 若 $g \in \text{exclude\_field\_groups}$ 且 $\text{eff\_min}_g > 0$，拒绝（`400 InvalidInput`）；
6. 显式 `include_ids` 不得违反 `include/exclude_field_groups`，且去重后自身累计计数不得突破任一 $\text{eff\_max}_g$。

### 4.2 筛选语义与多归属席位预留贪心求解

- **前置筛选语义**：
  - `include_field_groups` 采用并集 ANY（$G(c) \cap \text{include} \ne \emptyset$）；
  - `exclude_field_groups` 采用任一命中排除（$G(c) \cap \text{exclude} = \emptyset$），优先级高于 `include`；
  - 在 `preview`、静态直建、静态/PIT 冻结及 `rolling` 候选池加载阶段即刻过滤，直接避免对被排除族系执行 `ScreenTop5` / 完整评测。
- **多归属 `QuotaTracker` 与三阶段求解**：
  - 因子 $c$ 入选时，对其每个可达族系 $g \in G(c)$ 执行 $\text{counts}[g] \mathrel{+}= 1$；
  - `can_admit_upper(c)`：未满 `cap` 且 $\forall g \in G(c),\ \text{counts}[g] < \text{eff\_max}_g$；
  - `total_deficit()`：$\sum_g \max(0,\ \text{eff\_min}_g - \text{counts}[g])$；
  - `is_min_reserved_mode()`：存在 `cap` 且 $\text{cap} - |S| \le \text{total\_deficit}()$；
  - `helps_deficit(c)`：$\exists g \in G(c),\ \text{counts}[g] < \text{eff\_min}_g$；
  - **执行流程（`Retain` -> `Fill` -> `Backfill`）**：
    1. 波前预过滤与波内实时复核均先检查 `can_admit_upper(c)`；若处于 `is_min_reserved_mode()` 且 `!helps_deficit(c)`，在 `Fill` 阶段将该候选下标记入 `backfill_candidates`（静态正交记入 `deferred_indices`）并跳过相关性计算；
    2. `Fill` 结束若仍 $|S| < \text{cap}$ 且存在被延迟候选，进入 `BestEffortBackfill`（`RollingPhase::Backfill`）：按原排名对延迟候选执行分波正交（仅校验 `can_admit_upper(c)`）补满至 `cap`；
    3. 最终计算 `tracker.shortfalls()` 落盘至 `quota_shortfalls_json`，绝不因单切片缺口中断整批滚动建集。
  - **Design Rationale（为何选席位预留而非先保底再补齐）**：席位预留确保自由名额充足时严格按 `sort_by` 排名入选，仅在逼近保底缺口时锁定空位，防止弱势族系低分因子提前抢占并在 `exact_orthogonal` 阶段把高分主力因子正交折叠掉；同时 `QuotaTracker` 状态完全由 `selected` 确定性重建，与 `task_checkpoints` 断点续算零状态漂移。

---

## 5. API / CLI / Web 接口变更与验收矩阵

- `FactorRecord` 新增 `field_groups: Vec<FieldGroup>`（`GET /api/factors/:id`、`GET /api/factors`、`qsuite factor show/list` 直接透出）。
- `GET /api/factors` 与 `qsuite factor list` 新增 `--field-group <group>` 筛选。
- `POST /api/factors/check` 返回 `field_groups`；`GET /api/capabilities` 的 `Field` 补充 `field_group`。
- `FactorSetItemSummary` 补充 `field_groups`；`FactorSetPreview` 补充 `field_group_counts`；`StudyFactorSetDetail` 与 `FactorSetSliceRecord` 补充 `field_group_counts` 与 `quota_shortfalls`。
- Web：`web/src/api/types.ts` 与 `web/src/components/rollingFactorSet.ts` 同步更新类型定义与中文标签渲染。

| 编号 | 验收维度 | 核心断言 |
| :---: | --- | --- |
| **V1** | 13 族静态解析 | 全部 13 族、3 个 `CsIndNeutralize*`、死代码排除、历史局部变量遮蔽 `id_vol` 均精确判定 |
| **V2** | `v35 -> v36 -> v37` 迁移回填 | 存量 `expr` 精确回填 `field_groups_json`，非 `expr` 与遗留不可编译公式无损保持 `NULL` |
| **V3** | Spec 校验与兼容 | 重叠过滤、空配额、缺 `max_factors` 比例、`eff_min > eff_max`、`exclude` 与 `min` 冲突、`include_ids` 越界均 `400`；多归属允许 `Σ eff_min > cap`；历史 `spec_json` 无损反序列化且序列化无回归 |
| **V4** | 多归属配额与正交协同 | 静态直建、静态/PIT 精确正交、`rolling` 均精确执行席位预留、Best-Effort 回填、`quota_shortfalls` 落盘，且 `rolling` 断点恢复逐位一致 |
| **V5** | HTTP / CLI 端到端 | 未 `curate` 因子 `factor show` 见 `field_groups`；`factor list --field-group` 过滤精确；`factor-set preview/create --spec` 完整通过 PM 验收样例 |
