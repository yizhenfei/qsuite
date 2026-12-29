# QSuite 滚动因子集、混合预处理合成、样本外两步续滚与有符号组合调仓底座技术设计

本文档记录 QSuite 在 `main`（`2e32abd`，含 PR #142 与 PR #151 基建）上补齐的四层正交底层能力设计，覆盖需求规格 `QSUITE_MULTIFACTOR_REQUIREMENTS.md` 全部模块与已对齐决策。

- **适用资产域**：全平台通用（A 股股票、ETF、Crypto 现货与永续合约等）
- **关联基线**：[study-workflow.md](study-workflow.md)、[global-factor-mining.md](global-factor-mining.md)、[factor-combine.md](factor-combine.md)、[factor-eval.md](factor-eval.md)、[strategy-sdk-portfolio-infra.md](strategy-sdk-portfolio-infra.md)、[study-holdout-audit.md](study-holdout-audit.md)
- **兼容边界**：不触碰 `factors` 主表 DDL（与 `refactor/factor-library` 完全隔离），不触碰策略插件 C ABI（保持 `ABI_VERSION = 5` 与零浮点守卫不变）。

---

## 1. 架构总览与职责分层

```mermaid
flowchart TB
    subgraph Client["客户端层 (bins/qsuite CLI & Web 只读兼容)"]
        CLI["qsuite study create/update/show\nqsuite factor-set create/show\nqsuite combine run\nqsuite backtest run"]
        Web["web/src/api/types.ts\ncombine.ts / ConsoleUI.tsx"]
    end

    subgraph Control["控制面 (bins/qsuited + crates/qsuite-jobs + crates/qsuite-research)"]
        StudyGate["Study 契约门禁\n• ignore_discovery_watermark\n• holdout_policy (frozen_last_fold | rolling_continuation)"]
        FSOrch["Rolling FactorSet 编排器\n• 步进切片 + H_c+1 结算隔离\n• 水印过滤 + 留存迟滞"]
        HoldoutOrch["SegmentEval 两步续滚编排\n① ExtendFactorSetSlices\n② 因果续训 Combine + 合并归档扩展 CAS Blob"]
        BtMount["Backtest 因子装配\n按 (factor_id, study_id, segment_seq) 读取同源 CAS 包"]
    end

    subgraph Storage["单池 SQLite (factor v30) + CAS Blobs"]
        StudiesDB["studies (+ignore_discovery_watermark, +holdout_policy)"]
        SliceDB["study_factor_set_slices (set_id, slice_seq)\nstudy_factor_set_items (+active_slices, +total_slices)"]
        SegModelDB["factor_combine_segment_models\n(factor_id, study_id, segment_seq) -> model_blob_sha256"]
        CombineSpecDB["factor_combine_specs (extra_factors_json)"]
        CAS["blobs CAS (active_model_blob_hashes_in 统一 GC 保护)"]
    end

    subgraph Compute["无状态算力面 qworker (PROTOCOL_VERSION 37 -> 38)"]
        EvalK["qsuite-eval\n动态年化 + custom_head(h, q)"]
        CombineK["qsuite-combine (Lgbm / Linear)\n按折切片查表 + monotone_by_factor\n+ 逐列因果 TsZscore (恒同折叠)"]
        BtK["qsuite-backtest + qsuite-strategy-sdk\n有符号多空滚动账本 + 轧差合并\n+ 影子归因 + 释放优先三段式调仓"]
    end

    CLI --> StudyGate
    CLI --> FSOrch
    StudyGate --> StudiesDB
    FSOrch --> SliceDB
    FSOrch --> EvalK
    HoldoutOrch --> FSOrch
    HoldoutOrch --> CombineK
    HoldoutOrch --> SegModelDB
    HoldoutOrch --> CAS
    BtMount --> SegModelDB
    BtMount --> CombineSpecDB
    BtMount --> BtK
```

### 关键架构取舍与设计依据（Design Rationale）

1. **为何将 `holdout_policy` 上收至 `studies` 表而非留在 `CombineConfig`？**
   - 样本外评估协议与 `ignore_discovery_watermark` 一样属于课题级实验防火墙契约；置于 `studies` 单点控管可确保同一课题内所有已采纳模型遵循统一验收口径，进入 `holdout_audit` 后随课题契约锁定只读，杜绝模型间事后挑选续滚方式。
2. **为何新增 `factor_combine_segment_models` 存储后置段累计扩展折模型包，而非就地改写 `factor_combine_specs.model_blob_sha256`？**
   - 保证前序研发段（Segment 1）的 `factor_combine_specs`、CAS 模型包与历史评测报告 100% 不可变；
   - 扩展包中将前序段原 `input_factors` 固定于下标 `0..M_prev`，后置段新并集因子追加于 `M_prev..M_new`，并将前序段原 `FoldModelSnapshot`（原封不动）与后置段新训练折串联归档：无论单段样本外 `EvalCombine` / `RunBacktest`，还是跨已解锁历史段回测，均共用同一 CAS Blob 且 Segment 1 逐位无漂移、后置段评测与回测 `bit-exact` 一致。
3. **为何将 `context_factor_ids` 直接替换为 `extra_factor_ids + ts_zscore_factor_ids`？**
   - 将“常驻挂载”与“逐列因果时序标准化”两个正交维度解耦，消除旧中位数标量折叠对行业状态与个股纵向时序的破坏；当某列在评估窗口内每一交易日所有有效证券值 bit-equal 时自动折叠为单序列广播，在全市场宏观场景下既保性能又逐位等价，同时覆盖 `Lgbm` 与 `Linear`。
4. **为何在 `qsuite-strategy-sdk::portfolio` 全程维持零浮点定点数实现？**
   - 延续 [strategy-sdk-portfolio-infra.md](strategy-sdk-portfolio-infra.md) 与 `scripts/check-invariants.py` 约束：死区比例与权重缩放全部用 `i64`/`i128` 定点整数与 `bps` 完成，仅将 `BookAttributionTracker` 的夏普/回撤/相关系数等无量纲统计委托至既有白名单模块 `stats.rs`，零新增浮点豁免，保持 `ABI_VERSION = 5`。

---

## 2. 数据库 Schema 演进（`qsuite-factor-store` Migration `v30`）

```sql
-- Migration v30: multifactor_rolling_pipeline

ALTER TABLE studies
    ADD COLUMN ignore_discovery_watermark INTEGER NOT NULL DEFAULT 0
        CHECK (ignore_discovery_watermark IN (0, 1));

ALTER TABLE studies
    ADD COLUMN holdout_policy TEXT NOT NULL DEFAULT 'frozen_last_fold'
        CHECK (holdout_policy IN ('frozen_last_fold', 'rolling_continuation'));

CREATE TABLE study_factor_set_slices (
    set_id           INTEGER NOT NULL REFERENCES study_factor_sets(id) ON DELETE CASCADE,
    segment_seq      INTEGER NOT NULL,
    slice_seq        INTEGER NOT NULL,
    window_start     TEXT NOT NULL,
    window_end       TEXT NOT NULL,
    effective_date   TEXT NOT NULL,
    eval_config_hash TEXT NOT NULL,
    factor_ids_json  TEXT NOT NULL,
    replaced_count   INTEGER NOT NULL DEFAULT 0,
    jaccard_prev     REAL,
    created_at       TEXT NOT NULL,
    PRIMARY KEY (set_id, slice_seq),
    UNIQUE (set_id, effective_date)
);

CREATE INDEX idx_study_factor_set_slices_seg
    ON study_factor_set_slices(set_id, segment_seq, slice_seq);

ALTER TABLE study_factor_set_items
    ADD COLUMN active_slices INTEGER NOT NULL DEFAULT 0;

ALTER TABLE study_factor_set_items
    ADD COLUMN total_slices INTEGER NOT NULL DEFAULT 0;

ALTER TABLE factor_combine_specs
    RENAME COLUMN context_factors_json TO extra_factors_json;

CREATE TABLE factor_combine_segment_models (
    factor_id           INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    study_id            INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq         INTEGER NOT NULL,
    input_factors_json  TEXT NOT NULL,
    extra_factors_json  TEXT NOT NULL DEFAULT '[]',
    model_blob_sha256   TEXT NOT NULL,
    folds_json          TEXT NOT NULL,
    oos_predicted_cells INTEGER NOT NULL DEFAULT 0,
    created_at          TEXT NOT NULL,
    PRIMARY KEY (factor_id, study_id, segment_seq),
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);

CREATE INDEX idx_factor_combine_seg_models_blob
    ON factor_combine_segment_models(model_blob_sha256);
```

**CAS GC 保护**：`active_model_blob_hashes_in` 将 `"factor_combine_segment_models"` 纳入活跃模型哈希扫描表，确保扩展模型包绝不被 GC 误删。

---

## 3. 四大模块核心规格

### 3.1 模块一：课题水印开关、中性化域覆盖与滚动时间片 `FactorSet`
- `StudyRecord` 新增 `ignore_discovery_watermark: bool`（默认 `false`）与 `holdout_policy: HoldoutCombinePolicy`（默认 `frozen_last_fold`）。进入 `holdout_audit` 或关闭后只读锁定；存在 `factor_combine_segment_models` 记录后 `holdout_policy` 不可修改。
- `ignore_discovery_watermark == true` 时，课题同步与滚动建集跳过课题默认的发现日限制，`firewall_blocked_count == 0`。集合显式设置的水印约束仍生效，数值评测与相关性去重仍严守 `<= t_win_end(s)`。
- `FactorSetFilterSpec` 新增 `neutralize: Option<NeutralizeMode>`、`max_discovery_end_date: Option<TradeDate>`、`sources: Vec<FactorSource>`、`exclude_sources: Vec<FactorSource>` 与 `rolling: Option<FactorSetRollingSpec>`（`step_bars`, `window_bars`, `eval_horizon`, `head_quantile`, `max_replacements`, `auto_import_global`, `watermark_mode: Option<RollingWatermarkMode>`）。
- **水印截断模式与上限（`watermark_mode` + `max_discovery_end_date`）**：
  - `RollingWatermarkMode` 仅提供 `slice_end` 与 `segment_end` 两个枚举值，刻意不暴露 `"ignore"`，确保严格课题（`ignore_discovery_watermark = false`）无法在因子集层绕过课题级防穿越契约；
  - `watermark_mode = segment_end` 在初建段取建集段 `end_date`（开放末段取 `resolved_segment_end`），在 Holdout 续滚段（`segment_seq > build_segment_seq`）自动取 `max(build_segment.end_date, window_end)`，既解除历史切片“归零”问题又阻断后置段内未来水印泄露；
  - `max_discovery_end_date` 与 `watermark_mode` 取 `min(auto_cutoff, max_discovery_end_date)`，且全路径（静态 / 预览 / PIT / 滚动）生效。严格课题下禁止 `max_discovery_end_date > current_segment.end_date`。滚动候选扫描启用截断时排除空水印。
  - 初建和续滚在发布写事务中重读课题和因子发现日，检查本批所有切片成员及并集重算时新增的课题关联。严格课题下，非空发现日不得晚于当前已解锁段的截止日，开放段没有固定段末限制。显式 `max_discovery_end_date` 在两种课题模式下均包含等值、排除空水印。未设置显式上限时，课题段界检查允许空水印。`eval_end` 不参与发现日比较。
- **表达式来源过滤（`sources` / `exclude_sources`）**：仅接受 `expr` 合法来源（`manual | llm | gp`），禁止白名单与黑名单重叠、禁止黑名单清空全部来源，且 `include_ids` 不得与来源或水印截断冲突；全路径（静态 / 预览 / PIT / 滚动）生效。
- **准入状态过滤（`accepted_only` × `auto_import_global`）**：
  - 滚动建集每片候选扫描、相邻切片预取（`prefetch`）与样本外续滚共用唯一入口 `rolling_slice_candidates`；
  - `auto_import_global = false` 且 `accepted_only = true` 时（含指定 `parent_set_id` 派生父集、无父集以及显式 `include_ids`），严格仅纳入当前课题 `study_factors.status = 'accepted'` 的表达式因子（与静态/预览/PIT 全路径 `accepted_only` 一致，父集与 `include_ids` 均不豁免未采纳因子）；
  - `auto_import_global = true` 且 `accepted_only = true` 时，严禁纳入全局 `draft`（无靶场准入记录）、仅在靶场 `rejected`（无任一同市场 `mining_arena_factors.status = 'accepted'` 准入记录）以及已在当前课题 `study_factors` 中标记为 `draft` / `rejected` 或无靶场 `accepted` 的 `evaluated` 因子；仅允许当前课题 `sf.status = 'accepted'`，或未被当前课题标记为 `draft` / `rejected` 且通过全局治理并存在同市场靶场 `mining_arena_factors.status = 'accepted'` 准入记录的因子进入滚动候选与自动导入（确保初建片 1..N 自动导入落库 `evaluated` 后，样本外续滚仍可延续在位成员）；
  - 普通父集与无父集模式在 `accepted_only = false` 时保持原有候选口径，不附加全局全周期 IR 预筛。
  - [靶场快照父集](arena-study-intake.md)要求 `auto_import_global = false`。建集提交时绑定当时的固定集版本，复导只影响之后创建的新集。即使课题关闭默认水印，快照仍检查发现日，默认取窗口末日。`accepted_only = false` 时允许未挂载成员，排除当前课题的草稿和拒绝记录。入选时才自动挂载。续滚、预取和重试使用同一版候选。
- 滚动切片因果边界：`i_win_end = i_eff - (eval_horizon + 1)`，`i_win_start = i_win_end - window_bars + 1`。跨样本段续算沿同一相位步进。
- 滚动建集复用窗口评测结果，按批保存正交筛选进度。初筛条件、相关性分块与输入变化后的恢复规则见[滚动因子集的评测、正交筛选与恢复](rolling-factor-set-performance.md)。
- **在位留存迟滞与风格硬约束（`max_replacements = Some(R)`）**：先锁定非排除的 `include_ids`；阶段 A（`Retain`）中上一期在位因子不受收益/IR 类挑战者高准入门槛限制，仅需满足数据卫生与可交易硬约束（`min_coverage`、`max_tie_ratio`、`min/max_two_sided_turnover`、`min/max_autocorr`）、已配置的风格暴露硬约束（`corr_size` / `corr_liq` / `corr_vol` 的 `min / max / max_abs`，缺失或 `NaN` 一律 fail-closed）、扣费头部净超额 `net_head_excess > 0` 与正交约束，最多优先保护 `goal = cap.saturating_sub(R)`（未设 `max_factors` 时退化为 `|I_prev|.saturating_sub(R)`）个席位；阶段 B（`Fill`）中所有剩余候选（含未获保护名额的在位因子与新挑战者）均须完整通过 `passes_factor_set_scalar_with_ann`（及 `min_positive_year_ratio`）与正交约束，继续回填至 `max_factors`（含自然淘汰腾出的空缺席位，不再以 `added < R` 拦截回填）。

### 3.2 模块二：样本外锁定契约两步因果续滚（含 `GRU` & Migration `v34` / `PROTOCOL_VERSION = 46`）
- 课题 `holdout_policy == RollingContinuation` 推进至后置样本段时，在 `SegmentEval` 中对全部已采纳 `Lgbm` / `Linear` / `Gru` 模型（含绑定因子集的 combo GRU 与 `factor_set_id IS NULL` 的独立 PV GRU）执行：
  1. Linear 与 LightGBM 按模型冻结的规则和历史切片续算。仍有关联且规则和前缀相符时共享该集合已发布的新片，并更新末窗详情。GRU 沿用原集合续算。前序段切片只读。
  2. 基于锁定契约续训该段折模型（`fold_index_offset = prev_folds.len()`）：
     - `Lgbm` / `Linear`：保持前序段 `input_factors` 在 `0..M_prev`、新并集因子追加在 `M_prev..M_new`，串联 `[prev_folds..., new_folds...]` 写 CAS Blob 并登记至 `factor_combine_segment_models`；
     - `Gru`：`GruModelEntry` / `GruModelHeaderEntry` 新增向后兼容可选字段 `active_extra_indices: Option<Vec<u16>>`，`GruFoldSummary` 新增 `slice_seq: Option<usize>`，`RunGruTrain` / `RunGruShard` / `FinalizeGru` 新增 `factor_set_slices` 与 `fold_index_offset`；前序段 `extra_factors` 固定于 `0..M_prev`（当并集扩展时将旧折显式钉死至 `0..M_prev`），串联 `[prev_models..., new_models...]` 写 CAS Blob 并登记至 `factor_gru_segment_models`（`factor` Migration `v34`，同步纳入 `active_model_blob_hashes_in` GC 保护、`FACTOR_SERVICE_OWNED_TABLES` 与 `holdout_policy` 修改锁）；
  3. 用该扩展模型包执行 `EvalCombine` / `EvalGru`；下游回测装配（`mounted_factors`）、`factor export-scores`、`factor eval` 与 `factor corr` 统一通过 `get_factor_source_spec_for_study_segment` 按 `(factor_id, study_id, segment_seq)` 加载（缺失时返回 `409 Conflict`，严禁静默回退至旧段权重）。

#### Linear 与 LightGBM 训练计划

提交事务同时保留名称、检查重复并冻结来源。固定列含直接指定和静态集合。滚动列保存发布片、生效日、筛选规格、父集合与排除集合解析出的成员。主列、额外列和配置沿用任务快照。预检和提交以当前可见的交易日历预排折，入队不写行情绑定。调度器按[行情快照生命周期](market-snapshot-lifecycle.md#首次绑定遇到排他锁)取得快照后，使用绑定日历和冻结来源重排训练、验证和预测日期及有序活跃列，在派发前完成判重和持久化。等待期间若行情切换使两个待绑定计划相同，较早的任务保留名额。集合关联只用于展示和同步发布，删除集合保留任务和模型的计划。后续段随分段模型保存延长后的切片序列。

同一课题按有效折、列角色、生效配置和续滚规则判重。名称、集合编号、片内展示排名、未参与排折的历史切片和无效配置不参与判重。必选列 `include_ids` 取各 ID 首次出现的位置，忽略后续重复项。来源按允许的集合、分组配额按生效的席位数判定。无法产生留任名额的替换上限和未参与筛选、排序或留任的成本参数不改变身份。预检与创建共用校验，预检不保留名额。活动任务或已有本费率评测的同一模型返回 409。首训一致但后续选列规则不同的模型可分别注册，模型内容相同可复用同一 CAS 对象。课题内的计划摘要用 `combine_plan_v1` 标识。新任务注册时将摘要与行情快照编码为 `combine_model_v1` 全局身份，评测关联这个身份。工作节点的 `combo_hash` 用于核算执行请求。费率独立于模型身份，匹配旧费率模型时仅评测已存权重。无法证明旧名对应同一计划时，在派发前提示换名新建。

factor v40 保留旧行和旧哈希。旧任务只有在原集合与必要发布证据完整时才能恢复，空关联无法区分直接固定列与已删除的滚动集合。重试遇缺证返回 409，接管只令该任务失败。旧模型可从已存折判断实际固定列或滚动列，读取、采纳与原段评分不要求续滚规则。需续训的已采纳滚动模型若缺少规则，在解锁下一段前中止。研究员可据原意重建集合或显式指定固定列并另建模型，替换采纳后推进。

额外列按统一特征矩阵定位。与主列重合时标记原列，新列追加在末尾。归档按这个列序保存元数据，以 ID 和表达式哈希关联本次派发时的公式。特征重要性可以单独排序，不转作权重列序。续滚追加主列时，按 ID 调整旧折的活跃列下标。

组合模型的新计算会核验归档 ID、特征元数据和当时的公式。已证实公式或列错配的模型保留只读档案、已有评测、采纳和计量，禁止新采纳。存在错配风险但证据不足时单独标为未核实。两类都在派发或推进样本段前拒绝新计算，不用当前公式修补历史。处理方式见[组合模型核对](../guides/factor-combine.md#核对结果)。

### 3.3 模块三：`Combine` 按片查表、`monotone_by_factor` 与逐列因果 `TsZscore`
- **滚动集初训输入**：第 3.1 节的 `accepted_only` 只决定建集候选范围。Linear 和 LightGBM 初训时，主输入与额外输入的并集须覆盖每个已发布切片引用的全部 ID，且每项均须为当前课题中 `evaluated` 或 `accepted` 的公式。预检和提交按切片顺序核对，缺项在创建任务和冻结输入前返回 `400`，与 `wait` 无关。每个缺项报告首次出现的切片，课题不可见的因子不披露编号。
- **冻结输入**：重试和重启恢复按原任务保存的输入与配置检查切片覆盖和可见性，保留原列序。提交后因子状态变化不追溯改变初训资格。冻结列缺失时重试返回 `409`，恢复执行在发往算力节点前失败。样本外续滚按第 3.2 节扩展模型。
- `CombineConfig` 移除 `context_factor_ids`，新增 `extra_factor_ids`、`ts_zscore_factor_ids`、`monotone_by_factor`（仅 `Lgbm`，与 `lgbm.monotone_constraints` 互斥且滚动集强制用前者）。
- `FoldModelSnapshot` 新增 `active_input_indices: Option<Vec<u16>>`，`FoldSummary` 新增 `slice_seq: Option<usize>`。
- `ResearchFilter`（`research_filters!`）对称支持 `corr_size`、`corr_liq`、`corr_vol` 三组风格暴露过滤（`min_*` / `max_*` / `max_abs_*`），全链路覆盖 `factor list --filter`、静态/PIT `FactorSet` 以及滚动 `FactorSet` 的挑战者筛选与在位留存阶段。
- **逐折选片**。A 股截面合成按行情快照的交易日历和数据水印确定样本段。观测从评测首日向前回看 `max(decay, 1)` 个交易日，末尾两天留给成交与收益计算。`equal_rank` 和 `winsor_zscore` 按切片生效区间与观测区间的交集分折。其他方法按 `retrain_every` 排折，取截至验证起点（无验证窗时取预测起点）已生效的最新切片。首片生效前未命中切片的折跳过。
- **活跃列下限**。Linear 和 LightGBM 初训的预检、提交和执行共用折计划。每个实际使用的切片与 `extra_factor_ids` 按输入列号合并去重后至少需要两列，未命中的切片不参与列数检查。能确定不足时，预检及提交在写入任务前返回 `400`，指出首个失败折与切片（均从 0 编号）。手动重试以原任务冻结列及配置在当前日历上重新排折，不足返回 `409`。重启恢复优先使用检查点绑定的行情快照。无法取得日历时保留执行端校验。
- `window::Features` 逐列因果 `ts_zscore_column`：当整段每一日所有证券位模式恒同时自动折叠为单序列广播后结果逐位一致。

### 3.4 模块四：动态年化扣费指标与 `qsuite-strategy-sdk` 有符号组合调仓底座
- `qsuite-factor-types/src/eval.rs` 提供 `annualization_periods(market, bar_interval)`（`cn_a -> 242.0`，`crypto -> crypto_bars_per_year()`）与 `HeadEvalSpec` / `custom_head_*`。
- `FactorSortField` 新增 `net_top5_excess_5d` 与 `net_top5_excess_10d`。
- `qsuite-strategy-sdk`：`TrancheBook`（别名 `RollingWeightBook`、`ColdStartMode`）支持有符号多空双向权重、`merge_weight_books_bps` 净额轧差合并、`Deadband::RelativeBps`、释放优先三段式调仓支持永续多空与跨零轴先平后开及保证金预算封顶、`BookAttributionTracker` 内存影子归因（统计委托 `stats.rs`，零新增浮点豁免）。

---

## 4. 验收测试矩阵（V1–V6）

| 编号 | 覆盖模块 | 验收标准 |
| :---: | :--- | :--- |
| **V1** | 滚动 `FactorSet` 因果性与水印开关 | 篡改 `> t_win_end(s)` 行情重建切片 `s` 逐位一致；水印开/关及 `watermark_mode`（`slice_end` / `segment_end`）/`max_discovery_end_date`/`sources`/`exclude_sources` 精确拦截与放行（含 `discovery_end_date IS NULL` fail-closed 与 Holdout 续滚 `max(build_segment.end_date, window_end)`）且 `firewall_blocked_count == 0`；`neutralize` 覆写、`max_replacements` 与 `jaccard_prev` 精确。 |
| **V2** | `Combine` 按片查表与验证集零重叠 | 绑定滚动 `FactorSet` 的 `Lgbm` / `Linear`（`valid_window > 0`）每折 `effective_date <= valid_start`，训练 OOS 与推理逐位一致。 |
| **V3** | 样本外两步续滚与推理等价性 | Segment 1 不可变；全局因子按水印增量导入且拦截超期及解锁后无水印公式；`factor_combine_segment_models` 受 GC 保护；后置段 `EvalCombine` 与 `RunBacktest` 信号 `bit-exact`。 |
| **V4** | `monotone_by_factor` 与逐列 `TsZscore` | 轮换切片单调约束对齐；恒同折叠与逐列路径逐位一致；行业/个股分化因果无泄漏；在线/离线 `bit-exact`。 |
| **V5** | 动态年化与存量兼容 | `cn_a` (`242`) 与 `crypto` (`365` / `1h=8760`) 动态年化及自定义 `head_quantile` 精确；`v29 -> v30` 与 v1/v2/v3 CAS 包兼容。 |
| **V6** | SDK 有符号账本、归因与零拒单压测 | A 股满仓换股与 Crypto 永续多空翻仓资金/保证金不足拒单均为 `0`；`20 -> 200` 持仓比例死区自动缩放；轧差与影子归因准确；`ABI_VERSION == 5`。 |
