# 组合层可调强度波动率风格正交化（`CombineConfig.post_neutralize`）技术设计

本文档定义 QSuite 因子组合模块（`qsuite-combine`）中面向 A 股横截面组合信号的严格因果、可调强度风格后正交化能力（首期支持 `style = "vol"`），涵盖架构选型依据、配置契约、双汇合点统一架构、严格 PIT 因果数学规范、数据与预热契约、缓存/协议/`rolling_continuation` 兼容性及 `GET /api/capabilities` 能力透出。

关联基线：[LightGBM 因子组合设计](factor-combine.md)、[多头排序与多种子集成](combine-ranking-ensemble.md)、[正则化线性因子组合设计](linear-combine.md)、[滚动因子集与样本外两步续滚](multifactor-rolling-pipeline.md)、[评测与挖掘层市值正交中性化](size-neutralization.md)、[因子多周期 IC 与风格暴露](factor-horizon-exposure.md)。

---

## 1. 背景痛点与架构选型依据（Design Rationale）

### 1.1 背景痛点（Study 22 实证）

在 `neutralize = sector_size` 的研究课题中，即使单因子筛选阶段将波动率暴露限制在 `|corr_vol| <= 0.40`，当数十个同向轻度低波因子进入多因子组合后，横截面聚合会显著放大共同低波风格拥挤（5 种主流组合模型 `equal_rank` / `ic_ir_linear` / `ridge` / `huber` / `lgbm` 的合成信号 `corr_vol` 均放大至 `-0.465 ~ -0.487`），目标需在保留合理低波 Alpha 的前提下将组合 `|corr_vol|` 温和稳控至 `<= 0.25`。

### 1.2 为何选择组合层 `post_neutralize`，而非课题层 `NeutralizeMode::SectorSizeVol`？

| 维度 | 路径一（选定）：组合层 `CombineConfig.post_neutralize` | 路径二（放弃）：课题层 `NeutralizeMode::SectorSizeVol` |
| --- | --- | --- |
| **业务语义闭环** | 直接作用于组合输出的 `obs.signal`，按 `strength` 扣除经 MAD 缩尾标准化后的受控线性波动率拟合分量（使受控偏回归斜率线性收缩至 `1 - strength`），并统一作用于 `qsuite-eval` 报告诊断、模拟与 `qsuite-backtest` 策略信号；逐日 Spearman `corr_vol` 及其有符号均值受行业/市值共线性与秩变换影响，需按目标研究窗口实测确认。 | `report.research.corr_vol` 定义在原始未中性化 `obs.signal` 上（[size-neutralization.md](size-neutralization.md#37-原始风格诊断保留)），且 `qsuite-backtest` 不执行 `NeutralizeMode`；无法直接作用于原始输出信号或保护回测持仓。 |
| **可控强度与窗口** | 支持连续收缩强度 $\lambda \in (0, 1]$ 与窗口 `lookback_days ∈ 5..=250`，温和控拥挤而不强行归零。 | 枚举写死 $\lambda = 1.0$ 硬剥离与固定窗口，容易过度扼杀低波 Alpha。 |
| **数据库与缓存影响** | **零 SQLite 迁移**（复用 `combine_config_json`）、**零 `eval_v4` / `fp_v2` / `panel_v3` 缓存失效**，既有 `sector_size` 课题、因子库与指纹 100% 复用。 | 须触发 `factor` Schema 迁移重建 `mining_arenas` 表与 7 个触发器；全库评测与排斥圈指纹失效；已有课题不可原地切换。 |
| **模型覆盖与兼容性** | 100% 覆盖全部 6 种组合模型（`equal_rank` / `winsor_zscore` / `ic_ir_linear` / `ridge` / `huber` / `lgbm`）；`post_neutralize: None` 时历史配置、序列化与 `combo_hash` 逐字节不变。 | 仅影响评测模拟器，且须改动 `EvalConfig`、`MineEvalConfig`、`GruTrainConfig`、靶场与前端大量表单。 |

### 1.3 为何在 `controls` 默认引入 `sector_size` 协变量正交？

在 A 股横截面中，个股已实现波动率 $v$ 与行业、流通市值高度相关（$P_S v \neq 0$，典型 $R^2 \approx 25\%\text{–}45\%$）：
- 若直接做裸单变量残差 $s' = s - \lambda \hat{\beta}_v (v - \bar{v})$，当信号呈低波偏向（$\hat{\beta}_v < 0$）时，会向原始信号反向注入 $-\lambda \hat{\beta}_v (P_S \tilde{v})$ 的**小盘与高波行业暴露**，不仅污染 `qsuite-backtest` 原始信号与 `corr_size`，也会导致进入 `qsuite-eval(sector_size)` 后的斜率与行业/市值内部真实波动率斜率失配；
- 默认 `controls = "sector_size"` 先按与 `qsuite-eval::neutralize` 同口径的 Frisch-Waugh 两步 OLS 将对数波动率投影至行业+市值正交补空间 $v_\perp = M_S x$，再执行 $s' = s - \lambda \hat{\beta}_{v \mid S} v_\perp$：
  - 代数满足 $P_S s' = P_S s$，**零反向注入行业与市值暴露**；
  - 在 `qsuite-eval(sector_size)` 中满足 $M_S s' = M_S s - \lambda \hat{\beta}_{v \mid S} v_\perp$，与课题中性化口径严格自洽；
- 同时保留 `controls = "none"` 选项（纯市场去均值 $v_\perp = x - \bar{x}$），供需要无条件扣除全市场对数波动率线性分量（含行业间波动率差异）或无行业/市值场景显式选用。

---

## 2. 双汇合点统一架构

沿用 `signal_ema_halflife` 的全链路透传范式，在 `qsuite-combine` 中将后正交化抽象为单一确定性纯内核 `PostNeutralizer::apply_day`（`crates/qsuite-combine/src/post_neutralize.rs`），仅在两个汇合点调用：

```mermaid
flowchart TB
    subgraph Train["训练与 OOS 评估 (crates/qsuite-combine/src/engine.rs)"]
        Folds["execute_fold_job\n(Linear 4类方法 / LightGBM 单或多种子)\n-> fuse_day_members -> fused_row"]
        Single["单机路径: run_folds_inner -> commit_fold\npost_neutralize_day -> SignalEma::step_day"]
        Shard["分片路径: run_combine_shard (apply_ema=false)\n-> finalize_combine_shards_with_extra\npost_neutralize_day -> SignalEma::step_day"]
        Eval["ctx.evaluate_signal_matrix(&oos_signal, ...)"]
        Folds --> Single --> Eval
        Folds --> Shard --> Eval
    end

    subgraph Infer["统一推理汇合点: predict_on_view_with_progress"]
        Pred["select_fold_index -> Linear/LGBM 推理 -> fuse_day_members\n-> post_neutralize_day -> SignalEma::step_day"]
    end

    subgraph Downstream["全部下游消费者 (100% 共享统一推理)"]
        D1["EvalCombine (Holdout frozen_last_fold / rolling_continuation / factor eval)"]
        D2["RunBacktest (kernel/backtest/model.rs -> DailyFactorTable -> ctx.factors)"]
        D3["ExportScores (kernel/score_export.rs)"]
        D4["FactorCorr (kernel/gru.rs)"]
        D5["predict_combo_signals* & evaluate_archived_lgbm_factor"]
    end

    Pred --> D1 & D2 & D3 & D4 & D5
```

### 执行顺序设计依据

固定为 **`fuse_day_members` → `post_neutralize_day` → `SignalEma::step_day`**：
1. 先逐日剔除横截面波动率拥挤，再经 `SignalEma` 跨日平滑，可抑制每日截面斜率 $\hat{\beta}_t$ 估计噪声引发的无谓换手；
2. 当同时开启 `signal_ema_halflife` 时，EMA 预热起点回溯至 `earliest_model`，推理与评估侧通过 `combine_inference_warmup_for_projection` 尽力预取 `L` 日前导行情（若可用历史不足 `L` 日则首日跳过后正交、待累计满 `L` 日后自然生效），训练 OOS 与离线重放执行同一套判定，保持 100% `bit-exact`。

---

## 3. 配置契约、校验与全链路透传

### 3.1 `qsuite-factor-types::combine` 核心结构体

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostNeutralizeStyle {
    Vol,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostNeutralizeControls {
    #[default]
    SectorSize,
    None,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostNeutralizeConfig {
    pub style: PostNeutralizeStyle,
    #[serde(default = "default_post_neutralize_lookback_days")]
    pub lookback_days: usize, // 默认 20，范围 5..=250
    pub strength: f64,        // 有限且严格位于 (0.0, 1.0]
    #[serde(default)]
    pub controls: PostNeutralizeControls, // 默认 sector_size
}
```

- `CombineConfig` 新增 `#[serde(default, skip_serializing_if = "Option::is_none")] pub post_neutralize: Option<PostNeutralizeConfig>`；
- 同步更新 `COMBINE_CONFIG_FIELDS`（`qsuite-factor-types`）与 `COMBINE_CONFIG_KEYS`（`bins/qsuite/src/research.rs`），支持 `--overrides '{"post_neutralize": {...}}'` 平铺与 `combine_config.post_neutralize` 嵌套两种写法；
- 校验规则：
  - `lookback_days ∈ 5..=250`；
  - `strength.is_finite() && strength > 0.0 && strength <= 1.0`；
  - 市场门禁：`crypto` 市场及 `ts_zscore` / `vol_scaled_return` 时序组合明确拒绝 `post_neutralize`（返回 `400 InvalidInput`）。

### 3.2 透传、协议版本与缓存契约

- **全链路透传**：`CombineConfig::projection()` → `Projection` → `FactorSourceSpec::Combine` → `WireFactorSource::Combine` / `EvalCombineRequest` → `pack_wire_factor_source` → `eval_combine` / `ModelContext::resolve` / `ExportScores` / `FactorCorr`；
- **Worker 协议版本**：`PROTOCOL_VERSION` 由 `48` 递增至 `49`，防止旧版 `qworker` 静默忽略后正交配置；
- **`BacktestSignalCache`**：`CombineSource::digest()` 升级域标签 `"combine:v10"` → `"combine:v11"` 并以确定性字节序列化 `post_neutralize`（`style`、`lookback_days`、`controls`、`strength.to_bits()`）；因逐日横截面后正交具有**起点不变性**，不将 `SignalReuse` 降级为 `Exact`；
- **`combo_hash` 零破坏**：`post_neutralize == None` 时 `linear_config_hash_view`、`combine_v3`、`combine_v5_rolling` 序列化字节与历史版本 100% 逐字节一致；`Some(...)` 时稳定纳入哈希；
- **`rolling_continuation` 兼容**：`ensure_segment_continuation_model` 原样传递 `spec.combine_config` 续训后置段并串联归档 `factor_combine_segment_models`，不修改 `FoldModelSnapshot` 与 `ModelBundle` v1/v2/v3，Segment 1 资产保持 100% 不可变。

---

## 4. 严格 PIT 因果数学规范（`crates/qsuite-combine/src/post_neutralize.rs`）

对于任意观察日绝对行号 `abs_row`（对应持仓日 $T$ 的前一日 $T - 1$ 收盘）与当日组合有效输出 `fused_row`：

1. **已实现波动率（严格 `<= abs_row`，零前视）**：
   - 需满足 `abs_row >= L`（其中 $L = \text{lookback\_days}$）；若不足直接跳过。
   - 取后复权收盘价 `BuiltinField::AdjClose` 在 `[abs_row - L ..= abs_row]` 的连续 $L$ 个简单日收益率：
     $$r_{d, i} = \frac{\text{AdjClose}_{d, i}}{\text{AdjClose}_{d-1, i}} - 1, \qquad d \in [\text{abs\_row} - L + 1,\; \text{abs\_row}]$$
     若窗口内任一日 `AdjClose <= 0` 或非有限值，则股票 $i$ 当日波动率视为缺失（不补零、不缩窗），不进入拟合子集 $I_{\text{valid}}$。
   - 使用 Welford 在线算法求无偏样本标准差 $\sigma_i = \sqrt{M_2 / (L - 1)}$；仅保留 `sigma_i.is_finite() && sigma_i > 1e-12` 且 `fused_row[i].is_finite()` 的股票；
   - 当 `controls == SectorSize` 时，拟合子集 $I_{\text{valid}}$ 额外要求行业归属有效（`panel.sector_group[abs_row, i] != MISSING_GROUP`）且流通市值 `circ_cap[abs_row, i]` 有限且 `> 0.0`（缺失行业或市值的股票不进入拟合子集，保持其原始信号不变、不被置 `NaN` 截断）；
   - 若 $|I_{\text{valid}}| < 30$，当日安全跳过不修改 `fused_row`（绝不将缺失波动率或市值的股票置 `NaN` 截断）。
2. **对数波动率变换、MAD 缩尾与标准化**：
   - 取 $x_i = \ln(\sigma_i)$（$i \in I_{\text{valid}}$），执行 MAD($k=5$) 双边缩尾（$\text{MAD} \le 10^{-12}$ 时回退 1%/99% 线性分位数缩尾；若退化为常数则跳过当日），再经 `standardize_moments` / `apply_standardize` 标准化为 $z^{\text{vol}}_i$（标准差 $\le 10^{-12}$ 时跳过当日）。
3. **控制变量正交化（构造 $v_\perp$）**：
   - `controls == None`：全市场去均值 $v_{\perp, i} = z^{\text{vol}}_i - \bar{z}^{\text{vol}}$；
   - `controls == SectorSize`：对齐 `crates/qsuite-eval/src/neutralize.rs`：
     - 小行业合桶（`MIN_GROUP_SIZE = 3`，不足 3 股归入 `MISSING_GROUP` 杂项桶；若杂项桶仍 `< 3` 退化全市场单截距）；
     - 计算对数流通市值 $c_i = \ln(1 + \text{circ\_cap}_i)$ 的标准化值 $z^{\text{cap}}_i$；
     - 在最终分组上分别对 $z^{\text{vol}}_i$ 与 $z^{\text{cap}}_i$ 做组内去均值得到 $\tilde{z}^{\text{vol}}_i, \tilde{z}^{\text{cap}}_i$；
     - 若 $\sum (\tilde{z}^{\text{cap}}_i)^2 > 10^{-12}$，扣除共同市值斜率得 $v_{\perp, i} = \tilde{z}^{\text{vol}}_i - \frac{\sum \tilde{z}^{\text{cap}} \tilde{z}^{\text{vol}}}{\sum (\tilde{z}^{\text{cap}})^2} \tilde{z}^{\text{cap}}_i$，否则保留 $\tilde{z}^{\text{vol}}_i$。
4. **稳健斜率估计与部分残差更新**：
   - 检查 $\|v_\perp\|^2 = \sum_{i \in I_{\text{valid}}} v_{\perp, i}^2 > 10^{-12}$，否则安全跳过；
   - 对拟合子集上的信号 $\{s_i\}_{i \in I_{\text{valid}}}$ 执行 MAD($k=5$) 缩尾（1%/99% 回退）得到 $s^{\text{win}}_i$，估计稳健斜率：
     $$\hat{\beta} = \frac{\sum_{i \in I_{\text{valid}}} s^{\text{win}}_i \cdot v_{\perp, i}}{\sum_{i \in I_{\text{valid}}} v_{\perp, i}^2}$$
   - 仅对 $i \in I_{\text{valid}}$ 更新信号，其余有限股票保持原值不动：
     $$s'_i = s_i - \lambda \cdot \hat{\beta} \cdot v_{\perp, i}, \qquad \lambda = \text{strength} \in (0, 1]$$
   - **口径说明**：本变换按 `strength` 扣除经 MAD 缩尾标准化后的受控线性波动率拟合分量（使受控偏回归斜率线性收缩至 `1 - strength`）；逐日 Spearman `corr_vol` 及其有符号均值受行业/市值共线性与秩变换影响，不保证同步或单调下降，不同 `controls` 与因子池下达成目标 `|corr_vol|` 对应的推荐 `strength` 需按目标研究窗口实测确认。

---

## 5. 数据加载、预热窗口与 `GET /api/capabilities`

1. **字段与预热补齐**：
   - `combine_fields_for_projection`（及 `combine_fields_with_extra`）：启用 `post_neutralize` 时自动加入 `BuiltinField::AdjClose`，当 `controls == SectorSize` 时同步加入 `BuiltinField::CircCap`（`panel.sector_group` 属 `PartitionBase` 始终常驻）；
   - **硬准入与尽力预取解耦**：训练/预调度/分片/汇总统一以 `required_history = factor_warmup + history_days` 作为硬历史准入门槛，以 `load_warmup = max(required_history, lookback_days)` 向 `DataEngine` 尽力预取前导行情；当可用历史介于 `[required_history, load_warmup)` 时不拒绝任务，前导不足 `L` 日的早期 OOS 日按第 4 节规则优雅跳过后正交、累计满 `L` 日后自然生效；推理与评估侧通过 `combine_inference_warmup_for_projection` / `LgbmFactorSpec::warmup_days` 取 `max(existing_warmup, lookback_days)` 尽力预取。
2. **`GET /api/capabilities` 透出 `"combine"` 能力段**：
   - 在 `crates/qsuite-research/src/capabilities.rs` 新增 `CombineCapabilities` 与 `build_combine_capabilities_for_market(market: Option<MarketDomain>)`，在 `bins/qsuited/src/http/research.rs` 返回顶层 `"combine"` 字段，动态引用 `COMBINE_CONFIG_FIELDS` 并完整声明 `post_neutralize` 参数契约与合法区间。
