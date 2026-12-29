# 合成后风格中性化

`CombineConfig.post_neutralize` 在 A 股合成信号上按比例扣除波动率、市值或两者共同的线性暴露。单因子通过[挖掘风格准入](mining-style-exposure.md)后，同向暴露仍可能在组合中放大。后处理作用于每日融合分数，评测、导出和策略回测使用相同的结果。课题层的[评测中性化](size-neutralization.md)继续独立生效。

## 配置与调用

省略 `post_neutralize` 或设为 `null` 即关闭后处理。CLI 既接受平铺的 `--overrides`，也接受嵌套的 `combine_config.post_neutralize`。同一个参数只写一次。HTTP 创建和试运行均使用嵌套写法。

```bash
qsuite combine run --factor-set "$SET_ID" --dry-run --overrides '{
  "linear": {"method": "equal_rank"},
  "post_neutralize": {"style": "vol_size", "strength": 0.8}
}'
```

| `style` | 目标 | 默认 `controls` | 允许的 `controls` | 额外历史天数 |
| --- | --- | --- | --- | --- |
| `vol` | 波动率 | `sector_size` | `sector_size`、`sector`、`none` | `lookback_days` |
| `size` | 流通市值 | `sector` | `sector`、`none` | 0 |
| `vol_size` | 波动率与流通市值 | `sector` | `sector`、`none` | `lookback_days` |

- `strength` 是有限数，范围为 $(0,1]$。两个目标共用一个强度。上例对可辨识方向保留 20% 的原始线性暴露。
- `lookback_days` 默认 20，取值 5 到 250。纯市值模式保留该配置字段，不使用价格历史。`controls` 的默认值由目标决定，规范输出始终写出实际控制项。
- `sector` 保留每个行业的平均分数。`none` 仅控制全截面均值。`sector_size` 同时控制行业和市值，只允许用于 `vol`，防止市值同时成为目标和控制项。
- `all-etf` 拒绝 `size` 与 `vol_size`。加密市场和 `ts_zscore` 或 `vol_scaled_return` 时序组合拒绝全部后处理配置。
- `GET /api/capabilities` 通过 `combine.post_neutralize` 提供目标、控制项、`default_controls_by_style`、`controls_by_style`、强度与回看期范围。

## 逐日截面计算

`PostNeutralizer::apply_day` 使用观察日 $t$ 收盘及以前的数据。对下一持仓日生成信号时，所有风格列和分组均以 $t$ 为准。

### 样本与风格列

| 输入 | 计算方式 | 有效条件 |
| --- | --- | --- |
| 市值 | $\ln(1+\mathrm{CircCap}_{t,i})$ | 观察日流通市值为有限正值 |
| 波动率 | $\ln(\sigma_{t,i})$ | 过去 $L+1$ 个收盘价连续有效，$\sigma_{t,i}>10^{-12}$ |
| 行业 | `sector_group[t, i]` | 启用行业控制时分组有效 |

$L$ 为 `lookback_days`。波动率取复权收盘价 `AdjClose` 的简单收益率 $r_d=P_d/P_{d-1}-1$ 在 $[t-L+1,t]$ 上的样本标准差，使用 Welford 算法计算。价格必须为有限正数，缺失时不补值、不缩窗。

当天使用信号与全部必需输入均有效的标的交集。样本外保留原分数，样本少于 30 时跳过当天。联合模式的两个方向使用同一截面，个别股票缺失任一项即不参与拟合和扣减。

### 市值、联合目标与纯行业控制

`size`、`vol_size` 以及配合 `sector` 的 `vol` 采用下列步骤。

1. 对各目标列按中位数上下 5 倍 MAD 截尾。MAD 退化时改用 1% 与 99% 分位数。截尾后标准化，跳过常数列。
2. 选择 `sector` 时在各行业内去均值，单一标的行业对应方向为零，原分数保留。选择 `none` 时在全截面去均值。
3. 联合模式先保留市值方向 $c$，再从波动率方向 $v$ 扣除在 $c$ 上的投影。重复一次投影消除舍入残差。若去均值或正交化后的平方范数不超过此前的 $10^{-12}$ 倍，跳过该方向。市值列退化时，仍可独立消除波动率暴露。
4. 记可辨识的正交方向集合为 $B$，用原始信号 $s$ 同时估计各方向的斜率，以 $\lambda$ 表示 `strength`。

$$
s'=s-\lambda\sum_{b\in B} b\,\frac{s^\mathsf{T} b}{b^\mathsf{T} b}
$$

对每个 $b\in B$，EMA 前有 $b^\mathsf{T}s'=(1-\lambda)b^\mathsf{T}s$。满强度时目标方向的线性暴露在数值容差内为零。报告中的 [`corr_size` 与 `corr_vol`](factor-horizon-exposure.md) 是逐日 Spearman 秩相关的均值。秩变换、保留的行业差异、评测样本和 EMA 均可能使报告相关系数偏离线性投影结果。

### 既有波动率配置

`vol` 配合 `sector_size` 或 `none` 沿用原有样本、计算顺序和稳健斜率估计。波动率先做 MAD 截尾和标准化。

- `none` 对波动率全截面去均值。
- `sector_size` 将不足三只股票的行业合并。合并后仍不足三只时改用全市场截距。按最终分组对波动率和标准化对数市值分别去均值，市值列保持原有无截尾口径。随后从波动率中扣除可辨识的市值投影。

对所得方向 $v_\perp$，采用经 MAD 截尾的信号估计斜率 $\hat\beta=(s_\mathrm{win}^\mathsf{T}v_\perp)/(v_\perp^\mathsf{T}v_\perp)$，从原始分数扣除 $\lambda\hat\beta v_\perp$。分母退化时跳过当天。

## 模型与重放

处理顺序固定为 `fuse_day_members` → `PostNeutralizer::apply_day` → `SignalEma::step_day`。每个组合层对当天完整的预测截面执行一次。

| 场景 | 执行位置 |
| --- | --- |
| 单机训练与样本外评估 | `run_folds_inner` 汇总各折融合分数后 |
| 分片训练 | 分片输出未后处理的融合分数，`finalize_combine_shards_with_extra` 按日汇总后执行 |
| 等权、线性与 LightGBM 推理 | `predict_on_view_with_progress` 在选折和多成员融合后执行 |
| 含表达式、线性、LightGBM 或 GRU 输入的固定权重合成 | `predict_precomputed_legs_on_view` 对各输入的合成结果执行 |

`combine_fields_for_projection` 仅在目标含波动率时追加 `AdjClose`，目标含市值或控制项为 `sector_size` 时追加 `CircCap`。行业分组来自面板基础列。训练历史硬门槛仍为输入预热加训练历史，实际加载取该门槛与风格预热的较大值。推理、分段续跑、留出审计、因子相关、回测和导出取输入预热与风格预热的较大值。波动率历史不足的日期跳过后处理，纯市值目标从第一个有效截面即可生效。

`CombineConfig::projection()`、`FactorSourceSpec::Combine`、`WireFactorSource::Combine` 与 `EvalCombineRequest` 透传完整配置。后续段沿用原配置和已归档的输入定义，原段模型及 CAS 内容不变。留出段可按研究策略冻结末折或续训。

## 标识与兼容性

规范配置纳入 `linear_config_hash_view`、`combine_v3` 和 `combine_v5_rolling`。Worker 信号缓存和请求摘要包含目标、控制项、回看期及强度的浮点位模式。`CombineSource::digest` 沿用 `combine:v11`，旧 `vol` 配置的字段顺序与默认值保持不变。禁用时省略整个字段。模型归档格式及 SQLite 组合配置列无需迁移。新增目标和控制项通过 worker 协议版本校验隔离旧节点。

关联设计包括[线性组合](linear-combine.md)、[LightGBM 组合](factor-combine.md)、[多种子融合](combine-ranking-ensemble.md)和[滚动续跑](multifactor-rolling-pipeline.md)。
