# WorldQuant 101 因子复现待办清单（TODO）

基于 Zura Kakushadze (2016) *101 Formulaic Alphas*（arXiv:1601.00991）原文，在完成 `v5 N1.1`（量价字段统一更名为 `open`–`volume` 并在 `cs_*` 与 `output` 边界按观察日 $F_i(T)$ 还原为动态前复权尺度）后，重新核对全部 101 个因子：

- **已原样复现并完成训练集回测**：`62` 个（见 `factors/wq101/` 及 `qsuite.db`）
- **暂无法原样复现（本清单跟踪）**：`39` 个（严格遵循不擅自篡改原公式语义的原则，待对应功能、算子或数据补齐后再复现）

---

## 一、按缺失能力分类汇总

### 1. 缺少基础数据字段

- [ ] **市值数据 `cap`**（阻塞 `1` 个因子）
  - **现状**：`qsuite-store` 与 `qsuite-factor` 当前仅包含日线量价、除权事件、行业与宽基指数表，不含总市值/流通市值历史表。
  - **涉及因子**：`Alpha#56`
- [ ] **申万三级行业分类 `IndClass.subindustry`**（阻塞 `4` 个因子，且同时依赖表达式内行业中性化算子）
  - **现状**：`SecurityIndustry` 当前仅覆盖申万一级（`sector`）与申万二级（`industry`），不含三级行业。
  - **涉及因子**：`Alpha#48, #67, #90, #100`

### 2. 缺少表达式算子或窗口边界限制

- [ ] **表达式内行业中性化算子 `cs_ind_neutralize(x, level)`**（阻塞 `18` 个因子）
  - **现状**：行业中性化目前仅在 `qsuite-eval` 组合构建层对最终输出执行，不支持在因子中间步骤（如 `ts_corr`、`ts_delta`、`ts_decay_linear`、`ts_rank` 之前）对指定行业层级去均值。
  - **涉及因子**：
    - `IndClass.sector`（申万一级）：`Alpha#58, #67, #76, #79, #82`
    - `IndClass.industry`（申万二级）：`Alpha#59, #63, #69, #70, #80, #87, #89, #91, #93, #97`
    - `IndClass.subindustry`（申万三级）：`Alpha#48, #67, #90, #100`
- [ ] **时序极值位置算子 `ts_argmax(x, d)` 与 `ts_argmin(x, d)`**（阻塞 `6` 个因子）
  - **现状**：`qsuite-factor` 仅支持 `ts_max` / `ts_min` 返回极值本身，缺少返回极值所在相对日期位置的 `ts_argmax` / `ts_argmin`。
  - **涉及因子**：
    - `ts_argmax`：`Alpha#1, #57, #60, #96`
    - `ts_argmin`：`Alpha#98, #100`
- [ ] **时序滚动连乘算子 `ts_product(x, d)`**（阻塞 `1` 个因子）
  - **现状**：`qsuite-factor` 未提供 `ts_product(x, d)`，且无 `exp`/`ln` 组合替代。
  - **涉及因子**：`Alpha#81`（`product(..., 14)`）
- [ ] **`ts_std` / `ts_corr` 最小有效样本数限制（`n >= 3` 无法计算 `d = 2`）**（阻塞 `2` 个因子）
  - **现状**：`crates/qsuite-factor/src/ts_ops.rs` 强制 `ts_std` 与 `ts_corr` 的有效样本数不少于 `3`，导致 `d = 2` 的窗口恒返回 `NaN`。
  - **涉及因子**：`Alpha#34`（`stddev(returns, 2)`）、`Alpha#45`（`correlation(..., ..., 2)`）
- [ ] **原生 `ts_sum(x, d)` / `ts_cov(x, y, d)` / `log(x)`（可选增强）**
  - **说明**：当前可通过 `ts_mean(x, d) * d`、`ts_corr * ts_std * ts_std`（无量纲输入）与 `log1p(x - 1.0)` 等价实现，但 `ts_sum` 在窗口含停牌缺失日时与 `ts_mean * d` 存在缩放口径差异，建议后续作为一等算子补充。

### 3. 跨物理量纲算术/比较/非线性约束（剩余量纲分歧，共 13 个因子）

在动态前复权口径下，下列因子本身仍包含**物理量纲不齐**的运算（如「元」与无量纲数直接相加/比较、`AdjPrice * AdjPrice`、`Number / Price`、`power(x, AdjPrice)`、`sqrt(AdjPrice)` 等），按当前强类型防错约束继续拦截：

- **涉及因子**：`Alpha#1, #18, #25, #28, #29, #36, #41, #46, #47, #49, #51, #83, #84`

---

## 二、暂无法回测因子逐项明细（共 39 个）

| 因子 | 主要阻塞类别 | 具体缺失/受限说明 |
| --- | --- | --- |
| Alpha#1 | 算子、跨量纲 | 缺少 `ts_argmax`；`where(returns < 0, stddev(returns, 20), close)` 混用 `Number` 与 `AdjPrice`，且 `power` 仅接受 `Number`。 |
| Alpha#18 | 跨量纲 | `stddev(abs(close - open), 5) + (close - open) + correlation(close, open, 10)` 将 `AdjPrice` 与 `Number` 直接相加。 |
| Alpha#25 | 跨量纲 | `(-returns) * adv20 * vwap * (high - close)` 含 `Amount * AdjPrice * AdjPrice` 跨量纲乘法。 |
| Alpha#28 | 跨量纲 | `correlation(adv20, low, 5) + (high + low)/2 - close` 将 `Number` 与 `AdjPrice` 直接相加。 |
| Alpha#29 | 跨量纲 | `close - 1` 将 `AdjPrice` 与无量纲常数 `1` 相减。 |
| Alpha#34 | 算子窗口下限 | `ts_std(returns, 2)` 受 `n >= 3` 限制恒返回 `NaN`。 |
| Alpha#36 | 跨量纲 | `(ts_mean(close, 200) - open) * (close - open)` 含 `AdjPrice * AdjPrice`。 |
| Alpha#41 | 跨量纲 | `((high * low)^0.5) - vwap` 含 `AdjPrice * AdjPrice` 与 `sqrt(AdjPrice)`。 |
| Alpha#45 | 算子窗口下限 | `ts_corr(close, volume, 2)` 与 `ts_corr(sum(close, 5), sum(close, 20), 2)` 受 `n >= 3` 限制恒返回 `NaN`。 |
| Alpha#46 | 跨量纲 | 比较表达式将 `AdjPrice` 与无量纲常数 `0.25` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#47 | 跨量纲 | `1 / close`（`Number / AdjPrice` 倒数运算被拦截）。 |
| Alpha#48 | 算子、数据 | 缺少表达式内 `indneutralize` 算子及申万三级行业数据 `IndClass.subindustry`。 |
| Alpha#49 | 跨量纲 | 将 `AdjPrice` 二阶差值与无量纲常数 `-0.1` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#51 | 跨量纲 | 将 `AdjPrice` 二阶差值与无量纲常数 `-0.05` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#56 | 数据 | 缺少市值数据字段 `cap`。 |
| Alpha#57 | 算子 | 缺少 `ts_argmax`。 |
| Alpha#58 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.sector)`。 |
| Alpha#59 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#60 | 算子 | 缺少 `ts_argmax`。 |
| Alpha#63 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#67 | 算子、数据 | 缺少 `indneutralize`（`sector` 与 `subindustry`）及申万三级行业数据。 |
| Alpha#69 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#70 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#76 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.sector)`。 |
| Alpha#79 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.sector)`。 |
| Alpha#80 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#81 | 算子 | 缺少 `ts_product(..., 14)`。 |
| Alpha#82 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.sector)`。 |
| Alpha#83 | 跨量纲 | `Number / (Number / AdjPrice)` 中 `Number / AdjPrice` 被拦截。 |
| Alpha#84 | 跨量纲 | `power(Ts_Rank(...), delta(close, 4))` 指数项为 `AdjPrice`，`power` 要求指数为 `Number`。 |
| Alpha#87 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#89 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#90 | 算子、数据 | 缺少 `indneutralize(..., IndClass.subindustry)` 及申万三级行业数据。 |
| Alpha#91 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#93 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#96 | 算子 | 缺少 `ts_argmax`。 |
| Alpha#97 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#98 | 算子 | 缺少 `ts_argmin`。 |
| Alpha#100 | 算子、数据 | 缺少 `indneutralize(..., IndClass.subindustry)`、三级行业数据及 `ts_argmin`。 |
