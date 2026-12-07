# WorldQuant 101 因子复现待办清单（TODO）

基于 Zura Kakushadze (2016) *101 Formulaic Alphas*（arXiv:1601.00991）原文逐条核对当前 `qsuite-factor` 的内置数据字段、算子集与静态类型检查规则：

- **已原样复现并完成训练集回测**：`18` 个（见 `factors/wq101/` 及 `qsuite.db`：`Alpha#2, #6, #7, #14, #19, #21, #26, #30, #33, #35, #38, #43, #53, #54, #72, #85, #99, #101`）
- **暂无法原样复现（本清单跟踪）**：`83` 个（严格遵循不擅自篡改原公式语义的原则，待对应功能、算子或数据补齐后再复现）

---

## 一、按缺失能力分类汇总

### 1. 缺少基础数据字段

- [ ] **市值数据 `cap`**（阻塞 `1` 个因子）
  - **现状**：`qsuite-store` 与 `qsuite-factor` 当前仅包含日线量价、除权事件、行业与宽基指数表，不含总市值/流通市值历史表。
  - **涉及因子**：`Alpha#56`
- [ ] **申万三级行业分类 `IndClass.subindustry`**（阻塞 `4` 个因子，且同时依赖表达式内行业中性化算子）
  - **现状**：`SecurityIndustry` 当前仅覆盖申万一级（`sector`）与申万二级（`industry`），不含三级行业。
  - **涉及因子**：`Alpha#48, #67, #90, #100`
- [ ] **未复权/票面盘中量价字段 `raw_open` / `raw_high` / `raw_low` / `raw_vwap` / `raw_volume`**（与第 3 节共同阻塞 `20` 个直接截面排名因子）
  - **现状**：`qsuite-factor` 当前仅暴露 `raw_close`、`pre_close`、`limit_up`、`limit_down` 四个 `RawPrice` 字段，未暴露其余未复权量价字段。
  - **涉及因子**：`Alpha#3, #4, #13, #15, #16, #27, #44, #50, #55, #62, #68, #74, #75, #78, #81, #83, #88, #92, #96, #98`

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
  - **现状**：`qsuite-factor` 未提供 `ts_product(x, d)`，且无 `exp`/`ln` 组合替代（注：`Alpha#29` 中 `product(..., 1)` 退化为恒等映射，其实际阻塞原因为后复权价差截面排名与 `close - 1` 跨量纲减法）。
  - **涉及因子**：`Alpha#81`（`product(..., 14)`）
- [ ] **原生时序协方差算子 `ts_cov(x, y, d)`**（阻塞 `2` 个因子，与 `rank(volume)` 重叠）
  - **现状**：未内置 `ts_cov`；仅当 `x`、`y` 均为 `Number` 时可用 `ts_corr * ts_std * ts_std` 组合，涉及带单位输入时无法直接构造。
  - **涉及因子**：`Alpha#13, #16`
- [ ] **`ts_std` / `ts_corr` 最小有效样本数限制（`n >= 3` 无法计算 `d = 2`）**（阻塞 `2` 个因子，与其他限制重叠）
  - **现状**：`crates/qsuite-factor/src/ts_ops.rs` 强制 `ts_std` 与 `ts_corr` 的有效样本数不少于 `3`，导致 `d = 2` 的窗口恒返回 `NaN`。
  - **涉及因子**：`Alpha#34`（`stddev(returns, 2)`）、`Alpha#45`（`correlation(..., ..., 2)`）
- [ ] **通用自然对数 `log(x)` 与求和 `ts_sum(x, d)`（可选增强）**
  - **说明**：当前可通过 `log1p(x - 1.0)` 与 `ts_mean(x, d) * d` 在无缺失场景下等价实现，但 `ts_sum` 在窗口含停牌缺失日时与 `ts_mean * d` 存在缩放口径差异，建议后续作为一等算子补充。

### 3. 静态类型检查与累计后复权量纲约束（核心结构性差异）

`qsuite-factor` 采用**累计后复权**并强制量纲隔离（禁止将带单票历史送转乘数 $F_i(T)$ 的 `AdjPrice` / `AdjVolume` 直接送入 `cs_rank` / `cs_scale`、禁止输出带物理量纲的 `output`、禁止不同量纲直接加减乘除），而 WorldQuant 101 原文基于美股**观察日动态前复权**口径编写了大量绝对价差与绝对价位截面比较。若要原样支持以下因子，需评估是否引入**观察日动态前复权面板**或显式无量纲化/脱量纲逃生机制：

- [ ] **对 `AdjPrice` / `AdjVolume` 派生表达式执行 `cs_rank` / `cs_scale`**（阻塞 `39` 个因子）
  - 典型形态：`rank(vwap - close)`、`rank(delta(close, d))`、`rank(open - close)`、`rank(high - ts_min(high, d))`、`rank(stddev(close, d))`、`scale(ts_mean(close, 7) - close)`、`rank(delta(volume, d))` 等。
  - **涉及因子**：`Alpha#5, #8, #10, #11, #17, #18, #20, #22, #28, #29, #31, #32, #34, #36, #37, #39, #40, #42, #45, #47, #60, #61, #64, #65, #66, #67, #68, #70, #71, #73, #76, #77, #82, #86, #87, #90, #93, #94, #95`
- [ ] **跨量纲算术/比较/分支或最终输出非无量纲 `Number`**（阻塞 `19` 个因子）
  - 典型形态：最终输出直接为 `AdjPrice`（如 `delta(close, 1)`、`((high * low)^0.5) - vwap`）、`AdjPrice` 与 `Number` 混合加减或 `where` 分支（如 `close - 1`、`correlation(...) + (high + low)/2 - close`、`(returns < 0) ? stddev(returns, 20) : close`）、`AdjPrice * AdjPrice` / `Amount * AdjPrice`、`Number / Price`（`1 / close`）、`power(x, AdjPrice)`、`sqrt(AdjPrice)`。
  - **涉及因子**：`Alpha#1, #9, #12, #18, #23, #24, #25, #28, #29, #36, #41, #46, #47, #49, #51, #52, #57, #83, #84`

---

## 二、暂无法回测因子逐项明细（共 83 个）

| 因子 | 主要阻塞类别 | 具体缺失/受限说明 |
| --- | --- | --- |
| Alpha#1 | 算子、量纲 | 缺少 `ts_argmax`；`where(returns < 0, stddev(returns, 20), close)` 混用 `Number` 与 `AdjPrice`，且 `power` 仅接受 `Number`。 |
| Alpha#3 | 数据/量纲 | 缺少 `raw_open` / `raw_volume`，且 `cs_rank` 禁止输入 `AdjPrice` / `AdjVolume`。 |
| Alpha#4 | 数据/量纲 | 缺少 `raw_low`，且 `cs_rank` 禁止输入 `AdjPrice`。 |
| Alpha#5 | 量纲 | `cs_rank(open - ts_mean(vwap, 10))` 与 `cs_rank(close - vwap)` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#8 | 量纲 | `sum(open, 5) * sum(returns, 5)` 为 `AdjPrice`，禁止传入 `cs_rank`。 |
| Alpha#9 | 量纲 | 最终输出为 `delta(close, 1)`（`AdjPrice`），不满足 `output: (Panel, Number)`。 |
| Alpha#10 | 量纲 | `cs_rank` 输入为 `delta(close, 1)`（`AdjPrice`），被类型检查拦截。 |
| Alpha#11 | 量纲 | `cs_rank` 输入含 `AdjPrice`（`vwap - close`）与 `AdjVolume`（`delta(volume, 3)`）。 |
| Alpha#12 | 量纲 | 最终输出为 `sign(delta(volume, 1)) * (-delta(close, 1))`（`AdjPrice`），非无量纲 `Number`。 |
| Alpha#13 | 数据/量纲、算子 | 缺少 `raw_volume`（`cs_rank(volume)` 受限）；缺少原生 `ts_cov`。 |
| Alpha#15 | 数据/量纲 | 缺少 `raw_high` / `raw_volume`（`cs_rank(high)`、`cs_rank(volume)` 受限）。 |
| Alpha#16 | 数据/量纲、算子 | 缺少 `raw_high` / `raw_volume`；缺少原生 `ts_cov`。 |
| Alpha#17 | 量纲 | `cs_rank(delta(delta(close, 1), 1))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#18 | 量纲 | `stddev(abs(close - open), 5) + (close - open) + correlation(close, open, 10)` 混合 `AdjPrice` 与 `Number` 相加，且传入 `cs_rank`。 |
| Alpha#20 | 量纲 | `cs_rank(open - delay(high/close/low, 1))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#22 | 量纲 | `cs_rank(stddev(close, 20))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#23 | 量纲 | 最终输出为 `-delta(high, 2)`（`AdjPrice`），不满足 `output: (Panel, Number)`。 |
| Alpha#24 | 量纲 | 最终输出为 `-(close - ts_min(close, 100))` / `-delta(close, 3)`（`AdjPrice`），非无量纲。 |
| Alpha#25 | 量纲 | `(-returns) * adv20 * vwap * (high - close)` 含 `Amount * AdjPrice * AdjPrice` 跨量纲乘法，且传入 `cs_rank`。 |
| Alpha#27 | 数据/量纲 | 缺少 `raw_volume` / `raw_vwap`（`cs_rank(volume)`、`cs_rank(vwap)` 受限）。 |
| Alpha#28 | 量纲 | `correlation(adv20, low, 5) + (high + low)/2 - close` 混合 `Number` 与 `AdjPrice` 相加，且传入 `cs_scale`。 |
| Alpha#29 | 量纲 | `close - 1` 混合 `AdjPrice` 与 `Number` 相减；`cs_rank(delta(..., 5))` 对 `AdjPrice` 做截面排名。 |
| Alpha#31 | 量纲 | `cs_rank(delta(close, 10))` 与 `cs_rank(-delta(close, 3))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#32 | 量纲 | `cs_scale(ts_mean(close, 7) - close)` 对 `AdjPrice` 做截面缩放被拦截。 |
| Alpha#34 | 量纲、算子 | `cs_rank(delta(close, 1))` 对 `AdjPrice` 排名受限；`ts_std(returns, 2)` 受 `n >= 3` 限制恒为 `NaN`。 |
| Alpha#36 | 量纲 | `cs_rank(open - close)` 受限；`(ts_mean(close, 200) - open) * (close - open)` 含 `AdjPrice * AdjPrice`。 |
| Alpha#37 | 量纲 | `cs_rank(open - close)` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#39 | 量纲 | `delta(close, 7) * (1 - rank(...))` 为 `AdjPrice`，禁止传入 `cs_rank`。 |
| Alpha#40 | 量纲 | `cs_rank(stddev(high, 10))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#41 | 量纲 | `((high * low)^0.5) - vwap` 含 `AdjPrice * AdjPrice`、`sqrt(AdjPrice)` 且输出为 `AdjPrice`。 |
| Alpha#42 | 量纲 | `cs_rank(vwap - close)` 与 `cs_rank(vwap + close)` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#44 | 数据/量纲 | 缺少 `raw_volume`（`cs_rank(volume)` 受限）。 |
| Alpha#45 | 量纲、算子 | `cs_rank(ts_mean(delay(close, 5), 20))` 受限；`ts_corr(..., ..., 2)` 受 `n >= 3` 限制恒为 `NaN`。 |
| Alpha#46 | 量纲 | 比较表达式将 `AdjPrice` 与无量纲常数 `0.25` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#47 | 量纲 | `1 / close`（`Number / Price` 被拦截）；`cs_rank(high - close)` 与 `cs_rank(vwap - delay(vwap, 5))` 受限。 |
| Alpha#48 | 算子、数据 | 缺少表达式内 `indneutralize` 算子及申万三级行业数据 `IndClass.subindustry`。 |
| Alpha#49 | 量纲 | 将 `AdjPrice` 差值与常数 `-0.1` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#50 | 数据/量纲 | 缺少 `raw_volume` / `raw_vwap`（`cs_rank(volume)`、`cs_rank(vwap)` 受限）。 |
| Alpha#51 | 量纲 | 将 `AdjPrice` 差值与常数 `-0.05` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#52 | 量纲 | 最终输出为 `(-ts_min(low, 5) + delay(ts_min(low, 5), 5)) * ...`（`AdjPrice`），非无量纲。 |
| Alpha#55 | 数据/量纲 | 缺少 `raw_volume`（`cs_rank(volume)` 受限）。 |
| Alpha#56 | 数据 | 缺少市值数据字段 `cap`。 |
| Alpha#57 | 算子、量纲 | 缺少 `ts_argmax`；最终输出 `(close - vwap) / ...` 为 `AdjPrice`，非无量纲。 |
| Alpha#58 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.sector)`。 |
| Alpha#59 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#60 | 算子、量纲 | 缺少 `ts_argmax`；`cs_rank(... * volume)` 对 `AdjVolume` 做截面排名被拦截。 |
| Alpha#61 | 量纲 | `cs_rank(vwap - ts_min(vwap, 16))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#62 | 数据/量纲 | 缺少 `raw_open` / `raw_high` / `raw_low`（`cs_rank(open)`、`cs_rank((high+low)/2)`、`cs_rank(high)` 受限）。 |
| Alpha#63 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#64 | 量纲 | `cs_rank(delta(price_mix, 3))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#65 | 量纲 | `cs_rank(open - ts_min(open, 13))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#66 | 量纲 | `cs_rank(decay_linear(delta(vwap, 3), 7))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#67 | 算子、数据、量纲 | 缺少 `indneutralize`（`sector` 与 `subindustry`）、缺少三级行业数据，且 `cs_rank(high - ts_min(high, 2))` 受限。 |
| Alpha#68 | 数据/量纲 | 缺少 `raw_high`（`cs_rank(high)` 受限），且 `cs_rank(delta(price_mix, 1))` 受限。 |
| Alpha#69 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#70 | 算子、量纲 | 缺少 `indneutralize(..., IndClass.industry)`，且 `cs_rank(delta(vwap, 1))` 受限。 |
| Alpha#71 | 量纲 | `cs_rank((low + open) - (vwap + vwap))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#73 | 量纲 | `cs_rank(decay_linear(delta(vwap, 4), 2))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#74 | 数据/量纲 | 缺少 `raw_high` / `raw_vwap` / `raw_volume`（`cs_rank` 输入含 `AdjPrice` 与 `AdjVolume`）。 |
| Alpha#75 | 数据/量纲 | 缺少 `raw_low`（`cs_rank(low)` 受限）。 |
| Alpha#76 | 算子、量纲 | 缺少 `indneutralize(..., IndClass.sector)`，且 `cs_rank(decay_linear(delta(vwap, 1), 11))` 受限。 |
| Alpha#77 | 量纲 | `cs_rank(decay_linear((high + low)/2 - vwap, 20))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#78 | 数据/量纲 | 缺少 `raw_vwap` / `raw_volume`（`cs_rank(vwap)`、`cs_rank(volume)` 受限）。 |
| Alpha#79 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.sector)`。 |
| Alpha#80 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#81 | 算子、数据/量纲 | 缺少 `ts_product(..., 14)`；缺少 `raw_vwap` / `raw_volume`（`cs_rank(vwap)`、`cs_rank(volume)` 受限）。 |
| Alpha#82 | 算子、量纲 | 缺少 `indneutralize(..., IndClass.sector)`，且 `cs_rank(decay_linear(delta(open, 1), 14))` 受限。 |
| Alpha#83 | 数据/量纲 | 缺少 `raw_volume`（`cs_rank(volume)` 受限）；`Number / AdjPrice` 被拦截且最终输出为 `AdjPrice`。 |
| Alpha#84 | 量纲 | `power(Ts_Rank(...), delta(close, 4))` 指数项为 `AdjPrice`，`power` 要求指数为 `Number`。 |
| Alpha#86 | 量纲 | `cs_rank((open + close) - (vwap + open))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#87 | 算子、量纲 | 缺少 `indneutralize(..., IndClass.industry)`，且 `cs_rank(decay_linear(delta(price_mix, 1), 2))` 受限。 |
| Alpha#88 | 数据/量纲 | 缺少 `raw_open` / `raw_low` / `raw_high`（`cs_rank` 输入为 `AdjPrice`）。 |
| Alpha#89 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#90 | 算子、数据、量纲 | 缺少 `indneutralize(..., IndClass.subindustry)` 与三级行业数据，且 `cs_rank(close - ts_max(close, 4))` 受限。 |
| Alpha#91 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#92 | 数据/量纲 | 缺少 `raw_low`（`cs_rank(low)` 受限）。 |
| Alpha#93 | 算子、量纲 | 缺少 `indneutralize(..., IndClass.industry)`，且 `cs_rank(decay_linear(delta(price_mix, 2), 16))` 受限。 |
| Alpha#94 | 量纲 | `cs_rank(vwap - ts_min(vwap, 11))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#95 | 量纲 | `cs_rank(open - ts_min(open, 12))` 对 `AdjPrice` 做截面排名被拦截。 |
| Alpha#96 | 算子、数据/量纲 | 缺少 `ts_argmax`；缺少 `raw_vwap` / `raw_volume`（`cs_rank(vwap)`、`cs_rank(volume)` 受限）。 |
| Alpha#97 | 算子 | 缺少表达式内行业中性化算子 `indneutralize(..., IndClass.industry)`。 |
| Alpha#98 | 算子、数据/量纲 | 缺少 `ts_argmin`；缺少 `raw_open`（`cs_rank(open)` 受限）。 |
| Alpha#100 | 算子、数据、量纲 | 缺少 `indneutralize(..., IndClass.subindustry)`、三级行业数据、`ts_argmin` 及 `cs_rank(AdjVolume)`。 |


---

## 三、历史数据与行业分类待办（聚宽交叉对账记录）

- [ ] **申万行业分类历史时点化（Point-in-Time 版本切换与变更留痕）**
  - **现状**：`crates/qsuite-ingest/src/industry/build.rs` 基于申万官网现行成分接口采集申万 2021 版一二级行业（31 个一级行业），并将最新所属行业回填至证券 `list_date`，未保留 `2021-12-13` 改版前的申万 2014 版行业归属（28 个一级行业）以及个股中途跨行业调出前的旧行业区间。
  - **影响评估**：在 `2020-01-02..2026-12-04` 全市场因子评测与聚宽交叉对账中，回填口径与聚宽时点（Point-in-Time）申万一级口径的逐日 Rank IC 相关系数达 `0.9993`，Rank IC 均值仅差 `0.00018`，多头年化超额收益仅差约 `16 bps`，不影响当前因子筛选结论，优先级中低。
  - **后续改进方向**：引入多源历史申万行业变更记录，按真实生效区间 `[in_date, out_date)` 落盘 `2021-12-13` 前后的版本切换与个股历史改行前段，消除早期截面行业中性化的轻微回填偏差。

- [ ] **历史已退市 A 股的申万行业归属补齐**
  - **现状**：申万现行成分接口不包含早年已摘牌退市股票的历史行业归属，导致部分在 2020–2024 年间退市的股票在 `security_industry` 表中无记录，在 `qfactor eval` 开启板块/行业中性化（`--neutralize sector|industry`）时因缺失分组被排除在可投资股票池外。
  - **影响评估**：`2021-12-13` 前全市场可投池较聚宽日均少约 `9.8` 只（约占全市场可投池的 `0.25%`），`2024` 年后为 `0` 只，沪深 300 成分股全程 `0` 差异，影响极小，优先级中低。
  - **后续改进方向**：结合历史行业档案补齐已退市 A 股在上市存续期内的申万一二级行业记录，并按 `[list_date, delist_date)` 严格裁剪有效期。
