# 经典因子库复现待办清单（TODO）

本清单跟踪 **WorldQuant 101** 与 **国泰君安 Alpha191** 在 `qfactor` 上暂无法原样复现的阻塞项（严格遵循不擅自篡改原公式语义的原则，待对应数据、算子补齐或评估跨量纲约束后再处理）。

---

## 一、WorldQuant 101（已复现 `87 / 101`，待办 `14` 个）

基于 Zura Kakushadze (2016) *101 Formulaic Alphas*（arXiv:1601.00991）原文，在完成 `v5 N1.1`（观察日动态前复权齐次还原）与 `v5 N1.2`（表达式内申万一/二级行业中性化、`ts_argmax`/`ts_argmin`/`ts_product` 与 `d = 2` 窗口支持）及 4 个等价代数恒等式复现后，全部 101 个因子的最新状态如下：

- **已原样复现并完成训练集回测**：`87` 个（见 [factors/wq101/](factors/wq101/) 及 `qsuite.db`）
- **暂无法原样复现**：`14` 个

### 1. 按缺失能力分类汇总

#### 缺少基础数据字段（共 5 个因子）

- [ ] **市值数据 `cap`**（阻塞 `1` 个因子；长期战略价值最高，支持规模中性化与风格监控）
  - **现状**：`qsuite-store` 与 `qsuite-factor` 当前仅包含日线量价、除权事件、行业与宽基指数表，不含总市值/流通市值历史表。
  - **涉及因子**：`Alpha#56`
- [ ] **申万三级行业分类 `IndClass.subindustry`**（阻塞 `4` 个因子；待补齐三级行业表与 `cs_ind_neutralize_subindustry`）
  - **现状**：`SecurityIndustry` 当前仅覆盖申万一级（`sector`）与申万二级（`industry`），不含三级行业。
  - **涉及因子**：`Alpha#48, #67, #90, #100`

#### 跨物理量纲混算约束（共 9 个因子，暂不建议放宽强类型）

下列因子本身包含**物理量纲不齐**的运算（如「元」与无量纲数直接相加/比较/分支、价格高次乘方/元³、价格作幂指数），按当前强类型防错约束继续拦截：

- **涉及因子**：`Alpha#1, #18, #25, #28, #36, #46, #49, #51, #84`

### 2. 暂无法回测因子逐项明细（共 14 个）

| 因子 | 主要阻塞类别 | 具体缺失/受限说明 |
| --- | --- | --- |
| Alpha#1 | 跨量纲 | `where(returns < 0, stddev(returns, 20), close)` 混用 `Number` 与 `AdjPrice`，且 `power` 仅接受 `Number`。 |
| Alpha#18 | 跨量纲 | `stddev(abs(close - open), 5) + (close - open) + correlation(close, open, 10)` 将 `AdjPrice` 与 `Number` 直接相加。 |
| Alpha#25 | 跨量纲 | `(-returns) * adv20 * vwap * (high - close)` 含 `Amount * AdjPrice * AdjPrice` 跨量纲乘法。 |
| Alpha#28 | 跨量纲 | `correlation(adv20, low, 5) + (high + low)/2 - close` 将 `Number` 与 `AdjPrice` 直接相加。 |
| Alpha#36 | 跨量纲 | `(ts_mean(close, 200) - open) * (close - open)` 含 `AdjPrice * AdjPrice`。 |
| Alpha#46 | 跨量纲 | 比较表达式将 `AdjPrice` 与无量纲常数 `0.25` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#48 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#49 | 跨量纲 | 将 `AdjPrice` 二阶差值与无量纲常数 `-0.1` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#51 | 跨量纲 | 将 `AdjPrice` 二阶差值与无量纲常数 `-0.05` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#56 | 数据 | 缺少市值数据字段 `cap`。 |
| Alpha#67 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#84 | 跨量纲 | `power(Ts_Rank(...), delta(close, 4))` 指数项为 `AdjPrice`，`power` 要求指数为 `Number`。 |
| Alpha#90 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |
| Alpha#100 | 数据 | 缺少申万三级行业数据 `IndClass.subindustry` 及对应中性化算子。 |

---

## 二、国泰君安 Alpha191（已复现 `160 / 191`，待办 `31` 个）

基于国泰君安证券《基于短周期价量特征的多因子选股体系》（Alpha191），在完成 `v5 N1.3`（递推指数平滑算子 `ts_sma(x, n, m)`）后，全部 191 个因子的最新状态如下：

- **已原样复现并通过 `qfactor check`**：`160` 个（见 [factors/alpha191/](factors/alpha191/)；其中 `136` 个已入 `qsuite.db` 完成训练集回测，`24` 个与既有 `wq101` 的 `expr_hash` 完全等价）
- **暂无法原样复现**：`31` 个

### 1. 按缺失能力分类汇总

#### 缺少基础数据字段（共 3 个因子）

- [ ] **基准指数开盘价 `bench_open`**（阻塞 `2` 个因子）
  - **现状**：`qsuite-factor` 当前仅向公式暴露基准指数收盘价 `bench_close` 与成交额 `bench_amount`，未暴露 `IndexDailyBar` 的开盘点位 `bench_open`。
  - **涉及因子**：`Alpha#75, #182`
- [ ] **Fama-French 三因子收益序列 `MKT`、`SMB`、`HML`**（阻塞 `1` 个因子，且同时依赖 `WMA` 与 `REGRESI`）
  - **现状**：本地历史库不含市场风格因子日收益表。
  - **涉及因子**：`Alpha#30`

#### 缺少表达式算子（共 5 个因子）

- [ ] **窗内累计和极值 `SUMAC`**（阻塞 `2` 个因子）
  - **现状**：需要滚动窗口内部分和序列的极大/极小值（R/S 极差统计）。
  - **涉及因子**：`Alpha#165, #183`
- [ ] **指数衰减加权移动平均 `WMA(x, n)`**（阻塞 `2` 个因子，其中 `Alpha#30` 同时受 `REGRESI` 与三因子数据阻塞）
  - **现状**：需要按 $0.9^{n-i}$ 指数衰减加权的滚动平均算子。
  - **涉及因子**：`Alpha#27, #30`
- [ ] **条件样本过滤回归 `FILTER(x, cond)` + `REGBETA`**（阻塞 `1` 个因子）
  - **现状**：需要在基准下跌日掩码过滤后的变长子样本上计算滚动回归斜率。
  - **涉及因子**：`Alpha#149`
- [ ] **自引用递归 `SELF`**（阻塞 `1` 个因子）
  - **现状**：公式显式依赖自身前一日输出值（`SELF`），`qsuite-factor` 的无环 DAG 表达式模型不支持步骤自引用。
  - **涉及因子**：`Alpha#143`

#### 跨物理量纲混算约束（共 23 个因子，暂不建议放宽强类型）

下列因子包含物理量纲不齐的运算（含 `AdjPrice + Number`、`AdjPrice * AdjVolume`、`AdjPrice^2 / AdjVolume`、`Number / AdjPrice`、`Number / AdjVolume`、`Number / Amount`、`log(AdjPrice)`、`sqrt(AdjPrice)`、`AdjPrice < Number` 等），按当前强类型防错约束继续拦截：

- **涉及因子**：`Alpha#9, #10, #13, #17, #26, #54, #68, #76, #86, #114, #122, #128, #144, #150, #154, #157, #163, #164, #170, #173, #180, #181, #191`

### 2. 暂无法回测因子逐项明细（共 31 个）

| 因子 | 主要阻塞类别 | 具体缺失/受限说明 |
| --- | --- | --- |
| Alpha#9 | 跨量纲 | `SMA(((HIGH+LOW)/2 - DELAY((HIGH+LOW)/2,1)) * (HIGH-LOW) / VOLUME, 7, 2)` 含 `AdjPrice * AdjPrice / AdjVolume`。 |
| Alpha#10 | 跨量纲 | `where(RET < 0, STD(RET, 20), CLOSE)^2` 混用 `Number` 与 `AdjPrice`，且 `power` 仅接受 `Number`。 |
| Alpha#13 | 跨量纲 | `(HIGH * LOW)^0.5 - VWAP` 含 `AdjPrice * AdjPrice` 与 `sqrt(AdjPrice)`。 |
| Alpha#17 | 跨量纲 | `RANK(VWAP - MAX(VWAP, 15)) ^ DELTA(CLOSE, 5)` 指数项为 `AdjPrice`。 |
| Alpha#26 | 跨量纲 | `(MEAN(CLOSE, 7) - CLOSE) + CORR(VWAP, DELAY(CLOSE, 5), 230)` 将 `AdjPrice` 与 `Number` 相加。 |
| Alpha#27 | 算子 | 缺少指数衰减加权移动平均算子 `WMA(..., 12)`。 |
| Alpha#30 | 数据、算子 | 缺少三因子序列 `MKT`/`SMB`/`HML`、多元回归残差 `REGRESI` 及 `WMA`。 |
| Alpha#54 | 跨量纲 | `STD(ABS(CLOSE - OPEN)) + (CLOSE - OPEN) + CORR(CLOSE, OPEN, 10)` 将 `AdjPrice` 与 `Number` 相加。 |
| Alpha#68 | 跨量纲 | `SMA(((HIGH+LOW)/2 - DELAY((HIGH+LOW)/2,1)) * (HIGH-LOW) / VOLUME, 15, 2)` 含 `AdjPrice * AdjPrice / AdjVolume`。 |
| Alpha#75 | 数据 | 缺少基准指数开盘价字段 `bench_open`（`BANCHMARKINDEXOPEN`）。 |
| Alpha#76 | 跨量纲 | `STD(ABS(RET) / VOLUME, 20) / MEAN(ABS(RET) / VOLUME, 20)` 含 `Number / AdjVolume`。 |
| Alpha#86 | 跨量纲 | 将 `AdjPrice` 二阶差值与常数 `0.25` 比较，且 `where` 分支混用 `Number` 与 `AdjPrice`。 |
| Alpha#114 | 跨量纲 | `Number / (Number / AdjPrice)` 中 `Number / AdjPrice` 被拦截（同 WQ101 Alpha#83）。 |
| Alpha#122 | 跨量纲 | `LOG(CLOSE)` 对带单位的 `AdjPrice` 直接取对数。 |
| Alpha#128 | 跨量纲 | `((HIGH + LOW + CLOSE) / 3) * VOLUME` 含 `AdjPrice * AdjVolume` 跨量纲乘法。 |
| Alpha#143 | 算子 | 表达式依赖自身前一日输出 `SELF`，无环 DAG 表达式不支持自引用递归。 |
| Alpha#144 | 跨量纲 | `SUMIF(ABS(RET) / AMOUNT, 20, ...)` 含 `Number / Amount`。 |
| Alpha#149 | 算子 | 缺少条件样本过滤算子 `FILTER`（基准下跌日掩码过滤后的回归斜率 `REGBETA`）。 |
| Alpha#150 | 跨量纲 | `(CLOSE + HIGH + LOW) / 3 * VOLUME` 含 `AdjPrice * AdjVolume` 跨量纲乘法。 |
| Alpha#154 | 跨量纲 | `(VWAP - MIN(VWAP, 16)) < CORR(VWAP, MEAN(VOLUME, 180), 18)` 将 `AdjPrice` 与 `Number` 直接比较。 |
| Alpha#157 | 跨量纲 | `DELTA(CLOSE - 1, 5)` 将 `AdjPrice` 与无量纲常数 `1` 相减（同 WQ101 Alpha#29）。 |
| Alpha#163 | 跨量纲 | `(-RET) * MEAN(VOLUME, 20) * VWAP * (HIGH - CLOSE)` 含 `AdjVolume * AdjPrice * AdjPrice`。 |
| Alpha#164 | 跨量纲 | `1 / (CLOSE - DELAY(CLOSE, 1))` 含 `Number / AdjPrice`，且 `where` 分支混用。 |
| Alpha#165 | 算子 | 缺少窗内累计和极值算子 `SUMAC`（48 日 R/S 极差统计）。 |
| Alpha#170 | 跨量纲 | `RANK(1 / CLOSE)` 含 `Number / AdjPrice` 倒数运算（同 WQ101 Alpha#47）。 |
| Alpha#173 | 跨量纲 | `SMA(SMA(SMA(LOG(CLOSE), 13, 2), 13, 2), 13, 2)` 对 `AdjPrice` 直接取对数并与 `AdjPrice` 相加。 |
| Alpha#180 | 跨量纲 | `where` 分支混用 `Number`（`-TSRANK(...) * SIGN(...)`）与 `AdjVolume`（`-VOLUME`）。 |
| Alpha#181 | 跨量纲 | 将无量纲收益率与 `(BANCHMARKINDEXCLOSE - MEAN(...))^2` 相减，并对 `AdjPrice` 取平方/立方。 |
| Alpha#182 | 数据 | 缺少基准指数开盘价字段 `bench_open`（`BANCHMARKINDEXOPEN`）。 |
| Alpha#183 | 算子 | 缺少窗内累计和极值算子 `SUMAC`（24 日 R/S 极差统计）。 |
| Alpha#191 | 跨量纲 | `CORR(MEAN(VOLUME, 20), LOW, 5) + (HIGH + LOW) / 2 - CLOSE` 将 `Number` 与 `AdjPrice` 直接相加。 |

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

---

## 四、因子引擎可选增强待办

- [ ] **原生 `ts_sum(x, d)` / `ts_cov(x, y, d)` / `log(x)` 一等算子**
  - **现状**：当前可通过 `ts_mean(x, d) * d`、`ts_corr * ts_std * ts_std`（无量纲输入）与 `log1p(x - 1.0)` 在无缺失场景下等价实现，但 `ts_sum` 在窗口含停牌缺失日时与 `ts_mean * d` 存在缩放口径差异，建议后续作为一等算子补充。
