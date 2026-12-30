# 因子评测设计

> **部分设计已被替代**。旧程序入口与执行拓扑以[远程 CLI](external-repo-cli.md)、[任务与算力模型](task-compute-model.md)、[快照与缓存隔离](snapshot-isolation-and-equivalence.md)为准。历史示例仅供追溯。

本文档定义 QSuite 因子评测库（`crates/qsuite-eval`）的职责边界、评测股票池过滤规则、基于 WorldQuant 改造的 A 股纯多头固定本金模拟流程、开盘对开盘（Open-to-Open，可选 VWAP）收益率口径，以及 IC/IR 与组合超额指标计算公式。因子面板求值遵循[因子表达与计算设计](factor-compute.md)，评测成绩持久化与命令行编排见[因子存储与命令行工具 qfactor 设计](factor-store.md)。

## 设计状态与变更约定

本文档记录因子评测库当前确定的工程方案。后续在模拟规则核验或统计指标使用过程中，若发现过滤条件、模拟步骤或指标口径需要调整，应先提出修改建议与原因，**经用户确认后再修改文档与代码**。

## 1. 定位与模块边界

`qsuite-eval` 输入已通过静态检查的因子定义（`FactorSpec`）、本地数据集只读句柄及评测配置（`EvalConfig`），在内存中离线完成面板求值、组合模拟与统计汇总，返回无副作用的结构化报告 `FactorEvalReport`：

- **定位边界**：专注于无失真地测量因子本身的选股 Alpha（采用固定名义本金连续头寸分配、不执行整手股数截断、不扣减交易税费与滑点，仅统计换手率与单笔换手边际收益供研究者评估交易成本容量）；不依赖 SQLite 数据库或外部网络，既支持对已入库因子运行归档评测，也支持对标准输入传入的匿名因子直接执行无状态沙盒评测。
- **浮点隔离边界**：由于模拟过程涉及连续权重归一化、线性衰减与相关系数统计，在 `qsuite-eval` 内部的统计模拟子模块局部显式声明 `#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]` 使用 `f64`，不触碰行情存储、真实订单价格或账户资金记账路径。

[CNE5 风格与纯 Alpha 诊断](cne5.md#2-信号诊断)复用 A 股评测面板和样本段。计算由 `qworker` 调用 `qsuite-eval` 和 `qsuite-risk-cne5` 完成，结果单独归档。`qsuite factor cne5` 默认采用开盘到开盘口径，可用 `--ret-kind c2c` 切换到收盘到收盘。普通评测和入池规则保持原有口径。

## 2. 评测股票池与收益率基准价

### 2.1 股票池定义与掩码应用

评测支持两类基础股票池（`UniverseSpec`）：

1. **指数动态成分池**：指定宽基指数代码（默认 `000300.SH`），在每个交易日按 `in_date <= t` 且（`out_date` 为空或 `t < out_date`）还原当日在任成分股。
2. **全市场过滤池**：指定品种类别（全市场 A 股 `all-stock` 或场内 ETF `all-etf`），选取交易日 $t$ 处于 `[list_date, delist_date)` 内且已上市满 `min_list_days`（默认 `60` 个自然日）的全部证券。

股票池掩码分两处生效：

- **截面算子掩码（`UniverseMask`）**：由基础股票池叠加当日 `trade_status = Trading` 生成 `T × N` 布尔矩阵传入 `qsuite-factor`，限定所有 `cs_*` 截面算子仅在池内正常交易证券上计算。
- **收盘可投资集合 $\mathcal{U}_{t-1}$**：在观察日 $t - 1$ 收盘生成次日目标权重前，在 `UniverseMask` 基础上进一步剔除以下证券：
  - 当日 `risk_status != Normal`（即 `ST` 或 `Delisting` 退市整理期）；
  - 当日因子值 $\text{output}_{t-1, i}$ 非有限值（`NaN` / `Inf`）；
  - 当 `--neutralize` 设为 `sector` 或 `industry` 时，在 `SecurityIndustry` 表中查不到观察日 $t - 1$ 有效行业记录（`in_date <= t - 1` 且 `out_date` 为空或 `t - 1 < out_date`）的证券（此类证券在 `market` 或 `none` 模式下不受影响、正常保留）。
  观察日 $t - 1$ 当日涨跌停的证券正常保留在 $\mathcal{U}_{t-1}$ 内参与权重计算，次日执行日 $t$ 若遇涨跌停无法成交则在 3.2 节第 6 步按头寸冻结处理。

### 2.2 开盘对开盘（Open-to-Open）收益率口径

对齐 WorldQuant 原版 `Delay = 1` 规则，观察日 $t - 1$ 收盘算出的信号默认在交易日 $t$ 开盘按开盘价换仓，并持有至下一交易日 $t + 1$ 开盘换仓（同时支持通过 `--exec-price vwap` 切换为按全天成交均价换仓）：

1. **结算基准价 $P_{\text{exec}}(u, i)$**：
   - 若证券 $i$ 在交易日 $u$ 正常交易（`trade_status = Trading` 且 `volume > 0`）：默认 `open` 模式取当日累计后复权开盘价 `adj_open(u, i)`，`vwap` 模式取累计后复权成交均价 `adj_vwap(u, i)`；
   - 若证券 $i$ 在交易日 $u$ 全天停牌或已在此前退市摘牌，回退取截至 $u$ 最近一条有效日线的累计后复权收盘价 `adj_close`（保证停牌前最后一段日内盈亏与复牌后跳空盈亏在多日连乘下首尾严密衔接、不重不漏）。
2. **单期持仓收益率**：交易日 $t$ 持有的头寸跨越 $[t,\ t + 1]$ 窗口，实现的个股收益率为：
   $$r_{i, t} = \frac{P_{\text{exec}}(t + 1,\ i)}{P_{\text{exec}}(t,\ i)} - 1.0$$
   在评测日期区间 `[eval_start, eval_end]`（开市交易日索引 $0 \dots M - 1$）内，最后一个交易日 $M - 1$ 仅用于提供结算终点价格 $P_{\text{exec}}(M - 1, i)$，实际产生持仓损益的交易日为 $t \in [0,\ M - 2]$（要求评测区间至少包含 `2` 个开市交易日，且向前额外加载 1 个交易日以获取首日 $t = 0$ 所需的观察日信号 $\text{output}_{-1, i}$）。

## 3. 测试组合构建与结算（WorldQuant 六步多头改造方案）

### 3.1 改造背景与对冲逻辑

WorldQuant 原版模拟器同时持有等额多头与空头（如多头 `+$10M`、空头 `-$10M`），由空头自动对冲市场与行业涨跌（Beta）。针对缺乏个股做空工具的 A 股市场，保留原版前 5 步权重构造流程不变，仅在第 6 步结算层做两项对称调整：

1. **以等额股票池均值替代空头对冲市场 Beta**：只保留正权重多头头寸 $D^+_{i, t}$，结算时每笔多头头寸减去当日候选股票池均值收益 $\bar{r}_t$（等价于做多因子选出的股票组合、同时做空等额的股票池等权基准），消除牛市虚高与熊市拖累。
2. **行业中性化下的行业 Beta 对齐**：所有中性化统一由评测框架执行，因子表达式本身无需编写分组中性化逻辑。当第 3 步开启行业中性化（`sector` 申万一级行业或 `industry` 申万二级行业去均值）时，波动幅度大的行业在截掉空头后其正权重之和会高于低波动行业，若统一减全市场均值会混入行业偏离收益；因此在结算层让每只多头持仓直接减去**其所属行业当日的池内等权均值收益 $\bar{r}_{g(i), t}$**，在评测层闭环消除行业敞口。

### 3.2 六步计算流程

对每个持仓交易日 $t \in [0,\ M - 2]$，依次执行以下六步：

1. **股票池过滤（Universe）**：读取前一交易日 $t - 1$ 收盘的可投资集合 $\mathcal{U}_{t-1}$，不在 $\mathcal{U}_{t-1}$ 内的证券当期不分配新权重。
2. **信号延迟（`Delay = 1`）**：取观察日 $t - 1$ 收盘后的因子输出 $\alpha_{i, t} = \text{output}_{t-1, i}$（$i \in \mathcal{U}_{t-1}$）。
3. **截面中性化（Neutralization）**：按 `--neutralize` 参数对 $i \in \mathcal{U}_{t-1}$ 执行去均值（从 `SecurityIndustry` 表按观察日 $t - 1$ 匹配 `in_date <= t - 1` 且 `out_date` 为空或 `t - 1 < out_date` 的有效记录）：
   - `sector`（股票池默认）：按申万一级行业 $g(i)$ 分组减去同行业池内算术均值 $\alpha^{(1)}_{i, t} = \alpha_{i, t} - \bar{\alpha}_{g(i), t}$（组内有效样本少于 `2` 只时该组置 `0.0`）；
   - `industry`：按申万二级行业 $g(i)$ 分组减去同二级行业池内算术均值 $\alpha^{(1)}_{i, t} = \alpha_{i, t} - \bar{\alpha}_{g(i), t}$（组内有效样本少于 `2` 只时该组置 `0.0`）；
   - `market`（`all-etf` 池默认）：减去全池算术均值 $\alpha^{(1)}_{i, t} = \alpha_{i, t} - \frac{1}{|\mathcal{U}_{t-1}|} \sum_{j \in \mathcal{U}_{t-1}} \alpha_{j, t}$（$|\mathcal{U}_{t-1}| < 2$ 时置 `0.0`）；
   - `none`：不去均值，$\alpha^{(1)}_{i, t} = \alpha_{i, t}$。
4. **尺度归一化与单票截断（Scale & Truncation）**：
   - 归一化使截面绝对值之和为 `1.0`：$w^{(0)}_{i, t} = \alpha^{(1)}_{i, t} / \sum_{j \in \mathcal{U}_{t-1}} |\alpha^{(1)}_{j, t}|$（分母 `<= 1e-24` 时整行置 `0.0`）；
   - 若单票最大权重上限 $\tau = \text{truncation} > 0$（默认 `0.08`；在去均值多空对称口径下 $\sum_{w > 0} w_i = 0.5$，对应单票上限约为多头本金的 $2\tau$；若选 `none` 模式则按单边上限约束），将 $|w_{i, t}| > \tau$ 的元素截断至 $\pm \tau$，并在未触及上限的元素间重复执行去均值与绝对值归一化（最多迭代 `5` 次，若候选票数过少导致全部触顶则停止重放大）。
5. **线性时间衰减（Decay）**：
   - 当 `--decay` 参数 $d > 1$ 时（默认 `0` 表示不衰减），对每只证券过去 $d$ 个交易日第 4 步产出的权重（池外缺失视作 `0.0`）做线性加权移动平均：
     $$\tilde{w}_{i, t} = \frac{\sum_{k=0}^{d-1} (d - k) \cdot w_{i, t - k}}{d(d + 1) / 2}$$
     衰减后对当日 $i \in \mathcal{U}_{t-1}$ 再执行一次去均值与绝对值归一化（池外置 `0.0`）；当 $d \le 1$ 时直接取 $\tilde{w}_{i, t} = w_{i, t}$。
6. **A 股纯多头头寸映射、涨跌停冻结与超额结算**：
   - **固定本金多头映射**：设多头固定名义本金为 $B = \text{booksize}$（默认 `10,000,000` 元，单利恒定不随累计盈亏缩放）。取 $\tilde{w}_{i, t} > 0$ 的正半边归一化为多头权重 $w^+_{i, t} = \frac{\max(\tilde{w}_{i, t}, 0.0)}{\sum_j \max(\tilde{w}_{j, t}, 0.0)}$（分母 `<= 1e-24` 时全置 `0.0`；若某票 $w^+_{i, t}$ 因候选极少超过单票多头上限 $\min(2\tau, 1.0)$ 则钳制于该上限，剩余留空），目标多头头寸为：
     $$D^{\text{target}}_{i, t} = B \cdot w^+_{i, t}$$
   - **停牌与涨跌停头寸冻结**：设上一交易日实际多头头寸为 $D^+_{i, t-1}$（首日 $t = 0$ 前初值为 `0.0`），检查交易日 $t$ 的 `DailyBar`：
     - 证券已摘牌（`delist_date <= t`）：清零 $D^+_{i, t} = 0.0$；
     - 当日停牌无成交（`trade_status = Suspended` 或 `volume = 0`）：冻结 $D^+_{i, t} = D^+_{i, t-1}$；
     - 需新买或加仓（$D^{\text{target}}_{i, t} > D^+_{i, t-1}$）且触发涨停拒买（`has_price_limit = true`，默认 `open` 模式为 `open >= limit_up` 开盘涨停，`vwap` 模式为 `low >= limit_up` 全天一字涨停）：冻结 $D^+_{i, t} = D^+_{i, t-1}$；
     - 需减仓或清仓（$D^{\text{target}}_{i, t} < D^+_{i, t-1}$）且触发跌停拒卖（`has_price_limit = true`，默认 `open` 模式为 `open <= limit_down` 开盘跌停，`vwap` 模式为 `high <= limit_down` 全天一字跌停）：冻结 $D^+_{i, t} = D^+_{i, t-1}$；
     - 其余正常可成交情况：$D^+_{i, t} = D^{\text{target}}_{i, t}$。
   - **基准均值收益 $\bar{r}_{g(i), t}$**：当 `neutralize` 为 `sector` 或 `industry` 时，取 $\mathcal{U}_{t-1}$ 内同属该申万一级或二级行业证券在交易日 $t$ 的等权平均收益率 $\bar{r}_{g, t} = \frac{1}{|\mathcal{U}_{g, t-1}|} \sum_{j \in \mathcal{U}_{g, t-1}} r_{j, t}$；当 `neutralize` 为 `market` 或 `none` 时，取 $\mathcal{U}_{t-1}$ 全池等权平均收益率 $\bar{r}_t = \frac{1}{|\mathcal{U}_{t-1}|} \sum_{j \in \mathcal{U}_{t-1}} r_{j, t}$。
   - **当日超额损益与换手统计（不扣减交易费用）**：
     $$\text{PnL}^{\text{ex}}_t = \sum_i D^+_{i, t} \left(r_{i, t} - \bar{r}_{g(i), t}\right), \quad R^{\text{ex}}_t = \frac{\text{PnL}^{\text{ex}}_t}{B}$$
     当日双边换手成交额为 $\text{Traded}_t = \sum_i |D^+_{i, t} - D^+_{i, t-1}|$（首日 $t = 0$ 初始建仓不计入日均换手统计），双边日换手率为 $\text{tvr}^{(2)}_t = \text{Traded}_t / B$，单边日换手率为 $\text{tvr}^{(1)}_t = \text{Traded}_t / (2 B)$。

### 3.3 五分组对照模拟（`Q1`–`Q5`）

未指定 `--no-quantiles` 时，评测器同时将每日 $\mathcal{U}_{t-1}$ 内证券按第 3 步中性化后的信号 $\alpha^{(1)}_{i, t}$（以 `(val DESC, security_id ASC)` 全序决胜）等分为 `Q1`（最高 20%）至 `Q5`（最低 20%）五个子集（$|\mathcal{U}_{t-1}| < 5$ 时当期维持原头寸不变）。每组独立分配本金 $B$ 等权构建目标头寸，同样应用涨跌停/停牌冻结并减去相同的 $\bar{r}_{g(i), t}$ 计算各组单利日超额收益率，用于核验全截面分组单调性。

## 4. 评测指标计算公式

### 4.1 截面预测指标（IC、Rank IC 与 ICIR）

设 IC 前瞻步长为 $\Delta = \text{ic\_horizon}$（默认 `1` 个交易日；$\Delta > 1$ 时按步长 $\Delta$ 取非重叠观察日序列以消除重叠窗口自相关）。对满足 $t + \Delta \le M - 1$ 的观察日 $t - 1$：

1. **样本与远期收益率**：在 $\mathcal{U}_{t-1}$ 中剔除交易日 $t$ 停牌、`volume = 0` 或触发 3.2 节涨停拒买条件（实盘无法建仓）的证券，计算远期收益率 $R_{\text{fwd}}(t - 1, i) = P_{\text{exec}}(t + \Delta, i) / P_{\text{exec}}(t, i) - 1.0$。
2. **单期线性 IC 与 Rank IC**（有效样本数 $n_p < 10$ 时跳过该期）：
   - **线性 IC（`ic`）**：将当期信号 $\alpha^{(1)}_{i, t}$ 按截面中位数 $\pm 3 \times 1.4826 \times \text{MAD}$ 缩尾后，计算与 $R_{\text{fwd}}$ 的皮尔逊相关系数；
   - **秩 IC（`rank_ic`）**：将 $\alpha^{(1)}_{i, t}$ 与 $R_{\text{fwd}}$ 分别转为截面分位排名（并列取平均名次），计算两者的皮尔逊相关系数（即斯皮尔曼秩相关系数）。
3. **汇总统计量**（设有效统计期数为 $P$，对 IC 与 Rank IC 分别输出；$P < 2$ 或标准差 $s_x = 0$ 时依赖 $s_x$ 的项置 `null`）：
   - `mean`：均值 $\bar{x}$；
   - `std`：无偏样本标准差 $s_x$；
   - `ir`（单期不年化 ICIR）：$\bar{x} / s_x$；
   - `annualized_ir`（年化 ICIR）：$(\bar{x} / s_x) \times \sqrt{242 / \Delta}$；
   - `t_stat`：$t$ 统计量 $\bar{x} / (s_x / \sqrt{P})$；
   - `win_rate`：$x_p > 0$ 的期数占比。

### 4.2 多头超额模拟绩效指标（单利口径）

设持仓交易日总数为 $L = M - 1$（$t = 0 \dots L - 1$），年化交易日常数固定为 `242`，累计超额损益序列定义为 $C^{\text{ex}}(0) = 0$、$C^{\text{ex}}(k) = \sum_{t=0}^{k-1} \text{PnL}^{\text{ex}}_t$：

- **累计超额损益与收益率**：累计超额金额 $C^{\text{ex}}(L)$（元），累计超额收益率 $\text{TotalRet}^{\text{ex}} = C^{\text{ex}}(L) / B$；
- **年化超额收益率**：$\text{AnnRet}^{\text{ex}} = \bar{R}^{\text{ex}} \times 242 = \frac{C^{\text{ex}}(L)}{L \cdot B} \times 242$（同时输出未减基准的多头裸年化收益率 $\text{AnnRet}^{\text{raw}}$ 供对照）；
- **年化超额波动率**：$\sigma^{\text{ex}}_{\text{ann}} = s(R^{\text{ex}}) \times \sqrt{242}$（$L < 2$ 时置 `null`）；
- **超额信息比（`IR` / WorldQuant Sharpe）**：
  $$\text{IR} = \frac{\bar{R}^{\text{ex}}}{s(R^{\text{ex}})} \times \sqrt{242}$$
- **最大超额回撤与最长回撤天数**：最大回撤（占本金 $B$ 比例）$\text{MDD}^{\text{ex}} = \frac{1}{B} \max_{0 \le u \le v \le L} \left(C^{\text{ex}}(u) - C^{\text{ex}}(v)\right)$；最长回撤持续天数 `max_dd_days` 定义为 $C^{\text{ex}}(k)$ 低于前序历史最高点 $\max_{0 \le u \le k} C^{\text{ex}}(u)$ 的最长连续持仓交易日数；
- **收益回撤比（Calmar）与日胜率（`win_days_ratio`）**：$\text{Calmar} = \text{AnnRet}^{\text{ex}} / \text{MDD}^{\text{ex}}$（回撤为 `0` 时置 `null`）；日胜率为 $\text{PnL}^{\text{ex}}_t > 0$ 的交易日占 $L$ 的比例；
- **持仓覆盖度（`avg_long_count` / `avg_pool_count`）**：日均多头持仓只数（满足 $D^+_{i, t} > 0$ 的证券数均值）与日均候选池总只数（$|\mathcal{U}_{t-1}|$ 均值）；
- **换手率**：日均单边换手率 $\overline{\text{tvr}}^{(1)} = \frac{1}{L - 1} \sum_{t=1}^{L-1} \text{tvr}^{(1)}_t$ 与日均双边换手率 $\overline{\text{tvr}}^{(2)} = 2 \overline{\text{tvr}}^{(1)}$；
- **单笔换手边际收益（`margin_bps`，万分比基点）**：
  $$\text{Margin}_{\text{bps}} = \frac{\sum_{t=1}^{L-1} \text{PnL}^{\text{ex}}_t}{\sum_{t=1}^{L-1} \text{Traded}_t} \times 10000$$
  表示每发生 1 万元买卖换手平均赚取的毛超额元数（用于直接对比实盘税费滑点成本，判断超额收益厚度）；
- **WorldQuant Fitness**：$\text{IR} \times \sqrt{\frac{|\text{AnnRet}^{\text{ex}}|}{\max(\overline{\text{tvr}}^{(2)},\ 0.125)}}$；
- **交易受限统计**：涨停冻结笔数与受阻加仓金额占比、跌停冻结笔数、停牌冻结笔数；
- **分年度表现（`yearly_breakdown`）**：按自然年切分，每行输出与总表同构的列：年份、交易日数、`avg_long_count`、`avg_pool_count`、年度超额损益金额（`excess_pnl`）、年化超额收益率、超额 IR（Sharpe）、日均单边/双边换手率、年度最大超额回撤、`margin_bps` 与年度 Fitness。

### 4.3 五分组单调性指标

启用五分组模拟时，输出：

- `quantile_ann_excess_returns`：`Q1` 至 `Q5` 各组单利年化超额收益率与超额 IR；
- `top_bottom_spread_ann`：`Q1` 与 `Q5` 的年化超额收益率差值；
- `monotonicity_corr`：组序 `[5, 4, 3, 2, 1]` 与五组年化超额收益率序列的斯皮尔曼等级相关系数（严格单调递减 `Q1 > Q2 > Q3 > Q4 > Q5` 时为 `1.0`）。

### 4.4 评测配置指纹（`eval_config_hash`）

为区分同一因子在不同模拟参数或不同历史数据版本下的评测结果，`qsuite-eval` 对规范化后的评测条件（对齐后的实际起止开市日 `start_date`、`end_date`、行情库 `manifest.json` 的 `latest_trade_date`、`universe`、`min_list_days`、`neutralize`、`exec_price`、`truncation`、`decay`、`booksize`、`ic_horizon`、五分组开关及按键名排序后的参数覆盖表）计算 64 位小写十六进制 `SHA-256` 摘要 `eval_config_hash`，随 `FactorEvalReport` 一并返回供存储层去重归档。
