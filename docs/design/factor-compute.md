# 因子表达与计算设计

> **部分设计已被替代**。旧程序入口与执行拓扑以[远程 CLI](external-repo-cli.md)、[任务与算力模型](task-compute-model.md)、[快照与缓存隔离](snapshot-isolation-and-equivalence.md)为准。历史示例仅供追溯。

本文档定义 QSuite 因子计算库（`crates/qsuite-factor`）的职责范围、因子 TOML 定义格式与公式指纹、内置数据字段与加载规则、表达式语法与类型检查，以及算子语义与顺序求值机制。底层历史数据遵循[回测历史数据结构设计](backtest-data.md)。

## 设计状态与变更约定

本文档记录因子表达与面板计算当前确定的工程方案。后续在算子实现或策略接入过程中，若发现文件格式、类型规则或算子边界定义需要调整，应先提出修改建议与原因，**经用户确认后再修改文档与代码**。

## 1. 定位与范围边界

`qsuite-factor` 负责将声明式因子定义在本地历史行情上求值为每日每只证券的截面因子分值面板，供[因子评测设计](factor-eval.md)、[因子存储与命令行工具 qfactor 设计](factor-store.md)及后续多因子选股策略共用：

- **数据输入范围**：仅读取[回测历史数据结构设计](backtest-data.md)中的行情、行业、股本与证券历史表（`TradingCalendar`、`SecurityInfo`、`SecurityIndustry`、`ShareCapital`、`DailyBar`、`CorporateAction`、`IndexDailyBar`、`IndexConstituent`），覆盖日线量价、除权事件、申万一/二级行业归属、股本与市值、涨跌停与风险状态及宽基指数行情，不引入财报或分钟线数据。
- **观察时点与因果边界**：每个交易日 $T$ 的因子求值对应当日**收盘后**观察时点，公式引用的当日 `close`、`high`、`vwap` 等均为 $T$ 日已收盘的确定历史事实；产出的因子分值仅用于下一交易日 $T+1$ 及之后的交易执行与远期收益统计，避免同日成交未来函数。
- **职责边界**：仅负责面板加载、表达式解析、静态类型检查、预热窗口推导与向量化算子求值；不涉及目标持仓构建、订单撮合或绩效统计。
- **浮点隔离边界**：仅依赖 `qsuite-core` 与 `qsuite-store`。由于算子包含对数、开方、标准差与相关系数等连续统计运算，仅在 `qsuite-factor` 内部的面板算子计算子模块显式声明 `#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]` 使用 `f64`，不影响其他包的十进制精确算术约束。

## 2. 因子定义格式与公式指纹

### 2.1 纯公式 TOML 格式（`FactorSpec`）

因子定义文本（文件或标准输入流）采用 UTF-8 TOML 格式，仅包含计算逻辑（可选参数表与按序求值的分步表达式），不包含名称或文字说明等外部管理元数据：

```toml
[params]
window = 20
eps = 0.0001

[steps]
hl_spread    = "high - low"
upper_shadow = "where(hl_spread > eps * close, (high - max(open, close)) / hl_spread, 0.0)"
vol_ratio    = "volume / ts_mean(volume, window)"
pressure     = "ts_decay_linear(upper_shadow * vol_ratio, window)"
output       = "-cs_rank(pressure)"
```

各节定义与约束如下：

- `[params]`（可选）：命名数值常量表，取值为整数（`i64`）或有限浮点数（`f64`）。求值前允许由外部传入键值覆盖表替换同名参数值（覆盖值的整数/浮点类别须与原定义一致；覆盖不存在的参数名直接报错）；不允许出现未知顶层表或字段。
- `[steps]`（必填）：有序命名计算步（按书写顺序解析键值对）。
  - **顺序词法作用域（存量向后兼容）**：`[params]` 与 `[steps]` 仅要求合法标识符（`[A-Za-z_][A-Za-z0-9_]*`）且**同公式内不重名**（禁止 `[steps]` 覆盖 `[params]` 或前序 `[steps]`，禁止前向引用或非内置自引用）。编译期解析第 $k$ 步右侧表达式时，**先查局部环境**（`[params]` 与前序步骤），**再查 `BuiltinField`**，因此后续新增任何内置字段（含跨市场字段）都不会破坏历史已入库公式的解析、`expr_hash`、依赖字段集或求值结果。
  - **创作期按市场防撞名门禁**：新公式校验、挖掘预检及唯一落库口（`create_factor_in`）调用 `FactorSpec::reject_builtin_shadowing(market)`，拒绝 `[params]` / `[steps]` 中与当前目标 `market` 受支持的 `BuiltinField` 同名的局部定义；跨市场专属字段互不干扰。
  - 需要提取真实内置字段依赖的下游模块统一使用 `FactorSpec::referenced_builtins()` 或 `CheckedFactor::fields`（受 `scripts/check-invariants.py` 静态守卫约束）。
  - 最后一步的名称必须为 `output`，统一约定 `output` 数值越大代表看多优先级越高（反向指标直接在表达式中取负号）。

### 2.2 规范化公式指纹（`expr_hash`）

为在因子库中识别数学定义完全相同的公式（消除注释、空白符或中间变量改名带来的表面差异），编译器在类型检查通过后按以下规则生成 64 位小写十六进制 `SHA-256` 指纹 `expr_hash`：

1. 将 `[params]` 中的原定义默认值代入各步骤 AST，并将所有中间步骤按引用关系内联展开至根表达式 `output`（未被 `output` 依赖的冗余中间步骤自动消去）；
2. 将浮点字面量规范化（`-0.0` 归零为 `0.0`）并以 IEEE 754 64 位小端字节表示，整数字面量以 64 位有符号小端字节表示；
3. 按确定性前序遍历序列化展开后的 `output` AST 节点序列并计算 `SHA-256` 摘要。

## 3. 内置数据字段与加载规则

### 3.1 内置数据字段与内存布局

在加载区间（共 `T` 个递增开市交易日 × `SecurityInfo` 中按 `security_id` 升序排列的 `N` 只可交易股票与 ETF）上，公式可直接引用的内置字段全部由 6 张基础表确定性派生。其中数据形态为 `Panel` 的字段在内存中按行优先（`row-major`，同一交易日的 `N` 只证券连续排列）存储为长度为 `T * N` 的 `Vec<f64>`：

| 字段名 | 数据形态 | 值类型 | 派生口径与缺失值规则 |
| --- | --- | --- | --- |
| `open`, `high`, `low`, `close` | `Panel` | `AdjPrice` | 观察日动态前复权价（内部按累计后复权 $P_{\text{raw}}(t) \times F(t)$ 存算，并在截面算子与最终输出边界按观察日 $F(T)$ 还原为 $P_{\text{raw}}(t)\cdot F(t)/F(T)$）；未上市、已摘牌或当日 `trade_status = Suspended` 置 `NaN`。 |
| `vwap` | `Panel` | `AdjPrice` | 观察日动态前复权成交均价（内部按 $\text{clamp}(\text{amount}(t) / \text{volume}(t), \text{low}(t), \text{high}(t)) \times F(t)$ 存算，截面与输出边界按 $F(T)$ 还原）；停牌或 `volume = 0` 置 `NaN`。 |
| `volume` | `Panel` | `AdjVolume` | 观察日动态前复权成交量（内部按反向除权折算量 $V_{\text{raw}}(t) / F(t)$ 存算以消除送转跳变，截面与输出边界按 $F(T)$ 还原为当日股数尺度）；停牌置 `NaN`。 |
| `amount` | `Panel` | `Amount` | 当日未复权真实成交额（元）；停牌置 `NaN`。 |
| `cap`, `circ_cap` | `Panel` | `Amount` | Point-in-Time 总市值（`raw_close * total_shares`）与流通市值（`raw_close * circulating_shares`），单位元，由 `ShareCapital` 取 `change_date <= t` 最近记录派生；停牌、ETF 或无有效股本记录（及 `circulating_shares = 0` 时的 `circ_cap`）置 `NaN`。 |
| `raw_close`, `pre_close`, `limit_up`, `limit_down` | `Panel` | `RawPrice` | 当日真实成交收盘价、交易所当日除权前收盘参考价及涨跌停价；停牌置 `NaN`，且 `has_price_limit = false` 时 `limit_up`、`limit_down` 置 `NaN`。 |
| `has_price_limit`, `is_st` | `Panel` | `Bool` | 当日是否设涨跌幅限制、当日 `risk_status` 是否为 `ST`；未上市或已摘牌置缺失。 |
| `list_days` | `Panel` | `Number` | 自 `list_date` 起已上市自然天数（`trade_date - list_date`），未上市或已摘牌置 `NaN`。 |
| `bench_close` | `Series` | `AdjPrice` | 绑定基准指数（默认 `000300.SH`）来自 `IndexDailyBar` 的收盘点位序列（长度 `T`）。 |
| `bench_amount` | `Series` | `Amount` | 绑定基准指数的当日成交额序列（长度 `T`）。 |

### 3.2 复权口径选择与两类价格分工

面板连续量价对公式语义采用**观察日动态前复权**而非全区间静态前复权：静态前复权以区间结束日往前倒推，既隐含未来除权信息、每次新除权均需重写全部历史，又会使长期高分红证券在早年被压缩至极小值（引发精度丢失，按减法前复权甚至会出现负价格）。

[回测历史数据结构设计](backtest-data.md)定义的观察日 $T$ 动态前复权价与成交量分别为 $P_{\text{dyn\_fwd}}(t; T) = P_{\text{raw}}(t) \cdot F(t) / F(T)$ 与 $V_{\text{dyn\_fwd}}(t; T) = V_{\text{raw}}(t) \cdot F(T) / F(t)$。对于任意历史日 $t \le T$，累计后复权因子 $F(t)$ 仅由截至 $t$ 已生效的 `CorporateAction` 递推得出，不含未来信息。由于 `qsuite-factor` 中所有保持 `AdjPrice` / `AdjVolume` 类型的算子（加减、极值、数乘/数除、`where`、`ts_delay`、`ts_delta`、`ts_mean`、`ts_std`、`ts_max`、`ts_min`、`ts_decay_linear`、`ts_sma`）均对正实数缩放满足严格齐次性，引擎只需在加载时按累计后复权 $P_{\text{raw}}(t) \times F(t)$、$V_{\text{raw}}(t) / F(t)$ 存算一次并记录面板 `adj_factor`（$F_i(t)$）：

- 凡通过同类型比值、收益率、`ts_rank` 或 `ts_corr` 转为 `Number` 的分支，分子与分母中的单票常数 $F_i(T)$ 自动消去；
- 凡将 `AdjPrice` / `AdjVolume` 传入截面算子（`cs_rank`、`cs_zscore`、`cs_scale`）或作为最终 `output` 输出时，执行器在观察日 $T$ 自动对 `AdjPrice` 除以 $F_i(T)$、对 `AdjVolume` 乘以 $F_i(T)$，以 $O(N)$ 行级开销精确还原为观察日动态前复权尺度，与逐日重算历史窗口完全一致且无未来函数。

`AdjPrice` 与 `RawPrice` 按用途严格隔离：

- **连续量价与涨跌幅统一使用 `AdjPrice`**：均线、多日动量、振幅、上下影线、单日涨跌幅及观察日动态前复权价差均直接基于 `open`、`high`、`low`、`close`、`vwap` 计算（常规与重整除权日 $F(t) = F(t-1) \times \text{raw\_close}(t-1) / \text{pre\_close}(t)$，故 `ts_ret(close, 1)` 精确等于除权后的 `raw_close / pre_close - 1`；2005–2008 股改自然除权日交易所未调整 `pre_close`，$F(t)$ 按对价理论除权价递推以消除名义自然下跌断层）。
- **票面制度特征使用 `RawPrice`**：`raw_close`、`pre_close`、`limit_up`、`limit_down` 专用于刻画涨跌停板距离等盘面制度特征（如 `(limit_up - raw_close) / pre_close`）。

### 3.3 历史预热期推导与加载区间裁剪

当调用方请求计算目标日期区间 `[eval_start, eval_end]` 的因子值时，编译器先在 `[steps]` 展开后的抽象语法树（AST）上静态推导所需的历史预热交易日数 $W$：

1. **叶节点**（内置数据字段、字面量常量、`[params]` 参数）：$\text{warmup} = 0$；
2. **逐元素、条件与截面算子节点**：$\text{warmup}(\text{node}) = \max_k \text{warmup}(\text{child}_k)$；
3. **时序算子节点**：常规滚动或平移算子（窗口或步长为 $d$）满足 $\text{warmup}(\text{node}) = \max_k \text{warmup}(\text{child}_k) + d$；递推指数平滑算子 `ts_sma(x, n, m)` 在 $m = n$ 时不增加预热期，否则增加 $\min(\lceil 5n / m \rceil, 252)$ 个交易日（确保初始状态衰减至 $e^{-5} < 0.7\%$ 以下）。

最终所需预热交易日数为 $W = \text{warmup}(\text{output})$。数据加载时的日期裁剪规则：

- 在 `TradingCalendar` 中定位 `[eval_start, eval_end]` 内的开市交易日切片 $[i_{\text{start}}, i_{\text{end}}]$（若 `eval_start > eval_end`、该区间无开市交易日，或 `eval_end` 超出 `manifest.json` 的 `latest_trade_date`，直接报错退出）；
- 将实际加载起点向前扩展为 $i_{\text{load}} = \max(0,\ i_{\text{start}} - W)$，从 `<data_root>/manifest.json` 筛选覆盖 `[calendar[i_load], calendar[i_end]]` 年份范围的 Parquet 文件读取加载（若 `i_start < W`，即评测起点距数据集首日 `1990-12-19` 不足 $W$ 个交易日，不报错阻断，前段窗口样本不足的位置按第 5 节算子规则自然产出 `NaN`）；
- 求值完成后裁剪掉前段 $[i_{\text{load}}, i_{\text{start}})$ 预热行，仅向调用方返回 `[eval_start, eval_end]` 对应的行切片。

## 4. 表达式语法与类型检查

### 4.1 表达式语法与隐式对齐模型

表达式中不书写日期或证券下标，计算轴由算子类别隐式决定：算术与比较算子自动在同一 `(交易日, 证券)` 逐元素对齐计算；`ts_*` 时序算子自动沿每只证券自身的历史时间轴向前回溯；`cs_*` 截面算子自动在同一交易日的候选证券集合内横向计算。

单步公式采用无状态纯函数与算术中缀表达式子集：

- **字面量与标识符**：十进制整数字面量（如 `20`）、浮点字面量（如 `0.0001`、不支持 `NaN`/`Inf` 字面量）及字段/参数/前序步骤标识符。
- **中缀与前缀运算符**（优先级从高到低）：
  1. 一元正负号与逻辑非：`-x`、`!cond`（等价于 `neg(x)`、`not(cond)`）；
  2. 乘除：`x * y`、`x / y`（`/` 直接编译为带零除保护的 `safe_div(x, y)`）；
  3. 加减：`x + y`、`x - y`（等价于 `add(x, y)`、`sub(x, y)`）；
  4. 大小比较：`>`、`>=`、`<`、`<=`（等价于 `gt`、`ge`、`lt`、`le`）；
  5. 逻辑与或：`&&`、`||`（等价于 `and`、`or`）。
- **函数调用**：`func_name(arg1, arg2, ...)`，圆括号 `(...)` 同时用于改变运算优先级。

### 4.2 表达式类型检查的设计目的与规则

若将所有数值字段统一视为无差别的浮点数，许多语法合法但金融语义错误的公式会在无报错的情况下算出失真结果，常见错误包括：

- **不同物理单位直接加减**：如 `close + volume`；
- **复权价与票面制度价混算**：如 `(limit_up - close) / pre_close`（跨日复权价格类型与票面制度价格类型分离，防止历史除权窗口与票面价混算）；
- **带物理单位字段与无量纲常数直接加减**：如 `close + 1.0`（破坏齐次性与量纲一致性）；
- **对带单位字段直接取非线性函数造成量级漂移**：如 `log1p(amount)`、`sqrt(close)`（须先转为无单位比值）。

为在不加载行情数据的静态检查阶段（`qfactor check`）提前拦截上述错误，解析生成 AST 后，检查器自底向上为每个节点推导 `(数据形态, 值类型)`：

- **数据形态（Shape）**：`Panel`（二维 `T × N`）、`Series`（一维时间序列 `T`）、`Scalar`（标量常数）。
- **值类型（ValueType）**：布尔型 `Bool`，以及五种数值类型（带单位的 `AdjPrice`、`RawPrice`、`AdjVolume`、`Amount` 与无单位普通数值 `Number`）。

静态检查须满足以下全部约束，否则返回错误所在步骤名、字符偏移与不匹配原因：

1. **数据形态广播**：二元或三元逐元素算子中，`Scalar` 可向 `Series` 或 `Panel` 广播，`Series` 可沿证券轴向 `Panel` 广播。
2. **字面量与参数类型**：非零数字字面量及 `[params]` 数值参数均为 `(Scalar, Number)`；字面量 `0` / `0.0` 允许在比较运算及 `where` 分支中与任意数值类型对齐。
3. **加减与极值约束**：`add`、`sub`、`max`、`min`、`clip` 要求参与运算的各操作数为相同的数值类型（不含 `Bool`），输出保持该数值类型（由此静态拦截 `close + volume`、`limit_up - close`、`close + 1.0` 等跨类型加减）。
4. **乘除单位转换**：
   - `mul(x, y)`：要求至少一侧值类型为 `Number`，另一侧为任意数值类型 `U`，输出值类型为 `U`；
   - `safe_div(x, y)`：当 `x` 与 `y` 为相同数值类型 `U` 时输出 `Number`；当 `x` 为数值类型 `U`、`y` 为 `Number` 时输出 `U`；其余组合（如 `Number / AdjPrice` 或 `AdjPrice / AdjVolume`）报错拦截。
5. **非线性数学函数约束**：`sign`、`log1p`、`sqrt`、`power` 仅接受 `Number` 输入并输出 `Number`。对带单位字段应用非线性变换前，须先转为无单位比值（如 `log1p(amount / ts_mean(amount, 20))`）。
6. **时序窗口期约束**：所有 `ts_*` 算子的窗口长度参数 `d`（或 `ts_sma(x, n, m)` 的 `n`）必须是整数字面量或 `[params]` 中定义的整数参数，且取值落在 `1..=252` 内；`ts_sma(x, n, m)` 的平滑权重分子 `m` 须为整数字面量或整数参数且满足 `1 <= m <= n`；输入数据形态须为 `Panel` 或 `Series`。
7. **最终输出约束**：最后一步 `output` 的推导类型必须为数值型 `Panel`（`Number`、`AdjPrice`、`AdjVolume`、`RawPrice` 或 `Amount`，不含 `Bool`、`Scalar` 与 `Series`）；当 `output` 为 `AdjPrice` 或 `AdjVolume` 时，在评测区间切片输出前自动按观察日 $F_i(T)$ 还原为动态前复权尺度。

## 5. 算子定义与顺序求值

### 5.1 算子签名与缺失值规则

数值缺失统一以 `f64::NAN` 表示，布尔缺失在内部以三值掩码（`True` / `False` / `Missing`）表示：

| 类别 | 算子签名 | 语义与边界处理 |
| --- | --- | --- |
| 逐元素算术与尺度转换 | `add(x, y)`, `sub(x, y)`, `mul(x, y)`, `safe_div(x, y)`, `neg(x)`, `abs(x)`, `max(x, y)`, `min(x, y)`, `clip(x, lo, hi)`, `to_raw_number(x)` | 任一输入为 `NaN` 则输出 `NaN`；`safe_div(x, y)` 在 `\|y\| <= 1e-12` 时输出 `NaN`；`clip` 要求 `lo <= hi`。`to_raw_number(x)` 为显式脱量纲原语，要求 `x` 为数值型 `Panel`（输出 `(Panel, Number)`）：当 `x` 为 `AdjPrice` / `AdjVolume` 时按观察日 $F_i(T)$ 除以/乘以复权因子还原为当日名义数值后转为 `Number`，当 `x` 为 `RawPrice` / `Amount` / `Number` 时保留原值并转为 `Number`（用于外部论文跨量纲基准复现，`qfactor optimize` 自动挖掘默认禁用）。 |
| 逐元素非线性 | `sign(x)`, `log1p(x)`, `sqrt(x)`, `power(x, p)` | 输入输出均为 `Number`。`sign` 对正、负、零分别返回 `1.0`、`-1.0`、`0.0`；`log1p(x)` 在 `x <= -1.0` 时输出 `NaN`；`sqrt(x)` 在 `x < 0.0` 时输出 `NaN`；`power(x, p)` 按有符号幂 $\text{sign}(x) \cdot \|x\|^p$ 计算（`x = 0` 且 `p <= 0` 时输出 `NaN`）。 |
| 比较与条件 | `gt(x, y)`, `ge(x, y)`, `lt(x, y)`, `le(x, y)`, `and(a, b)`, `or(a, b)`, `not(a)`, `where(cond, t_val, f_val)` | 比较要求 `x`、`y` 为相同数值类型，任一侧为 `NaN` 时产出 `Missing`；`where` 在 `cond` 为 `Missing` 时输出 `NaN`，否则按布尔真假返回 `t_val` 或 `f_val`。 |
| 时序平移与聚合 | `ts_delay(x, d)`, `ts_delta(x, d)`, `ts_mean(x, d)`, `ts_std(x, d)`, `ts_max(x, d)`, `ts_min(x, d)`, `ts_decay_linear(x, d)`, `ts_product(x, d)`, `ts_sma(x, n, m)` | 除 `ts_product` 仅接受 `Number` 并输出 `Number` 外，其余输出保持输入数值类型。常规滚动算子仅沿过去 `[t - d + 1, t]` 自然交易日回溯（`ts_delay` 与 `ts_delta` 取 `t - d`）；若当日 `x[t]` 为 `NaN`（如停牌），输出置 `NaN`；滚动聚合要求窗口内非 `NaN` 样本数不少于 `ceil(0.6 * d)`（`ts_std` 为无偏样本标准差且有效样本不少于 `2`），`ts_decay_linear` 对窗口内有效样本按距今越近权重线性递增归一化加权，`ts_product` 计算窗口内有效样本连乘积（溢出置 `NaN`）。`ts_sma(x, n, m)` 为通达信/国泰君安口径递推平滑 $Y_t = Y_{t-1} + \frac{m}{n}(X_t - Y_{t-1})$（`1 <= m <= n <= 252`），按单只证券时间轴 $O(T)$ 递推：以首个有限样本初始化 $Y_{t_0} = X_{t_0}$；当日 `x[t]` 为 `NaN`（停牌）时当日输出 `NaN` 并保留前序递推状态供复牌日续算。 |
| 时序归一化与极值位置 | `ts_ret(x, d)`, `ts_rank(x, d)`, `ts_argmax(x, d)`, `ts_argmin(x, d)`, `ts_corr(x, y, d)` | 输出均为 `Number`。`ts_ret(x, d) = x[t] / x[t - d] - 1.0`（`x[t - d] <= 0.0` 或缺失时置 `NaN`）；`ts_rank` 返回 `x[t]` 在窗口有效样本中的分位排名 `[0.0, 1.0]`（并列值取平均名次，窗口有效样本全部相等时返回 `0.5`）；`ts_argmax` / `ts_argmin` 返回窗口 `[t - d + 1, t]` 内最大值/最小值首次出现的 1-based 相对位置（`1.0 ..= d`）；`ts_corr` 允许 `x`、`y` 为不同数值类型，要求有效配对样本数不少于 `max(2, ceil(0.6 * d))` 且两侧样本方差均大于 `1e-24`。 |
| 截面算子 | `cs_rank(x)`, `cs_zscore(x)`, `cs_scale(x)`, `cs_ind_neutralize_sector(x)`, `cs_ind_neutralize_industry(x)` | 要求 `x` 数据形态为 `Panel` 且为任意数值类型（`Number`、`RawPrice`、`Amount`、`AdjPrice` 或 `AdjVolume`）；输出均为 `(Panel, Number)`。当输入为 `AdjPrice` 或 `AdjVolume` 时，在观察日 $T$ 先逐元素除以/乘以当日累计后复权因子 $F_i(T)$ 还原为动态前复权尺度后再计算截面统计。求值时绑定调用方传入的当日评估股票池掩码 `UniverseMask`（`T × N` 布尔矩阵）：池外位置及 `x` 为 `NaN` 的位置直接输出 `NaN`，不计入截面统计样本；当日有效样本少于 `2` 时整行输出 `NaN`（`cs_zscore` 在有效样本少于 `2` 或标准差 `<= 1e-12` 时置 `0.0`）。`cs_rank` 将有效样本映射至 `[0.0, 1.0]`（并列取平均名次）；`cs_zscore` 先按截面中位数 $\pm 3 \times 1.4826 \times \text{MAD}$ 缩尾去极值，再减均值除以标准差；`cs_scale` 按 $\sum \|x_i\| = 1$ 缩放；`cs_ind_neutralize_sector` / `cs_ind_neutralize_industry` 分别按观察日 Point-in-Time 申万一级/申万二级行业分组去均值（无行业归属置 `NaN`，组内有效样本不足 `2` 只时该组置 `0.0`）。 |

### 5.2 分步顺序求值与缓冲区复用

类型检查通过后，编译器将 `[steps]` 按定义顺序展平为线性指令序列并统计每个中间变量的剩余引用计数。执行器按指令顺序依次求值：每条命名步骤仅计算一次并供后续步骤直接读取；当某个中间数组在最后一次被消费后引用计数归零，其底层 `Vec<f64>` 立即归还缓冲区池供后续步骤复用，控制峰值内存占用。

## 6. 多市场作用域（`MarketMask`）与静态类型拦截

为支持 A 股（`cn_a`）与加密货币（`crypto`）共享统一 AST 与求值引擎，同时防止跨市场语义误用，`BuiltinField` 与 `Op` 均通过单一真源 `supported_markets() -> MarketMask` 声明适用市场域：

- **`check_factor_for_market(&spec, market)`** 在静态检查阶段直接拦截越界字段与算子：
  - `cn_a` 拒绝 17 个加密专属字段（`funding_rate`、`mark_close`、`mark_high`、`mark_low`、`index_close`、`perp_basis`、`open_interest`、`oi_value`、`taker_buy_volume`、`taker_buy_quote`、`net_taker_vol`、`trade_count`、`top_long_short_ratio`、`long_short_ratio`、`taker_ls_vol_ratio`、`funding_cum_24h`、`is_perp`）。
  - `crypto` 拒绝 A 股专属字段（涨跌停、行业、股本、ST/停牌、ETF 份额等）与全部横截面算子（`cs_rank`、`cs_zscore`、`cs_scale`、`cs_ind_neutralize_sector`、`cs_ind_neutralize_industry`）。
- **窗口上限按市场动态缩放**（`max_window_for_market`）：`cn_a` 保持 `252`；`crypto` 提升至 `2880`（满足 `1h` 120 天 / `15m` 30 天回看）。
- **`FactorSpec::reject_builtin_shadowing(market)`** 仅拦截与目标 `market` 受支持的 `BuiltinField` 重名的局部 `[params]` / `[steps]` 定义，挂载于 `POST /factors/check`、`POST /factors`、LLM 挖掘 `precheck` 及唯一落库口 `create_factor_in`。存量公式编译期走顺序词法作用域（局部名优先于 `BuiltinField`），确保跨市场零串扰且新增字段永不破损历史公式。
- `GET /api/capabilities[?market=cn_a|crypto]` 直接读取 `supported_markets()` 输出每项字段与算子的 `markets` 列表。
