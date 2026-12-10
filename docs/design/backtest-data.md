# 回测历史数据结构设计

本文档定义 QSuite 沪深日线回测清洗后落地的业务数据结构、历史交易制度规则、数据不变量及本地 Parquet 物理存储规范。数据源选型与抓取清洗实现见[历史数据工具 qdata 设计](qdata.md)。

## 设计状态与变更约定

本文档记录当前阶段确定的数据模型，并非不可变更。后续在数据抓取清洗或回测引擎开发过程中，若发现业务数据结构或底层存储格式需要调整，应先提出修改建议与原因，**经用户确认后再修改文档与代码**。

## 适用范围与建模原则

### 品种与场景范围

面向沪深市场日线级量价交易与指数成分选股，覆盖三类品种（不包含北交所股票及北交所相关指数）：

- **沪深A股**：上交所、深交所的主板、创业板、科创板股票（含已退市股票）。
- **场内 ETF**：上交所、深交所上市的交易型开放式指数基金（含已终止上市/清盘基金）。
- **沪深宽基指数**：用于业绩基准对比、大盘择时及历史成分股池还原的指数。

### 建模原则

1. **原始事实与动态复权分离**：只存储未复权的真实成交价与客观权益事件；连续复权价格在回测观察日按需折算，避免未来函数及每次除权重写历史数据。
2. **时变状态带日期记录**：停牌、风险状态、涨跌停边界和指数成分归属均随时间变化，按交易日或生效区间保存，不放入静态证券档案。
3. **交易制度在清洗阶段固化**：最小变动价位、申报数量约束、结算周期及当日涨跌停价在清洗入库时确定，回测引擎直接消费确定字段，不内嵌历史规则变迁逻辑。

## 业务数据结构

清洗后的数据由 8 个业务实体组成。沪深A股和场内 ETF 作为可交易证券，共用基础档案、日度行情与权益事件结构；沪深A股额外维护申万行业分类与股本变动历史；宽基指数使用指数行情与历史成分股结构。

### 1. `TradingCalendar`（交易日历）

定义离散交易时间轴，用于推进回测时钟、定位相邻交易日及处理 `T+1` 持仓解锁。沪、深两市共用同一套开市日历。

- **主键**：`trade_date`
- **字段**：严格递增的开市日期 `trade_date`。

### 2. `SecurityInfo`（证券基础档案）

描述证券从上市到退市的固有身份与交易制度参数。必须包含已退市股票及已清盘摘牌 ETF，以消除幸存者偏差。

- **主键**：`security_id`

| 字段 | 含义与约束 |
| --- | --- |
| `security_id` | 统一证券标识（如 `600000.SH`、`000001.SZ`、`510300.SH`、`000300.SH`）。 |
| `security_type` | `Stock`（股票）、`ETF`（场内 ETF）或 `Index`（指数）。 |
| `exchange` | `SSE`（上交所）或 `SZSE`（深交所）。 |
| `board` | 主板（`Main`）、创业板（`ChiNext`）、科创板（`STAR`）、`ETF` 或 `Index`。 |
| `display_name` | 当前简称，仅用于展示，不作为历史状态判断依据。 |
| `list_date` | 上市日期（同一存续主体因重组/借壳直接变更证券代码时，按真实挂牌期严格切分：老代码保留原始上市日并将 `delist_date` 设为换码生效日，新代码将 `list_date` 设为换码启用首日，消除横截面双代码历史重叠）。 |
| `delist_date` | 退市、终止上市摘牌或换码注销生效日（须晚于 `list_date`，允许为非交易自然日），在市证券为空。 |
| `tick_size` | 最小变动价位（`Stock` 为 `0.01` 元，`ETF` 为 `0.001` 元；仅可交易证券有效，指数为空，下同）。 |
| `min_order_qty` | 买入最小申报数量（主板/创业板股票及场内 ETF 为 `100`，科创板股票为 `200`）。 |
| `order_qty_step` | 买入申报递增步长（主板/创业板股票及场内 ETF 为 `100`，科创板股票为 `1`；卖出不足最小单位的零股须一次性申报，由撮合层统一处理）。 |
| `settlement_cycle` | 回转交收制度，`T+1`（全部 A股、A股股票型 ETF）或 `T+0`（跨境、债券、黄金/商品、货币类 ETF）。 |
| `fee_type` | 费率类别，区分股票费率组（`Stock`，含卖出印花税、过户费与佣金）、普通 ETF 费率组（`ETF`，免印花税与过户费，仅收佣金）与货币 ETF 费率组（`MoneyMarketEtf`，免佣金、免印花税与过户费）。 |

### 3. `DailyBar`（可交易证券日度行情）

记录单只股票或场内 ETF 在单个交易日的行情与可交易性边界。

- **主键**：`(security_id, trade_date)`
- **覆盖约束**：可交易证券在左闭右开区间 `[list_date, delist_date)`（若 `list_date` 早于日历起点则自日历首日起）内的**每个交易日均保留一条记录**；摘牌生效日当天及之后不保留日线。全天停牌日显式保留记录并标记停牌，用于在数据校验时区分真实停牌与源数据漏采。

| 字段 | 含义与约束 |
| --- | --- |
| `security_id` | 对应 `SecurityInfo` 中的可交易证券标识。 |
| `trade_date` | 交易日期。 |
| `pre_close` | 交易所官方前收盘价（除权除息日为官方除权参考价），未复权，单位元。 |
| `open`、`high`、`low`、`close` | 当日开、高、低、收真实成交价，未复权，单位元，精度与 `tick_size` 一致。 |
| `volume` | 当日成交量，统一折算为**股**（股票）或**份**（ETF）。 |
| `amount` | 当日成交额，单位元。 |
| `trade_status` | 当日交易状态，区分正常交易（`Trading`）与全天停牌（`Suspended`）。 |
| `risk_status` | 三态枚举：`Normal`（正常）、`ST`（风险警示，含 ST 与 \*ST）、`Delisting`（退市整理期；换股吸收合并、换码注销、主动退市及交易类连续面值低于 1 元直接退市股票不进入退市整理期）；ETF 恒为 `Normal`。 |
| `has_price_limit` | 当日是否设涨跌幅限制（新股无涨跌幅限制期、`2021-01-01` 起退市整理期首日及历史特殊制度日为 `false`；换码承继启用首日不属于新股 IPO，除非命中特殊制度日否则为 `true`）。 |
| `limit_up`、`limit_down` | 清洗阶段按当日板块规则、`risk_status`、`pre_close` 及 `tick_size` 舍入计算的涨跌停价；`has_price_limit` 为 `false` 时置 `0` 且不限制成交价。 |

### 4. `CorporateAction`（除权除息与份额变动）

稀疏事件，仅在发生现金分红、送转股、配股、破产重整非对称除权、股权分置改革对价及 ETF 份额拆分或逆向合并的生效日存在记录。通过显式分离**客观派送/有偿认购条款**与**盘面参考价除权变动**，同时服务于账户真实权益记账与连续复权折算。

- **主键**：`(security_id, ex_date)`

| 字段 | 含义与约束 |
| --- | --- |
| `security_id` | 可交易证券标识（`Stock` 或 `ETF`）。 |
| `ex_date` | 除权除息、份额折算或对价到账生效日。 |
| `action_kind` | 五态枚举：`Ordinary`（常规现金分红、送红股、面向全体股东的资本公积转增）、`EtfSplit`（场内 ETF 份额拆分或逆向合并，可同日叠加分红）、`RightsIssue`（A 股有偿配股，可同日叠加分红送转）、`Restructuring`（破产重整转增等非对称除权：交易所下调 `pre_close`，但转增股全部或部分让渡给债权人/重整投资人，不按总股本扩张比无偿分给原股东）、`ShareReform`（股权分置改革对价等自然除权：原流通股东无偿获得送股/派现/缩股，但交易所当日不设除权参考价，`pre_close(t) == close(t-1)`）。 |
| `cash_dividend_per_unit` | 原股东无偿实得每股/每份税前现金分红（元），无派现为 `0`。 |
| `share_multiplier` | 原股东无偿实得份额乘数，无无偿份额变动为 `1.0`（如 10 送转 5 为 `1.5`，ETF 1 拆 2 为 `2.0`，ETF 2 合 1 为 `0.5`；纯配股固定为 `1.0`；破产重整若原股东零获配固定为 `1.0`，若方案向原公众股东分配了部分转增股则仅填原公众股东实际到账乘数）。 |
| `rights_ratio` | 每股可配售比例（仅 `action_kind = RightsIssue` 时 `> 0`，如 10 配 3 为 `0.3`；其余类别固定为 `0`）。 |
| `rights_price` | 配股认购价格，单位元（仅 `action_kind = RightsIssue` 时 `> 0`，精度与价格列一致；其余类别固定为 `0`）。 |
| `cum_adj_factor` | 自上市首日（基准 `1.0`）起的盘面连续累计后复权因子（`ROUND_HALF_UP` 至 10 位小数，自 `ex_date` 起生效直至下次权益变动）：常规除权、ETF 拆合、配股与破产重整除权按 $F(t) = F(t-1) \times \text{close}(t-1) / \text{pre\_close}(t)$ 递推；`ShareReform` 自然除权日（交易所未调整 `pre_close`）按理论除权参考价 $P_{\text{theo}}(t) = (\text{close}(t-1) - \text{cash\_dividend\_per\_unit}) / \text{share\_multiplier}$ 递推，即 $F(t) = F(t-1) \times \text{close}(t-1) \times \text{share\_multiplier} / (\text{close}(t-1) - \text{cash\_dividend\_per\_unit})$。 |

- **单行有效性约束**：
  - `Ordinary` 与 `ShareReform` 须满足 `cash_dividend_per_unit > 0` 或 `share_multiplier != 1.0`；`EtfSplit` 仅限 `ETF` 且须满足 `share_multiplier != 1.0`；`RightsIssue` 仅限 `Stock` 且须满足 `rights_ratio > 0`、`rights_price > 0`；
  - `Restructuring` 仅限 `Stock`，允许 `cash_dividend_per_unit = 0` 且 `share_multiplier = 1.0`（表达原股东零获配但交易所下调 `pre_close` 的真实稀释事件；若重整豁免除权且原股东零获配，则无价格跳空与持仓效应，不写入本表）。
- **账户记账口径**：在 `ex_date` 开盘前依次执行无偿权益入账与有偿配股认购（股票派现按中国 A 股法定差异化红利税率代扣，按持仓 FIFO 买入批次计算自然日持有期：$\le 30$ 日扣 20%、$31\sim 365$ 日扣 10%、$> 365$ 日免税；ETF 派现免税；支持通过回测配置显式关闭以对比税前口径）：
  1. **无偿派现与份额调整（全部类别通用）**：派现增加 $\Delta \text{cash}_{\text{div}} = \text{qty} \times \text{cash\_dividend\_per\_unit}$，无偿调整后整数份额为 $\text{qty}_1 = \lfloor \text{qty} \times \text{share\_multiplier} \rfloor$；若产生不足 1 股/份的小数余量（含非整比例送转或 ETF 逆向合并碎股），按 $(\text{qty} \times \text{share\_multiplier} - \text{qty}_1) \times P_{\text{ref}}(t)$ 折算现金退回账户（`ShareReform` 取 $P_{\text{theo}}(t)$，其余取 $\text{pre\_close}(t)$）。破产重整原股东零获配时 `cash_dividend_per_unit = 0`、`share_multiplier = 1.0`，账户现金与股数均不变，真实承受盘面除权稀释损益，不会凭空多出股份。
  2. **配股有偿认购（仅 `RightsIssue` 触发）**：当 $\text{rights\_price} < \text{pre\_close}(t)$（折价有价值配股）时，最大可认购整数股数 $q_{\max} = \lfloor \text{qty} \times \text{rights\_ratio} \rfloor$，结合账户当时可用现金（含同日入账分红）计算实际认购股数 $q_{\text{sub}} = \min(q_{\max},\ \lfloor \text{available\_cash} / \text{rights\_price} \rfloor)$，扣减现金 $q_{\text{sub}} \times \text{rights\_price}$ 并将最终持仓更新为 $\text{new\_qty} = \text{qty}_1 + q_{\text{sub}}$（未认购部分自动作废；若配股价倒挂 $\text{rights\_price} \ge \text{pre\_close}(t)$ 则放弃认购 $q_{\text{sub}} = 0$）。
- **定点前复权折算**：撮合与资金扣减一律使用 `DailyBar` 的真实价格；策略计算连续量价指标时，在观察日 $T$ 对历史日 $t \le T$ 使用各自生效的累计后复权因子 $F(\cdot)$（以 `i128` 作为中间精度）动态计算：
  $$P_{\text{adj}}(t; T) = P_{\text{raw}}(t) \times \frac{F(t)}{F(T)}$$

### 5. `IndexDailyBar`（指数日度行情）

保存沪深宽基指数日线，用于业绩基准对比与大盘量价信号计算。

- **主键**：`(index_id, trade_date)`（`index_id` 对应 `SecurityInfo` 中 `security_type = Index` 的标识）
- **字段**：`index_id`、`trade_date`、`pre_close`、`open`、`high`、`low`、`close`、`volume`、`amount`。

### 6. `IndexConstituent`（指数历史成分股）

记录宽基指数成分股的纳入与剔除历史，用于还原任意历史交易日的真实成分股池。

- **主键**：`(index_id, security_id, in_date)`
- **字段**：`index_id`、`security_id`、`in_date`（纳入生效日）、`out_date`（剔除生效日，仍在成分内为空）。交易日 $t$ 的有效成分满足左闭右开条件：`in_date <= t` 且（`out_date` 为空或 `t < out_date`）。
- **换股吸收合并过渡期口径**：当原成分股因被换股吸收合并先行终止上市、合并方新股稍后挂牌上市时，空窗期内二级市场客观上仅有 `N - k`（单股合并为 `N - 1`，同批多股合并按实际先摘牌股数递减）只在市成分股，保留真实的在市样本集合，自合并方新股上市或调样生效日起补入恢复额定样本数。

### 7. `SecurityIndustry`（证券申万行业分类）

记录沪深 A 股（`security_type = Stock`，含已退市股票）所属的申万行业两级分类及生效区间，用于因子评测与组合构建中的行业中性化。场内 ETF 与宽基指数不写入本表。

- **主键**：`(security_id, in_date)`
- **字段**：
  - `security_id`：对应 `SecurityInfo` 中 `security_type = Stock` 的证券标识；
  - `in_date`：行业归属生效日（允许为上市日等非交易自然日）；
  - `out_date`：行业归属失效日（当前未变更或直至退市未变更为空 `null`）；交易日 $t$ 的有效行业满足左闭右开条件 `in_date <= t` 且（`out_date` 为空或 `t < out_date`），同一证券的多段区间互不重叠。仅获取到静态行业快照的证券填 `in_date = list_date`、`out_date = null`；
  - `sector`：申万一级行业名称（31 类，非空字符串，如 `"银行"`、`"电子"`、`"医药生物"`）；
  - `industry`：申万二级行业名称（134 类，非空字符串，如 `"股份制银行"`、`"半导体"`、`"化学制药"`；早年退市老股若源端仅能映射至一级行业，回退填同名一级行业并记审计日志）。
- **缺失行业边界**：对刚上市尚未分配申万行业的新股空窗期，或所有公开源均无可靠行业记录的极早期退市老股/特殊品种，对应时段在 `SecurityIndustry` 中不写入记录（由构建审计日志留痕），禁止设置 `"未分类"` 或 `"其他"` 等兜底伪行业将无关联股票混入同一分组。

### 8. `ShareCapital`（证券股本变动历史）

稀疏快照表，记录沪深 A 股（`security_type = Stock`，含已退市股票）在每次股本变动生效日（含首发上市、送转、增发、配股、限售股解禁、可转债转股、股权激励行权及回购注销等）后的总股本与流通 A 股股本绝对值，供因子引擎按 Point-in-Time 派生总市值（`cap`）与流通市值（`circ_cap`）。场内 ETF 与宽基指数不写入本表。

- **主键**：`(security_id, change_date)`（按 `(security_id, change_date)` 严格升序排列）。
- **字段**：
  - `security_id`：对应 `SecurityInfo` 中 `security_type = Stock` 的证券标识；
  - `change_date`：股本变动生效日（`DATE32`，允许为非交易自然日；须满足 `change_date <= latest_trade_date`，杜绝未来解禁计划泄露）；
  - `total_shares`：生效日当日总股本（`INT64`，单位：股，严格 `> 0`）；
  - `circulating_shares`：生效日当日已上市流通 A 股股本（`INT64`，单位：股，满足 `0 <= circulating_shares <= total_shares`）。
- **Point-in-Time 查询口径**：任意交易日 $t$ 取该证券满足 `change_date <= t` 的最近一条记录的 `total_shares` 与 `circulating_shares`；当日总市值 $= \text{raw\_close}(t) \times \text{total\_shares}(t)$，流通市值 $= \text{raw\_close}(t) \times \text{circulating\_shares}(t)$（若 `circulating_shares = 0` 或当日停牌则流通市值置缺失）。

## 涨跌停制度与清洗校验约束

### 1. 涨跌停历史制度与定点舍入规则

涨跌停价按十进制四舍五入（`ROUND_HALF_UP`，禁止使用二进制浮点乘法或银行家舍入）对齐至证券的 `tick_size`：

- **无涨跌幅限制日**（`has_price_limit = false`，`limit_up = 0`，`limit_down = 0`）：
  1. `1996-12-16` 之前的所有交易日；
  2. 科创板（`2019-07-22` 起）、创业板注册制（`2020-08-24` 起）及主板全面注册制（`2023-04-10` 起上市新股）IPO 上市后的前 5 个交易日（存续主体换码承继启用新代码除外）；
  3. 其他时期股票 IPO 上市首日（第 1 个交易日，存续主体换码承继启用新代码除外）；
  4. `2021-01-01` 起（2020 年末沪深退市新规实施后）退市整理期首个正常交易日（`2021-07-01` 前整理期最长 30 个交易日，之后最长 15 个交易日；`2021-01-01` 前退市整理期首日仍设常规涨跌幅限制）；
  5. 股改复牌、增发或重组新增股份上市首日、重整/恢复上市及早期 PT 股等交易所不设涨跌幅限制的历史特殊制度日（须经多源交叉核实后显式标记）。
- **常规有涨跌幅限制日**（`has_price_limit = true`）：
  - `Main`：`Normal` 与 `Delisting`（受限交易日）为 ±10%（`2007-01-08` 起尚未完成股权分置改革的 `S` 前缀非 ST 股票在完成股改复牌前为 ±5%）；`ST` 在 `2026-07-06` 前为 ±5%，`2026-07-06` 起为 ±10%；
  - `ChiNext`：`2020-08-24` 前同同期 `Main`；`2020-08-24` 起 `Normal`、`ST`、`Delisting`（受限交易日）均为 ±20%；
  - `STAR`：`Normal`、`ST`、`Delisting`（受限交易日）均为 ±20%；
  - `ETF`：跟踪创业板或科创板相关指数的 ETF 为 ±20%，其余场内 ETF 为 ±10%。

### 2. 数据不变量

清洗后的数据在落盘发布前必须满足以下不变量：

1. **引用与日历完备性**：所有记录引用的证券均存在于 `SecurityInfo`，日期均属于 `TradingCalendar`（`list_date`、`delist_date`、`SecurityIndustry` 的 `in_date`/`out_date` 及 `ShareCapital` 的 `change_date` 允许为非交易自然日）；可交易证券在 `[list_date, delist_date)` 内（受日历起止裁剪）的每个交易日有且仅有一条 `DailyBar`；`SecurityIndustry` 仅包含 `Stock` 证券且同一证券各生效区间左闭右开互不重叠；`ShareCapital` 仅包含 `Stock` 证券，主键 `(security_id, change_date)` 严格升序唯一，且满足 `change_date <= latest_trade_date`、`total_shares > 0`、`0 <= circulating_shares <= total_shares`。
2. **价格与成交合法性**：正常交易日（`Trading`）价格均为正且满足 `low <= open <= high`、`low <= close <= high`；`volume > 0` 时，计入源端成交额舍入误差（`1995-01-01` 前早期千元统计口径取 `±1000` 元，之后取 `±1` 元整数元舍入误差）及 `1996-12-16` 前按整手/十股统计忽略零股的成交量舍入误差（整百股取 `±50` 股，`1995-01-01` 前面值折算后整十股取 `±5` 股，其余取 `0`）后，折算成交均价区间在 `1995-01-01` 前须与 `[0.980 * low - tick_size, 1.020 * high + tick_size]` 相交，自 `1995-01-01` 起须与 `[0.995 * low - tick_size, 1.005 * high + tick_size]` 相交；`has_price_limit` 为 `true` 时，四价落在 `[limit_down, limit_up]` 内（2002 年前深市采用收市均价计算涨跌停基准导致 ±2% 以内边界偏差的历史交易日，须经多源核实四价一致后调整当日 `limit_up` / `limit_down`）。全天停牌日（`Suspended`）`volume = 0`、`amount = 0`。
3. **除权参考价双向勾稽**：设容差 $\text{tol}$ 在 `1995-01-01` 前为 `0.05` 元、起为证券 `tick_size`；设前收基准区间 $P_0 \in [0.98 \cdot \text{close}(t-1),\ 1.02 \cdot \text{close}(t-1)]$（`2002-01-01` 前深市兼容收市均价基准）或 $P_0 = \text{close}(t-1)$（其余情形）。在正常交易日（`Trading`）发生 `CorporateAction`（设 $d = \text{cash\_dividend\_per\_unit}$、$m = \text{share\_multiplier}$、$r = \text{rights\_ratio}$、$P_{\text{sub}} = \text{rights\_price}$）时，官方 `pre_close(t)` 与前收基准 $P_0$ 须按 `action_kind` 满足：
   - `Ordinary`：股票在 `2008-07-01` 前兼容股权分置时期非流通股同股不同权分红及股改定向转增流通股比例取 $\alpha_d, \alpha_m \in [0.10, 1.00]$，`2008-07-01` 起计入回购专户股份不参与分派取 $\alpha_d = \alpha_m = \alpha \in [0.90, 1.00]$（ETF 固定取 `1.0`），满足 $\text{pre\_close}(t)$ 落在 $\text{ref}(P_0, \alpha_d, \alpha_m) = (P_0 - d\alpha_d) / (1 + (m - 1)\alpha_m) \pm \text{tol}$ 的端点包络区间内；
   - `EtfSplit`：交易所按折算后基金份额净值确定复牌官方 `pre_close`（且同日派现 $d$ 可能按折算前或折算后份额口径计息），兼容折算前二级市场折溢价及折算停牌日净值波动，满足存在 $\text{ref} \in \{(\text{close}(t-1) - d) / m,\ \text{close}(t-1) / m - d\}$ 使得 $\text{pre\_close}(t) \in [0.92 \cdot \text{ref} - \text{tol},\ 1.08 \cdot \text{ref} + \text{tol}]$；
   - `RightsIssue`：兼容早年非流通股放弃配股及实际认购率差异，取有效配售比 $\beta \in (0, 1]$ 与分红送转系数 $\alpha_d, \alpha_m$（取值区间同 `Ordinary`），满足 $\text{pre\_close}(t)$ 落在 $\text{ref}(P_0, \alpha_d, \alpha_m, \beta) = (P_0 - d\alpha_d + r\beta \cdot P_{\text{sub}}) / (1 + (m - 1)\alpha_m + r\beta) \pm \text{tol}$ 的端点区间内；
   - `Restructuring`：豁免常规公式（交易所采用重整抵债/战投对价公式），但须满足 $|\text{pre\_close}(t) - \text{close}(t-1)| \ge \text{tick\_size}$；
   - `ShareReform`：满足交易所不设除权参考价约束 $|\text{pre\_close}(t) - \text{close}(t-1)| < \text{tol}$ 且 $\text{close}(t-1) > d$。
   反向完备性要求：`1996-12-16` 起任何满足 $|\text{pre\_close}(t) - \text{close}(t-1)| \ge \text{tick\_size}$ 的正常交易日，除经公告核实的重大资产重组业绩补偿股份定向回购注销（流通股东持股数不变但交易所按缩股后每股权益上调开盘参考价，`cum_adj_factor` 保持不变）外，必须存在 `action_kind != ShareReform` 的对应 `CorporateAction` 记录。

## 本地物理存储规范

### 1. 目录结构与分区方式

小体量表各存单个 Parquet 文件，全市场可交易证券日线按自然年切分文件，统一采用 `ZSTD` 压缩：

```text
<data_root>/
  manifest.json                                    # 唯一原子快照指针（版本、最新交易日、各表路径与校验摘要）
  raw/                                             # 外部数据源原始响应与元数据缓存（供离线重算清洗使用）
  logs/                                            # 每次采集清洗的审计与异常日志
  data/
    trading_calendar.<sha256_16>.parquet
    security_info.<sha256_16>.parquet
    security_industry.<sha256_16>.parquet
    share_capital.<sha256_16>.parquet
    corporate_action.<sha256_16>.parquet
    index_daily_bar.<sha256_16>.parquet
    index_constituent.<sha256_16>.parquet
    daily_bar/
      1990.<sha256_16>.parquet                     # 内部按 (security_id, trade_date) 升序排列
      ...
      2026.<sha256_16>.parquet
```

- **原始缓存隔离**：`raw/` 仅由数据采集与清洗阶段读写，用于避免重复请求外部接口并支持清洗规则变更后全量离线重跑；回测引擎只通过 `manifest.json` 定位并读取 `data/` 下的不可变 Parquet 文件。
- **读取裁剪**：指定回测起止日期时，从 `manifest.json` 筛选覆盖该年份区间的 `daily_bar` 分区文件路径并打开读取。
- **原子发布与增量更新**：产物先在同盘 `.staging/` 写入并校验，刷盘后移入 `data/` 下带内容哈希的不可变文件（绝不原地覆盖既有文件）；最后通过**单次原子 `rename` 切换 `manifest.json`** 完成全局发布，读端全程无锁且不受中间状态影响。往年日线分区冻结复用原有不可变路径，过期无引用文件由 GC 清理。

### 2. Parquet 列类型与定点精度

落盘数据不使用二进制浮点数。价格、金额、分红与复权因子统一采用 Parquet 原生十进制类型 `DECIMAL(18, S)`（总位数固定为 18，底层物理存储类型固定为 8 字节 `INT64`）：

| 字段类别 | 涵盖字段 | Parquet 逻辑/物理类型 | 精度与范围说明 |
| --- | --- | --- | --- |
| 日期 | `trade_date`、`list_date`、`delist_date`、`ex_date`、`in_date`、`out_date` | `DATE32`（`INT32`） | 自 `1970-01-01` 起的天数；在市证券 `delist_date` 与在任成分 `out_date` 存为 `null`。 |
| 价格与成交额 | `pre_close`、`open`、`high`、`low`、`close`、`limit_up`、`limit_down`、`tick_size`、`amount`、`rights_price` | `DECIMAL(18, 4)`（物理 `INT64`） | 单位 `0.0001` 元，整数上限约 100 万亿元，覆盖股票、ETF、指数点位、配股价及万亿级成交额。 |
| 分红、份额乘数与配股比例 | `cash_dividend_per_unit`、`share_multiplier`、`rights_ratio` | `DECIMAL(18, 8)`（物理 `INT64`） | 保留 8 位小数，无损容纳高精度每股派现、送转/ETF 份额折算比与配股比例。 |
| 累计复权因子 | `cum_adj_factor` | `DECIMAL(18, 10)`（物理 `INT64`） | 保留 10 位小数，整数上限近 1 亿倍，覆盖长期连乘拆股分红与缩股。 |
| 成交量 | `volume` | `INT64` | 股或份，容纳百亿份级单日 ETF 成交量。 |
| 申报数量参数 | `min_order_qty`、`order_qty_step` | `INT32` | 买入最小申报量与步长；指数存为 `null`。 |
| 布尔标志 | `has_price_limit` | `BOOLEAN` | 当日是否设涨跌幅限制。 |
| 标识、分类与枚举 | `security_id`、`index_id`、`display_name`、`sector`、`industry` 及各类状态/分类枚举 | `STRING`（字典编码） | Rust 加载时校验受控取值并映射为强类型 `enum` 或字典字符串与连续整数内部 ID。 |

枚举列的 Parquet 字符串字面量固定如下：

| 字段 | 允许的字符串字面量 |
| --- | --- |
| `security_type` | `"Stock"`、`"ETF"`、`"Index"` |
| `exchange` | `"SSE"`、`"SZSE"` |
| `board` | `"Main"`、`"ChiNext"`、`"STAR"`、`"ETF"`、`"Index"` |
| `settlement_cycle` | `"T+1"`、`"T+0"`（`Index` 填 `""`） |
| `fee_type` | `"Stock"`、`"ETF"`（`Index` 填 `""`） |
| `trade_status` | `"Trading"`、`"Suspended"` |
| `risk_status` | `"Normal"`、`"ST"`、`"Delisting"` |
| `action_kind` | `"Ordinary"`、`"EtfSplit"`、`"RightsIssue"`、`"Restructuring"`、`"ShareReform"` |
