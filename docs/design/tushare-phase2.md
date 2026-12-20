# Tushare Pro Phase 2 事件驱动、指数权重与 ETF 份额扩展数据设计

> **部分设计已被替代**。原离线因子命令以[远程 CLI](external-repo-cli.md)、[项目首页](../../README.md)为准。历史示例仅供追溯。

本文档定义 QSuite 基于 Tushare Pro（5000 积分档位）二期扩展接入的 **4 个数据集分组（共 9 张业务表）** 的数据模型、Parquet 物理存储与定点精度规范、批量采集与冻结策略、不变量校验规则，以及 `qsuite-factor` 因子引擎新增内置字段与 PIT 投影语义。

Phase 1 架构、限流/自适应分页机制与安全规范遵循[Tushare Pro 基本面与资金面扩展数据设计](tushare-datasets.md)；基础行情与既有表遵循[回测历史数据结构设计](backtest-data.md)。

## 设计状态与变更约定

本文档记录 QSuite Tushare Pro Phase 2 扩展数据的正式工程设计。**Phase 2 全部 4 个数据集分组（9 张新表）及 `qsuite-factor` 14 个新增 PIT 事件/风控字段**已完成实现、全仓库测试与全历史数据实测校验。

---

## 1. 总体范围与数据集分组

Phase 2 复用 Phase 1 的 `TushareClient`（默认 `130ms` 自适应限流、按实际返回行数推进 `offset`、`.done.json` 原子断点续抓与 Token 脱敏），在 `qdata` 中新增 **4 个 `--only` 分组**，对应 **9 张 Parquet 表**：

| 数据集分组（`qdata --only`） | 对应业务表 | Tushare 源接口 | 采集粒度 | 起始年份 | 物理存储方式 |
| --- | --- | --- | --- | --- | --- |
| `forecast` | `Forecast`（业绩预告） | `forecast_vip` | 按报告期 `period` | `2005Q1` | 单文件 `data/forecast.<hash>.parquet` |
| | `Express`（业绩快报） | `express_vip` | 按报告期 `period` | `2005Q1` | 单文件 `data/express.<hash>.parquet` |
| `index-weight` | `IndexWeight`（指数历史权重） | `index_weight` | 按指数 + 自然年 | 各指数起点 | 单文件 `data/index_weight.<hash>.parquet` |
| `events` | `ShareFloat`（限售解禁） | `share_float` | 2006–2019 按自然月；2020–2023 按 3 天；2024+ 按单日（规避网下配售解禁高峰单窗超 10 万行 `offset` 上限） | `2006-01` | 单文件 `data/share_float.<hash>.parquet` |
| | `HolderTrade`（股东增减持） | `stk_holdertrade` | 按自然月 | `2008-01` | 单文件 `data/holder_trade.<hash>.parquet` |
| | `Repurchase`（股票回购） | `repurchase` | 按自然年 | `2011-01` | 单文件 `data/repurchase.<hash>.parquet` |
| | `PledgeStat`（股权质押） | `pledge_stat` | 按周度周五 `end_date` | `2014-01` | 按年分区 `data/pledge_stat/{YYYY}.<hash>.parquet` |
| | `HolderNumber`（股东户数） | `stk_holdernumber` | 按自然月 | `2005-01` | 单文件 `data/holder_number.<hash>.parquet` |
| `fund-share` | `FundShare`（场内 ETF 份额） | `fund_share` | 按交易日 `trade_date` | `2010-01-04` | 按年分区 `data/fund_share/{YYYY}.<hash>.parquet` |

---

## 2. 业务数据结构与单位标准化（全定点零浮点）

所有表仅保留 `security_id` 存在于 `SecurityInfo` 的沪深标的（过滤北交所 `*.BJ` 及无效代码），严禁出现二进制浮点数。

### 2.1 `Forecast`（业绩预告）

- **适用证券**：沪深 A 股（`Stock`，含退市股）。
- **主键**：`(security_id, end_date, ann_date)`（同日同时存在 `update_flag = 0/1` 时保留 `1`，不同 `ann_date` 均保留）。
- **单位换算**：Tushare 源端 `net_profit_min` / `net_profit_max` / `last_parent_net` 单位为**万元**，清洗入库统一乘以 `10_000` 转为**元**；`p_change_min` / `p_change_max` 为百分比，统一除以 `100` 存为小数。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `security_id` | `STRING` | 统一证券标识 |
| `end_date` | `DATE32` | 预告对应报告期 |
| `ann_date` | `DATE32` | 公告披露日（PIT 锚点；`ann_date <= latest_trade_date`） |
| `first_ann_date` | `DATE32`（可空） | 首次预告日 |
| `forecast_type` | `STRING`（字典编码） | 预告类型（预增/略增/扭亏/续盈/预减/略减/首亏/续亏/不确定等） |
| `p_change_min`、`p_change_max` | `DECIMAL(18, 6)`（可空） | 预计净利润变动幅度下限/上限（小数口径） |
| `net_profit_min`、`net_profit_max` | `DECIMAL(18, 4)`（可空） | 预计净利润下限/上限（元） |
| `last_parent_net` | `DECIMAL(18, 4)`（可空） | 上年同期归母净利润（元） |
| `update_flag` | `INT32` | `0` 初报，`1` 修正 |

### 2.2 `Express`（业绩快报）

- **适用证券**：沪深 A 股（`Stock`，含退市股）。
- **主键**：`(security_id, end_date, ann_date)`。
- **单位换算**：源端金额单位已为**元**；`diluted_roe`、`yoy_net_profit` 若为百分比字段统一除以 `100` 存为小数（注意实测 `yoy_net_profit` 在部分记录中为去年同期净利润绝对额或百分比，清洗时优先通过 `n_income` 与历史财报核对口径，设计中保留 `yoy_net_profit` 原始精确十进制或直接由 `n_income` 与 `FinancialReport` 派生同比，避免源端口径混杂）。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `security_id` | `STRING` | 统一证券标识 |
| `end_date` | `DATE32` | 报告期 |
| `ann_date` | `DATE32` | 公告披露日（`ann_date <= latest_trade_date`） |
| `revenue`、`operate_profit`、`total_profit`、`n_income` | `DECIMAL(18, 4)`（可空） | 营业收入、营业利润、利润总额、归母净利润（元） |
| `total_assets`、`equity_attr_p` | `DECIMAL(18, 4)`（可空） | 总资产、归母所有者权益（元） |
| `diluted_eps`、`bps` | `DECIMAL(18, 4)`（可空） | 摊薄每股收益、每股净资产（元） |
| `diluted_roe` | `DECIMAL(18, 6)`（可空） | 摊薄 ROE（小数口径，`/ 100`） |
| `update_flag` | `INT32` | `0` 初报，`1` 修正 |

### 2.3 `IndexWeight`（指数历史成分权重）

- **覆盖指数（7 只核心宽基）**：
  - `000016.SH`（上证50）、`000300.SH`（沪深300）、`000905.SH`（中证500）、`000906.SH`（中证800）、`000852.SH`（中证1000）、`399006.SZ`（创业板指）、`000688.SH`（科创50）。
  - 注：`con_code` 须存在于 `SecurityInfo`（`Stock`）；`index_id` 允许覆盖上述 7 只目标宽基（包含尚未写入 `IndexDailyBar` 的 `399006.SZ` 与 `000688.SH`）。
- **主键**：`(index_id, trade_date, security_id)`，严格升序唯一。
- **单位换算**：源端 `weight` 为百分比（如 `3.912` 表示 3.912%），统一除以 `100` 存为小数 `DECIMAL(18, 6)`（`0 <= weight <= 1`）。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `index_id` | `STRING`（字典编码） | 指数代码（如 `000300.SH`） |
| `trade_date` | `DATE32` | 权重公布/生效日期（存在于 `TradingCalendar`） |
| `security_id` | `STRING`（字典编码） | 成分股代码（存在于 `SecurityInfo`） |
| `weight` | `DECIMAL(18, 6)` | 成分权重（小数口径，`>= 0`） |

### 2.4 `ShareFloat`（限售股解禁）

- **适用证券**：沪深 A 股（`Stock`）。
- **主键**：`(security_id, float_date, ann_date, holder_name, share_type)` 去重后按 `(security_id, float_date, ann_date)` 聚合（同一股票同一解禁日+公告日若有多名股东同日解禁，按 `(security_id, float_date, ann_date)` 汇总 `float_share` 与 `float_ratio`，保持主键简洁且直接服务日频因子与风控）。
- **PIT 规则**：仅在 `ann_date <= T` 后，才允许策略提前预知未来 `float_date > T` 的待解禁计划（杜绝未公告解禁泄露）。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `security_id` | `STRING` | 统一证券标识 |
| `float_date` | `DATE32` | 限售股解禁上市日期 |
| `ann_date` | `DATE32` | 解禁公告日期（`ann_date <= latest_trade_date`；源端缺失时保守取 `float_date`） |
| `float_share` | `INT64` | 本次解禁股数（股，`>= 0`） |
| `float_ratio` | `DECIMAL(18, 6)`（可空） | 占总股本比例（小数口径，`/ 100`，`>= 0`） |

### 2.5 `HolderTrade`（股东增减持）

- **适用证券**：沪深 A 股（`Stock`）。
- **聚合口径与主键**：同一 `(security_id, ann_date, in_de, holder_type)` 若同日存在多笔明细，按 `(security_id, ann_date, in_de, holder_type)` 汇总变动股数与比例（加权平均价按股数加权），主键 `(security_id, ann_date, in_de, holder_type)` 严格升序唯一。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `security_id` | `STRING` | 统一证券标识 |
| `ann_date` | `DATE32` | 公告日期（`ann_date <= latest_trade_date`） |
| `in_de` | `STRING`（字典编码） | 方向枚举：`"IN"`（增持）或 `"DE"`（减持） |
| `holder_type` | `STRING`（字典编码） | 股东类型：`"G"`（高管）、`"P"`（个人）、`"C"`（公司） |
| `change_vol` | `INT64` | 变动股数（股，`>= 0`） |
| `change_ratio` | `DECIMAL(18, 6)`（可空） | 占总股本比例（小数口径，`/ 100`，`>= 0`） |
| `avg_price` | `DECIMAL(18, 4)`（可空） | 变动均价（元，`>= 0`） |

### 2.6 `Repurchase`（股票回购）

- **适用证券**：沪深 A 股（`Stock`）。
- **主键**：`(security_id, ann_date, proc)`（同日同进度去重取最新金额/股数）。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `security_id` | `STRING` | 统一证券标识 |
| `ann_date` | `DATE32` | 公告日期（`ann_date <= latest_trade_date`） |
| `end_date` | `DATE32`（可空） | 回购截止日 |
| `proc` | `STRING`（字典编码） | 进度状态（预案/股东大会通过/实施/完成/停止实施等） |
| `vol` | `INT64`（可空） | 回购股数（股，`>= 0`） |
| `amount` | `DECIMAL(18, 4)`（可空） | 回购金额（元，`>= 0`） |
| `high_limit`、`low_limit` | `DECIMAL(18, 4)`（可空） | 回购价格上限/下限（元，`>= 0`） |

### 2.7 `PledgeStat`（中国结算周度股权质押）

- **适用证券**：沪深 A 股（`Stock`）。
- **主键**：`(security_id, end_date)`，按自然年分区存为 `data/pledge_stat/{YYYY}.<hash>.parquet`。
- **单位换算**：源端 `unrest_pledge`、`rest_pledge`、`total_share` 为**万股**，统一乘以 `10_000` 转为**股（`INT64`）**；`pledge_ratio` 除以 `100` 转为小数 `DECIMAL(18, 6)`。
- **采集方式**：按 `TradingCalendar` 每自然周最后一个交易日（中国结算周度统计基准日）调用 `pledge_stat(end_date=YYYYMMDD)` 批量拉全市场。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `security_id` | `STRING` | 统一证券标识 |
| `end_date` | `DATE32` | 统计截止日（`end_date <= latest_trade_date`） |
| `pledge_count` | `INT32` | 质押笔数（`>= 0`） |
| `unrest_pledge`、`rest_pledge` | `INT64` | 无限售/限售质押股数（股，`>= 0`） |
| `total_share` | `INT64` | 总股本（股，`>= 0`） |
| `pledge_ratio` | `DECIMAL(18, 6)` | 质押比例（小数口径，`/ 100`，`>= 0`） |

### 2.8 `HolderNumber`（股东户数）

- **适用证券**：沪深 A 股（`Stock`）。
- **主键**：`(security_id, end_date, ann_date)`（按 `ann_date` 作为 PIT 生效日，`ann_date <= latest_trade_date`）。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `security_id` | `STRING` | 统一证券标识 |
| `end_date` | `DATE32` | 统计截止日 |
| `ann_date` | `DATE32` | 公告披露日（PIT 锚点；缺失时保守取 `end_date` 并记审计） |
| `holder_num` | `INT64` | 股东户数（户，`> 0`） |

### 2.9 `FundShare`（场内 ETF 每日份额）

- **适用证券**：沪深场内 ETF（`SecurityInfo` 中 `security_type == Etf`，含已清盘基金）。
- **时间起点**：`2010-01-04` 至 `latest_trade_date`。
- **主键**：`(security_id, trade_date)`，按自然年分区存为 `data/fund_share/{YYYY}.<hash>.parquet`。
- **单位换算**：源端 `fd_share` 单位为**万份**，统一乘以 `10_000` 并 `ROUND_HALF_UP` 转为**份（`INT64`）**。
- **覆盖一致性**：同 Phase 1 日频表，**默认严格要求 `[2010-01-04, latest_trade_date]` 每个交易日均无整日断层且尾部与 `latest_trade_date` 对齐**；仅在显式传入 `--allow-coverage-lag` 时跳过严格覆盖检查。

| 字段 | Parquet 类型 | 说明 |
| --- | --- | --- |
| `security_id` | `STRING` | 统一证券标识（仅 `ETF`） |
| `trade_date` | `DATE32` | 交易日（存在于 `TradingCalendar`） |
| `fund_share` | `INT64` | 当日基金份额（份，`>= 0`） |

---

## 3. 原始缓存、冻结规则与拉取耗时估算

原始响应落盘在 `<data_root>/raw/tushare/` 下（与 Phase 1 共享 `.done.json` 原子标记与 Token 脱敏）：

```text
<data_root>/raw/tushare/
  forecast_vip/{YYYYMMDD}_p{N}.{json,meta.json}
  express_vip/{YYYYMMDD}_p{N}.{json,meta.json}
  index_weight/{index_code}/{YYYY}_p{N}.{json,meta.json}
  share_float/{YYYY-MM}_p{N}.{json,meta.json}
  stk_holdertrade/{YYYY-MM}_p{N}.{json,meta.json}
  repurchase/{YYYY}_p{N}.{json,meta.json}
  pledge_stat/{YYYY}/{YYYY-MM-DD}_p{N}.{json,meta.json}
  stk_holdernumber/{YYYY-MM}_p{N}.{json,meta.json}
  fund_share/{YYYY}/{YYYY-MM-DD}_p{N}.{json,meta.json}
```

- **冻结策略**：
  - 季频（`forecast_vip`、`express_vip`）：距今超过 18 个月冻结，最近 6 个报告期滚动刷新；
  - 月频/年频（`index_weight`、`share_float`、`stk_holdertrade`、`repurchase`、`stk_holdernumber`）：早于当前自然月/年的历史段永久冻结，当年/当月滚动刷新；
  - 周频/日频（`pledge_stat`、`fund_share`）：早于 `cutoff_date` 且已 `.done.json` 冻结。
- **首次全量拉取耗时估算（130ms 自适应间隔）**：
  - `forecast`（~90 报告期 × 2 表 ≈ 220 次请求）：**< 1 分钟**；
  - `index-weight`（7 指数 × 平均 15 年 ≈ 150 次请求）：**< 1 分钟**；
  - `events`（月度/年度/周度合计 ≈ 1,600 次请求）：**约 4~5 分钟**；
  - `fund-share`（2010–2026 约 4,100 个交易日 ≈ 4,100 次请求）：**约 11 分钟**；
  - **Phase 2 全部 9 个接口首次全量拉取总计仅约 17 分钟**！

---

## 4. `qsuite-factor` 新增内置字段与 PIT 投影设计

保持按需懒加载（仅当公式引用对应字段时才读取对应 Parquet；旧版 `manifest.json` 缺失时输出 `NaN` 并在 `stderr` 给出警告），新增 **14 个高价值因子与风控内置字段**：

| 来源表 | 新增内置字段名 | 形态 | 值类型 | PIT 计算 / 投影口径（观察日 $T$） |
| --- | --- | --- | --- | --- |
| **`Forecast`** | `evt_forecast_pchg` | `Panel` | `Number` | `ann_date <= T` 下最新一份预告的 `(p_change_min + p_change_max) / 2`（仅缺一侧时取另一侧；距公告超过 180 自然日置 `NaN` 防陈旧信号） |
| | `evt_forecast_net_profit` | `Panel` | `Amount` | 最新有效预告的预计净利润中值（元） |
| | `evt_forecast_is_loss` | `Panel` | `Bool` | 最新有效预告类型是否为首亏/续亏/预减/略减中的亏损类（`首亏` 或 `续亏`） |
| **`Express`** | `evt_express_revenue`、`evt_express_net_profit` | `Panel` | `Amount` | `ann_date <= T` 下最新业绩快报的营收/归母净利润（元，超过 180 自然日置 `NaN`） |
| | `evt_express_roe` | `Panel` | `Number` | 最新有效业绩快报的摊薄 ROE（小数） |
| **`ShareFloat`** | `evt_float_ratio_30d` | `Panel` | `Number` | 在观察日 $T$ 已公告（`ann_date <= T`）且解禁日落在 `(T, T + 30 自然日]` 内的累计解禁占总股本比例（无解禁为 `0.0`，用于解禁排雷） |
| | `evt_float_ratio_90d` | `Panel` | `Number` | 同上，未来 90 自然日内已公告待解禁占比 |
| **`HolderTrade`** | `evt_holder_net_ratio_60d` | `Panel` | `Number` | 过去 60 自然日内（`T - 60 < ann_date <= T`）股东增持比例减减持比例净值（正为净增持，负为净减持，无记录为 `0.0`） |
| **`Repurchase`** | `evt_repurchase_amount_90d` | `Panel` | `Amount` | 过去 90 自然日内最新公告的回购金额（元，无记录为 `0.0`） |
| **`PledgeStat`** | `evt_pledge_ratio` | `Panel` | `Number` | `end_date <= T` 的最新周度股权质押比例（小数，无质押记录为 `0.0`） |
| **`HolderNumber`** | `evt_holder_num` | `Panel` | `Number` | `ann_date <= T` 的最新股东户数 |
| | `evt_holder_num_chg` | `Panel` | `Number` | 最新股东户数相对上一期的环比变化率（`curr / prev - 1`，负值代表筹码集中） |
| **`FundShare`** | `etf_share` | `Panel` | `AdjVolume` | 场内 ETF 当日份额（份，同 `volume` 按 `raw / F(t)` 存算以消除拆合跳变，股票置 `NaN`） |

*(注：`IndexWeight` 除存入 Parquet 供 `qsuite-eval` / `qsuite-backtest` / 后续组合优化消费外，Phase 2 先完成数据采集、存储与校验闭环，后续做基准偏离约束或权重加权评测时直接读取 `store.read_index_weight()` 即可。)*

---

## 5. 验收标准

1. **代码质量**：`cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test` 全量通过（含离线 JSON fixture 单测、PIT 未来函数拦截测试、`FundShare` 断层与 `--allow-coverage-lag` 测试）。
2. **隔离沙盒全量实测**：在独立工作区按 4 个分组核对 9 张表，检查全历史拉取、`qdata build` 与 `qdata verify` 的结果。
3. **`qsuite-factor` 端到端实测**：通过 `qsuite factor check` 与 `qsuite factor eval` 验证至少 4 个 Phase 2 代表性新因子（业绩预告增速 `evt_forecast_pchg`、股东户数筹码集中度 `-evt_holder_num_chg`、股权质押排雷 `-evt_pledge_ratio`、股东净增减持 `evt_holder_net_ratio_60d`）。
