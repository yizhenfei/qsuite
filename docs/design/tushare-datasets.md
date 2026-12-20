# Tushare Pro 基本面与资金面扩展数据设计

> **部分设计已被替代**。原离线因子命令以[远程 CLI](external-repo-cli.md)、[项目首页](../../README.md)为准。历史示例仅供追溯。

本文档定义 QSuite 基于 Tushare Pro（5000 积分档位）扩展接入的新增 A 股数据集、业务数据结构、Parquet 物理存储与定点精度规范、限流与原始缓存策略、Point-in-Time（PIT）零未来函数投影口径，以及 `qsuite-factor` 因子引擎新增内置字段与量纲设计。

底层基础行情与既有基础表遵循[回测历史数据结构设计](backtest-data.md)，采集架构与离线构建原则遵循[历史数据工具 qdata 设计](qdata.md)，因子类型与求值模型遵循[因子表达与计算设计](factor-compute.md)。

## 设计状态与变更约定

以 [ManifestTables](../../crates/qsuite-store/src/manifest.rs) 的独立表项计数。Phase 1 的 4 张表为 `DailyBasic`、`MarginTrading`、`MoneyFlow`、`FinancialReport`。[Phase 2](tushare-phase2.md) 增加 4 组共 9 张表，其中业绩预告与快报分别存储。两期合计 13 张扩展表。

---

## 1. 定位、原则与分期范围

### 1.1 架构定位与解耦原则

1. **可选付费增强源，不锁死原有免费体系**：
   - Tushare Pro 作为可选增强 Provider 接入 `qsuite-ingest`，通过环境变量 `TUSHARE_TOKEN`（最高优先级）或 `qsuited.toml` 的 `[tushare].token` 注入。
   - **安全红线**：Token 严禁写入 `<data_root>/raw/` 下的任何 `*.meta.json`、审计日志（`logs/*.jsonl`）、错误信息或 Git 仓库。
   - 未配置 Token 时，基础行情表及沪深官方两融源仍可完全离线/免费运行；已通过 Tushare 拉取并冻结在 `raw/tushare/` 与 `data/` 中的历史数据，即使未来不再续费也可永久离线重算与回测。
2. **网络采集与离线构建严格分离**：
   - `qdata fetch` 唯一发起外部请求，将原始 JSON 响应与元数据落盘 `<data_root>/raw/tushare/<dataset>/...`。
   - `qdata build` 与 `qdata verify` 为 100% 纯离线确定性计算，支持规则调整后零网络开销全量重算。
3. **全定点零浮点落盘**：
   - 所有落盘 Parquet 的金额、比率、估值、股数均采用 `DECIMAL(18, S)` 或 `INT64`，禁止二进制浮点数；解析 Tushare JSON 时直接走十进制字符串/精确解析至定点整数（`i64` / `i128` 运算，`ROUND_HALF_UP`）。
4. **市场边界统一**：
   - 与 `SecurityInfo` 一致，仅纳入沪深 A 股（含已退市股票）及适用表中的场内 ETF（含已清盘基金），过滤北交所（`*.BJ`）及不在 `SecurityInfo` 中的标的。

### 1.2 分期落地范围

| 阶段 | 数据集分组（`qdata --only`） | 对应业务表 | 实测历史起点 | 核心 Alpha / 风控价值 |
| --- | --- | --- | --- | --- |
| **Phase 1（优先落地）** | `daily-basic` | `DailyBasic` | `2005-01-04` | 每日估值（PE/PB/PS/股息率）、自由流通换手率 |
| | `margin` | `MarginTrading` | `2010-03-31` | 融资融券余额与买卖偿还（杠杆资金因子） |
| | `moneyflow` | `MoneyFlow` | `2010-01-04` | 小/中/大/超大单全历史资金流与净流入 |
| | `financial` | `FinancialReport` | `2005-01-01`（报告期） | PIT 财报三表核心科目与指标（盈利/质量/成长/BM，同步解锁 `Alpha191 #30`） |
| **Phase 2（二期扩展）** | `forecast` | `Forecast` / `Express` | `2005-01-01` | 业绩预告 + 业绩快报（PEAD 盈余漂移与排雷） |
| | `index-weight` | `IndexWeight` | `2005-05-31` | 沪深300/中证500/中证1000/创业板指/科创50 历史权重 |
| | `events` | `ShareFloat` / `HolderTrade` / `Repurchase` / `PledgeStat` / `HolderNumber` | `2010+` | 限售解禁、增减持、回购、股权质押、股东户数（事件因子与风控黑名单） |
| | `fund-share` | `FundShare` | `2010+` | 场内 ETF 每日份额变动（资金申赎轮动） |

下文重点给出 **Phase 1 四张核心表**的完整工程设计，二期数据口径见 [Phase 2](tushare-phase2.md)。

---

## 2. Phase 1 业务数据结构（4 张新表）

### 2.1 `DailyBasic`（每日估值与换手指标）

记录沪深 A 股在每个正常交易日的估值倍数、股息率与自由流通换手率，与 `DailyBar` 互补（停牌日或无有效值字段允许为 `null`）。

- **适用证券**：`SecurityInfo` 中的沪深 A 股（`security_type = Stock`，含退市股）。
- **主键**：`(security_id, trade_date)`，按自然年分区存为 `data/daily_basic/{YYYY}.<sha256_16>.parquet`。
- **来源接口**：Tushare `daily_basic`（按 `trade_date` 拉取当日全市场）。

| 字段 | Parquet 类型 | 单位 / 口径说明 |
| --- | --- | --- |
| `security_id` | `STRING`（字典编码） | 统一证券标识 |
| `trade_date` | `DATE32` | 交易日 |
| `turnover_rate` | `DECIMAL(18, 6)`（可空） | 换手率（小数口径，如 `0.5807%` 存为 `0.005807`，清洗时由源端百分比除以 `100`） |
| `turnover_rate_f` | `DECIMAL(18, 6)`（可空） | 自由流通股换手率（小数口径，A 股量价与流动性核心特征） |
| `pe` | `DECIMAL(18, 4)`（可空） | 市盈率（静态，亏损或无效为 `null`） |
| `pe_ttm` | `DECIMAL(18, 4)`（可空） | 市盈率 TTM（亏损或无效为 `null`） |
| `pb` | `DECIMAL(18, 4)`（可空） | 市净率（净资产为负或无效为 `null`） |
| `ps` | `DECIMAL(18, 4)`（可空） | 市销率（静态） |
| `ps_ttm` | `DECIMAL(18, 4)`（可空） | 市销率 TTM |
| `dv_ratio` | `DECIMAL(18, 6)`（可空） | 股息率（小数口径，源端百分比除以 `100`） |
| `dv_ttm` | `DECIMAL(18, 6)`（可空） | 股息率 TTM（小数口径，源端百分比除以 `100`） |
| `free_share` | `INT64`（可空） | 自由流通股本（**股**，源端万股乘以 `10_000` 并 `ROUND_HALF_UP`） |

> 注：总市值与流通市值继续以 QSuite 既有 `ShareCapital` + `DailyBar` 精确派生为准，`daily_basic` 的 `total_mv` / `circ_mv` 仅在 `build` 阶段用于抽检对账，避免同一指标存在两套口径冲突。

### 2.2 `MarginTrading`（融资融券日频明细）

记录沪深 A 股与场内 ETF 的每日两融余额、买入、偿还与融券余量。

- **适用证券**：`SecurityInfo` 中的沪深 A 股与场内 ETF（含退市/清盘证券）。
- **时间起点**：`2010-03-31`。
- **稀疏性**：仅两融标的在有记录的交易日落盘；非两融标的在因子面板中自然为 `NaN`。
- **主键**：`(security_id, trade_date)`，按自然年分区存为 `data/margin_trading/{YYYY}.<sha256_16>.parquet`。
- **来源接口**：
  - **有 Token 时**：主源 Tushare `margin_detail`（按 `trade_date` 一次拉全市场），可选配合沪深交易所官方源抽检核验；
  - **无 Token 时**：自动降级为上交所 `queryMargin.do` + 深交所 `ShowReport?SHOWTYPE=xlsx` 官方一手源。

| 字段 | Parquet 类型 | 单位 / 约束 |
| --- | --- | --- |
| `security_id` | `STRING`（字典编码） | 统一证券标识 |
| `trade_date` | `DATE32` | 交易日 |
| `margin_balance` | `DECIMAL(18, 4)` | 融资余额（元，`>= 0`） |
| `margin_buy` | `DECIMAL(18, 4)` | 融资买入额（元，`>= 0`） |
| `margin_repay` | `DECIMAL(18, 4)`（可空） | 融资偿还额（元，`>= 0`；无 Token 降级深交所官方时允许为空） |
| `short_balance` | `DECIMAL(18, 4)`（可空） | 融券余额（元，`>= 0`；无 Token 降级上交所官方时允许为空） |
| `short_volume` | `INT64` | 融券余量（股/份，`>= 0`） |
| `short_sell_volume` | `INT64` | 融券卖出量（股/份，`>= 0`） |
| `short_repay_volume` | `INT64`（可空） | 融券偿还量（股/份，`>= 0`；无 Token 降级深交所官方时允许为空） |

> **覆盖一致性与发布延迟语义（重要）**：所有日频扩展表默认必须与 `manifest.latest_trade_date` 严格对齐，且在各自客观起始日至最新交易日之间无整日断层；若盘后运行 `qdata sync --include-today` 时两融（通常次晨公布）等扩展表尚未发布，默认直接报错拒绝通过。仅当用户显式传入 `--allow-coverage-lag`（适用于 `qdata fetch` / `verify` / `sync`）时，才允许尾部暂缺并跳过严格覆盖对齐检查。

### 2.3 `MoneyFlow`（个股四档资金流向）

记录沪深 A 股每日小/中/大/超大单买卖量额及主力净流入，用于刻画微观成交结构与资金行为。

- **适用证券**：`SecurityInfo` 中的沪深 A 股（`security_type = Stock`，含退市股）。
- **时间起点**：`2010-01-04`。
- **主键**：`(security_id, trade_date)`，按自然年分区存为 `data/money_flow/{YYYY}.<sha256_16>.parquet`。
- **来源接口**：Tushare `moneyflow`（按 `trade_date` 拉取当日全市场）。
- **单位标准化（重要）**：Tushare 源端成交量单位为**手**、金额单位为**万元**；清洗入库时严格统一折算为 QSuite 全局标准单位——**股**（× 100）与**元**（× 10,000），避免与 `DailyBar.volume` / `DailyBar.amount` 出现数量级错配。

| 字段 | Parquet 类型 | 单位 / 约束 |
| --- | --- | --- |
| `security_id` | `STRING`（字典编码） | 统一证券标识 |
| `trade_date` | `DATE32` | 交易日 |
| `buy_sm_vol`、`sell_sm_vol` | `INT64` | 小单买入/卖出量（股，`>= 0`，单笔 `< 5` 万） |
| `buy_md_vol`、`sell_md_vol` | `INT64` | 中单买入/卖出量（股，`>= 0`，`5~20` 万） |
| `buy_lg_vol`、`sell_lg_vol` | `INT64` | 大单买入/卖出量（股，`>= 0`，`20~100` 万） |
| `buy_elg_vol`、`sell_elg_vol` | `INT64` | 超大单买入/卖出量（股，`>= 0`，`>= 100` 万） |
| `buy_sm_amount`、`sell_sm_amount` | `DECIMAL(18, 4)` | 小单买入/卖出额（元，`>= 0`） |
| `buy_md_amount`、`sell_md_amount` | `DECIMAL(18, 4)` | 中单买入/卖出额（元，`>= 0`） |
| `buy_lg_amount`、`sell_lg_amount` | `DECIMAL(18, 4)` | 大单买入/卖出额（元，`>= 0`） |
| `buy_elg_amount`、`sell_elg_amount` | `DECIMAL(18, 4)` | 超大单买入/卖出额（元，`>= 0`） |
| `net_mf_vol` | `INT64` | 净流入量（股，可正可负） |
| `net_mf_amount` | `DECIMAL(18, 4)` | 净流入额（元，可正可负） |

### 2.4 `FinancialReport`（Point-in-Time 财务三表核心科目与指标）

稀疏事件表，记录沪深 A 股（含已退市股票）每个合并报表报告期的标准化核心财务科目与公告披露日期。单文件存为 `data/financial_report.<sha256_16>.parquet`（约 30 万行，ZSTD 压缩后仅约 15~25 MB）。

- **适用证券**：`SecurityInfo` 中的沪深 A 股（`security_type = Stock`，含退市股）。
- **报告期范围**：`2004-03-31` 起（为 `2005-01-01` 起的 TTM 与同比增速预留 4 个季度预热期），仅保留合并报表（`report_type = 1`）。
- **主键**：`(security_id, end_date, ann_date)`，按 `(security_id, end_date, ann_date)` 严格升序唯一。
- **来源接口**：Tushare `income_vip`、`balancesheet_vip`、`cashflow_vip`、`fina_indicator_vip`（均按报告期 `period` 批量分页拉取全市场）。
- **PIT 公告日与重述版本规则（防未来函数核心）**：
  1. **有效披露日 `ann_date`**：优先取 `f_ann_date`（实际公告日），缺失时回退 `ann_date`；三表同一 `(security_id, end_date, update_flag)` 合并时，若三表公告日偶有 1~2 天微小差异，取三者中**最晚日期**（保守防泄露，宁可晚一天生效绝不提前泄露）。
  2. **初报与重述（`update_flag`）**：
     - 若某 `(security_id, end_date)` 同时存在 `update_flag = 0`（初报）与 `update_flag = 1`（后续更正/重述）且对应不同 `ann_date`，**两条记录均保留**，分别在其各自 `ann_date` 生效；
     - 若同一 `(security_id, end_date, ann_date)` 同时出现 `0` 与 `1`，保留 `update_flag = 1`；
     - 严禁写入 `ann_date > latest_trade_date` 的记录；若极早期源数据缺失 `ann_date`，按监管法定最晚披露期保守推算并记审计日志（Q1→`04-30`、Q2→`08-31`、Q3→`10-31`、Q4→次年 `04-30`），严禁将 `end_date` 直接当作 `ann_date`。
- **标准化核心字段（24 个高价值通用字段，全部可空以兼容金融股与一般企业差异）**：

| 分类 | 字段名 | Parquet 类型 | 单位 / 对应 Tushare 源字段 |
| --- | --- | --- | --- |
| **主键与元信息** | `security_id` | `STRING` | 统一证券标识 |
| | `end_date` | `DATE32` | 报告期截止日（`03-31` / `06-30` / `09-30` / `12-31`） |
| | `ann_date` | `DATE32` | 实际公告生效日（PIT 查询锚点） |
| | `update_flag` | `INT32` | `0` = 初报，`1` = 更正/重述 |
| | `comp_type` | `INT32` | 公司类型（`1` 一般工商，`2` 银行，`3` 保险，`4` 证券） |
| **利润表（YTD 累计，元）** | `total_revenue` | `DECIMAL(18, 4)` | 营业总收入（`income.total_revenue`，缺失回退 `revenue`） |
| | `revenue` | `DECIMAL(18, 4)` | 营业收入（`income.revenue`） |
| | `oper_cost` | `DECIMAL(18, 4)` | 营业成本（`income.oper_cost`） |
| | `operate_profit` | `DECIMAL(18, 4)` | 营业利润（`income.operate_profit`） |
| | `n_income` | `DECIMAL(18, 4)` | 净利润（含少数股东，`income.n_income`） |
| | `n_income_attr_p` | `DECIMAL(18, 4)` | 归母净利润（`income.n_income_attr_p`） |
| | `profit_dedt` | `DECIMAL(18, 4)` | 扣非归母净利润（`fina_indicator.profit_dedt`） |
| | `rd_exp` | `DECIMAL(18, 4)` | 研发费用（`income.rd_exp`） |
| **资产负债表（期末存量，元）** | `total_assets` | `DECIMAL(18, 4)` | 资产总计（`balancesheet.total_assets`） |
| | `total_liab` | `DECIMAL(18, 4)` | 负债合计（`balancesheet.total_liab`） |
| | `equity_attr_p` | `DECIMAL(18, 4)` | 归母所有者权益（`balancesheet.total_hldr_eqy_exc_min_int`） |
| | `total_cur_assets` | `DECIMAL(18, 4)` | 流动资产合计（`balancesheet.total_cur_assets`） |
| | `total_cur_liab` | `DECIMAL(18, 4)` | 流动负债合计（`balancesheet.total_cur_liab`） |
| | `money_cap` | `DECIMAL(18, 4)` | 货币资金（`balancesheet.money_cap`） |
| | `inventories` | `DECIMAL(18, 4)` | 存货（`balancesheet.inventories`） |
| | `accounts_receiv` | `DECIMAL(18, 4)` | 应收账款（`balancesheet.accounts_receiv`） |
| **现金流量表（YTD 累计，元）** | `n_cashflow_act` | `DECIMAL(18, 4)` | 经营活动现金流量净额（`cashflow.n_cashflow_act`） |
| | `n_cashflow_inv_act` | `DECIMAL(18, 4)` | 投资活动现金流量净额（`cashflow.n_cashflow_inv_act`） |
| | `capex` | `DECIMAL(18, 4)` | 购建固定资产等支付现金（`cashflow.c_pay_acq_const_fiolta`） |
| **核心财务比率（小数口径）** | `roe` | `DECIMAL(18, 6)` | 净资产收益率（`fina_indicator.roe / 100`） |
| | `roe_dt` | `DECIMAL(18, 6)` | 扣非 ROE（`fina_indicator.roe_dt / 100`） |
| | `roa` | `DECIMAL(18, 6)` | 总资产报酬率（`fina_indicator.roa / 100`） |
| | `grossprofit_margin` | `DECIMAL(18, 6)` | 销售毛利率（`fina_indicator.grossprofit_margin / 100`） |

---

## 3. 配置、限流与 `<data_root>/raw/tushare/` 缓存策略

### 3.1 配置入口（`crates/qsuite-storage/src/config.rs`）

在 `ConfigFile` 中新增可选 `[tushare]` 节（向后兼容旧配置）：

```toml
[tushare]
# 建议优先通过环境变量 TUSHARE_TOKEN 注入，不写入仓库配置文件
token = ""
# 限流：默认每请求最小间隔 130ms（约 7.5 req/s，约 450 req/min，贴近 5000 积分 500/min 上限并留余量）
min_interval_ms = 130
# 请求建议分页大小（默认 5000 行；实际翻页严格按接口返回行数自适应推进，不依赖固定页长）
page_limit = 5000
```

读取优先级：环境变量 `TUSHARE_TOKEN` > `qsuited.toml` 中 `[tushare].token`。

### 3.2 限流、自适应分页与防封机制（`crates/qsuite-ingest/src/tushare.rs`）

1. **自适应令牌桶限流**：默认 `min_interval_ms = 130`（~7.5 req/s），单线程顺序翻页；若命中频控错误自动触发指数退避并临时拉长请求间隔（如翻倍至最高 1000ms），连续成功若干次后再平滑恢复至基准间隔。
2. **自适应 `limit`/`offset` 翻页（不假设固定页长）**：不同 Tushare 接口的实际单次返回上限可能小于 `page_limit`（如部分接口上限 2000 或 4000 行）。翻页循环严格遵循：
   - 初始 `offset = 0`，每次请求携带 `limit = page_limit`、`offset`；
   - 收到响应后，若 `items.is_empty()` 立即结束；
   - 否则**按实际返回行数推进 `offset += items.len()`**（绝不假设 `offset += page_limit`）；
   - 若响应明确给出 `data.has_more == Some(true)` 则继续翻页；若 `data.has_more == Some(false)` 则结束；若 `has_more` 字段缺失，则通过探测下一页（或遇到 `items.is_empty()`）安全结束，确保不会因为接口页长小于 `page_limit` 而提前截断数据。
3. **频控退避重试**：遇到 HTTP 429、网络超时或 Tushare 频控错误码时，按 `5s -> 15s -> 30s -> 60s` 指数退避重试（最多 5 次）；遇到明确权限不足错误（`code = 40203`）直接中止并给出清晰提示，不盲目重试。
4. **全量首次抓取耗时估算（5000 积分，130ms 基准间隔）**：
   - `financial`（2004~2026 约 92 个报告期 × 4 张表 × 约 2 页 ≈ 740 次请求）：约 **2 分钟**；
   - `daily-basic`（2005~2026 约 5300 个交易日 × 1~2 页 ≈ 5500 次请求）：约 **15 分钟**；
   - `moneyflow`（2010~2026 约 4100 个交易日 × 1 页 ≈ 4100 次请求）：约 **11 分钟**；
   - `margin`（2010~2026 约 4100 个交易日 × 1 页 ≈ 4100 次请求）：约 **11 分钟**。
   - **支持随时中断与断点续抓**：每抓完一个交易日或一个报告期即原子落盘，重跑自动跳过已完整落盘的历史文件。

### 3.3 `<data_root>/raw/tushare/` 目录与冻结规则

```text
<data_root>/raw/tushare/
  daily_basic/{YYYY}/{YYYY-MM-DD}_p{N}.{json,meta.json}
  margin_detail/{YYYY}/{YYYY-MM-DD}_p{N}.{json,meta.json}
  moneyflow/{YYYY}/{YYYY-MM-DD}_p{N}.{json,meta.json}
  income_vip/{YYYYMMDD}_p{N}.{json,meta.json}
  balancesheet_vip/{YYYYMMDD}_p{N}.{json,meta.json}
  cashflow_vip/{YYYYMMDD}_p{N}.{json,meta.json}
  fina_indicator_vip/{YYYYMMDD}_p{N}.{json,meta.json}
```

- **日频表冻结规则**：交易日 `< cutoff_date` 且最后一页 `has_more = false` 的目录永久冻结，后续增量 `fetch` 直接跳过。
- **季频财报冻结规则**：`end_date` 距今超过 **18 个月**的往期报告期默认冻结（仅 `--force` 重抓）；**最近 6 个报告期**在每次 `fetch` 时滚动刷新，以捕获最新季报披露及次年年报附带的更正重述。

---

## 4. `manifest.json` 扩展与不变量校验

### 4.1 `manifest.json` 向后兼容扩展

在 `manifest.json` 中为 4 张新表增加可选字段（旧版 `manifest.json` 缺失时反序列化为 `None`/空表，不破坏任何既有读取与回测）：

- `daily_basic_partitions: BTreeMap<i32, PartitionMeta>` + `daily_basic_latest_trade_date: Option<TradeDate>`
- `margin_trading_partitions: BTreeMap<i32, PartitionMeta>` + `margin_trading_latest_trade_date: Option<TradeDate>`
- `money_flow_partitions: BTreeMap<i32, PartitionMeta>` + `money_flow_latest_trade_date: Option<TradeDate>`
- `financial_report: Option<FileMeta>`

同步扩展 `qdata gc` 识别上述新表的不可变文件引用，避免误删。

### 4.2 `qdata verify` 新增不变量

1. **外键与主键唯一性**：四张表所有 `security_id` 均存在于 `SecurityInfo`；日频表的 `trade_date` 均存在于 `TradingCalendar`；主键严格升序唯一。
2. **数值域与单位合法性**：
   - `MarginTrading` 所有余额/买卖/偿还量额 `>= 0`；
   - `MoneyFlow` 四档买卖量额 `>= 0`，且抽检 `sum(buy_*_vol) ≈ DailyBar.volume`（允许源端逐笔聚合微小偏差，超阈值记审计警告）；
   - `DailyBasic` 换手率与股息率 `>= 0`（已按小数口径校验，拦截忘记除以 100 的异常值）；
   - `FinancialReport` 满足 `ann_date >= end_date` 且 `ann_date <= latest_trade_date`（拦截未来函数泄露）。

---

## 5. `qsuite-factor` 因子引擎接入与 PIT 派生口径

### 5.1 新增内置字段与物理量纲对齐

遵循 `qsuite-factor` 既有五类数值量纲（`AdjPrice`、`RawPrice`、`AdjVolume`、`Amount`、`Number`），**无需新增新量纲类型**即可实现严格静态类型检查：

| 来源表 | 新增内置字段名 | 形态 | 值类型 | 派生 / 换算口径 |
| --- | --- | --- | --- | --- |
| **`DailyBasic`** | `turnover_rate`, `turnover_rate_f`, `pe`, `pe_ttm`, `pb`, `ps`, `ps_ttm`, `dv_ratio`, `dv_ttm` | `Panel` | `Number` | 直接映射当日小数/倍数；停牌或缺失置 `NaN` |
| | `free_cap` | `Panel` | `Amount` | `raw_close * free_share`（自由流通市值，元） |
| **`MarginTrading`** | `margin_balance`, `margin_buy`, `margin_repay`, `short_balance` | `Panel` | `Amount` | 单位元；直接支持 `margin_balance / circ_cap`（`Amount / Amount = Number`） |
| | `short_volume`, `short_sell_volume`, `short_repay_volume` | `Panel` | `AdjVolume` | 加载时同 `volume` 按 `raw / F(t)` 存算、输出/截面按 `F(T)` 还原，支持 `short_volume / volume` |
| **`MoneyFlow`** | `mf_buy_elg_amount`, `mf_sell_elg_amount`, `mf_buy_lg_amount`, `mf_sell_lg_amount`, `mf_net_amount`, `mf_main_net_amount` | `Panel` | `Amount` | 单位元；`mf_main_net_amount = (buy_elg + buy_lg) - (sell_elg + sell_lg)`（主力净流入），支持 `mf_main_net_amount / amount` |
| | `mf_net_vol`, `mf_main_net_vol` | `Panel` | `AdjVolume` | 同 `volume` 复权存算，支持 `mf_main_net_vol / volume` |
| **`FinancialReport`（PIT 投影）** | `fin_total_assets`, `fin_total_liab`, `fin_equity`, `fin_cur_assets`, `fin_cur_liab`, `fin_money_cap` | `Panel` | `Amount` | **MRQ**（观察日 $T$ 取 `ann_date <= T` 的最新报告期存量）；`fin_equity / cap` 即精确 PIT 账面市值比 `BM` |
| | `fin_revenue_ttm`, `fin_net_profit_ttm`, `fin_profit_dedt_ttm`, `fin_ocf_ttm`, `fin_rd_exp_ttm`, `fin_capex_ttm` | `Panel` | `Amount` | **TTM**（观察日 $T$ 仅使用 `ann_date <= T` 可见报告期计算：Q4 直接取全年；Q1~Q3 取 `YTD(Y,Q) + YTD(Y-1,4) - YTD(Y-1,Q)`） |
| | `fin_revenue_sq`, `fin_net_profit_sq`, `fin_ocf_sq` | `Panel` | `Amount` | **单季 SQ**（Q1 取 YTD；Q2~Q4 取 `YTD(Y,Q) - YTD(Y,Q-1)`） |
| | `fin_revenue_yoy`, `fin_net_profit_yoy`, `fin_roe`, `fin_roe_dt`, `fin_roa`, `fin_gross_margin` | `Panel` | `Number` | 单季营收/归母净利同比增速（`SQ(Y,Q)/abs(SQ(Y-1,Q)) - 1`，分母为正时有效）及最新可见期比率 |

### 5.2 按需懒加载（避免拖慢纯量价因子计算）

- `qsuite-factor` 在静态编译 AST 阶段记录公式实际引用的 `BuiltinField` 集合；
- 只有当公式引用了 `DailyBasic` / `MarginTrading` / `MoneyFlow` / `FinancialReport` 中的字段时，面板加载器才去读取对应 Parquet 分区；
- **纯量价因子（如原有 WQ101 / Alpha191）零额外 I/O 与内存开销**，且在尚未抓取新表的旧数据目录上 100% 向后兼容。

---

## 6. 涉及 Crate 与模块改动清单（Phase 1）

| Crate | 主要新增 / 修改内容 |
| --- | --- |
| `crates/qsuite-storage` | `config.rs` 新增 `[tushare]` 可选配置节与 `TUSHARE_TOKEN` 环境变量解析 |
| `crates/qsuite-core` | 新增 `daily_basic.rs`、`margin.rs`、`money_flow.rs`、`financial.rs` 领域实体与定点类型 |
| `crates/qsuite-store` | 新增 4 张表的 Parquet 编解码、按年分区读写、`manifest.rs` 可选字段、`verify.rs` 不变量、`market_gc.rs` GC 引用 |
| `crates/qsuite-ingest` | 新增 `tushare.rs` 统一限流/分页/脱敏客户端，及 `daily_basic/`、`margin/`、`money_flow/`、`financial/` 采集与离线构建模块 |
| `bins/qdata` | 扩展 `--only` 枚举（`daily-basic` / `margin` / `moneyflow` / `financial`）及 `status` 摘要输出 |
| `crates/qsuite-factor` | 扩展 `BuiltinField`、`MarketPanel` 按需加载与 `FinancialReport` PIT 投影（MRQ/SQ/TTM/YoY），同步更新 `qsuite capabilities --json` |

---

## 7. 验收标准

1. **代码质量**：`cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test` 全量通过（单元测试全部使用离线 JSON fixture，不依赖外网与真实 Token）。
2. **隔离沙盒实测**：在独立 `git worktree` 中通过 `scripts/init-dev-home.sh --writable-market` 初始化沙盒，使用真实 `TUSHARE_TOKEN` 完成 4 张表全历史抓取、`qdata build`、`qdata verify` 零报错通过。
3. **PIT 与因子实测**：使用 `qsuite factor check` 与 `qsuite factor eval` 验证至少 4 个代表性新因子（估值 `fin_equity / cap`、盈利质量 `fin_ocf_ttm / fin_net_profit_ttm`、两融杠杆 `margin_balance / circ_cap`、主力资金流 `mf_main_net_amount / amount`），并抽检财报公告日前后 1 个交易日的数值切换，确认严格无未来函数。
