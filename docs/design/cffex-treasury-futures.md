# 中金所国债期货（`TS / TF / T / TL`）数据底座扩展技术设计

## 1. 背景与目标

在既有中金所（CFFEX）股指期货数据底座（[etf-and-index-futures.md](etf-and-index-futures.md) Phase B/C）之上，**零新增表结构**复用 `future_contract`、`future_daily_bar`、`future_dominant` 三张 Parquet 表，扩展采集中金所 4 个国债期货品种（`TS` / `TF` / `T` / `TL`）的全历史合约元数据、含真实结算价 `settle` 的日线行情与 Tushare 主力连续映射（`.CFX` 统一规范化为 `.CCFX`），并将 `FutureProduct::underlying_index()` 演进为 `Option<SecurityId>`，全链路收口 `qsuite-core`、`qsuite-store`、`qsuite-ingest`、`qsuite-research`、`qsuite-strategy-sdk`、`qsuite-backtest` 与 `qsuite-worker-proto`。

### 一致性复用 vs 本质差异对照

| 维度 | 与既有股指期货保持一致的部分 | 因国债期货本质差异需区分的部分 |
| --- | --- | --- |
| **物理表与工作流** | 复用 `future_contract`、`future_daily_bar`（按年分区）、`future_dominant` 及 `qdata fetch/build/verify/status --only futures` | `future_contract.underlying_index` Parquet 列由非空 `Utf8` 演进为可空 `Utf8`（读取侧双 Schema 无损兼容既有快照） |
| **合约编码与原始缓存** | 统一规范化为 `<PRODUCT><YYMM>.CCFX`；直接复用已缓存的 `futures/fut_basic` 与半月切片 `futures/fut_daily/YYYY-MM-h{1,2}`（单切片均 `< 1,000` 行，低于 Tushare `2,000` 行分页上限，已冻结历史切片零重抓） | `FutureContractId` 解析放宽品种前缀长度为 `1..=2` 位，支持单字母 10 年期国债 `T<YYMM>.CFX`（5 字符词干）与双字母 `TS/TF/TL<YYMM>.CFX`（6 字符词干）；增量拉取 `futures/fut_mapping/{TS,TF,T,TL}/{year}` |
| **标的与合约要素** | 全定点 `Decimal`（`PRICE_SCALE = 4`，精确表达 `0.002 / 0.005 / 0.01` 最小变动价位）；成交额统一由万元折算为元 | `underlying_index()` 返回 `Option<SecurityId>`（国债期货交割标的为一篮子可交割国债，无单一现货指数，取 `None`）；屏蔽 Tushare `fut_basic.multiplier` 面值口径（`2,000,000 / 1,000,000`），按百元净价报价对应每点乘数固定为 `20,000 / 10,000` |
| **涨跌停与远月零成交** | 真实结算价 `settle` 入库（缺失回退 `close` 并记审计日志）；真实极端行情允许以实际 `high/low` 外扩合成限价带 | 按品种法定涨跌停幅度（`±0.5% / ±1.2% / ±2.0% / ±3.5%`）替代股指固定 `±10%`；针对国债远月/交割月常见的零成交日（`vol = 0` 且 `open/high/low/close = null` 或单合约缺行），以当日/前日 `settle` 补齐零成交平坦 Bar 并写入 `AuditLog` |
| **Strategy SDK FFI** | 复用 `FutureProduct`、`FutureInfoView`、`dominant_future`、`future_bar`、`future_history` 与 `SubPortfolioKind::IndexFutures` | `Symbol` 新增 `Symbol::NONE`（`len = 0`）空哨兵与 `FutureInfoView::underlying_index_opt()`，保持 `#[repr(C)]` 内存布局与存量策略源码 100% 兼容 |

---

## 2. 领域模型与核心接口契约

### 2.1 中金所 8 大金融期货品种参数矩阵（`qsuite-core::FutureProduct`）

| 枚举变体 | 代码 | 品种名称 | 上市首日 `launch_date` | Tushare 主连代码 | `underlying_index` | 乘数 `multiplier` | 最小变动价位 `tick_size` | 法定日常涨跌停比例 $r_{\text{limit}}$ |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `If` | `"IF"` | 沪深300股指期货 | `2010-04-16` | `"IF.CFX"` | `Some("000300.SH")` | `300` | `0.2000` | `0.100`（±10.0%） |
| `Ih` | `"IH"` | 上证50股指期货 | `2015-04-16` | `"IH.CFX"` | `Some("000016.SH")` | `300` | `0.2000` | `0.100`（±10.0%） |
| `Ic` | `"IC"` | 中证500股指期货 | `2015-04-16` | `"IC.CFX"` | `Some("000905.SH")` | `200` | `0.2000` | `0.100`（±10.0%） |
| `Im` | `"IM"` | 中证1000股指期货 | `2022-07-22` | `"IM.CFX"` | `Some("000852.SH")` | `200` | `0.2000` | `0.100`（±10.0%） |
| `Ts` | `"TS"` | 2年期国债期货 | `2018-08-17` | `"TS.CFX"` | `None` | `20_000` | `0.0020` | `0.005`（±0.5%） |
| `Tf` | `"TF"` | 5年期国债期货 | `2013-09-06` | `"TF.CFX"` | `None` | `10_000` | `0.0050` | `0.012`（±1.2%） |
| `T` | `"T"` | 10年期国债期货 | `2015-03-20` | `"T.CFX"` | `None` | `10_000` | `0.0050` | `0.020`（±2.0%） |
| `Tl` | `"TL"` | 30年期国债期货 | `2023-04-21` | `"TL0.CFX"`（注：Tushare 历史上将 `"TL.CFX"` 分配给 10 年期当季连续 `fut_code='T'`，30 年期主连实为 `"TL0.CFX"`） | `None` | `10_000` | `0.0100` | `0.035`（±3.5%） |

### 2.2 `FutureContractId` 与通用限价带公式
- **`FutureContractId::parse_stem`**：仅接受总长度 `5` 或 `6` 的 ASCII 词干，按 `split = stem.len() - 4` 切分为 `product_str = &stem[..split]`（长度 `1` 或 `2`）与 `yymm = &stem[split..]`（严格 4 位 ASCII 数字且月份 `01..=12`）。所有 Tushare 主连/次主连虚拟代码（`T.CFX`、`TL.CFX`、`TLL.CFX`、`TL1.CFX`、`TSL.CFX`、`IFL1.CFX` 等）均被确定性拒绝。
- **通用涨跌停限价带公式 `cffex_future_limits(pre_settle, limit_ratio, tick_size)`**：
  $$P_{\text{up}} = \left\lfloor \frac{P_{\text{pre}} \cdot (1 + r)}{\Delta} \right\rfloor \cdot \Delta, \qquad P_{\text{down}} = \left\lceil \frac{P_{\text{pre}} \cdot (1 - r)}{\Delta} \right\rceil \cdot \Delta$$

---

## 3. 物理存储 Schema 与校验不变量（`qsuite-store`）

- **`future_contract`**（单文件 `data/future_contract.<sha256_16>.parquet`，主键 `contract_id` 严格升序）：`underlying_index` 列由 `Field::new("underlying_index", DataType::Utf8, false)` 演进为 `nullable = true`（股指期货写标准指数代码字符串，国债期货写 Parquet `NULL`）。`read_future_contract_parquet` 同时接受可空与旧版非空两种 Schema，实现存量快照零破坏读取。
- **`future_daily_bar`** 与 **`future_dominant`**：列定义、类型与跨表覆盖校验保持零变更。

---

## 4. Tushare 采集与离线构建清洗规则（`qsuite-ingest`）

1. **原始缓存复用与增量主连拉取**：保留 `futures/fut_basic` 与 `futures/fut_daily/{YYYY-MM-h1|h2}` 缓存键不变，已冻结切片零重抓；按各品种主连词干 `launch_date().year()..=cutoff.year()` 增量抓取 `futures/fut_mapping/{TS,TF,T,TL0}/{year}`。
2. **合约乘数规范化**：对国债期货品种（`product.is_treasury()`）或源端 `multiplier == product.default_multiplier() * 100`（Tushare 面值口径 `2,000,000 / 1,000,000`）统一归一化为每百元报价点值乘数 `20,000 / 10,000`。
3. **远月零成交清洗与单合约缺行补齐**：
   - `pre_settle` 缺失时按 `pre_close -> open -> close -> settle` 依次回退并记录 `fut_daily_pre_settle_fallback`。
   - `open/high/low/close` 任一缺失（零成交日）时，以 `close -> settle -> pre_settle` 回退填充平坦 OHLC 并记录 `fut_daily_null_ohlc_fallback`。
   - 当某交易日 $d$ 原始 `fut_daily` 已有其他中金所合约记录，但某处于 `[list_date, min(cutoff, delist_date)]` 的合约因全天零成交被 Tushare 整行省略且此前已有历史 Bar 时，以前一交易日 `settle` 前向合成 `volume = 0, amount = 0` 的平坦结算 Bar 并记录 `fut_daily_missing_contract_day_ffill`；若当日全市场无任何 `fut_daily` 记录则严禁补齐，继续由 `qdata verify` 拦截分片缺失。

---

## 5. 跨层联动与关键架构取舍（Design Rationale）

1. **Parquet 原生 `NULL` + 双 Schema 兼容读取**：避免空字符串哨兵污染下游 DuckDB/Polars 离线分析，同时确保二进制升级后、重跑 `qdata build --only futures` 前的过渡窗口内旧快照读取零报错。
2. **Strategy SDK FFI 值内哨兵 `Symbol::NONE`**：`FutureInfoView` 为跨越动态库边界的 `#[repr(C)]` 结构体，采用 `Symbol::NONE`（`len = 0`）+ `underlying_index_opt()` 既保持 C ABI 稳定，又对访问 `info.underlying_index` 的既有策略源码 100% 兼容；`FutureProduct` 追加 `Ts = 5, Tf = 6, T = 7, Tl = 8` 自动触发 `LAYOUT_HASH` 轮换与插件透明重编。
3. **`FutureProduct` 尾部追加保序**：`Ord` 派生顺序为 `If < Ih < Ic < Im < Ts < Tf < T < Tl`，使既有仅含股指四品种的历史 Parquet 分区无需重写即可继续满足严格单调主键校验。
4. **`PROTOCOL_VERSION` 递增（`42 -> 43`）**：保证控制面与算力节点对新增 `FutureProduct` 枚举值的 Parquet 解码能力严格同步。

---

## 6. 回测撮合与统一保证金清算扩展（`index_futures` / `cffex_futures`）

### 6.1 统一保证金子账户（100% 向下兼容）

- 继续复用单一 `SubPortfolioKind::IndexFutures`（序列化规范字面量保持 `"index_futures"`），在同一个期货子账户内同时持有并统一逐日无负债盯市结算股指期货（`IF / IH / IC / IM`）与国债期货（`TS / TF / T / TL`）。
- 兼容别名：JSON/API/CLI 接受 `"cffex_futures"` 作为 `IndexFutures` 的输入别名（`#[serde(alias = "cffex_futures")]`），CLI `--subportfolio` 同时接受 `index_futures:<cash>` 与 `cffex_futures:<cash>`；`qsuite-strategy-sdk` 提供零 ABI 变更常量别名 `SubPortfolioKind::CFFEX_FUTURES` 与 `is_futures()` / `is_stock()`。

### 6.2 按品种默认保证金率与手续费矩阵

| 品种 | 品类 | 默认初始保证金率 | 默认维持保证金率（中金所标准） | 默认手续费模式 | 开仓 | 平昨 | 平今 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `IF / IH / IC / IM` | 股指期货 | `12.0%`（可由标量 `future_margin_rate` 覆盖） | `8.0%`（可由标量 `future_maintenance_margin_rate` 覆盖） | `by_notional` | `0.000023`（`0.23 bps`） | `0.000023`（`0.23 bps`） | `0.00023`（`2.3 bps`） |
| `TS` | 2Y 国债 | `1.0%` | `0.5%` | `per_lot` | `3` 元/手 | `3` 元/手 | `0` 元/手 |
| `TF` | 5Y 国债 | `2.0%` | `1.2%` | `per_lot` | `3` 元/手 | `3` 元/手 | `0` 元/手 |
| `T` | 10Y 国债 | `3.5%` | `2.0%` | `per_lot` | `3` 元/手 | `3` 元/手 | `0` 元/手 |
| `TL` | 30Y 国债 | `4.5%` | `3.5%` | `per_lot` | `3` 元/手 | `3` 元/手 | `0` 元/手 |

- 既有标量字段（`future_margin_rate`、`future_maintenance_margin_rate`、`future_open_commission_rate`、`future_close_yesterday_commission_rate`、`future_close_today_commission_rate`）**仅作为股指四品种（`IF / IH / IC / IM`）默认值**，不污染国债期货；纯股指期货历史回测保持 **100% bit-exact**。
- **盯市与强平**：
  - `FuturePosition` 记录 `product: FutureProduct`，开仓与 EOD 盯市按 `effective_future_rule(product).margin_rate` 计提保证金。
  - 账户维持保证金为各持仓分品种求和后一次四舍五入：
    $$G_{\text{maint}} = \text{round}\left(\sum_p V_p \cdot r_{\text{maint}}(\text{product}_p)\right)$$
  - 强平候选排序为 `(margin_used DESC, notional_value DESC, symbol ASC, side ASC)`：混合账户优先释放保证金占用最高的股指仓位；同质股指账户与旧行为一致。
- **手续费模型（`FutureCommissionModel`）**：
  - `ByNotional`：开仓 `round(notional * open)`；平仓分腿计算 `round(notional_y * close_yesterday) + round(notional_t * close_today)`。
  - `PerLot`：开仓 `round(qty * open)`；平仓分腿计算 `round(k_y * close_yesterday) + round(k_t * close_today)`；到期交割复用平仓路径按平昨标准计费（国债默认 `3.0000` 元/手）。

### 6.3 按品种覆盖契约（`future_product_overrides`）与校验不变量

- `BacktestConfig` / `RunBacktestRequest` / `BacktestTaskRequest` 新增可选映射 `future_product_overrides`（`#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]`，条目 `FutureProductRuleOverride` 启用 `#[serde(default, deny_unknown_fields)]`）。
- 单一校验真源位于 `qsuite-backtest-types::{resolve_future_product_rule, validate_all_future_product_rules}`：
  1. 若覆盖项将 `commission_mode` 切换为不同于品种默认的模式（如国债改 `by_notional`），必须显式提供 `open_commission`、`close_yesterday_commission`、`close_today_commission` 全部三腿，防止跨量纲误用。
  2. 对 `FutureProduct::ALL` 全部 8 品种校验 $0 < r_{\text{maint}} \le r_{\text{init}} \le 1$；`by_notional` 各腿 $\in [0, 1]$；`per_lot` 各腿 $\ge 0$ 且可表示为 `PRICE_SCALE` 定点金额。
  3. 跨市场防呆：`crypto` 课题传入 `future_product_overrides` 时，在锁冲突检查前显式返回 `Invalid`。

### 6.4 SDK、CLI、报告与版本影响

- **Strategy SDK**：保持 `ABI_VERSION = 5` 与 `LAYOUT_HASH` 不变；`SubPortfolioKind` 新增 `CFFEX_FUTURES` / `is_stock()` / `is_futures()`；`FutureProduct` 新增 `ALL`、`default_multiplier()`、`default_initial_margin_rate_bps()`、`default_maintenance_margin_rate_bps()`、`parse()` 与 `FromStr`。
- **CLI（`bins/qsuite`）**：`backtest run` 与 `backtest sweep` 新增可重复参数 `--future-margin <PRODUCT>:<INIT>[:<MAINT>]` 与 `--future-commission <PRODUCT>:<MODE>:<OPEN>:<CLOSE_YESTERDAY>:<CLOSE_TODAY>`（支持 `IF..TL` 与组简写 `TREASURY` / `EQUITY_INDEX`，大小写不敏感，拒绝重复规格）；`backtest sweep` 同步补齐 `--subportfolio` 与既有 `--future-*` 参数；`backtest compare` 对期货配置字段差异发出告警。
- **报告与协议**：`report_config` 对纯股票默认回测零新增字段，含期货子账户/覆盖时完整输出以支持回放重建；**零 SQLite Schema 迁移**；`PROTOCOL_VERSION` 递增（`44 -> 45`）。

### 6.5 Design Rationale、Non-Goals 与防退化门禁

- **Design Rationale**：单一子账户复用 `SubPortfolioKind::IndexFutures` + 别名 `"cffex_futures"` 既对齐中金所实盘单一保证金账户制度，又维持零 Schema 迁移、零 ABI 轮换和历史策略 100% 兼容；规则解析与校验下沉至 `qsuite-backtest-types`，杜绝 `qsuite-jobs` 与 `qsuite-backtest` 校验漂移。
- **Non-Goals**：不新增独立国债期货子账户枚举值；不实现国债期货实物交割（CTD 现券交割与转换因子），到期未平仓沿用结算价平仓交割。
- **防退化门禁**：`#[serde(deny_unknown_fields)]`、`FutureProduct::ALL` 穷举校验、`FIXED_POINT_DIRS` 零浮点静态守卫，以及纯股指 bit-exact、股指+国债混合盯市/强平/到期/平今免佣与跨模式覆盖回归测试。
