# 聚宽对齐的通用场内 ETF 与中金所股指期货（`SubPortfolio`）架构设计

## 1. 背景与目标

早期为了规避少数货币/债券 ETF 的缺档和日收益账户差异，股票课题引入了硬编码 5 只代码的 `safe_haven_etf` 白名单门禁；而股指期货对冲若采用外挂 `--hedge-*` CLI 参数，则会将「固定比例 / 滚动 Beta 中性 / 调仓周期」等策略逻辑耦合进回测引擎。

本设计全面对齐聚宽（JoinQuant）的通用证券与金融期货体系，将引擎与策略彻底解耦：

1. **场内 ETF 去特化回归一等证券**（`SecurityType::Etf`）：移除 `safe_haven_etf` 白名单隐藏与特权参数，所有已上市入库 ETF 与股票平权交易，选股池通过 `SecurityFilter::stocks_only()` 与 `UniverseSpec` 自然隔离。
2. **中金所真实股指期货行情底座**（`Exchange::Cffex` / `.CCFX`）：接入 Tushare Pro `fut_basic` / `fut_daily` / `fut_mapping`，覆盖 `IF / IH / IC / IM` 真实合约、合约乘数、真实结算价与逐日主力映射。
3. **显式多子账户 `SubPortfolio` 与股指期货撮合引擎**：支持 `Stock`（股票 + 场内 ETF）与 `IndexFutures`（中金所股指期货，T+0 双向持仓、平今/平昨费率、结算价当日无负债结算、到期交割、强平风控）多子账户及 `transfer_cash` 资金划转。

## 2. 分期落地顺序

- **Phase A（当前 PR，`PROTOCOL_VERSION = 32`）**：场内 ETF 去特化回归一等证券模型（移除 `safe_haven_*` 门禁，保留旧版 `manifest.json` / `BacktestTaskRequest` JSON 向后兼容反序列化，零 SQLite Schema 迁移）。
- **Phase B**：Tushare 中金所股指期货数据底座（`qsuite-core` 扩展 `Exchange::Cffex` / `SecurityType::IndexFuture` / `FeeType::IndexFuture` / `FutureProduct` / `FutureContractId`；`qsuite-store` 新增 `future_contract` / `future_daily_bar` / `future_dominant`；`qsuite-ingest` + `qdata` 新增 `--only futures` 采集/构建/校验）。
- **Phase C**：多子账户 `SubPortfolio` + 股指期货撮合/结算/强平 + Strategy SDK 扩展（在 ABI v4 合入 `main` 后增量演进，默认单 `Stock` 子账户与全部历史策略 100% 向下兼容）。

## 3. 核心架构取舍（Design Rationale）

1. **引擎与策略彻底解耦**：对冲比例、滚动 60 日个股 Beta 估计、贴水择时、移仓换月与跨品种套利全部属于策略逻辑，由策略通过标准 SDK 原语（`all_securities(Etf)`、`dominant_future(product)`、`transfer_cash`、`submit_order_in`）表达；可复用模板后续沉淀至 `qsuite_strategy_sdk::portfolio`。
2. **股票池与因子面板保持严格隔离**：开放回测侧 ETF 可见性与交易权限不改变 `UniverseSpec::AllStock` / `UniverseSpec::Index(_)` 的定义；股票因子评测与组合训练面板仍仅包含 `SecurityType::Stock`。
3. **规则由标的元数据驱动**：ETF 的 T+0/T+1 回转周期、100 份整手、0.001 元最小报价步长、零印花税及货币 ETF 零佣金均由 `SecurityInfo` 与 `FeeType` 驱动；上市前/退市后由通用 `NotListedOrDelisted` 规则自然处理。
4. **全定点零浮点**：所有期货价格、结算价、乘数、保证金、盯市盈亏与手续费严格使用 `rust_decimal::Decimal` / 定点整数，满足 `FIXED_POINT_DIRS` 守卫。
5. **零存量破坏**：旧快照 `manifest.json` 含 `safe_haven` 字段、旧任务 `request_json` 含 `safe_haven_guard` / `safe_haven_manifest` 字段均宽容忽略反序列化，不丢失任何历史数据。

## 4. Phase A 变更范围

- **`crates/qsuite-store`**：移除 `src/safe_haven.rs` 及 `DailyBarManifest.safe_haven`；旧 `manifest.json` 反序列化时宽容忽略残留 `safe_haven` 字段。
- **`crates/qsuite-ingest/src/market/`**：移除 `SecuritySeed::is_safe_haven()`；将 `sse_yunhq` 缺失补齐机制泛化至所有上交所 ETF（`SecurityType::Etf`），不再硬编码 5 只白名单；ETF 无特殊报错拒绝合法停牌。
- **`crates/qsuite-research/src/capabilities.rs`**：`DataStoreCapabilities` 移除 `available_safe_haven_etfs` 与 `safe_haven_etf_diagnostics`，改为通用 `available_etf_count: usize`。
- **`crates/qsuite-backtest`**：移除 `MarketView` 中 `stock_access` / `with_stock_access` / `safe_haven_notices` 隐藏逻辑；`broker.rs` 将 `price.rescale(3)` 泛化为 `security.security_type == SecurityType::Etf`；`engine.rs` 移除 `safe_haven_notices` 注入（保留 `BacktestMetrics.notices` 供后续通用告警使用）。
- **`crates/qsuite-backtest-store` / `qsuite-worker-proto` / `qsuite-jobs` / `bins/qsuite`**：移除 `safe_haven_guard` / `safe_haven_manifest` 写入与拦截逻辑；`PROTOCOL_VERSION` 递增至 `32`；保留 `market_manifest` 对 `phase_sweep` 的快照修订锁定。

## 5. Phase B & C 规划概览

### 5.1 Phase B：中金所股指期货行情表（`ManifestTables` 可选扩展）

- `future_contract`（单文件）：`contract_id`（如 `IF2406.CCFX`，Tushare `.CFX` 入库规范化为 `.CCFX`）、`product`（`IF`/`IH`/`IC`/`IM`）、`underlying_index`、`multiplier`（`IF/IH=300`、`IC/IM=200`）、`tick_size`（`0.2000`）、`list_date`、`delist_date`、`last_delivery_date`。
- `future_daily_bar`（按年分区）：`contract_id`、`trade_date`、`pre_close`、`pre_settle`、`open/high/low/close`、`settle`、`volume`、`amount`（万元→元）、`open_interest`、`limit_up/limit_down`。
- `future_dominant`（单文件）：`(product, trade_date) -> dominant_contract_id`（源自 Tushare `fut_mapping`）。

### 5.2 Phase C：多子账户 `SubPortfolio` 与期货结算

- `SubPortfolioConfig { kind: Stock | IndexFutures, initial_cash }`，默认未配置时退化为单 `Stock` 子账户。
- `FutureSubAccount` 支持 `(FutureContractId, Long | Short)` 双向持仓、平昨/平今独立计费、盘后按真实 `settle` 无负债盯市结算、到期交割 `SettlementEvent::FutureDelivery` 与保证金不足强平 `SettlementEvent::FutureForceClose`。
- `DailyEquityRow` 复用既有字段闭合总权益恒等式：`total_equity = cash + margin_used + market_value`（期货 EOD 盯市现金结算后 `unrealized_pnl = 0`）。
- Strategy SDK 在 `ABI v4` 基础上新增：`subportfolios`、`subportfolio_positions`、`dominant_future`、`future_info`、`future_bar`（按阶段隔离防前视）、`future_history`、`transfer_cash`、`submit_order_in`。
