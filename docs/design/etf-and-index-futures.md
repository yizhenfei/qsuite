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

### 5.2 Phase C：多子账户 `SubPortfolio` 与股指期货引擎（详细架构）

- **版本影响**：
  - `qsuite-strategy-sdk::ABI_VERSION`：`4 -> 5`（`LAYOUT_HASH` 与 `strategy_sdk_fingerprint` 自动轮换，缓存插件透明重编，存量策略源码 100% 兼容）。
  - `qsuite-worker-proto::PROTOCOL_VERSION`：`35 -> 36`。
  - **零 SQLite Schema 迁移**：`BacktestTaskRequest` / `RejectStats` 新增字段均带 `#[serde(default)]`；`DailyEquityRow` 复用既有 `cash` / `market_value` / `margin_used` / `unrealized_pnl` / `total_equity` 列。

#### 5.2.1 子账户与期货参数契约

- `SubPortfolioKind`: `Stock` | `IndexFutures`（serde `snake_case`: `"stock"` | `"index_futures"`）。
- `SubPortfolioConfig { kind: SubPortfolioKind, initial_cash: Decimal }`：最多 8 个；每个子账户 `initial_cash >= 0` 且总和 `> 0`。未传 `subportfolios` 时退化为 `[Stock(initial_cash)]` 与既有回测 bit-exact。
- 股指期货规则默认值（校验 `0 < future_maintenance_margin_rate <= future_margin_rate <= 1`，费率 `[0, 1]`）：
  - `future_margin_rate = 0.12`
  - `future_maintenance_margin_rate = 0.08`
  - `future_open_commission_rate = 0.000023`
  - `future_close_yesterday_commission_rate = 0.000023`
  - `future_close_today_commission_rate = 0.00023`
  - `future_slippage_ticks = 1`
- 跨市场校验：`crypto` 课题传入 `subportfolios` 或任意 `future_*` 参数时，在锁冲突校验前显式返回 `Invalid` 并列出不支持字段名。

#### 5.2.2 日频生命周期与当日无负债结算

1. **`BeforeTrading`**：`Stock` 子账户执行 `settle_before_trading`；`IndexFutures` 子账户将昨日今仓滚转为昨仓（`yesterday_qty += today_qty; today_qty = 0`）；回调 `on_before_trading`（仅可见 `PreOpenFutureBarView`、`T-1` 主力合约与 `T-1` 历史，杜绝当日成交量前视）。
2. **`OnBarOpen`**：回调 `on_bar_open`（开放 `FutureBarOpenView` 的 `open`）。
3. **`OnBarClose` 撮合与结算**：
   - `Broker::match_day` 按 `subportfolio_index` 路由，子账户内先平仓/卖出释放资金与保证金，再开仓/买入；资产与子账户类型不匹配或越界报 `RejectReason::SubPortfolioMismatch`。
   - `IndexFutures` 平仓默认**平昨优先**（也支持显式 `CloseYesterday` / `CloseToday`）：
     $$\Delta\Pi_{\text{close}} = s(P_{\text{exit}}-P_{\text{pre\_settle}})K_y M + s\left(P_{\text{exit}} K_t M - N_{\text{today}}\frac{K_t}{Q_t}\right)$$
   - 盘后按真实 `bar.settle` ($P_s$) 逐日无负债盯市结算：
     $$\Delta\Pi_{\text{mtm}} = s(P_s-P_{\text{pre\_settle}})Q_y M + s(P_s Q_t M - N_{\text{today}}),\quad G_{\text{new}} = \text{round}(P_s (Q_y+Q_t) M r_{\text{init}})$$
     $$\text{available\_cash} \mathrel{+}= \Delta\Pi_{\text{mtm}} - (G_{\text{new}} - G_{\text{old}}),\quad \text{margin\_used} \leftarrow G_{\text{new}}$$
     结算后 `unrealized_pnl = 0`，严格保持 `total_equity = cash + margin_used + market_value`。
   - **到期交割**：`date >= contract.delist_date` 按 `bar.settle` 现金交割平仓并释放保证金（`SettlementEvent::FutureDelivery`）；若到期日缺少日线 bar，则回退至 `pos.pre_settle`（若非正则取 `pos.last_price`）强制完成交割、标记 `missing_bar = true` 并输出 `WARN` 日志，防止过期持仓滞留与保证金永久锁死。
   - **主力合约防前视与到期日切月**：`BeforeTrading` / `OnBarOpen` 返回 `T-1` 主力合约；仅当 `T-1` 主力 `delist_date <= today` 时提前回退至当日 `T` 主力合约，避免策略在到期日开盘仍拿到即将摘牌的合约。
   - **追保与强平**：若 $G_{\text{maint}} \le E_{\text{sub}} < G_{\text{new}}$ 进入追保区（`available_margin = 0`，禁新开仓与转出）；若 $E_{\text{sub}} < G_{\text{maint}}$（含穿仓），按名义价值降序在 `bar.settle` ± 不利滑点（限价带内）强平直至恢复初始保证金或空仓（`SettlementEvent::FutureForceClose`）。
   - **资金利用率**：`metrics.rs::utilization` 计入 `market_value + margin_used`。

#### 5.2.3 Strategy SDK ABI v5 扩展

- 新增枚举：`FutureProduct`、`SubPortfolioKind`、`PositionSide`、`PositionEffect`、`Exchange::Cffex`、`SecurityType::IndexFuture`、`Board::IndexFuture`、`FeeType::IndexFuture`、`RejectReason::SubPortfolioMismatch`。
- `OrderRequest` / `OrderView` 增加 `subportfolio_index`、`position_side`、`position_effect`；提供 `with_subportfolio`、`future_open`、`future_close`、`future_close_today`、`future_close_yesterday`。
- 新增视图：`SubPortfolioView`、`FutureInfoView`、`FutureBarView`（及 `PreOpenFutureBarView`、`FutureBarOpenView`）、`FuturePositionView`。
  - **`FuturePositionView::pre_settle` 盘前/盘后语义约定**：`on_before_trading` 与 `on_bar_open` 回调在盘后结算前执行，`FuturePositionView::pre_settle` 与 `last_price` 返回**昨日结算价 $S_{T-1}$**；`on_bar_close` 与 `on_after_trading` 回调在 `settle_eod` 完成当日无负债盯市结转之后执行，`pre_settle` 与 `last_price` 均已原地更新为**当日结算价 $S_T$**（取自 `FutureDailyBar::settle`，若入库缺失结算价则已回退当日 `close`），同时 `today_qty == 0`、`unrealized_pnl == 0`。盘后回调若需读取当日真正的昨日结算价 $S_{T-1}$ 或收盘价 $C_T$，请调用 `ctx.future_bar(symbol)` 读取 `FutureBarView::pre_settle` / `close` / `settle`。
- 新增 Context 原语：`subportfolios`、`positions_in`、`future_positions`、`future_position`、`future_info`、`dominant_future`、`future_bar`（阶段隔离）、`future_history`、`transfer_cash`、`submit_order_in`、`order_future_target_lots`。
- `MockContext` 同步实现多子账户与期货阶段掩码，保障 `qsuite strategy check` 离线冒烟。

#### 5.2.4 关键架构取舍（Design Rationale）

1. **独立 `FuturePositionView`**：股指期货具双向持仓、今/昨仓（平今 10 倍费率）、合约乘数与占用保证金，与股票单向可卖股数正交，分离视图避免污染股票/加密 ABI。
2. **全局 `AccountView` + 分账 `subportfolios()`**：对齐聚宽 `context.portfolio` / `context.subportfolios[i]`，`order_target_weight_bps` 继续按总权益配权更符合多资产组合管理直觉。
3. **`MarketView` 按需加载期货表**：仅在快照含期货三表时加载，旧快照仍可跑纯股票/ETF 回测；若配置含 `IndexFutures` 子账户而快照缺表，启动期显式报 `InvalidConfig`。
