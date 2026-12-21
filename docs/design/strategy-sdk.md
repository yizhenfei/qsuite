# 策略回调函数与 SDK API 设计（`qsuite-strategy-sdk`）

> **部分设计已被替代**。旧插件 ABI 与本地回测入口以[SDK 源码](../../crates/qsuite-strategy-sdk/src/ffi.rs)、[远程 CLI](external-repo-cli.md)、[回测工作台](strategy-workbench.md)为准。历史示例仅供追溯。

本文档详细定义 `qsuite-strategy-sdk` 面向策略开发者的生命周期回调函数、`StrategyContext` 零拷贝查询与交易 API、`#[repr(C)]` 数据结构与原生动态库（`cdylib`）ABI v2 协议。整体回测引擎架构与撮合制度见[策略工作台](strategy-workbench.md)。

## 设计状态与变更约定

本文档记录 `qsuite-strategy-sdk` 当前阶段确定的公开接口契约。后续若需调整回调签名、上下文 API 或 FFI 结构体布局，应先提出修改建议与原因，**经用户确认后再修改文档与代码**。

---

## 1. 零拷贝定点基础类型（`#[repr(C)]`）

为同时实现**零浮点精度损失**与**零堆分配跨 FFI 传递**，SDK 所有标识符、日期、价格、金额与股数均采用定长 `#[repr(C)]` 值类型（全为 `Copy`）：

```rust
/// 协议主版本号，加载器启动时强制校验一致（v2 新增零拷贝因子查询 API）。
pub const ABI_VERSION: u32 = 2;

/// 价格与金额定点标度（10^4，对应 DECIMAL(18, 4)，精度 0.0001 元）。
pub const PRICE_SCALE_FACTOR: i64 = 10_000;

/// 定长证券标识（ASCII，如 "600000.SH"，右侧填 0，零堆分配）。
#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Symbol {
    pub bytes: [u8; 12],
    pub len: u8,
}

/// 距 1970-01-01 的自然日偏移（与 qsuite_core::TradeDate 无损互转）。
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateInt(pub i32);

/// 定点价格（单位：0.0001 元；例如 12.34 元表示为 Price(123_400)）。
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Price(pub i64);

/// 定点金额（单位：0.0001 元；最大可精确表示约 9.22 × 10^14 元）。
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Money(pub i64);

/// 证券数量（单位：股或份）。
pub type Qty = i64;

/// 订单唯一标识（单次回测内单调递增）。
pub type OrderId = u64;

/// 缺失价格/数值哨兵（FFI 中避免 Option 布局差异，SDK 视图层提供 Option 访问器）。
pub const PRICE_NONE: i64 = i64::MIN;
pub const MONEY_NONE: i64 = i64::MIN;
pub const QTY_NONE: i64 = i64::MIN;
pub const DATE_NONE: i32 = i32::MIN;
```

常用构造与辅助方法：

- `Symbol`：`Symbol::from_str("600000.SH")`、`as_str() -> &str`、`Display`/`Debug`。
- `DateInt`：`from_ymd(year, month, day)`、`to_ymd() -> (i32, u32, u32)`、`format_iso() -> String`。
- `Price` / `Money`：`from_raw(i64)`、`raw() -> i64`、`from_yuan(i64)`、`to_f64() -> f64`（仅供策略内部计算技术指标，下单与记账一律使用定点值）、`round_to_tick(tick: Price) -> Price`。
- 手数合规工具：`round_buy_qty(raw_qty: Qty, min_order_qty: Qty, order_qty_step: Qty) -> Qty`（向下取整至满足买入最小数量与步长约束的最大合法股数，不足 `min_order_qty` 返回 `0`）。

---

## 2. 策略生命周期与回调函数（`Strategy` Trait）

策略开发者实现 `Strategy` trait，并通过 `export_strategy!(MyStrategy);` 导出为原生动态库插件。除 `metadata` 外，其余回调均提供默认空实现，策略业务代码 100% safe Rust。

```rust
pub type StrategyResult<T> = Result<T, String>;

#[derive(Debug, Clone)]
pub struct StrategyMeta {
    pub name: String,
    pub version: String,
    pub description: String,
}

pub trait Strategy: Default {
    /// 返回策略元信息，用于 `qworker inspect-strategy`、报告展示与入库归档。
    fn metadata(&self) -> StrategyMeta;

    /// 回测启动前调用一次（TradingPhase::Init）。
    /// 接收 CLI `--param` 透传的参数键值表，用于解析参数与初始化状态。
    /// 此阶段不可下单，也不可查询未来行情。
    fn init(
        &mut self,
        ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        let _ = (ctx, params);
        Ok(())
    }

    /// 每日盘前回调（TradingPhase::BeforeTrading）。
    /// 使用 T-1 收盘信号调仓时，在此按已更新持仓和可卖数量计算股数。
    /// 触发时机：引擎完成当日 T+1 解锁、退市结算与除权除息/配股入账之后，开盘之前。
    /// 可见数据：<= T-1 日完整行情 + T 日开盘前确定字段（pre_close、停牌、ST、涨跌停价、成分股、行业、股本）。
    /// 下单生效：市价单于当日 T 开盘撮合，限价单于当日 T 盘中撮合。
    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let _ = ctx;
        Ok(())
    }

    /// 每日开盘回调（TradingPhase::OnBarOpen）。
    /// 可见数据：<= T-1 日完整行情 + T 日 open 与制度字段（high/low/close/volume/amount 均不可见）。
    /// 下单生效：市价单于当日 T 开盘撮合，限价单于当日 T 盘中撮合。
    fn on_bar_open(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let _ = ctx;
        Ok(())
    }

    /// 每日收盘回调（TradingPhase::OnBarClose）。
    /// 目标仓位按提交时点换算为固定股数。次日除权时隔夜委托不会自动扩量。
    /// 可见数据：T 日完整 OHLCV 以及当日订单成交/拒单结果（today_orders/today_fills）。
    /// 下单生效：严格遵守因果律，一律排队至【下一交易日 T+1】撮合（市价单按次日 open，限价单按次日盘中触及）。
    fn on_bar_close(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let _ = ctx;
        Ok(())
    }

    /// 每日盘后回调（TradingPhase::AfterTrading）。
    /// 触发时机：收盘回调结束后。此阶段不可下单，适合统计当日表现或更新滚动状态。
    fn on_after_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let _ = ctx;
        Ok(())
    }

    /// 回测结束时调用一次（TradingPhase::Finish），适合输出策略级收尾日志。
    fn on_finish(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let _ = ctx;
        Ok(())
    }
}
```

### 每日回调与撮合时序图

```mermaid
sequenceDiagram
    participant E as BacktestEngine
    participant S as Strategy (.dylib / .so / Native)
    Note over E: 1. 盘前结算：T+1 解锁 → 退市处理 → 除权分红配股
    E->>S: on_before_trading(ctx) [BeforeTrading]
    E->>S: on_bar_open(ctx) [OnBarOpen，仅见 pre_close/open]
    Note over E: 2. 撮合前一日收盘排队单 + 当日盘前/开盘单（市价按 open，限价按 open/盘中触及）
    Note over E: 3. 当日未成交单收盘撤余 + 收盘盯市计算净值
    E->>S: on_bar_close(ctx) [OnBarClose，见完整 OHLCV 与当日成交/拒单；下单排队至次日]
    E->>S: on_after_trading(ctx) [AfterTrading]
```

---

## 3. `StrategyContext` 零拷贝 API 接口

`StrategyContext` 按 5 个能力域组织。**核心截面与历史查询直接返回借用只读切片 `&[T]`**，在原生和动态库两种模式下均做到零序列化、零拷贝；返回切片生命周期绑定本次调用（宿主侧缓冲在下一次同类别查询前保持有效）。

```rust
pub trait StrategyContext {
    // ============== 1. 时钟与交易日历 ==============

    fn current_date(&self) -> DateInt;
    fn trading_phase(&self) -> TradingPhase;
    /// 当前为回测区间内第几个交易日（从 0 开始，便于固定周期如每 5/10/20 日调仓）。
    fn trade_day_index(&self) -> usize;
    fn prev_trade_date(&self, offset: usize) -> Option<DateInt>;
    fn is_month_start(&self) -> bool;
    fn is_month_end(&self) -> bool;
    fn is_week_start(&self) -> bool;
    fn is_week_end(&self) -> bool;

    // ============== 2. 证券档案、股票池与基本面 ==============

    /// 查询单只证券静态档案与交易制度参数。
    fn security_info(&self, symbol: Symbol) -> Option<SecurityInfoView>;

    /// 返回当日按条件筛选的在市可交易证券代码切片（已按 symbol 升序排列）。
    fn all_securities(&self, filter: &SecurityFilter) -> &[Symbol];

    /// 返回当日生效的宽基指数成分股切片（如 "000300.SH"），零拷贝。
    fn index_constituents(&self, index_id: Symbol) -> &[Symbol];

    /// 查询单只股票当日生效的申万一级/二级行业分类。
    fn industry(&self, symbol: Symbol) -> Option<IndustryView>;

    /// 查询单只股票当日 Point-in-Time 股本与估算市值。
    fn share_capital(&self, symbol: Symbol) -> Option<ShareCapitalView>;

    // ============== 3. 行情与动态前复权历史 K 线 ==============

    /// 查询单只证券当日行情快照（不可见字段在访问器中返回 None）。
    fn bar(&self, symbol: Symbol) -> Option<BarView>;

    /// 返回当日全市场（或按 filter 过滤的）行情只读切片，单次调用零拷贝扫描全市场。
    fn all_bars(&self, filter: &SecurityFilter) -> &[BarView];

    /// 返回最近 count 根可见历史 K 线只读切片（按日期升序，最后一根为当前可见最新日）。
    /// - AdjustMode::Raw：零拷贝直指引擎底层连续历史数组；
    /// - AdjustMode::Forward：引擎在预分配缓冲按当日 F(T) 原地定点折算后返回切片。
    fn history(&self, symbol: Symbol, count: usize, adj: AdjustMode) -> &[HistoryBar];

    /// 查询宽基指数当日与历史日线切片。
    fn index_bar(&self, index_id: Symbol) -> Option<IndexBarView>;
    fn index_history(&self, index_id: Symbol, count: usize) -> &[IndexBarView];

    // ============== 3.5 因子值查询（严格防未来函数） ==============

    /// 按因子名称（或挂载时传入的 ID 字符串）查询单只证券当日可见因子值（盘前/开盘见 T-1 收盘值，收盘/盘后见 T 收盘值）。
    fn factor(&self, name: &str, symbol: Symbol) -> Option<f64>;

    /// 按因子名称（或挂载时传入的 ID 字符串）返回当日可见的全截面因子值只读切片（按 symbol 升序排列，零拷贝）。
    fn factors(&self, name: &str) -> &[FactorView];

    // ============== 4. 账户、持仓与订单查询 ==============

    fn account(&self) -> AccountView;
    fn position(&self, symbol: Symbol) -> Option<PositionView>;
    fn positions(&self) -> &[PositionView];
    fn open_orders(&self) -> &[OrderView];
    fn today_orders(&self) -> &[OrderView];
    fn today_fills(&self) -> &[FillView];

    // ============== 5. 下单、撤单与日志 ==============

    /// 提交买/卖订单（仅允许在 BeforeTrading / OnBarOpen / OnBarClose 阶段调用）。
    fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId>;

    /// 撤销指定未成交活动订单。
    fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()>;

    /// 写入结构化策略日志（由引擎附带日期与阶段）。
    fn log(&mut self, level: LogLevel, message: &str);
}
```

### 便捷调仓扩展方法（`StrategyContextExt`）

SDK 在 `StrategyContext` 之上通过扩展 trait `StrategyContextExt` 提供三个零浮点、自动合规取整的常用调仓函数（基于底层原语组合实现，不增加 FFI 函数指针）：

- `order_target_qty(&mut self, symbol: Symbol, target_qty: Qty, order_type: OrderType) -> StrategyResult<Option<OrderId>>`：按目标股数与当前持仓（含在途单）之差生成订单；买入自动调用 `round_buy_qty` 向下取整，清仓卖出自动兼容零股；差额为 `0` 时返回 `Ok(None)`。
- `order_target_value(&mut self, symbol: Symbol, target_value: Money, order_type: OrderType) -> StrategyResult<Option<OrderId>>`：按当日可见参考价（`close` → `open` → `pre_close`）将目标金额折算为股数并调用 `order_target_qty`。
- `order_target_weight_bps(&mut self, symbol: Symbol, weight_bps: i32, order_type: OrderType) -> StrategyResult<Option<OrderId>>`：按当前 `total_equity` 的万分比权重（`0..=10_000`，如 `1000` 表示 10.00%）折算目标金额并调仓。
- `debug(&mut self, msg: &str)` / `info(&mut self, msg: &str)` / `warn(&mut self, msg: &str)` / `error(&mut self, msg: &str)`：`log(level, msg)` 的快捷封装。

### 失败自动日志兜底约定

为确保策略异常可全程溯源，SDK 与引擎在以下失败场景自动写入日志流（附带当前交易日与阶段，随 `--log-file` 或 `stderr` 输出）：

1. **回调失败或 `panic`**：任意生命周期回调返回 `Err(msg)`，或策略 `panic` 被 FFI `catch_unwind` 捕获时，引擎自动记录 `LogLevel::Error` 日志并刷新日志文件后再中止回测；
2. **SDK 交易调用失败**：`submit_order`、`cancel_order` 或 `order_target_*` 返回 `Err(msg)` 时，自动记录 `LogLevel::Error` 日志（含标的、操作与失败原因），即使策略忽略返回值亦可追查；
3. **撮合拒单**：订单因停牌、涨跌停、资金不足、`T+1` 或非法手数被拒时，自动记录 `LogLevel::Warn` 日志（可通过 `--log-level error` 或 `off` 按需静默）。

---

## 4. `#[repr(C)]` 核心数据结构定义

所有跨 FFI 枚举使用 `#[repr(u8)]`，所有结构体使用 `#[repr(C)]`，不含任何 `String` / `Vec` 堆指针：

- **枚举**：`TradingPhase`、`AdjustMode`、`Side`（`Buy`/`Sell`）、`OrderKind`（`Market`/`Limit`）、`OrderStatus`（`Pending`/`PartiallyFilled`/`Filled`/`Cancelled`/`Rejected`）、`RejectReason`（10 态完整原因枚举）、`LogLevel`、`SecurityType`、`Exchange`、`Board`、`SettlementCycle`、`FeeType`、`TradeStatus`、`RiskStatus`。
- **`SecurityFilter`**：`security_type_mask: u8`（位掩码：`Stock=1, Etf=2`）、`exclude_st: bool`、`exclude_delisting: bool`、`exclude_suspended: bool`、`min_list_days: i32`。
- **`SecurityInfoView`**：`symbol: Symbol`、`security_type`、`exchange`、`board`、`list_date: DateInt`、`delist_date: DateInt`（在市为 `DATE_NONE`）、`tick_size: Price`、`min_order_qty: Qty`、`order_qty_step: Qty`、`settlement_cycle`、`fee_type`。
- **`BarView`**：`symbol: Symbol`、`trade_date: DateInt`、`pre_close: Price`、`open: Price`、`high: Price`、`low: Price`、`close: Price`、`volume: Qty`、`amount: Money`、`unit_nav: Price`（仅 ETF 在收盘/盘后阶段可见，非 ETF 或开盘前为 `PRICE_NONE`）、`trade_status`、`risk_status`、`has_price_limit: bool`、`limit_up: Price`、`limit_down: Price`（提供 `open_opt()`、`unit_nav_opt()` 等安全访问器屏蔽哨兵值）。
- **`HistoryBar`**：`trade_date: DateInt`、`pre_close: Price`、`open: Price`、`high: Price`、`low: Price`、`close: Price`、`volume: Qty`、`amount: Money`、`unit_nav: Price`、`trade_status`。
- **`AccountView`**：`initial_cash: Money`、`available_cash: Money`、`frozen_cash: Money`、`market_value: Money`、`total_equity: Money`、`realized_pnl: Money`、`unrealized_pnl: Money`。
- **`PositionView`** 的 `sellable_qty` 在沪深股票除权日盘前包含登记日持仓派生的送转股。当日新买入的 T+1 股票仍须等下一交易日解锁。字段包括 `symbol: Symbol`、`total_qty: Qty`、`sellable_qty: Qty`、`today_bought_qty: Qty`、`frozen_sell_qty: Qty`、`avg_cost: Price`、`last_price: Price`、`market_value: Money`、`unrealized_pnl: Money`。
- **`OrderRequest`**：`symbol: Symbol`、`side: Side`、`qty: Qty`、`order_kind: OrderKind`、`limit_price: Price`（市价单为 `PRICE_NONE`）、`tag: [u8; 32]`、`tag_len: u8`。
- **`OrderView`**：`order_id: OrderId`、`symbol: Symbol`、`side: Side`、`order_kind: OrderKind`、`limit_price: Price`、`order_qty: Qty`、`filled_qty: Qty`、`avg_fill_price: Price`、`status: OrderStatus`、`reject_reason: u8`（无拒单为 `0`）、`tag: [u8; 32]`、`tag_len: u8`。
- **`FillView`**：`order_id: OrderId`、`trade_date: DateInt`、`symbol: Symbol`、`side: Side`、`qty: Qty`、`price: Price`、`amount: Money`、`commission: Money`、`stamp_duty: Money`、`transfer_fee: Money`。
- **`FactorView`**：`symbol: Symbol`、`value: f64`（仅用于策略排序、过滤与权重构造，下单价格与账户记账仍 100% 维持定点零浮点）。

---

## 5. 原生动态库 ABI v2 协议（`HostVTable` 与 `PluginDescriptor`）

### 5.1 插件导出符号

策略通过 `export_strategy!(MyStrategy)` 导出 `qbt_plugin_entry`，返回 `#[repr(C)] PluginDescriptor`。加载端同时核对 `ABI_VERSION = 2` 与 `LAYOUT_HASH`，不匹配时应按当前 SDK 重新编译。描述符包括创建、销毁、元信息、初始化和生命周期回调。涉及原始指针的回调由宿主在满足安全前提时调用。字段顺序与签名以 [FFI 定义](../../crates/qsuite-strategy-sdk/src/ffi.rs)为准。

### 5.2 宿主虚表（`HostVTable`）与零拷贝切片约定

- `HostContextHandle` 内部持有 `*mut c_void`（宿主引擎上下文指针）与 `*const HostVTable`（固定 C 函数指针表）。
- 宿主返回的切片以指针和长度描述，借用宿主缓冲，插件不得跨回调保存指针或释放宿主内存。
- 错误信息与策略元数据通过调用方栈上预分配的固定字节缓冲（`FfiErrorOut { buf: [u8; 512], len: usize }`）写回，彻底避免跨动态库堆分配器不匹配问题。
- 生命周期回调捕获可展开的 panic，并通过错误缓冲和返回码通知宿主。原生插件仍须满足内存安全约束。

---

## 6. 策略编写示例（端到端体验）

```rust
use std::collections::BTreeMap;
use qsuite_strategy_sdk::*;

#[derive(Default)]
struct EtfMomentum {
    pool: Vec<Symbol>,
    lookback: usize,
}

impl Strategy for EtfMomentum {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "etf_momentum".into(),
            version: "0.1.0".into(),
            description: "月度动量最强 ETF 轮动策略".into(),
        }
    }

    fn init(
        &mut self,
        _ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.pool = params
            .get("pool")
            .map(|s| s.split(',').filter_map(|x| Symbol::parse(x.trim())).collect())
            .unwrap_or_else(|| {
                vec![
                    Symbol::from_str("510300.SH"),
                    Symbol::from_str("510500.SH"),
                    Symbol::from_str("518880.SH"),
                ]
            });
        self.lookback = params
            .get("lookback")
            .and_then(|s| s.parse().ok())
            .unwrap_or(20);
        Ok(())
    }

    // 月初盘前调仓，历史窗口截至上一交易日收盘。
    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        if !ctx.is_month_start() {
            return Ok(());
        }
        let mut best: Option<(Symbol, i128, i128)> = None;
        for &sym in &self.pool {
            let hist = ctx.history(sym, self.lookback + 1, AdjustMode::Forward);
            if hist.len() == self.lookback + 1 {
                let first = i128::from(hist[0].close.raw());
                let last = i128::from(hist[self.lookback].close.raw());
                if first > 0 && last > 0 && best.is_none_or(|(_, end, start)| last * start > end * first) {
                    best = Some((sym, last, first));
                }
            }
        }
        let target_sym = best.map(|(s, _, _)| s);
        let held: Vec<Symbol> = ctx.positions().iter().map(|p| p.symbol).collect();
        for sym in held {
            if target_sym != Some(sym) {
                ctx.order_target_qty(sym, 0, OrderType::Market)?;
            }
        }
        if let Some(sym) = target_sym {
            ctx.order_target_weight_bps(sym, 9500, OrderType::Market)?;
        }
        Ok(())
    }
}

export_strategy!(EtfMomentum);
```

通过[策略工作台](strategy-workbench.md)编译后，以课题内可用的策略标识提交回测。日期范围须落在已解锁的样本段内。

```bash
qsuite backtest run --strategy "$STRATEGY" --param lookback=20 --wait
```

---

## 附：ABI v3 多市场单位安全与加密扩展（已生效）

为消除跨币种与跨精度混算风险并支持现货/永续统一账户回测，SDK 已升级至 **ABI v3（`ABI_VERSION = 3`）**：

- **定长符号**：`Symbol` 扩展为 `[u8; 24]`（容纳 `BTCUSDT-PERP.BINANCE`），`#[repr(C)] Copy`。
- **16 字节自描述定点量纲类型**：`Money`、`Price`、`Qty` 均封装私有 `raw: i64` 与 `(Currency, scale)` 单位元信息（`Currency::{None, Cny, Usdt, Usd, Btc}`），刻意移除跨币种 `PartialOrd`/`Ord` 防止编译期误比较，提供显式 checked 运算与 `SdkError::CurrencyMismatch`。
- **加密扩展枚举与视图**：新增 `BarIntervalView`（`M1 / M15 / H1 / H4 / D1`）、`LiquidityRole`（`Unknown / Maker / Taker / Liquidation`）、`OrderKind::StopMarket`、`reduce_only`、`post_only`、`RejectReason::{CurrencyMismatch, ReduceOnlyRejected, PostOnlyRejected, InsufficientMargin}`、`SecurityType::{CryptoSpot, CryptoPerp}` 与 `CryptoQuoteView`（标记价、指数价、最近资金费率）。
- **账户与成交视图**：`AccountView` 增补保证金占用与累计资金费字段；`FillView` 增补 `liquidity_role` 与 `realized_pnl`；`order_target_weight_bps` 支持永续有符号负权重做空。
- **跨市场模板**：`qsuite-strategy-compiler` 内置模板按 `market` 字段隔离，新增 `crypto_factor_cta` 与 `crypto_funding_arb` 两套加密起始模板。
