use crate::types::*;
use std::collections::BTreeMap;

pub type StrategyResult<T> = Result<T, String>;

#[derive(Debug, Clone)]
pub struct StrategyMeta {
    pub name: String,
    pub version: String,
    pub description: String,
}

/// 强类型策略参数单一数据源契约，通常通过 `#[derive(StrategyParams)]` 自动实现。
pub trait StrategyParams: Sized {
    fn param_specs() -> Vec<ParamSpec>;
    fn from_map(params: &BTreeMap<String, String>) -> StrategyResult<Self>;
}

/// 无自定义参数的策略占位类型。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoParams;

impl StrategyParams for NoParams {
    fn param_specs() -> Vec<ParamSpec> {
        Vec::new()
    }

    fn from_map(params: &BTreeMap<String, String>) -> StrategyResult<Self> {
        for key in params.keys() {
            if !matches!(key.as_str(), "safe_haven_etf" | "safe_haven_income") {
                return Err(format!("unknown parameter: {key}"));
            }
        }
        Ok(Self)
    }
}

/// 策略核心契约（ABI v4）：回调按交易阶段拆分为专属能力 Context，编译期阻断前视掩码读取与非法阶段下单。
pub trait Strategy {
    type Params: StrategyParams;

    fn metadata(&self) -> StrategyMeta;

    fn param_specs(&self) -> Vec<ParamSpec> {
        Self::Params::param_specs()
    }

    fn init(&mut self, _ctx: &mut InitContext<'_>, _params: Self::Params) -> StrategyResult<()> {
        Ok(())
    }

    fn init_raw(
        &mut self,
        ctx: &mut InitContext<'_>,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        let parsed = Self::Params::from_map(params)?;
        self.init(ctx, parsed)
    }

    /// 盘前已完成 T+1 解锁和送转股入账。因子和历史行情截至前一交易日收盘，可按更新后的持仓提交当日委托。
    fn on_before_trading(&mut self, _ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
        Ok(())
    }

    /// 开盘阶段可读取前收盘价和当日开盘价。
    fn on_bar_open(&mut self, _ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        Ok(())
    }

    /// 收盘委托排队至下一交易日撮合。目标仓位在调用时换算为固定股数，隔夜委托不会随除权自动扩量。需要按除权后持仓清仓时，在 on_before_trading 下单。
    fn on_bar_close(&mut self, _ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
        Ok(())
    }

    /// 当日交易结束后调用，仅提供只读上下文（编译期禁止下单）。
    fn on_after_trading(&mut self, _ctx: &mut AfterTradingContext<'_>) -> StrategyResult<()> {
        Ok(())
    }

    /// 回测结束时调用，仅提供只读汇总上下文（编译期禁止下单或读取当日行情）。
    fn on_finish(&mut self, _ctx: &mut FinishContext<'_>) -> StrategyResult<()> {
        Ok(())
    }
}

macro_rules! context_queries {
    ($declare:ident) => {
        $declare! {
            current_date() -> value DateInt;
            current_time_ms() -> value i64;
            bar_interval() -> value BarIntervalView;
            trading_phase() -> value TradingPhase;
            trade_day_index() -> value usize;
            prev_trade_date(offset: usize) -> date DateInt;
            is_month_start() -> value bool;
            is_month_end() -> value bool;
            is_week_start() -> value bool;
            is_week_end() -> value bool;

            security_info(symbol: Symbol) -> optional SecurityInfoView;
            all_securities(filter: &SecurityFilter) -> slice Symbol;
            index_constituents(index_id: Symbol) -> slice Symbol;
            industry(symbol: Symbol) -> optional IndustryView;
            ownership(symbol: Symbol) -> optional OwnershipType;
            share_capital(symbol: Symbol) -> optional ShareCapitalView;

            bar(symbol: Symbol) -> optional BarView;
            all_bars(filter: &SecurityFilter) -> slice BarView;
            history(symbol: Symbol, count: usize, adj: AdjustMode) -> slice HistoryBar;
            crypto_quote(symbol: Symbol) -> optional CryptoQuoteView;
            index_bar(index_id: Symbol) -> optional IndexBarView;
            index_history(index_id: Symbol, count: usize) -> slice IndexBarView;

            account() -> value AccountView;
            position(symbol: Symbol) -> optional PositionView;
            positions() -> slice PositionView;
            subportfolios() -> slice SubPortfolioView;
            positions_in(pindex: usize) -> slice PositionView;
            future_positions(pindex: usize) -> slice FuturePositionView;
            future_position(pindex: usize, symbol: Symbol, side: PositionSide) -> optional FuturePositionView;
            future_info(symbol: Symbol) -> optional FutureInfoView;
            dominant_future(product: FutureProduct) -> optional Symbol;
            future_bar(symbol: Symbol) -> optional FutureBarView;
            future_history(symbol: Symbol, count: usize) -> slice FutureBarView;
            open_orders() -> slice OrderView;
            today_orders() -> slice OrderView;
            today_fills() -> slice FillView;
        }
    };
}
pub(crate) use context_queries;

macro_rules! query_type {
    (value $ty:ty) => { $ty };
    (slice $ty:ty) => { &[$ty] };
    ($optional:ident $ty:ty) => { Option<$ty> };
}
pub(crate) use query_type;

macro_rules! declare_context {
    ($($name:ident($($arg:ident: $input:ty),*) -> $mode:ident $output:ty;)*) => {
        /// 宿主引擎 / FFI / Mock 实现的底层原始上下文接口。
        pub trait StrategyContext {
            $(fn $name(&self, $($arg: $input),*) -> query_type!($mode $output);)*
            fn factor(&self, name: &str, symbol: Symbol) -> Option<f64>;
            fn factors(&self, name: &str) -> &[FactorView];
            fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId>;
            fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()>;
            fn transfer_cash(
                &mut self,
                from_pindex: usize,
                to_pindex: usize,
                amount: Money,
            ) -> StrategyResult<()>;
            fn log(&mut self, level: LogLevel, message: &str);
        }
    };
}
context_queries!(declare_context);

macro_rules! log_methods {
    ($($name:ident => $level:ident),+) => {
        $(fn $name(&mut self, message: &str) { self.log(LogLevel::$level, message); })+
    };
}

type TargetResult = StrategyResult<Option<OrderId>>;

pub trait StrategyContextExt: StrategyContext {
    fn order_target_qty(&mut self, symbol: Symbol, target: Qty, kind: OrderType) -> TargetResult {
        target_qty(self, symbol, target, kind)
            .inspect_err(|err| self.error(&format!("order_target_qty {symbol}: {err}")))
    }

    fn order_target_value(
        &mut self,
        symbol: Symbol,
        target: Money,
        kind: OrderType,
    ) -> TargetResult {
        target_value(self, symbol, target, kind)
            .inspect_err(|err| self.error(&format!("order_target_value {symbol}: {err}")))
    }

    fn order_target_weight_bps(
        &mut self,
        symbol: Symbol,
        weight_bps: i32,
        kind: OrderType,
    ) -> TargetResult {
        let result = (|| {
            let is_perp = self
                .security_info(symbol)
                .is_some_and(|info| info.security_type == SecurityType::CryptoPerp);
            if is_perp {
                if !(-200_000..=200_000).contains(&weight_bps) {
                    return Err("weight outside -200000..=200000 bps".into());
                }
            } else if !(0..=10_000).contains(&weight_bps) {
                return Err("weight outside 0..=10000 bps".into());
            }
            let equity = self.account().total_equity;
            if equity.is_none() || equity.is_negative() {
                return Err("invalid total equity".into());
            }
            let value = equity.checked_mul_bps(i64::from(weight_bps))?;
            target_value(self, symbol, value, kind)
        })();
        result.inspect_err(|err| self.error(&format!("order_target_weight_bps {symbol}: {err}")))
    }

    fn rebalance_target_weights_bps(
        &mut self,
        target_weights_bps: &BTreeMap<Symbol, i32>,
        policy: &crate::portfolio::RebalancePolicy,
    ) -> StrategyResult<crate::portfolio::RebalanceReport> {
        crate::portfolio::rebalance_target_weights_bps(self, target_weights_bps, policy)
            .inspect_err(|err| self.error(&format!("rebalance_target_weights_bps: {err}")))
    }

    fn submit_order_in(&mut self, pindex: usize, req: &OrderRequest) -> StrategyResult<OrderId> {
        let idx = u8::try_from(pindex).map_err(|_| "subportfolio index out of range".to_owned())?;
        self.submit_order(&req.with_subportfolio(idx))
    }

    fn order_future_target_lots(
        &mut self,
        pindex: usize,
        symbol: Symbol,
        side: PositionSide,
        target_lots: i64,
        kind: OrderType,
    ) -> TargetResult {
        target_future_lots(self, pindex, symbol, side, target_lots, kind)
            .inspect_err(|err| self.error(&format!("order_future_target_lots {symbol}: {err}")))
    }

    log_methods!(debug => Debug, info => Info, warn => Warn, error => Error);
}
impl<T: StrategyContext + ?Sized> StrategyContextExt for T {}

/// 跨阶段只读共享能力接口，便于编写可复用的通用选股/风控辅助函数。
pub trait BaseContext {
    fn current_date(&self) -> DateInt;
    fn current_time_ms(&self) -> i64;
    fn bar_interval(&self) -> BarIntervalView;
    fn trading_phase(&self) -> TradingPhase;
    fn trade_day_index(&self) -> usize;
    fn prev_trade_date(&self, offset: usize) -> Option<DateInt>;
    fn is_month_start(&self) -> bool;
    fn is_month_end(&self) -> bool;
    fn is_week_start(&self) -> bool;
    fn is_week_end(&self) -> bool;

    fn security_info(&self, symbol: Symbol) -> Option<SecurityInfoView>;
    fn all_securities(&self, filter: &SecurityFilter) -> &[Symbol];
    fn index_constituents(&self, index_id: Symbol) -> &[Symbol];
    fn industry(&self, symbol: Symbol) -> Option<IndustryView>;
    fn ownership(&self, symbol: Symbol) -> Option<OwnershipType>;

    fn history(&self, symbol: Symbol, count: usize, adj: AdjustMode) -> &[HistoryBar];
    fn crypto_quote(&self, symbol: Symbol) -> Option<CryptoQuoteView>;
    fn index_history(&self, index_id: Symbol, count: usize) -> &[IndexBarView];

    fn account(&self) -> AccountView;
    fn position(&self, symbol: Symbol) -> Option<PositionView>;
    fn positions(&self) -> &[PositionView];
    fn subportfolios(&self) -> &[SubPortfolioView];
    fn positions_in(&self, pindex: usize) -> &[PositionView];
    fn future_positions(&self, pindex: usize) -> &[FuturePositionView];
    fn future_position(
        &self,
        pindex: usize,
        symbol: Symbol,
        side: PositionSide,
    ) -> Option<FuturePositionView>;
    fn future_info(&self, symbol: Symbol) -> Option<FutureInfoView>;
    fn dominant_future(&self, product: FutureProduct) -> Option<Symbol>;
    fn future_history(&self, symbol: Symbol, count: usize) -> &[FutureBarView];
    fn open_orders(&self) -> &[OrderView];
    fn today_orders(&self) -> &[OrderView];
    fn today_fills(&self) -> &[FillView];

    fn factor(&self, name: &str, symbol: Symbol) -> Option<f64>;
    fn factors(&self, name: &str) -> &[FactorView];

    fn log(&mut self, level: LogLevel, message: &str);
    log_methods!(debug => Debug, info => Info, warn => Warn, error => Error);
}

/// 可下单阶段的能力接口（仅 `BeforeTradingContext`、`BarOpenContext`、`BarCloseContext` 实现）。
pub trait TradingContext: BaseContext {
    fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId>;
    fn submit_order_in(&mut self, pindex: usize, req: &OrderRequest) -> StrategyResult<OrderId>;
    fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()>;
    fn transfer_cash(
        &mut self,
        from_pindex: usize,
        to_pindex: usize,
        amount: Money,
    ) -> StrategyResult<()>;
    fn order_future_target_lots(
        &mut self,
        pindex: usize,
        symbol: Symbol,
        side: PositionSide,
        target_lots: i64,
        kind: OrderType,
    ) -> TargetResult;
    fn order_target_qty(&mut self, symbol: Symbol, target: Qty, kind: OrderType) -> TargetResult;
    fn order_target_value(
        &mut self,
        symbol: Symbol,
        target: Money,
        kind: OrderType,
    ) -> TargetResult;
    fn order_target_weight_bps(
        &mut self,
        symbol: Symbol,
        weight_bps: i32,
        kind: OrderType,
    ) -> TargetResult;
    fn rebalance_target_weights_bps(
        &mut self,
        target_weights_bps: &BTreeMap<Symbol, i32>,
        policy: &crate::portfolio::RebalancePolicy,
    ) -> StrategyResult<crate::portfolio::RebalanceReport>;
}

macro_rules! impl_phase_base {
    ($name:ident) => {
        impl BaseContext for $name<'_> {
            fn current_date(&self) -> DateInt {
                self.inner.current_date()
            }
            fn current_time_ms(&self) -> i64 {
                self.inner.current_time_ms()
            }
            fn bar_interval(&self) -> BarIntervalView {
                self.inner.bar_interval()
            }
            fn trading_phase(&self) -> TradingPhase {
                self.inner.trading_phase()
            }
            fn trade_day_index(&self) -> usize {
                self.inner.trade_day_index()
            }
            fn prev_trade_date(&self, offset: usize) -> Option<DateInt> {
                self.inner.prev_trade_date(offset)
            }
            fn is_month_start(&self) -> bool {
                self.inner.is_month_start()
            }
            fn is_month_end(&self) -> bool {
                self.inner.is_month_end()
            }
            fn is_week_start(&self) -> bool {
                self.inner.is_week_start()
            }
            fn is_week_end(&self) -> bool {
                self.inner.is_week_end()
            }

            fn security_info(&self, symbol: Symbol) -> Option<SecurityInfoView> {
                self.inner.security_info(symbol)
            }
            fn all_securities(&self, filter: &SecurityFilter) -> &[Symbol] {
                self.inner.all_securities(filter)
            }
            fn index_constituents(&self, index_id: Symbol) -> &[Symbol] {
                self.inner.index_constituents(index_id)
            }
            fn industry(&self, symbol: Symbol) -> Option<IndustryView> {
                self.inner.industry(symbol)
            }
            fn ownership(&self, symbol: Symbol) -> Option<OwnershipType> {
                self.inner.ownership(symbol)
            }

            fn history(&self, symbol: Symbol, count: usize, adj: AdjustMode) -> &[HistoryBar] {
                self.inner.history(symbol, count, adj)
            }
            fn crypto_quote(&self, symbol: Symbol) -> Option<CryptoQuoteView> {
                self.inner.crypto_quote(symbol)
            }
            fn index_history(&self, index_id: Symbol, count: usize) -> &[IndexBarView] {
                self.inner.index_history(index_id, count)
            }

            fn account(&self) -> AccountView {
                self.inner.account()
            }
            fn position(&self, symbol: Symbol) -> Option<PositionView> {
                self.inner.position(symbol)
            }
            fn positions(&self) -> &[PositionView] {
                self.inner.positions()
            }
            fn subportfolios(&self) -> &[SubPortfolioView] {
                self.inner.subportfolios()
            }
            fn positions_in(&self, pindex: usize) -> &[PositionView] {
                self.inner.positions_in(pindex)
            }
            fn future_positions(&self, pindex: usize) -> &[FuturePositionView] {
                self.inner.future_positions(pindex)
            }
            fn future_position(
                &self,
                pindex: usize,
                symbol: Symbol,
                side: PositionSide,
            ) -> Option<FuturePositionView> {
                self.inner.future_position(pindex, symbol, side)
            }
            fn future_info(&self, symbol: Symbol) -> Option<FutureInfoView> {
                self.inner.future_info(symbol)
            }
            fn dominant_future(&self, product: FutureProduct) -> Option<Symbol> {
                self.inner.dominant_future(product)
            }
            fn future_history(&self, symbol: Symbol, count: usize) -> &[FutureBarView] {
                self.inner.future_history(symbol, count)
            }
            fn open_orders(&self) -> &[OrderView] {
                self.inner.open_orders()
            }
            fn today_orders(&self) -> &[OrderView] {
                self.inner.today_orders()
            }
            fn today_fills(&self) -> &[FillView] {
                self.inner.today_fills()
            }

            fn factor(&self, name: &str, symbol: Symbol) -> Option<f64> {
                self.inner.factor(name, symbol)
            }
            fn factors(&self, name: &str) -> &[FactorView] {
                self.inner.factors(name)
            }

            fn log(&mut self, level: LogLevel, message: &str) {
                self.inner.log(level, message)
            }
        }
    };
}

macro_rules! impl_phase_trading {
    ($name:ident) => {
        impl TradingContext for $name<'_> {
            fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId> {
                self.inner.submit_order(req)
            }
            fn submit_order_in(
                &mut self,
                pindex: usize,
                req: &OrderRequest,
            ) -> StrategyResult<OrderId> {
                self.inner.submit_order_in(pindex, req)
            }
            fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()> {
                self.inner.cancel_order(order_id)
            }
            fn transfer_cash(
                &mut self,
                from_pindex: usize,
                to_pindex: usize,
                amount: Money,
            ) -> StrategyResult<()> {
                self.inner.transfer_cash(from_pindex, to_pindex, amount)
            }
            fn order_future_target_lots(
                &mut self,
                pindex: usize,
                symbol: Symbol,
                side: PositionSide,
                target_lots: i64,
                kind: OrderType,
            ) -> TargetResult {
                self.inner
                    .order_future_target_lots(pindex, symbol, side, target_lots, kind)
            }
            fn order_target_qty(
                &mut self,
                symbol: Symbol,
                target: Qty,
                kind: OrderType,
            ) -> TargetResult {
                self.inner.order_target_qty(symbol, target, kind)
            }
            fn order_target_value(
                &mut self,
                symbol: Symbol,
                target: Money,
                kind: OrderType,
            ) -> TargetResult {
                self.inner.order_target_value(symbol, target, kind)
            }
            fn order_target_weight_bps(
                &mut self,
                symbol: Symbol,
                weight_bps: i32,
                kind: OrderType,
            ) -> TargetResult {
                self.inner.order_target_weight_bps(symbol, weight_bps, kind)
            }
            fn rebalance_target_weights_bps(
                &mut self,
                target_weights_bps: &BTreeMap<Symbol, i32>,
                policy: &crate::portfolio::RebalancePolicy,
            ) -> StrategyResult<crate::portfolio::RebalanceReport> {
                self.inner
                    .rebalance_target_weights_bps(target_weights_bps, policy)
            }
        }
    };
}

macro_rules! declare_phase_ctx {
    ($name:ident) => {
        pub struct $name<'a> {
            inner: &'a mut dyn StrategyContext,
        }
        impl<'a> $name<'a> {
            pub fn new(inner: &'a mut dyn StrategyContext) -> Self {
                Self { inner }
            }
            pub fn as_raw_mut(&mut self) -> &mut dyn StrategyContext {
                self.inner
            }
        }
    };
}

macro_rules! pub_log_methods {
    ($($name:ident => $level:ident),+) => {
        $(pub fn $name(&mut self, message: &str) { self.log(LogLevel::$level, message); })+
    };
}

declare_phase_ctx!(InitContext);
impl InitContext<'_> {
    pub fn current_date(&self) -> DateInt {
        self.inner.current_date()
    }
    pub fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
    pub fn bar_interval(&self) -> BarIntervalView {
        self.inner.bar_interval()
    }
    pub fn trading_phase(&self) -> TradingPhase {
        self.inner.trading_phase()
    }
    pub fn trade_day_index(&self) -> usize {
        self.inner.trade_day_index()
    }
    pub fn prev_trade_date(&self, offset: usize) -> Option<DateInt> {
        self.inner.prev_trade_date(offset)
    }
    pub fn is_month_start(&self) -> bool {
        self.inner.is_month_start()
    }
    pub fn is_month_end(&self) -> bool {
        self.inner.is_month_end()
    }
    pub fn is_week_start(&self) -> bool {
        self.inner.is_week_start()
    }
    pub fn is_week_end(&self) -> bool {
        self.inner.is_week_end()
    }
    pub fn security_info(&self, symbol: Symbol) -> Option<SecurityInfoView> {
        self.inner.security_info(symbol)
    }
    pub fn all_securities(&self, filter: &SecurityFilter) -> &[Symbol] {
        self.inner.all_securities(filter)
    }
    pub fn index_constituents(&self, index_id: Symbol) -> &[Symbol] {
        self.inner.index_constituents(index_id)
    }
    pub fn industry(&self, symbol: Symbol) -> Option<IndustryView> {
        self.inner.industry(symbol)
    }
    pub fn ownership(&self, symbol: Symbol) -> Option<OwnershipType> {
        self.inner.ownership(symbol)
    }
    pub fn account(&self) -> AccountView {
        self.inner.account()
    }
    pub fn subportfolios(&self) -> &[SubPortfolioView] {
        self.inner.subportfolios()
    }
    pub fn future_info(&self, symbol: Symbol) -> Option<FutureInfoView> {
        self.inner.future_info(symbol)
    }
    pub fn dominant_future(&self, product: FutureProduct) -> Option<Symbol> {
        self.inner.dominant_future(product)
    }
    pub fn log(&mut self, level: LogLevel, message: &str) {
        self.inner.log(level, message)
    }
    pub_log_methods!(debug => Debug, info => Info, warn => Warn, error => Error);
}

declare_phase_ctx!(BeforeTradingContext);
impl_phase_base!(BeforeTradingContext);
impl_phase_trading!(BeforeTradingContext);
impl BeforeTradingContext<'_> {
    pub fn bar(&self, symbol: Symbol) -> Option<PreOpenBarView> {
        self.inner.bar(symbol).map(PreOpenBarView::from_bar)
    }
    pub fn all_bars(&self, filter: &SecurityFilter) -> BarViewSlice<'_, PreOpenBarView> {
        BarViewSlice::new(self.inner.all_bars(filter))
    }
    pub fn share_capital(&self, symbol: Symbol) -> Option<PreOpenShareCapitalView> {
        self.inner
            .share_capital(symbol)
            .map(PreOpenShareCapitalView::from_view)
    }
    pub fn index_bar(&self, index_id: Symbol) -> Option<PreOpenIndexBarView> {
        self.inner
            .index_bar(index_id)
            .map(PreOpenIndexBarView::from_view)
    }
    pub fn future_bar(&self, symbol: Symbol) -> Option<PreOpenFutureBarView> {
        self.inner
            .future_bar(symbol)
            .map(PreOpenFutureBarView::from_view)
    }
}

declare_phase_ctx!(BarOpenContext);
impl_phase_base!(BarOpenContext);
impl_phase_trading!(BarOpenContext);
impl BarOpenContext<'_> {
    pub fn bar(&self, symbol: Symbol) -> Option<BarOpenView> {
        self.inner.bar(symbol).map(BarOpenView::from_bar)
    }
    pub fn all_bars(&self, filter: &SecurityFilter) -> BarViewSlice<'_, BarOpenView> {
        BarViewSlice::new(self.inner.all_bars(filter))
    }
    pub fn share_capital(&self, symbol: Symbol) -> Option<PreOpenShareCapitalView> {
        self.inner
            .share_capital(symbol)
            .map(PreOpenShareCapitalView::from_view)
    }
    pub fn index_bar(&self, index_id: Symbol) -> Option<IndexBarOpenView> {
        self.inner
            .index_bar(index_id)
            .map(IndexBarOpenView::from_view)
    }
    pub fn future_bar(&self, symbol: Symbol) -> Option<FutureBarOpenView> {
        self.inner
            .future_bar(symbol)
            .map(FutureBarOpenView::from_view)
    }
}

declare_phase_ctx!(BarCloseContext);
impl_phase_base!(BarCloseContext);
impl_phase_trading!(BarCloseContext);
impl BarCloseContext<'_> {
    pub fn bar(&self, symbol: Symbol) -> Option<BarView> {
        self.inner.bar(symbol)
    }
    pub fn all_bars(&self, filter: &SecurityFilter) -> &[BarView] {
        self.inner.all_bars(filter)
    }
    pub fn share_capital(&self, symbol: Symbol) -> Option<ShareCapitalView> {
        self.inner.share_capital(symbol)
    }
    pub fn index_bar(&self, index_id: Symbol) -> Option<IndexBarView> {
        self.inner.index_bar(index_id)
    }
    pub fn future_bar(&self, symbol: Symbol) -> Option<FutureBarView> {
        self.inner.future_bar(symbol)
    }
}

declare_phase_ctx!(AfterTradingContext);
impl_phase_base!(AfterTradingContext);
impl AfterTradingContext<'_> {
    pub fn bar(&self, symbol: Symbol) -> Option<BarView> {
        self.inner.bar(symbol)
    }
    pub fn all_bars(&self, filter: &SecurityFilter) -> &[BarView] {
        self.inner.all_bars(filter)
    }
    pub fn share_capital(&self, symbol: Symbol) -> Option<ShareCapitalView> {
        self.inner.share_capital(symbol)
    }
    pub fn index_bar(&self, index_id: Symbol) -> Option<IndexBarView> {
        self.inner.index_bar(index_id)
    }
    pub fn future_bar(&self, symbol: Symbol) -> Option<FutureBarView> {
        self.inner.future_bar(symbol)
    }
}

declare_phase_ctx!(FinishContext);
impl_phase_base!(FinishContext);

macro_rules! impl_phase_portfolio_read {
    ($name:ident) => {
        impl crate::portfolio::PortfolioReadContext for $name<'_> {
            fn as_portfolio_reader(&self) -> &dyn StrategyContext {
                self.inner
            }
        }
    };
}

impl_phase_portfolio_read!(BeforeTradingContext);
impl_phase_portfolio_read!(BarOpenContext);
impl_phase_portfolio_read!(BarCloseContext);
impl_phase_portfolio_read!(AfterTradingContext);

fn target_qty(
    ctx: &mut (impl StrategyContext + ?Sized),
    symbol: Symbol,
    target: Qty,
    kind: OrderType,
) -> TargetResult {
    if target.is_none() {
        return Err("missing target quantity".into());
    }
    let is_perp = ctx
        .security_info(symbol)
        .is_some_and(|info| info.security_type == SecurityType::CryptoPerp);
    if !is_perp && target.is_negative() {
        return Err("negative target quantity".into());
    }

    let mut projected = ctx
        .position(symbol)
        .map_or(Qty::from_raw(0, target.scale()), |p| p.total_qty);
    if projected.is_none() {
        return Err("invalid position quantity".into());
    }
    for pending in ctx.open_orders().iter().filter(|p| p.symbol == symbol) {
        let remaining = pending.order_qty.checked_sub(pending.filled_qty)?;
        projected = match pending.side {
            Side::Buy => projected.checked_add(remaining)?,
            Side::Sell => projected.checked_sub(remaining)?,
        };
    }

    let delta = target.checked_sub(projected)?;
    if delta.is_zero() {
        return Ok(None);
    }
    let qty = delta.abs()?;
    let (side, qty) = if is_perp {
        let info = ctx.security_info(symbol).ok_or("missing security info")?;
        if info.order_qty_step.raw() <= 0 {
            return Err("invalid perp lot rules".into());
        }
        let side = if delta.is_positive() {
            Side::Buy
        } else {
            Side::Sell
        };
        let qty = if target.is_zero() {
            qty
        } else {
            qty.checked_floor_step(info.order_qty_step)?
        };
        (side, qty)
    } else if delta.is_positive() {
        let info = ctx.security_info(symbol).ok_or("missing security info")?;
        if info.min_order_qty.raw() < 0 || info.order_qty_step.raw() <= 0 {
            return Err("invalid buy lot rules".into());
        }
        (
            Side::Buy,
            round_buy_qty(qty, info.min_order_qty, info.order_qty_step),
        )
    } else if target.is_zero() {
        (Side::Sell, qty)
    } else {
        let info = ctx.security_info(symbol).ok_or("missing security info")?;
        if info.order_qty_step.raw() <= 0 {
            return Err("invalid sell lot rules".into());
        }
        (Side::Sell, qty.checked_floor_step(info.order_qty_step)?)
    };
    if qty.is_zero() {
        return Ok(None);
    }
    ctx.submit_order(&OrderRequest::new(symbol, side, qty, kind))
        .map(Some)
}

fn target_value(
    ctx: &mut (impl StrategyContext + ?Sized),
    symbol: Symbol,
    target: Money,
    kind: OrderType,
) -> TargetResult {
    if target.is_none() {
        return Err("missing target value".into());
    }
    let is_perp = ctx
        .security_info(symbol)
        .is_some_and(|info| info.security_type == SecurityType::CryptoPerp);
    if !is_perp && target.is_negative() {
        return Err("negative target value".into());
    }
    if target.is_zero() {
        return target_qty(ctx, symbol, Qty::ZERO, kind);
    }
    let price = ctx
        .bar(symbol)
        .and_then(|bar| bar.ref_price())
        .filter(|price| price.is_positive())
        .ok_or("missing or invalid reference price")?;
    let info = ctx.security_info(symbol).ok_or("missing security info")?;
    let step = info.order_qty_step;
    let qty = if target.is_negative() {
        let abs_budget = Money::from_raw(
            target.raw().checked_abs().ok_or(SdkError::Overflow)?,
            target.currency,
            target.scale,
        );
        abs_budget.affordable_qty(price, step)?.checked_neg()?
    } else {
        target.affordable_qty(price, step)?
    };
    target_qty(ctx, symbol, qty, kind)
}

fn target_future_lots(
    ctx: &mut (impl StrategyContext + ?Sized),
    pindex: usize,
    symbol: Symbol,
    side: PositionSide,
    target_lots: i64,
    kind: OrderType,
) -> TargetResult {
    if target_lots < 0 {
        return Err("target_lots must be non-negative".into());
    }
    let idx = u8::try_from(pindex).map_err(|_| "subportfolio index out of range".to_owned())?;
    let mut projected = ctx
        .future_position(pindex, symbol, side)
        .map_or(0_i64, |p| p.total_qty.to_whole_shares().unwrap_or(0));
    for pending in ctx
        .open_orders()
        .iter()
        .filter(|p| p.subportfolio_index == idx && p.symbol == symbol && p.position_side == side)
    {
        let remaining = pending
            .order_qty
            .checked_sub(pending.filled_qty)?
            .to_whole_shares()?;
        projected = match pending.position_effect {
            PositionEffect::Open => projected
                .checked_add(remaining)
                .ok_or("projected lots overflow")?,
            PositionEffect::Close | PositionEffect::CloseToday | PositionEffect::CloseYesterday => {
                projected
                    .checked_sub(remaining)
                    .ok_or("projected lots overflow")?
            }
            PositionEffect::Auto => {
                let is_open = (side == PositionSide::Long && pending.side == Side::Buy)
                    || (side == PositionSide::Short && pending.side == Side::Sell);
                if is_open {
                    projected
                        .checked_add(remaining)
                        .ok_or("projected lots overflow")?
                } else {
                    projected
                        .checked_sub(remaining)
                        .ok_or("projected lots overflow")?
                }
            }
        };
    }
    let delta = target_lots
        .checked_sub(projected)
        .ok_or("target lots delta overflow")?;
    if delta == 0 {
        return Ok(None);
    }
    let req = if delta > 0 {
        OrderRequest::future_open(symbol, side, delta, kind).with_subportfolio(idx)
    } else {
        OrderRequest::future_close(symbol, side, delta.unsigned_abs() as i64, kind)
            .with_subportfolio(idx)
    };
    ctx.submit_order(&req).map(Some)
}
