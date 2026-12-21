use crate::types::*;
use std::collections::BTreeMap;

pub type StrategyResult<T> = Result<T, String>;

#[derive(Debug, Clone)]
pub struct StrategyMeta {
    pub name: String,
    pub version: String,
    pub description: String,
}

macro_rules! callback_doc {
    (on_before_trading) => {
        "盘前已完成 T+1 解锁和送转股入账。因子和历史行情截至前一交易日收盘，可按更新后的持仓提交当日委托。"
    };
    (on_bar_close) => {
        "收盘委托排队至下一交易日撮合。目标仓位在调用时换算为固定股数，隔夜委托不会随除权自动扩量。需要按除权后持仓清仓时，在 on_before_trading 下单。"
    };
    (on_bar_open) => { "开盘阶段可读取前收盘价和当日开盘价。" };
    (on_after_trading) => { "当日交易结束后调用，用于盘后处理。" };
    (on_finish) => { "回测结束时调用，用于策略收尾。" };
}

macro_rules! lifecycle {
    ($($callback:ident),+) => {
        pub trait Strategy {
            fn metadata(&self) -> StrategyMeta;
            fn init(&mut self, _: &mut dyn StrategyContext, _: &BTreeMap<String, String>) -> StrategyResult<()> { Ok(()) }
            $(#[doc = callback_doc!($callback)]
            fn $callback(&mut self, _: &mut dyn StrategyContext) -> StrategyResult<()> { Ok(()) })+
        }
    };
}
macro_rules! lifecycle_callbacks {
    ($declare:ident) => {
        $declare! { on_before_trading, on_bar_open, on_bar_close, on_after_trading, on_finish }
    };
}
pub(crate) use lifecycle_callbacks;
lifecycle_callbacks!(lifecycle);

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
        pub trait StrategyContext {
            $(fn $name(&self, $($arg: $input),*) -> query_type!($mode $output);)*
            fn factor(&self, name: &str, symbol: Symbol) -> Option<f64>;
            fn factors(&self, name: &str) -> &[FactorView];
            fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId>;
            fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()>;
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

    log_methods!(debug => Debug, info => Info, warn => Warn, error => Error);
}
impl<T: StrategyContext + ?Sized> StrategyContextExt for T {}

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
