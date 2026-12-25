use qsuite_strategy_sdk::{
    AccountView, AdjustMode, BarIntervalView, BarView, CryptoQuoteView, DATE_NONE, DateInt,
    FactorView, FillView, FutureBarView, FutureInfoView, FuturePositionView, FutureProduct,
    HistoryBar, IndexBarView, IndustryView, LogLevel, Money, OrderId, OrderRequest, OrderView,
    OwnershipType, PositionSide, PositionView, SecurityFilter, SecurityInfoView, ShareCapitalView,
    StrategyContext, SubPortfolioView, Symbol, TradingPhase,
    ffi::{FfiErrorOut, FfiSlice, FfiStr, HostContextHandle, HostVTable},
};
use std::ffi::c_void;

pub(crate) fn with_host_handle<R>(
    mut ctx: &mut dyn StrategyContext,
    f: impl FnOnce(*mut HostContextHandle) -> R,
) -> R {
    let mut handle = HostContextHandle {
        ctx: (&raw mut ctx).cast(),
        vtable: &HOST_VTABLE,
    };
    f(&raw mut handle)
}

unsafe fn shared_context<'a>(ctx: *mut c_void) -> &'a dyn StrategyContext {
    unsafe { &**ctx.cast::<&mut dyn StrategyContext>() }
}

unsafe fn mutable_context<'a>(ctx: *mut c_void) -> &'a mut dyn StrategyContext {
    unsafe { &mut **ctx.cast::<&mut dyn StrategyContext>() }
}

macro_rules! host_queries {
    ($($name:ident($($arg:ident: $input:ty),*) -> $mode:ident $output:ty;)*) => {
        $(host_queries!(@callback $name($($arg: $input),*) -> $mode $output);)*

        static HOST_VTABLE: HostVTable = HostVTable {
            $($name,)*
            submit_order,
            cancel_order,
            transfer_cash,
            log,
            factor,
            factors,
        };
    };
    (@callback $name:ident($($arg:ident: $input:ty),*) -> value $output:ty) => {
        unsafe extern "C" fn $name(ctx: *mut c_void, $($arg: $input),*) -> $output {
            unsafe { shared_context(ctx) }.$name($($arg),*)
        }
    };
    (@callback $name:ident($($arg:ident: $input:ty),*) -> date $output:ty) => {
        unsafe extern "C" fn $name(ctx: *mut c_void, $($arg: $input),*) -> $output {
            unsafe { shared_context(ctx) }.$name($($arg),*).unwrap_or(DateInt(DATE_NONE))
        }
    };
    (@callback $name:ident($($arg:ident: $input:ty),*) -> slice $output:ty) => {
        unsafe extern "C" fn $name(ctx: *mut c_void, $($arg: $input),*) -> FfiSlice<$output> {
            FfiSlice::from_slice(unsafe { shared_context(ctx) }.$name($($arg),*))
        }
    };
    (@callback $name:ident($($arg:ident: $input:ty),*) -> optional $output:ty) => {
        unsafe extern "C" fn $name(ctx: *mut c_void, $($arg: $input,)* out: *mut $output) -> bool {
            if let Some(value) = unsafe { shared_context(ctx) }.$name($($arg),*) {
                unsafe { out.write(value) };
                true
            } else {
                false
            }
        }
    };
}

host_queries! {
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

unsafe extern "C" fn submit_order(
    ctx: *mut c_void,
    req: &OrderRequest,
    id: &mut OrderId,
    err: &mut FfiErrorOut,
) -> i32 {
    match unsafe { mutable_context(ctx) }.submit_order(req) {
        Ok(order_id) => {
            *id = order_id;
            0
        }
        Err(message) => {
            err.write_str(&message);
            1
        }
    }
}

unsafe extern "C" fn cancel_order(ctx: *mut c_void, id: OrderId, err: &mut FfiErrorOut) -> i32 {
    match unsafe { mutable_context(ctx) }.cancel_order(id) {
        Ok(()) => 0,
        Err(message) => {
            err.write_str(&message);
            1
        }
    }
}

unsafe extern "C" fn transfer_cash(
    ctx: *mut c_void,
    from_pindex: usize,
    to_pindex: usize,
    amount: Money,
    err: &mut FfiErrorOut,
) -> i32 {
    match unsafe { mutable_context(ctx) }.transfer_cash(from_pindex, to_pindex, amount) {
        Ok(()) => 0,
        Err(message) => {
            err.write_str(&message);
            1
        }
    }
}

unsafe extern "C" fn log(ctx: *mut c_void, level: LogLevel, message: FfiStr) {
    let message = unsafe { message.as_str() };
    unsafe { mutable_context(ctx) }.log(level, message);
}

unsafe extern "C" fn factor(
    handle: HostContextHandle,
    name: FfiStr,
    symbol: Symbol,
    out: *mut f64,
) -> bool {
    if let Some(value) = unsafe { shared_context(handle.ctx).factor(name.as_str(), symbol) } {
        unsafe { out.write(value) };
        true
    } else {
        false
    }
}

unsafe extern "C" fn factors(handle: HostContextHandle, name: FfiStr) -> FfiSlice<FactorView> {
    FfiSlice::from_slice(unsafe { shared_context(handle.ctx).factors(name.as_str()) })
}
