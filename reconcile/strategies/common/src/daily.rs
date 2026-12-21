use crate::{cash, execution_price_tenths_bps, held, lots, value};
use chrono::NaiveDate;
use qsuite_strategy_sdk::{
    AdjustMode, BarView, DateInt, HistoryBar, OrderId, OrderRequest, OrderType, Qty, Side,
    StrategyContext, StrategyResult, Symbol, TradeStatus,
};

pub(crate) use rust_decimal::Decimal as D;

pub(crate) fn d(value: i64) -> D {
    D::from(value)
}

pub(crate) fn date(value: DateInt) -> Option<NaiveDate> {
    let (year, month, day) = value.to_ymd();
    NaiveDate::from_ymd_opt(year, month, day)
}

pub fn rows(
    ctx: &dyn StrategyContext,
    symbol: Symbol,
    count: usize,
    adjust: AdjustMode,
) -> Vec<HistoryBar> {
    let mut requested = count;
    loop {
        let history = ctx.history(symbol, requested, adjust);
        let mut result: Vec<_> = history
            .iter()
            .rev()
            .filter(|bar| bar.trade_status == TradeStatus::Trading)
            .take(count)
            .copied()
            .collect();
        if result.len() == count || history.len() < requested {
            result.reverse();
            return result;
        }
        requested = requested.saturating_mul(2);
    }
}

pub fn atr(rows: &[HistoryBar], width: usize) -> D {
    let sum: i128 = rows[rows.len() - width - 1..]
        .windows(2)
        .map(|pair| {
            let high = i128::from(pair[1].high.raw());
            let low = i128::from(pair[1].low.raw());
            let prev = i128::from(pair[0].close.raw());
            (high - low)
                .max((high - prev).abs())
                .max((low - prev).abs())
        })
        .sum();
    D::from(sum) / D::from(width)
}

pub fn mean_close(rows: &[HistoryBar]) -> D {
    D::from(rows.iter().map(|r| i128::from(r.close.raw())).sum::<i128>()) / D::from(rows.len())
}

pub fn adjustment(ctx: &dyn StrategyContext, sym: Symbol, previous: &HistoryBar) -> D {
    rows(ctx, sym, 1, AdjustMode::Raw)
        .last()
        .filter(|bar| bar.trade_date == previous.trade_date && bar.close.raw() > 0)
        .map_or(D::ONE, |bar| d(previous.close.raw()) / d(bar.close.raw()))
}

pub(crate) fn buy(
    ctx: &mut dyn StrategyContext,
    symbol: Symbol,
    qty: i64,
) -> StrategyResult<Option<OrderId>> {
    if qty <= 0 {
        return Ok(None);
    }
    ctx.submit_order(&OrderRequest::new(
        symbol,
        Side::Buy,
        Qty::shares(qty),
        OrderType::Market,
    ))
    .map(Some)
}

pub(crate) fn fund_qty(
    ctx: &dyn StrategyContext,
    bar: BarView,
    budget: i128,
    available: i128,
    commission_bps: i128,
    slippage_bps: i128,
) -> i64 {
    fund_qty_with_tenths_bps(
        ctx,
        bar,
        budget,
        available,
        commission_bps,
        slippage_bps * 10,
    )
}

pub(crate) fn fund_qty_with_tenths_bps(
    ctx: &dyn StrategyContext,
    bar: BarView,
    budget: i128,
    available: i128,
    commission_bps: i128,
    slippage_tenths_bps: i128,
) -> i64 {
    let price = execution_price_tenths_bps(ctx, bar, true, slippage_tenths_bps);
    let affordable = lots(
        (available - 50_000).min(available * 10_000 / (10_000 + commission_bps)),
        price,
    );
    lots(budget, bar.open).min(affordable)
}

pub(crate) fn fund_target(
    ctx: &dyn StrategyContext,
    bar: BarView,
    target: i128,
    commission_bps: i128,
    slippage_bps: i128,
) -> i64 {
    fund_qty(
        ctx,
        bar,
        target - value(held(ctx, bar.symbol), bar.open),
        cash(ctx),
        commission_bps,
        slippage_bps,
    )
}
