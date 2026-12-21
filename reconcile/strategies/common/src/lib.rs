use qsuite_strategy_sdk::{
    AdjustMode, BarView, HistoryBar, OrderType, PositionView, Price, Qty, StrategyContext,
    StrategyMeta, Symbol, TradeStatus,
};

pub const MIN_TRADE: i128 = 20_000_000;
pub const LOT: i64 = 100;
pub fn sdk_qty(n: i64) -> Qty {
    Qty::shares(n)
}
pub fn whole(q: Qty) -> i64 {
    q.to_whole_shares().unwrap_or(0)
}
const MIN_COMMISSION: i128 = 50_000;

pub fn metadata(name: &str, slug: &str) -> StrategyMeta {
    StrategyMeta {
        name: name.into(),
        version: env!("CARGO_PKG_VERSION").into(),
        description: slug.into(),
    }
}

pub fn history(ctx: &dyn StrategyContext, symbol: Symbol, count: usize) -> &[HistoryBar] {
    ctx.history(symbol, count, AdjustMode::Forward)
}

pub fn trading_history(
    ctx: &dyn StrategyContext,
    symbol: Symbol,
    count: usize,
) -> Option<Vec<HistoryBar>> {
    let mut fetched = count;
    loop {
        let rows = history(ctx, symbol, fetched);
        let mut trading: Vec<_> = rows
            .iter()
            .rev()
            .filter(|bar| bar.trade_status == TradeStatus::Trading)
            .take(count)
            .copied()
            .collect();
        if trading.len() == count {
            trading.reverse();
            return trading
                .iter()
                .all(|bar| bar.close.raw() > 0)
                .then_some(trading);
        }
        if rows.len() < fetched {
            return None;
        }
        fetched = fetched.checked_mul(2)?;
    }
}

pub fn open_bar(ctx: &dyn StrategyContext, symbol: Symbol) -> Option<BarView> {
    ctx.bar(symbol)
        .filter(|bar| bar.trade_status == TradeStatus::Trading && bar.open.raw() > 0)
}

pub fn tradable(ctx: &dyn StrategyContext, symbol: Symbol) -> Option<BarView> {
    open_bar(ctx, symbol).filter(|bar| {
        !bar.has_price_limit
            || (bar.limit_down.raw() < bar.open.raw() && bar.open.raw() < bar.limit_up.raw())
    })
}

pub fn held(ctx: &dyn StrategyContext, symbol: Symbol) -> i64 {
    ctx.position(symbol).map_or(0, |pos| whole(pos.total_qty))
}

pub fn value(qty: i64, price: Price) -> i128 {
    i128::from(qty) * i128::from(price.raw())
}

pub fn lots(amount: i128, price: Price) -> i64 {
    (amount.max(0) / i128::from(price.raw()) / i128::from(LOT)) as i64 * LOT
}

pub fn cash(ctx: &dyn StrategyContext) -> i128 {
    i128::from(ctx.account().available_cash.raw())
}

pub fn open_equity(ctx: &dyn StrategyContext) -> i128 {
    cash(ctx)
        + i128::from(ctx.account().frozen_cash.raw())
        + ctx
            .positions()
            .iter()
            .map(|pos| {
                let price = ctx
                    .bar(pos.symbol)
                    .map(|bar| bar.open)
                    .filter(|price| price.raw() > 0)
                    .unwrap_or(pos.last_price);
                value(whole(pos.total_qty), price)
            })
            .sum::<i128>()
}

pub fn rotation_budget(cash_after_reserve: i128, exempt: bool) -> i128 {
    if exempt {
        return cash_after_reserve;
    }
    (cash_after_reserve - MIN_COMMISSION).min(cash_after_reserve * 5_000 / 5_001) * 1_000 / 1_001
}

pub fn sell_qty(pos: PositionView, price: Price, target: i128) -> i64 {
    if target == 0 {
        whole(pos.sellable_qty)
    } else {
        whole(pos.sellable_qty)
            .min(lots(value(whole(pos.total_qty), price) - target, price))
    }
}

pub fn execution_price(ctx: &dyn StrategyContext, bar: BarView, buy: bool, bps: i128) -> Price {
    execution_price_tenths_bps(ctx, bar, buy, bps * 10)
}

fn execution_price_tenths_bps(
    ctx: &dyn StrategyContext,
    bar: BarView,
    buy: bool,
    tenths_bps: i128,
) -> Price {
    let open = i128::from(bar.open.raw());
    let tick = ctx
        .security_info(bar.symbol)
        .map_or(1, |info| i128::from(info.tick_size.raw()).max(1));
    let scale = 100_000;
    let factor = if buy {
        scale + tenths_bps
    } else {
        scale - tenths_bps
    };
    let denominator = tick * scale;
    let rounded = ((open * factor + denominator / 2) / denominator) * tick;
    let price = Price::cny_raw(rounded as i64);
    if bar.has_price_limit {
        Price::cny_raw(price.raw().clamp(bar.limit_down.raw(), bar.limit_up.raw()))
    } else {
        price
    }
}

pub fn commission(amount: i128, rate_bps: i128) -> i128 {
    ((amount * rate_bps + 5_000) / 10_000).max(MIN_COMMISSION)
}

pub fn approximate_target(
    ctx: &dyn StrategyContext,
    bar: BarView,
    amount: i128,
    available: i128,
    commission_bps: i128,
    slippage_bps: i128,
) -> i64 {
    let desired = (amount / i128::from(bar.open.raw())) as i64;
    let position = held(ctx, bar.symbol);
    if desired <= position {
        return desired;
    }
    let price = execution_price(ctx, bar, true, slippage_bps);
    let affordable = lots(
        (available - MIN_COMMISSION).min(available * 10_000 / (10_000 + commission_bps)),
        price,
    );
    position + affordable.min((desired - position) / LOT * LOT)
}

pub fn submit_qty(
    ctx: &mut dyn StrategyContext,
    symbol: Symbol,
    side: qsuite_strategy_sdk::Side,
    qty: i64,
) -> qsuite_strategy_sdk::StrategyResult<()> {
    if qty > 0 {
        ctx.submit_order(&qsuite_strategy_sdk::OrderRequest::new(
            symbol,
            side,
            Qty::shares(qty),
            OrderType::Market,
        ))?;
    }
    Ok(())
}

pub mod channel;
mod daily;
pub mod msnr;
pub mod vic;
pub mod wave;

pub mod allocation;

pub mod core3;
pub mod cross_section;
