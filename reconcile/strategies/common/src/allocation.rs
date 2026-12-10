use qsuite_strategy_sdk::{
    BarView, HistoryBar, PositionView, Qty, Side, StrategyContext, StrategyResult,
};

use crate::{
    MIN_COMMISSION, cash, commission, execution_price_tenths_bps, lots, submit_qty, value,
};

pub use crate::daily::{adjustment, atr, rows};

pub fn closes(rows: &[HistoryBar]) -> Vec<f64> {
    rows.iter().map(|bar| bar.close.raw() as f64).collect()
}

pub fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

pub fn deviation(values: &[f64], ddof: usize) -> f64 {
    let center = mean(values);
    (values
        .iter()
        .map(|value| (value - center).powi(2))
        .sum::<f64>()
        / (values.len() - ddof) as f64)
        .sqrt()
}

pub fn allows_order(bar: BarView, side: Side, limit_margin: bool) -> bool {
    if !bar.has_price_limit {
        return true;
    }
    let margin = i128::from(limit_margin);
    let open = i128::from(bar.open.raw()) * 1_000;
    match side {
        Side::Buy => open < i128::from(bar.limit_up.raw()) * (1_000 - margin),
        Side::Sell => open > i128::from(bar.limit_down.raw()) * (1_000 + margin),
    }
}

pub struct OpeningCash {
    pub available: i128,
    pub equity: i128,
    pub exposure: i128,
    commission_bps: i128,
    slippage_tenths_bps: i128,
}

impl OpeningCash {
    pub fn new(ctx: &dyn StrategyContext, commission_bps: i128, slippage_bps: i128) -> Self {
        Self::new_with_tenths_bps(ctx, commission_bps, slippage_bps * 10)
    }

    pub fn new_with_tenths_bps(
        ctx: &dyn StrategyContext,
        commission_bps: i128,
        slippage_tenths_bps: i128,
    ) -> Self {
        let available = cash(ctx);
        let equity = crate::open_equity(ctx);
        Self {
            available,
            equity,
            exposure: equity - available - i128::from(ctx.account().frozen_cash.raw()),
            commission_bps,
            slippage_tenths_bps,
        }
    }

    pub fn buy(
        &mut self,
        ctx: &mut dyn StrategyContext,
        bar: BarView,
        budget: i128,
    ) -> StrategyResult<Qty> {
        let price = execution_price_tenths_bps(ctx, bar, true, self.slippage_tenths_bps);
        let max_gross = (self.available - MIN_COMMISSION)
            .min(self.available * 10_000 / (10_000 + self.commission_bps));
        let qty = lots(budget, bar.open).min(lots(max_gross, price));
        if qty > 0 {
            submit_qty(ctx, bar.symbol, Side::Buy, qty)?;
            let gross = value(qty, price);
            let cost = gross + commission(gross, self.commission_bps);
            let exposure = value(qty, bar.open);
            self.available -= cost;
            self.exposure += exposure;
            self.equity += exposure - cost;
        }
        Ok(qty)
    }

    pub fn sell(
        &mut self,
        ctx: &mut dyn StrategyContext,
        bar: BarView,
        pos: PositionView,
        target: i128,
    ) -> StrategyResult<Qty> {
        let qty = crate::sell_qty(pos, bar.open, target);
        if qty > 0 {
            submit_qty(ctx, bar.symbol, Side::Sell, qty)?;
            let price = execution_price_tenths_bps(ctx, bar, false, self.slippage_tenths_bps);
            let gross = value(qty, price);
            let proceeds = gross - commission(gross, self.commission_bps);
            let exposure = value(qty, bar.open);
            self.available += proceeds;
            self.exposure -= exposure;
            self.equity += proceeds - exposure;
        }
        Ok(qty)
    }
}
