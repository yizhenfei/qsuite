use crate::daily::{D, adjustment, atr, buy, d, fund_qty, fund_qty_with_tenths_bps, rows};
use crate::{cash, metadata, open_bar, open_equity, submit_qty};
use qsuite_strategy_sdk::{
    AdjustMode, OrderId, Side, Strategy, StrategyMeta, StrategyResult, Symbol,
};

pub type Etf30 = Channel<0>;
pub type GoldBreakout = Channel<1>;
pub type Breakout55 = Channel<2>;

#[derive(Default)]
pub struct Channel<const KIND: u8> {
    tranches: usize,
    stop: D,
    last_entry: D,
    entry_atr: D,
    locked: bool,
    pending_clear: bool,
    pending: Option<(OrderId, D)>,
}

impl<const KIND: u8> Strategy for Channel<KIND> {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        match KIND {
            0 => metadata("趋势跟踪-20日最高价-ETF30", "19_7fc233ea"),
            1 => metadata("趋势跟踪-20日突破-黄金", "23_f69e7c03"),
            _ => metadata("趋势跟踪-50日突破", "24_4862eba7"),
        }
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let gold = KIND == 1;
        let symbol = Symbol::from_str(if gold { "518880.SH" } else { "510050.SH" });
        let Some(bar) = open_bar(ctx, symbol) else {
            return Ok(());
        };
        let width = if gold { 20 } else { 14 };
        let entry_window: usize = if KIND == 2 { 55 } else { 20 };
        let need = entry_window.max(width + 1);
        let bars = rows(ctx, symbol, need, AdjustMode::Forward);
        if bars.len() != need {
            return Ok(());
        }
        let high = bars[need - entry_window..]
            .iter()
            .map(|r| r.high.raw())
            .max()
            .unwrap();
        let low = bars[need - 20..].iter().map(|r| r.low.raw()).min().unwrap();
        let n = atr(&bars, width);
        let price = d(bar.open.raw());
        let weights: &[i128] = match KIND {
            0 => &[33, 33, 34],
            1 => &[25, 25, 25, 25],
            _ => &[50, 30, 20],
        };
        if let Some(pos) = ctx.position(symbol) {
            let avg = d(pos.avg_cost.raw());
            if KIND != 0 {
                let ratio = adjustment(ctx, symbol, &bars[need - 1]);
                if (ratio - D::ONE).abs() > D::new(1, 6) {
                    self.stop = if gold && self.locked {
                        avg
                    } else if gold {
                        (self.stop * ratio).min(avg)
                    } else {
                        self.stop * ratio
                    };
                    self.last_entry *= ratio;
                    self.entry_atr *= ratio;
                }
            }
            let floor = self.stop.max(d(low));
            if self.pending_clear || price < floor || (gold && price == floor) {
                return submit_qty(ctx, symbol, Side::Sell, crate::whole(pos.sellable_qty));
            }
            if gold && !self.locked && price >= avg + d(2) * n {
                self.stop = avg;
                self.locked = true;
            }
            let spacing = if gold {
                self.entry_atr / d(2)
            } else {
                self.entry_atr
            };
            if self.tranches >= weights.len() || price < self.last_entry + spacing {
                return Ok(());
            }
        } else {
            *self = Self::default();
            if price <= d(high) {
                return Ok(());
            }
        }
        let available = cash(ctx);
        let budget = if self.tranches + 1 == weights.len() {
            available
        } else {
            (open_equity(ctx) * weights[self.tranches] / 100).min(available)
        };
        let qty = if KIND == 2 {
            fund_qty_with_tenths_bps(ctx, bar, budget, available, 3, 123)
        } else {
            fund_qty(ctx, bar, budget, available, 3, 12)
        };
        self.pending = buy(ctx, symbol, qty)?.map(|id| (id, n));
        Ok(())
    }

    fn on_bar_close(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarCloseContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        if KIND == 1
            && let Some(sale) = ctx
                .today_fills()
                .iter()
                .find(|fill| fill.side == Side::Sell)
        {
            self.pending_clear = ctx.position(sale.symbol).is_some();
        }
        let Some((id, n)) = self.pending.take() else {
            return Ok(());
        };
        let Some(fill) = ctx.today_fills().iter().find(|fill| fill.order_id == id) else {
            return Ok(());
        };
        let entry = d(fill.price.raw());
        let mult = if KIND == 2 { D::new(25, 1) } else { d(2) };
        let stop = entry - mult * n;
        self.last_entry = entry;
        if self.tranches == 0 {
            self.entry_atr = n;
            self.stop = stop;
        } else if KIND == 1 {
            let avg = d(ctx.position(fill.symbol).unwrap().avg_cost.raw());
            self.stop = self.stop.max(stop.min(avg)).min(avg);
            if let Some(bar) = ctx.bar(fill.symbol)
                && d(bar.open.raw()) >= avg + d(2) * n
            {
                self.stop = avg;
            }
            self.locked = (self.stop - avg).abs() <= D::new(1, 1);
        } else {
            self.stop = self.stop.max(stop);
        }
        self.tranches += 1;
        Ok(())
    }
}
