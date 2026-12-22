use jq_strategy_common::{held, history, metadata, open_bar, open_equity, whole};
use qsuite_strategy_sdk::{
    OrderType, Qty, Strategy, StrategyContextExt, StrategyMeta, StrategyResult, Symbol,
};

#[derive(Default)]
struct MovingAverageCross {
    target_long: bool,
    entry_pending: bool,
    entry_target: Option<i64>,
}

impl Strategy for MovingAverageCross {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("双均线交叉_沪深300ETF_5_20", "20_36bc3cfe")
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let symbol = Symbol::from_str("510300.SH");
        let rows = history(ctx, symbol, 21);
        if rows.len() != 21 || rows.iter().any(|bar| bar.close.is_none()) {
            return Ok(());
        }

        let spread = |end: usize| {
            let sum = |count| {
                rows[end - count..end]
                    .iter()
                    .map(|row| i128::from(row.close.raw()))
                    .sum::<i128>()
            };
            sum(5) * 4 - sum(20)
        };
        let previous = spread(20);
        let current = spread(21);
        if previous <= 0 && current > 0 {
            self.target_long = true;
            self.entry_pending = true;
            self.entry_target = None;
        } else if previous >= 0 && current < 0 {
            self.target_long = false;
            self.entry_pending = false;
            self.entry_target = None;
        }

        let Some(bar) = open_bar(ctx, symbol) else {
            return Ok(());
        };
        let held = held(ctx, symbol);
        if self.target_long && self.entry_pending {
            if let Some(target) = self.entry_target {
                if held == target {
                    self.entry_pending = false;
                    self.entry_target = None;
                } else {
                    ctx.order_target_qty(symbol, Qty::shares(target), OrderType::Market)?;
                }
            } else {
                let target = (open_equity(ctx) * 95 / 100 / i128::from(bar.open.raw())) as i64;
                if let Some(id) =
                    ctx.order_target_qty(symbol, Qty::shares(target), OrderType::Market)?
                    && let Some(order) =
                        ctx.today_orders().iter().find(|order| order.order_id == id)
                {
                    let delta = match order.side {
                        qsuite_strategy_sdk::Side::Buy => whole(order.order_qty),
                        qsuite_strategy_sdk::Side::Sell => -whole(order.order_qty),
                    };
                    self.entry_target = Some(held + delta);
                }
            }
        } else if !self.target_long
            && ctx
                .position(symbol)
                .is_some_and(|p| p.sellable_qty > Qty::ZERO)
        {
            ctx.order_target_qty(symbol, Qty::ZERO, OrderType::Market)?;
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(MovingAverageCross);
