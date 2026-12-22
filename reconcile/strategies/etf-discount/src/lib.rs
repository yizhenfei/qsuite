use jq_strategy_common::{cross_section::OpenOrders, lots, metadata, open_bar, value};
use qsuite_strategy_sdk::{
    AdjustMode, OrderType, SecurityFilter, Strategy, StrategyMeta, StrategyResult,
};

#[derive(Default)]
struct EtfDiscount;

impl Strategy for EtfDiscount {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("81143", "21_85cfb40a")
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let Some(signal_day) = ctx.prev_trade_date(1) else {
            return Ok(());
        };
        let mut ranked = Vec::new();
        let mut has_signal = false;
        for &symbol in ctx.all_securities(&SecurityFilter::etfs_only()) {
            let Some(prior) = ctx.history(symbol, 1, AdjustMode::Raw).last() else {
                continue;
            };
            if prior.trade_date != signal_day
                || !(50_000_000_001..200_000_000_000).contains(&prior.amount.raw())
            {
                continue;
            }
            let nav = i128::from(prior.unit_nav_opt().unwrap_or(prior.close).raw());
            if nav <= 0 {
                continue;
            }
            let Some(bar) = open_bar(ctx, symbol) else {
                continue;
            };
            has_signal = true;
            let discount = (nav - i128::from(bar.open.raw())) * 1_000_000_000_000 / nav;
            if discount > 0 {
                ranked.push((discount, bar));
            }
        }
        if !has_signal {
            return Ok(());
        }
        ranked.sort_unstable_by_key(|(discount, bar)| (std::cmp::Reverse(*discount), bar.symbol));
        ranked.truncate(10);

        let mut orders = OpenOrders::new(ctx, 250, 0, 0);
        for position in ctx.positions().to_vec() {
            if !ranked.iter().any(|(_, bar)| bar.symbol == position.symbol)
                && let Some(bar) = open_bar(ctx, position.symbol)
            {
                orders.sell(
                    ctx,
                    bar,
                    position,
                    jq_strategy_common::whole(position.total_qty),
                    OrderType::Market,
                )?;
            }
        }

        let budget = orders.available;
        let total: i128 = ranked.iter().map(|(discount, _)| discount).sum();
        for (discount, bar) in ranked {
            if ctx.position(bar.symbol).is_some() {
                continue;
            }
            let target = (budget * discount / total).max(value(100, bar.open));
            if target <= orders.available {
                let qty = lots(target, bar.open);
                orders.buy(ctx, bar, qty, OrderType::Market)?;
            }
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(EtfDiscount);
