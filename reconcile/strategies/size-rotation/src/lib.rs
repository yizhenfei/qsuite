use jq_strategy_common::{
    MIN_TRADE, cash, commission, execution_price, held, lots, metadata, open_equity,
    rotation_budget, submit_qty, tradable, trading_history, value,
};
use qsuite_strategy_sdk::{Side, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol};

#[derive(Default)]
struct SizeRotation {
    last_target: Option<Symbol>,
}

fn rising(ctx: &dyn StrategyContext, symbol: Symbol) -> Option<(Symbol, i128, i128)> {
    let rows = trading_history(ctx, symbol, 21)?;
    let start = i128::from(rows[0].close.raw());
    let end = i128::from(rows[20].close.raw());
    (end > start).then_some((symbol, start, end))
}

impl Strategy for SizeRotation {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("大小市值轮动极简基线", "06_d04eb8b2")
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let large = rising(ctx, Symbol::from_str("510300.SH"));
        let small = rising(ctx, Symbol::from_str("512100.SH"));
        let target = match (large, small) {
            (Some((big, big_start, big_end)), Some((little, little_start, little_end))) => {
                Some(if big_end * little_start >= little_end * big_start {
                    big
                } else {
                    little
                })
            }
            _ => large.or(small).map(|(symbol, _, _)| symbol),
        };
        let equity = open_equity(ctx);
        if equity <= 0 {
            return Ok(());
        }

        let positions = ctx.positions().to_vec();
        let matches = match target {
            Some(symbol) => positions.len() == 1 && positions[0].symbol == symbol,
            None => positions.is_empty(),
        };
        if target == self.last_target && matches {
            return Ok(());
        }

        let mut available = cash(ctx);
        for pos in positions {
            if Some(pos.symbol) != target
                && let Some(bar) = tradable(ctx, pos.symbol)
                && value(jq_strategy_common::whole(pos.sellable_qty), bar.open) >= MIN_TRADE
            {
                submit_qty(
                    ctx,
                    pos.symbol,
                    Side::Sell,
                    jq_strategy_common::whole(pos.sellable_qty),
                )?;
                let proceeds = value(
                    jq_strategy_common::whole(pos.sellable_qty),
                    execution_price(ctx, bar, false, 5),
                );
                available += proceeds - commission(proceeds, 2);
            }
        }

        if let Some(symbol) = target
            && let Some(bar) = tradable(ctx, symbol)
        {
            let reserve = equity / 200;
            let need = equity - reserve - value(held(ctx, symbol), bar.open);
            let qty = lots(
                need.min(rotation_budget(available - reserve, false)),
                bar.open,
            );
            if value(qty, bar.open) >= MIN_TRADE {
                submit_qty(ctx, symbol, Side::Buy, qty)?;
            }
        }
        self.last_target = target;
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(SizeRotation);
