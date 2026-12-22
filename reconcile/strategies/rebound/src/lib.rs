use std::collections::BTreeMap;

use jq_strategy_common::{approximate_target, cash, metadata, open_bar, trading_history};
use qsuite_strategy_sdk::{
    DateInt, OrderType, Price, Strategy, StrategyContextExt, StrategyMeta, StrategyResult, Symbol,
};

struct Rebound {
    symbol: Symbol,
    entry: Option<(DateInt, Price)>,
    hold_days: usize,
    above_ma10: bool,
}

impl Default for Rebound {
    fn default() -> Self {
        Self {
            symbol: Symbol::from_str("601012.SH"),
            entry: None,
            hold_days: 0,
            above_ma10: false,
        }
    }
}

impl Rebound {
    fn reset(&mut self) {
        self.entry = None;
        self.hold_days = 0;
        self.above_ma10 = false;
    }
}

impl Strategy for Rebound {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("空头均线5日新高搏反弹", "08_129f486a")
    }

    fn init_raw(
        &mut self,
        _: &mut qsuite_strategy_sdk::InitContext<'_>,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        if let Some(symbol) = params.get("symbol") {
            self.symbol = symbol.parse()?;
        }
        Ok(())
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let symbol = self.symbol;
        let Some(rows) = trading_history(ctx, symbol, 20) else {
            return Ok(());
        };
        if rows.iter().any(|bar| bar.high.is_none()) {
            return Ok(());
        }
        let day = ctx.current_date();
        let last = i128::from(rows[19].close.raw());
        let last_sum = |count: usize| {
            rows[20 - count..]
                .iter()
                .map(|row: &qsuite_strategy_sdk::HistoryBar| i128::from(row.close.raw()))
                .sum::<i128>()
        };
        let sum5 = last_sum(5);
        let sum10 = last_sum(10);
        let sum20 = last_sum(20);

        if let Some(pos) = ctx
            .position(symbol)
            .filter(|pos| pos.total_qty > qsuite_strategy_sdk::Qty::ZERO)
        {
            if let Some((entry_date, entry_price)) = self.entry
                && day > entry_date
            {
                self.hold_days += 1;
                self.above_ma10 |= last * 10 >= sum10;
                let cost = if pos.avg_cost.raw() > 0 {
                    pos.avg_cost
                } else {
                    entry_price
                };
                let stop = cost.raw() > 0 && last * 100 <= i128::from(cost.raw()) * 95;
                let exit = stop
                    || if self.above_ma10 {
                        last * 10 < sum10
                    } else {
                        self.hold_days >= 5
                    };
                if exit
                    && pos.sellable_qty > qsuite_strategy_sdk::Qty::ZERO
                    && open_bar(ctx, symbol).is_some_and(|bar| {
                        !bar.has_price_limit
                            || i128::from(bar.open.raw()) * 1_000
                                > i128::from(bar.limit_down.raw()) * 1_001
                    })
                {
                    ctx.order_target_qty(
                        symbol,
                        qsuite_strategy_sdk::Qty::ZERO,
                        OrderType::Market,
                    )?;
                    self.reset();
                }
            }
            return Ok(());
        }

        self.reset();
        if sum5 * 2 >= sum10
            || sum10 * 2 >= sum20
            || rows[15..].iter().any(|bar| bar.close.raw() as i128 > last)
        {
            return Ok(());
        }
        let market = ctx.index_history(Symbol::from_str("000300.SH"), 5);
        if let [.., newest] = market
            && market.len() == 5
            && market
                .iter()
                .all(|bar| !bar.close.is_none() && bar.close.raw() <= newest.close.raw())
        {
            return Ok(());
        }
        if let Some(bar) = open_bar(ctx, symbol)
            && (!bar.has_price_limit
                || i128::from(bar.open.raw()) * 1_000 < i128::from(bar.limit_up.raw()) * 999)
        {
            let available = cash(ctx);
            let target = approximate_target(ctx, bar, available * 199 / 200, available, 3, 10);
            if ctx
                .order_target_qty(
                    symbol,
                    jq_strategy_common::sdk_qty(target),
                    OrderType::Market,
                )?
                .is_some()
            {
                self.entry = Some((day, bar.open));
            }
        }
        Ok(())
    }

    fn on_after_trading(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::AfterTradingContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        if ctx
            .position(self.symbol)
            .is_none_or(|pos| pos.total_qty == qsuite_strategy_sdk::Qty::ZERO)
        {
            self.reset();
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(Rebound);
