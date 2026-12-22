use jq_strategy_common::{
    allocation::{OpeningCash, allows_order, atr},
    metadata, open_bar, trading_history, value,
};
use qsuite_strategy_sdk::{Side, Strategy, StrategyMeta, StrategyResult, Symbol};
use rust_decimal::Decimal;

const ASSETS: [&str; 2] = ["510210.SH", "511260.SH"];

#[derive(Default)]
struct StockBondTrend {
    positions: [TrendState; ASSETS.len()],
}

#[derive(Default)]
struct TrendState {
    tranches: u8,
    last_entry: Decimal,
    entry_atr: Decimal,
    stop: Decimal,
    pending_atr: Option<Decimal>,
}

impl Strategy for StockBondTrend {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("趋势跟踪-股票-债券", "18_3d9fcd1f")
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let mut funds = OpeningCash::new(ctx, 3, 12);
        let mut entries = Vec::new();
        for (index, code) in ASSETS.into_iter().enumerate() {
            let symbol = Symbol::from_str(code);
            let (Some(bar), Some(rows)) = (open_bar(ctx, symbol), trading_history(ctx, symbol, 20))
            else {
                continue;
            };
            let state = &mut self.positions[index];
            let open = Decimal::from(bar.open.raw());
            let atr = atr(&rows, 14);
            let high = rows.iter().map(|bar| bar.high.raw()).max().unwrap();
            let low = rows.iter().map(|bar| bar.low.raw()).min().unwrap();
            let pos = ctx
                .position(symbol)
                .filter(|pos| pos.total_qty > qsuite_strategy_sdk::Qty::ZERO);
            if let Some(pos) = pos {
                if state.tranches == 0 {
                    state.tranches = 1;
                    state.last_entry = Decimal::from(pos.avg_cost.raw());
                    state.entry_atr = atr;
                    state.stop = state.last_entry - Decimal::TWO * atr;
                }
                if open < state.stop.max(Decimal::from(low)) && allows_order(bar, Side::Sell, false)
                {
                    funds.sell(ctx, bar, pos, 0)?;
                    continue;
                }
                if state.tranches < 3 && open >= state.last_entry + state.entry_atr {
                    entries.push((index, bar, atr));
                }
            } else {
                *state = TrendState::default();
                if bar.open.raw() > high {
                    entries.push((index, bar, atr));
                }
            }
        }

        let tranche_budget = funds.equity * 33 / 100;
        for (index, bar, atr) in entries {
            if !allows_order(bar, Side::Buy, false) {
                continue;
            }
            let state = &mut self.positions[index];
            let budget = if state.tranches == 2 {
                funds.available
            } else {
                tranche_budget.min(funds.available)
            };
            if budget >= value(101, bar.open) && funds.buy(ctx, bar, budget)? > 0 {
                state.pending_atr = Some(atr);
            }
        }
        Ok(())
    }

    fn on_bar_close(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarCloseContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        for (code, state) in ASSETS.into_iter().zip(&mut self.positions) {
            let Some(atr) = state.pending_atr.take() else {
                continue;
            };
            let symbol = Symbol::from_str(code);
            let Some(fill) = ctx
                .today_fills()
                .iter()
                .find(|fill| fill.symbol == symbol && fill.side == Side::Buy)
            else {
                continue;
            };
            state.last_entry = Decimal::from(fill.price.raw());
            let stop = state.last_entry - Decimal::TWO * atr;
            if state.tranches == 0 {
                state.entry_atr = atr;
                state.stop = stop;
            } else {
                state.stop = state.stop.max(stop);
            }
            state.tranches += 1;
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(StockBondTrend);
