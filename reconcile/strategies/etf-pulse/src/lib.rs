use jq_strategy_common::{
    MIN_TRADE,
    allocation::{OpeningCash, allows_order, closes, deviation, mean},
    metadata, open_bar, trading_history,
};
use qsuite_strategy_sdk::{Side, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol};

const ASSETS: [&str; 3] = ["510300.SH", "510500.SH", "512100.SH"];
const SLOTS: usize = 2;
const MAX_HOLD_DAYS: u8 = 8;

#[derive(Default)]
struct EtfPulse {
    hold_days: [u8; ASSETS.len()],
}

struct Indicators {
    close: f64,
    ma5: f64,
    rsi: f64,
    zscore: f64,
    entry: bool,
}

fn wilder_rsi(closes: &[f64]) -> f64 {
    let mut changes = closes[closes.len() - 60..].windows(2).map(|p| p[1] - p[0]);
    let first = changes.next().unwrap();
    let second = changes.next().unwrap();
    let mut gain = (first.max(0.0) + second.max(0.0)) / 2.0;
    let mut loss = ((-first).max(0.0) + (-second).max(0.0)) / 2.0;
    for change in changes {
        gain = (gain + change.max(0.0)) / 2.0;
        loss = (loss + (-change).max(0.0)) / 2.0;
    }
    if loss > 0.0 {
        100.0 - 100.0 / (1.0 + gain / loss)
    } else if gain > 0.0 {
        100.0
    } else {
        50.0
    }
}

fn zscore(closes: &[f64]) -> f64 {
    let window = &closes[closes.len() - 20..];
    let std = deviation(window, 0);
    if std > 1e-5 {
        (window[19] - mean(window)) / std
    } else {
        0.0
    }
}

fn indicators(ctx: &dyn StrategyContext, symbol: Symbol) -> Option<Indicators> {
    let history = trading_history(ctx, symbol, 123)?;
    let closes = closes(&history);
    let n = closes.len();
    let close = closes[n - 1];
    let ma5 = mean(&closes[n - 5..]);
    let ma120 = mean(&closes[n - 120..]);
    let rsi = wilder_rsi(&closes);
    let entry = if close > ma120 {
        rsi < 10.0
    } else {
        close > history[n - 1].open.raw() as f64
            && close <= ma5
            && (0..3).any(|lag| {
                let end = n - lag;
                let window = &closes[..end];
                closes[end - 1] <= mean(&closes[end - 120..end])
                    && zscore(window) < -2.3
                    && wilder_rsi(window) < 5.0
            })
    };
    Some(Indicators {
        close,
        ma5,
        rsi,
        zscore: zscore(&closes),
        entry,
    })
}

impl Strategy for EtfPulse {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("多资产ETF双模脉冲策略", "13_cea9aaa3")
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        let symbols = ASSETS.map(Symbol::from_str);
        let mut funds = OpeningCash::new(ctx, 2, 5);
        let mut occupied = 0;
        let mut candidates = Vec::new();
        for (index, symbol) in symbols.into_iter().enumerate() {
            let ind = indicators(ctx, symbol);
            let bar = open_bar(ctx, symbol);
            if let Some(pos) = ctx
                .position(symbol)
                .filter(|pos| pos.total_qty > qsuite_strategy_sdk::Qty::ZERO)
            {
                let exit = ind.as_ref().is_some_and(|ind| ind.close > ind.ma5)
                    || self.hold_days[index] >= MAX_HOLD_DAYS;
                if exit
                    && let Some(bar) = bar.filter(|bar| allows_order(*bar, Side::Sell, true))
                    && funds.sell(ctx, bar, pos, 0)? == jq_strategy_common::whole(pos.total_qty)
                {
                    continue;
                }
                self.hold_days[index] += 1;
                occupied += 1;
            } else {
                self.hold_days[index] = 0;
                if let Some(ind) = ind.filter(|ind| ind.entry)
                    && let Some(bar) = bar.filter(|bar| allows_order(*bar, Side::Buy, true))
                {
                    candidates.push((index, bar, ind));
                }
            }
        }

        candidates.sort_by(|a, b| {
            a.2.rsi
                .total_cmp(&b.2.rsi)
                .then(a.2.zscore.total_cmp(&b.2.zscore))
        });
        let slot = funds.equity * 995 / 2_000;
        for (index, bar, _) in candidates.into_iter().take(SLOTS.saturating_sub(occupied)) {
            let budget = slot.min(funds.available * 998 / 1_000);
            if budget >= MIN_TRADE && funds.buy(ctx, bar, budget)? > 0 {
                self.hold_days[index] = 1;
            }
        }
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(EtfPulse);
