use std::collections::BTreeMap;

use qsuite_strategy_sdk::{
    BarView, DateInt, HistoryBar, OrderType, StrategyContext, StrategyResult, Symbol, TradeStatus,
};

use crate::{
    cross_section::{OpenOrders, StockFlags, can_buy, can_sell, lot_qty, sector, sh_sz},
    history, open_bar, open_equity, value,
};
use qsuite_strategy_sdk::SecurityFilter;

#[derive(Default)]
pub struct Core3<const BRUNI: bool> {
    flags: StockFlags,
    shadow: Shadow,
}

#[derive(Default)]
struct Shadow {
    targets: BTreeMap<Symbol, i64>,
    nav: Vec<f64>,
}

impl Shadow {
    fn update(&mut self, ctx: &dyn StrategyContext) {
        if self.targets.is_empty() {
            return;
        }
        let mut sum = 0.0;
        let mut count = 0;
        for (&symbol, prior) in &mut self.targets {
            let close = signal_close(ctx, symbol);
            if *prior > 0 && close > 0 {
                let ret = close as f64 / *prior as f64 - 1.0;
                if ret > -0.25 && ret < 0.25 {
                    sum += ret;
                    count += 1;
                }
            }
            *prior = close;
        }
        if count > 0 || self.targets.values().any(|&close| close > 0) {
            let nav = self.nav.last().copied().unwrap_or(1.0);
            self.nav.push(if count == 0 {
                nav
            } else {
                nav * (1.0 + sum / f64::from(count))
            });
        }
    }

    fn scale(&self) -> i128 {
        let n = self.nav.len();
        if n < 60 {
            return 100;
        }
        let above =
            |window| self.nav[n - 1] >= self.nav[n - window..].iter().sum::<f64>() / window as f64;
        if above(20) && above(60) { 100 } else { 30 }
    }
}

fn signal_close(ctx: &dyn StrategyContext, symbol: Symbol) -> i64 {
    history(ctx, symbol, 1)
        .last()
        .filter(|bar| Some(bar.trade_date) == ctx.prev_trade_date(1))
        .map_or(0, |bar| bar.close.raw())
}

impl<const BRUNI: bool> Core3<BRUNI> {
    pub fn init(&mut self, params: &BTreeMap<String, String>) -> StrategyResult<()> {
        self.flags = StockFlags::load(params)?;
        Ok(())
    }

    pub fn on_bar_open(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        if BRUNI {
            self.shadow.update(ctx);
        }
        if !ctx.is_week_start() {
            return Ok(());
        }
        let (Some(signal), Some(limit_start), Some(ipo_cutoff)) = (
            ctx.prev_trade_date(1),
            ctx.prev_trade_date(40),
            ctx.prev_trade_date(60),
        ) else {
            return Ok(());
        };
        let start20 = ctx.prev_trade_date(20);
        let mut scored = Vec::new();
        for &symbol in ctx.all_securities(&SecurityFilter::stocks_only()) {
            if !sh_sz(symbol)
                || symbol.as_str().starts_with("688")
                || ctx
                    .security_info(symbol)
                    .is_none_or(|info| info.list_date > ipo_cutoff)
            {
                continue;
            }
            if self.flags.is_st(symbol, signal) || self.flags.hit_limit(symbol, limit_start, signal)
            {
                continue;
            }
            if let Some(factors) = factors(
                history(ctx, symbol, 60),
                ipo_cutoff,
                signal,
                limit_start,
                start20,
            ) {
                scored.push(Score {
                    symbol,
                    factors,
                    rank: 0,
                });
            }
        }
        let ranked = rank(scored);
        let selected = select(ctx, &ranked);
        if selected.is_empty() {
            return Ok(());
        }
        let scale = if BRUNI {
            self.shadow.targets = selected
                .iter()
                .map(|&symbol| (symbol, signal_close(ctx, symbol)))
                .collect();
            self.shadow.scale()
        } else {
            100
        };
        rebalance(ctx, &selected, scale)
    }
}

fn factors(
    bars: &[HistoryBar],
    start: DateInt,
    signal: DateInt,
    start40: DateInt,
    start20: Option<DateInt>,
) -> Option<[f64; 3]> {
    let bars = &bars[bars.partition_point(|bar| bar.trade_date < start)..];
    if bars.len() < 55
        || bars.last()?.trade_date != signal
        || bars.last()?.trade_status != TradeStatus::Trading
        || bars
            .iter()
            .filter(|bar| bar.trade_status == TradeStatus::Trading)
            .count()
            < 55
    {
        return None;
    }
    let start20 = start20?;
    let recent = &bars[bars.partition_point(|bar| bar.trade_date < start20)..];
    let amount = recent
        .iter()
        .map(|bar| i128::from(bar.amount.raw().max(0)))
        .sum::<i128>();
    if amount < 30_000_000 * 10_000 * 20 {
        return None;
    }
    let mut eff_sum = 0.0;
    let mut eff_count = 0;
    for bar in bars {
        let range = bar.high.raw().saturating_sub(bar.low.raw());
        if range > 0 && bar.open.raw() > 0 && bar.close.raw() > 0 {
            eff_sum += (bar.close.raw() - bar.open.raw()).abs() as f64 / range as f64;
            eff_count += 1;
        }
    }
    let bars = &bars[bars.partition_point(|bar| bar.trade_date < start40)..];
    let n = bars.len() as f64;
    let high_mean = bars.iter().map(|bar| bar.high.raw() as f64).sum::<f64>() / n;
    let vol_mean = bars
        .iter()
        .map(|bar| crate::whole(bar.volume).max(0) as f64)
        .sum::<f64>()
        / n;
    let (mut cov, mut high_ss, mut vol_ss) = (0.0, 0.0, 0.0);
    for bar in bars {
        let dh = bar.high.raw() as f64 - high_mean;
        let dv = crate::whole(bar.volume).max(0) as f64 - vol_mean;
        cov += dh * dv;
        high_ss += dh * dh;
        vol_ss += dv * dv;
    }
    if eff_count == 0 || high_ss <= 0.0 || vol_ss <= 0.0 || vol_mean <= 0.0 || n <= 1.0 {
        return None;
    }
    Some([
        eff_sum / f64::from(eff_count),
        cov / (high_ss * vol_ss).sqrt(),
        (vol_ss / (n - 1.0)).sqrt() / vol_mean,
    ])
}

struct Score {
    symbol: Symbol,
    factors: [f64; 3],
    rank: usize,
}

fn rank(mut scored: Vec<Score>) -> Vec<Symbol> {
    for dim in 0..3 {
        scored.sort_unstable_by(|a, b| a.factors[dim].total_cmp(&b.factors[dim]));
        let mut i = 0;
        while i < scored.len() {
            let value = scored[i].factors[dim];
            let end = i + scored[i..].partition_point(|score| score.factors[dim] == value);
            for score in &mut scored[i..end] {
                score.rank += i + end + 1;
            }
            i = end;
        }
    }
    scored.sort_unstable_by_key(|score| (score.rank, score.symbol));
    scored.into_iter().map(|score| score.symbol).collect()
}

fn buyable(bar: BarView) -> bool {
    can_buy(bar)
        && (!bar.has_price_limit
            || i128::from(bar.open.raw()) * 1000 < i128::from(bar.limit_up.raw()) * 999)
}

fn sellable(bar: BarView) -> bool {
    can_sell(bar)
        && (!bar.has_price_limit
            || i128::from(bar.open.raw()) * 1000 > i128::from(bar.limit_down.raw()) * 1001)
}

fn select(ctx: &dyn StrategyContext, ranked: &[Symbol]) -> Vec<Symbol> {
    let mut selected = Vec::new();
    let mut counts = BTreeMap::new();
    let held = |symbol| {
        ctx.position(symbol)
            .is_some_and(|position| crate::whole(position.total_qty) > 0)
    };
    let keep = ranked
        .iter()
        .take(50)
        .copied()
        .filter(|&symbol| held(symbol));
    let fill = ranked
        .iter()
        .take(200)
        .copied()
        .filter(|&symbol| open_bar(ctx, symbol).is_some_and(buyable));

    for symbol in keep.chain(fill) {
        if selected.contains(&symbol) {
            continue;
        }
        let count = counts.entry(sector(ctx, symbol)).or_insert(0);
        if *count < 3 {
            selected.push(symbol);
            *count += 1;
            if selected.len() == 25 {
                break;
            }
        }
    }
    selected
}

fn rebalance(
    ctx: &mut dyn StrategyContext,
    selected: &[Symbol],
    scale: i128,
) -> StrategyResult<()> {
    let target = open_equity(ctx) * 992 * scale / (100_000 * selected.len() as i128);
    let mut orders = OpenOrders::new(ctx, 150, 500, 5);
    for position in ctx.positions().to_vec() {
        if !selected.contains(&position.symbol)
            && let Some(bar) = open_bar(ctx, position.symbol).filter(|&bar| sellable(bar))
        {
            orders.sell(
                ctx,
                bar,
                position,
                crate::whole(position.sellable_qty),
                OrderType::Market,
            )?;
        }
    }
    let mut buys = Vec::new();
    for &symbol in selected {
        let Some(bar) = open_bar(ctx, symbol) else {
            continue;
        };
        let position = ctx.position(symbol);
        let held = position.map_or(0, |p| crate::whole(p.total_qty));
        let current = value(held, bar.open);
        let desired = (target / i128::from(bar.open.raw())) as i64;
        if current * 100 > target * 115
            && sellable(bar)
            && let Some(position) = position
        {
            let qty = lot_qty(ctx, symbol, held - desired);
            orders.sell(ctx, bar, position, qty, OrderType::Market)?;
        } else if (held == 0 || current * 100 < target * 85) && buyable(bar) {
            buys.push((bar, desired - held));
        }
    }
    for (bar, qty) in buys {
        orders.buy(ctx, bar, qty, OrderType::Market)?;
    }
    Ok(())
}
