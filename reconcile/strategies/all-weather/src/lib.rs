use jq_strategy_common::{
    allocation::{OpeningCash, allows_order, deviation, mean},
    history, metadata, open_bar, value,
};
use nalgebra::{DMatrix, DVector, SymmetricEigen};
use qsuite_strategy_sdk::{
    DateInt, Side, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol,
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use std::collections::BTreeMap;

const EQUITY: &[&str] = &["510300.SH", "513500.SH"];
const BONDS: &[&str] = &["511260.SH", "511010.SH"];
const LONG_BONDS: &[&str] = &["511090.SH", "511260.SH"];
const GOLD: &[&str] = &["518880.SH"];
const COMMODITIES: &[&str] = &["159985.SZ", "159980.SZ", "159981.SZ"];
const MIN_HISTORY: usize = 15;
const WINDOW: usize = 120;
const MIN_TRADE: i128 = 10_000_000;
type Returns = [Option<f64>; WINDOW];

fn return_series(ctx: &dyn StrategyContext, symbol: Symbol, dates: &[Option<DateInt>]) -> Returns {
    if !ctx.security_info(symbol).is_some_and(|info| {
        let today = ctx.current_date();
        info.list_date <= today && (info.delist_date.is_none() || info.delist_date >= today)
    }) {
        return [None; WINDOW];
    }

    let mut quotes = history(ctx, symbol, WINDOW + 1).iter().peekable();
    let mut last = None;
    let mut series = [None; WINDOW];
    for (index, date) in dates.iter().enumerate() {
        let Some(date) = date else { continue };
        let previous = last;
        while let Some(bar) = quotes.next_if(|bar| bar.trade_date <= *date) {
            if bar.close.raw() > 0 {
                last = Some(bar.close.raw());
            }
        }
        if index > 0
            && let (Some(prev), Some(close)) = (previous, last)
        {
            series[index - 1] = Some(close as f64 / prev as f64 - 1.0);
        }
    }
    series
}

fn covariance(series: &[&Returns]) -> DMatrix<f64> {
    let vols: Vec<_> = series
        .iter()
        .map(|series| {
            let valid: Vec<_> = series.iter().flatten().copied().collect();
            deviation(&valid, 1).max(1e-5)
        })
        .collect();
    let n = series.len();
    let mut corr = DMatrix::identity(n, n);
    for i in 0..n {
        for j in i + 1..n {
            let (left, right): (Vec<_>, Vec<_>) = series[i]
                .iter()
                .zip(series[j])
                .filter_map(|(a, b)| Some(((*a)?, (*b)?)))
                .unzip();
            if left.len() < MIN_HISTORY {
                continue;
            }
            let (sx, sy) = (deviation(&left, 1), deviation(&right, 1));
            if sx > 1e-8 && sy > 1e-8 {
                let (mx, my) = (mean(&left), mean(&right));
                let sum = left
                    .iter()
                    .zip(&right)
                    .map(|(x, y)| (x - mx) * (y - my))
                    .sum::<f64>();
                let coefficient = sum / ((left.len() - 1) as f64 * sx * sy);
                corr[(i, j)] = coefficient.clamp(-0.95, 0.95) * 0.9;
                corr[(j, i)] = corr[(i, j)];
            }
        }
    }

    let eigen = SymmetricEigen::new(corr);
    let diag = DMatrix::from_diagonal(&eigen.eigenvalues.map(|value| value.max(1e-4)));
    let positive = &eigen.eigenvectors * diag * eigen.eigenvectors.transpose();
    let scale: Vec<_> = vols
        .iter()
        .enumerate()
        .map(|(i, vol)| vol / positive[(i, i)].sqrt())
        .collect();
    DMatrix::from_fn(n, n, |i, j| positive[(i, j)] * scale[i] * scale[j])
}

fn risk_weights(cov: &DMatrix<f64>, budget: DVector<f64>) -> DVector<f64> {
    let budget = &budget / budget.sum();
    let diag = cov.diagonal().map(|value| value.max(1e-12));
    let mut x = budget.component_div(&diag.map(f64::sqrt));
    let mut sigma = cov * &x;
    for _ in 0..500 {
        let mut max_change: f64 = 0.0;
        for i in 0..x.len() {
            let c = sigma[i] - diag[i] * x[i];
            let next = (-c + (c * c + 4.0 * diag[i] * budget[i]).sqrt()) / (2.0 * diag[i]);
            let delta = next - x[i];
            max_change = max_change.max(delta.abs() / x[i].max(1e-12));
            x[i] = next;
            sigma.axpy(delta, &cov.column(i), 1.0);
        }
        if max_change < 1e-10 {
            break;
        }
    }
    &x / x.sum() * 0.995
}

fn targets(ctx: &dyn StrategyContext) -> Vec<(Symbol, f64)> {
    let dates: Vec<_> = (1..=WINDOW + 1)
        .rev()
        .map(|offset| ctx.prev_trade_date(offset))
        .collect();
    let mut assets = [
        (EQUITY, 0.35),
        (BONDS, 0.35),
        (GOLD, 0.15),
        (COMMODITIES, 0.15),
    ];
    let upgraded = ctx.current_date() >= DateInt(20230601);
    let eligible: BTreeMap<_, _> = assets
        .into_iter()
        .map(|(class, _)| class)
        .chain(upgraded.then_some(LONG_BONDS))
        .flatten()
        .map(|&code| (code, return_series(ctx, Symbol::from_str(code), &dates)))
        .filter(|(_, series)| series.iter().flatten().count() >= MIN_HISTORY)
        .collect();
    if upgraded && LONG_BONDS.iter().all(|code| eligible.contains_key(code)) {
        assets[1].0 = LONG_BONDS;
    }

    let mut budget_by_code = BTreeMap::new();
    for (class, budget) in assets {
        let active: Vec<_> = class
            .iter()
            .filter(|code| eligible.contains_key(*code))
            .collect();
        for &code in &active {
            *budget_by_code.entry(*code).or_insert(0.0) += budget / active.len() as f64;
        }
    }
    if budget_by_code.is_empty() {
        return Vec::new();
    }
    let series: Vec<_> = budget_by_code.keys().map(|code| &eligible[code]).collect();
    let budgets = DVector::from_iterator(series.len(), budget_by_code.values().copied());
    let weights = risk_weights(&covariance(&series), budgets);
    budget_by_code
        .keys()
        .copied()
        .map(Symbol::from_str)
        .zip(weights.iter().copied())
        .collect()
}

#[derive(Default)]
struct AllWeather {
    initialized: bool,
}

impl Strategy for AllWeather {
    type Params = qsuite_strategy_sdk::NoParams;
    fn metadata(&self) -> StrategyMeta {
        metadata("达利欧原版全天候策略_A股本土版", "16_64493b7e")
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        let ctx = ctx.as_raw_mut();
        if !ctx.is_month_start() && ctx.trade_day_index() != 0 {
            return Ok(());
        }
        let targets = targets(ctx);
        if targets.is_empty() {
            return Ok(());
        }

        let mut funds = OpeningCash::new(ctx, 2, 5);
        let equity = funds.equity;
        for pos in ctx.positions().to_vec() {
            if !targets.iter().any(|&(symbol, _)| symbol == pos.symbol)
                && let Some(bar) =
                    open_bar(ctx, pos.symbol).filter(|bar| allows_order(*bar, Side::Sell, false))
            {
                funds.sell(ctx, bar, pos, 0)?;
            }
        }

        let mut sells = Vec::new();
        let mut buys = Vec::new();
        for (symbol, weight) in targets {
            let Some(bar) = open_bar(ctx, symbol) else {
                continue;
            };
            let Some(target) = Decimal::try_from(weight)
                .ok()
                .and_then(|weight| (weight * Decimal::from(equity)).to_i128())
            else {
                continue;
            };
            let pos = ctx.position(symbol);
            let current = pos.map_or(0, |pos| {
                value(jq_strategy_common::whole(pos.total_qty), bar.open)
            });
            let diff = target - current;
            if diff.abs() < value(100, bar.open)
                || (self.initialized && (diff.abs() < MIN_TRADE || diff.abs() * 200 < equity))
            {
                continue;
            }
            if diff < 0 {
                if let Some(pos) = pos
                    && allows_order(bar, Side::Sell, false)
                {
                    sells.push((diff, bar, pos, target));
                }
            } else if allows_order(bar, Side::Buy, false) {
                buys.push((diff, bar));
            }
        }

        sells.sort_by_key(|sale| sale.0);
        for (_, bar, pos, target) in sells {
            funds.sell(ctx, bar, pos, target)?;
        }
        buys.sort_by_key(|buy| std::cmp::Reverse(buy.0));
        for (diff, bar) in buys {
            funds.buy(ctx, bar, diff)?;
        }

        self.initialized = true;
        Ok(())
    }
}

qsuite_strategy_sdk::export_strategy!(AllWeather);
