#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use crate::{
    EvalConfig, NeutralizeMode, SimTimingSummary,
    timing::dur_us,
    universe::{Observation, Restrictions, Sample},
};
use qsuite_core::TradeDate;
use qsuite_factor::MISSING_GROUP;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

pub(crate) fn at_upper(price: f64, limit: f64) -> bool {
    price >= limit - 1e-9
}
pub(crate) fn at_lower(price: f64, limit: f64) -> bool {
    price <= limit + 1e-9
}
pub(crate) fn period_return(a: f64, b: f64) -> Option<f64> {
    if a <= 0.0 || !a.is_finite() || b <= 0.0 {
        return None;
    }
    let r = b / a - 1.0;
    r.is_finite().then_some(r)
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DailyEvalRow {
    #[serde(with = "crate::display_serde")]
    pub date: TradeDate,
    pub excess_pnl: f64,
    pub cum_excess_pnl: f64,
    pub raw_pnl: f64,
    pub one_sided_turnover: f64,
    pub two_sided_turnover: f64,
    pub long_count: usize,
    pub pool_count: usize,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConstraintStats {
    pub limit_up_blocked_count: usize,
    pub limit_down_blocked_count: usize,
    pub suspended_blocked_count: usize,
    pub blocked_buy_amt: f64,
    pub intended_buy_amt: f64,
    pub limit_up_blocked_ratio: f64,
}
pub(crate) struct Simulation {
    pub daily: Vec<DailyEvalRow>,
    pub constraints: ConstraintStats,
    pub quantiles: [Vec<f64>; 5],
    pub ic: Vec<crate::IcPeriodRow>,
}
pub(crate) fn execution_quote(
    mode: crate::ExecPriceMode,
    trading: bool,
    last: f64,
    open: [f64; 3],
    vwap: [f64; 3],
) -> (f64, f64, f64) {
    let [price, buy, sell] = match mode {
        crate::ExecPriceMode::Open => open,
        crate::ExecPriceMode::Vwap => vwap,
    };
    (if trading { price } else { last }, buy, sell)
}
pub(crate) type Groups = BTreeMap<u16, Vec<usize>>;
pub(crate) fn groups(obs: &Observation<'_>) -> Groups {
    let mut groups = Groups::new();
    for &i in &obs.members {
        groups.entry(obs.groups[i]).or_default().push(i);
    }
    groups
}
pub(crate) fn demean(values: &mut [f64], groups: &Groups, capped: &[bool]) {
    for group in groups.values() {
        let free = group.iter().filter(|&&i| !capped[i]).count();
        if free == 0 {
            continue;
        }
        let correction = group.iter().map(|&i| values[i]).sum::<f64>() / free as f64;
        for &i in group {
            if !capped[i] {
                values[i] -= correction;
            }
        }
    }
}
fn normalize(w: &mut [f64]) {
    let norm = w.iter().map(|x| x.abs()).sum::<f64>();
    if norm <= 1e-24 {
        w.fill(0.0);
    } else {
        for x in w {
            *x /= norm;
        }
    }
}
fn truncate(w: &mut [f64], obs: &Observation<'_>, groups: &Groups, mode: NeutralizeMode, tau: f64) {
    if tau <= 0.0 {
        return;
    }
    let mut capped = vec![false; w.len()];
    for _ in 0..5 {
        let mut changed = false;
        for &i in &obs.members {
            if !capped[i] && w[i].abs() > tau + 1e-12 {
                w[i] = w[i].signum() * tau;
                capped[i] = true;
                changed = true;
            }
        }
        if !changed {
            break;
        }
        let cap_abs = obs
            .members
            .iter()
            .filter(|&&i| capped[i])
            .map(|&i| w[i].abs())
            .sum::<f64>();
        if cap_abs >= 1.0 - 1e-12 {
            break;
        }
        if mode != NeutralizeMode::None {
            demean(w, groups, &capped);
        }
        let free_norm = obs
            .members
            .iter()
            .filter(|&&i| !capped[i])
            .map(|&i| w[i].abs())
            .sum::<f64>();
        if free_norm <= 1e-24 {
            break;
        }
        for &i in &obs.members {
            if !capped[i] {
                w[i] *= (1.0 - cap_abs) / free_norm;
            }
        }
    }
    for x in w {
        *x = x.clamp(-tau, tau);
    }
}
fn execute(target: f64, prev: f64, limit: Restrictions, stats: &mut ConstraintStats) -> f64 {
    let delta = target - prev;
    stats.intended_buy_amt += delta.max(0.0);
    if limit.delisted() {
        0.0
    } else if limit.suspended() {
        stats.suspended_blocked_count += usize::from(delta.abs() > 1e-9);
        prev
    } else if limit.up() && delta > 1e-9 {
        stats.limit_up_blocked_count += 1;
        stats.blocked_buy_amt += delta;
        prev
    } else if limit.down() && delta < -1e-9 {
        stats.limit_down_blocked_count += 1;
        prev
    } else {
        target
    }
}
fn quantile_day(
    prev: &mut [Vec<f64>; 5],
    series: &mut [Vec<f64>; 5],
    obs: &Observation<'_>,
    alpha: &[f64],
    limits: &[Restrictions],
    excess: &[f64],
    book: f64,
) {
    let mut order = obs.members.clone();
    order.sort_by(|&a, &b| {
        alpha[b]
            .partial_cmp(&alpha[a])
            .expect("finite signal")
            .then(a.cmp(&b))
    });
    for q in 0..5 {
        let mut target = prev[q].clone();
        if order.len() >= 5 {
            target.fill(0.0);
            let bucket = &order[q * order.len() / 5..(q + 1) * order.len() / 5];
            for &i in bucket {
                target[i] = book / bucket.len() as f64;
            }
        }
        let mut pnl = 0.0;
        let mut unused = ConstraintStats::default();
        for (i, pos) in prev[q].iter_mut().enumerate() {
            *pos = execute(target[i], *pos, limits[i], &mut unused);
            pnl += *pos * excess[i];
        }
        series[q].push(pnl / book);
    }
}
#[cfg(test)]
fn simulate(sample: &Sample<'_>, c: &EvalConfig, mode: NeutralizeMode) -> Simulation {
    simulate_with_timing(sample, c, mode).0
}

pub(crate) fn simulate_with_timing(
    sample: &Sample<'_>,
    c: &EvalConfig,
    mode: NeutralizeMode,
) -> (Simulation, SimTimingSummary) {
    let started = Instant::now();
    let mut weights_and_neutralize = Duration::ZERO;
    let mut ic = Duration::ZERO;
    let mut portfolio_exec = Duration::ZERO;
    let mut quantiles = Duration::ZERO;
    let n = sample.prices[0].len();
    let mut prev = vec![0.0; n];
    let mut q_prev = std::array::from_fn(|_| if c.quantiles { prev.clone() } else { vec![] });
    let mut result = Simulation {
        daily: vec![],
        constraints: ConstraintStats::default(),
        quantiles: Default::default(),
        ic: vec![],
    };
    let mut history = VecDeque::new();
    let mut cum = 0.0;
    let uncapped = vec![false; n];
    let mut last_group = vec![MISSING_GROUP; n];
    for (o, obs) in sample.observations.iter().enumerate() {
        let stage = Instant::now();
        let groups = groups(obs);
        let mut alpha = vec![0.0; n];
        for &i in &obs.members {
            alpha[i] = obs.signal[i];
        }
        if mode != NeutralizeMode::None {
            demean(&mut alpha, &groups, &uncapped);
        }
        let mut weights = alpha.clone();
        normalize(&mut weights);
        truncate(&mut weights, obs, &groups, mode, c.truncation);
        if c.decay > 1 {
            history.push_front(weights);
            history.truncate(c.decay);
            weights = vec![0.0; n];
            let denom = (c.decay * (c.decay + 1) / 2) as f64;
            for (k, past) in history.iter().enumerate() {
                for &i in &obs.members {
                    weights[i] += past[i] * (c.decay - k) as f64 / denom;
                }
            }
            if mode != NeutralizeMode::None {
                demean(&mut weights, &groups, &uncapped);
            }
            normalize(&mut weights);
        }
        weights_and_neutralize += stage.elapsed();
        let Some(t) = o.checked_sub(sample.first) else {
            continue;
        };
        if t % c.ic_horizon == 0 && t + c.ic_horizon < sample.prices.len() {
            let stage = Instant::now();
            let row = crate::metrics::ic_period(sample, t, c.ic_horizon, obs, &alpha);
            ic += stage.elapsed();
            if let Some(row) = row {
                result.ic.push(row);
            }
        }
        let stage = Instant::now();
        let returns: Vec<_> = (0..n)
            .map(|i| period_return(sample.price(t, i), sample.price(t + 1, i)).unwrap_or(0.0))
            .collect();
        let pool_mean =
            obs.members.iter().map(|&i| returns[i]).sum::<f64>() / obs.members.len().max(1) as f64;
        let means: BTreeMap<_, _> = groups
            .iter()
            .map(|(&g, ids)| {
                (
                    g,
                    ids.iter().map(|&i| returns[i]).sum::<f64>() / ids.len() as f64,
                )
            })
            .collect();
        let excess: Vec<_> = (0..n)
            .map(|i| {
                let group = if obs.groups[i] == MISSING_GROUP {
                    last_group[i]
                } else {
                    obs.groups[i]
                };
                returns[i] - means.get(&group).unwrap_or(&pool_mean)
            })
            .collect();
        let positive = weights.iter().map(|x| x.max(0.0)).sum::<f64>();
        let cap = if c.truncation > 0.0 {
            (2.0 * c.truncation).min(1.0)
        } else {
            1.0
        };
        let (mut raw, mut pnl, mut traded) = (0.0, 0.0, 0.0);
        for i in 0..n {
            let target = if positive <= 1e-24 {
                0.0
            } else {
                c.booksize * (weights[i].max(0.0) / positive).min(cap)
            };
            let actual = execute(
                target,
                prev[i],
                sample.limits[t][i],
                &mut result.constraints,
            );
            traded += (actual - prev[i]).abs();
            prev[i] = actual;
            raw += actual * returns[i];
            pnl += actual * excess[i];
            if obs.groups[i] != MISSING_GROUP {
                last_group[i] = obs.groups[i];
            }
        }
        cum += pnl;
        result.daily.push(DailyEvalRow {
            date: sample.dates[t],
            excess_pnl: pnl,
            cum_excess_pnl: cum,
            raw_pnl: raw,
            one_sided_turnover: traded / (2.0 * c.booksize),
            two_sided_turnover: traded / c.booksize,
            long_count: prev.iter().filter(|&&v| v > 1e-9).count(),
            pool_count: obs.members.len(),
        });
        portfolio_exec += stage.elapsed();
        if c.quantiles {
            let stage = Instant::now();
            quantile_day(
                &mut q_prev,
                &mut result.quantiles,
                obs,
                &alpha,
                &sample.limits[t],
                &excess,
                c.booksize,
            );
            quantiles += stage.elapsed();
        }
    }
    let stats = &mut result.constraints;
    if stats.intended_buy_amt > 0.0 {
        stats.limit_up_blocked_ratio = stats.blocked_buy_amt / stats.intended_buy_amt;
    }
    (
        result,
        SimTimingSummary {
            total_us: dur_us(started.elapsed()),
            weights_and_neutralize_us: dur_us(weights_and_neutralize),
            ic_us: dur_us(ic),
            portfolio_exec_us: dur_us(portfolio_exec),
            quantiles_us: dur_us(quantiles),
            observation_days: sample.observations.len(),
        },
    )
}
#[cfg(test)]
mod tests;
