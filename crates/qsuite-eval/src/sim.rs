#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use crate::{
    EvalConfig, NeutralizeMode, SimTimingSummary,
    neutralize::CrossSectionNeutralizer,
    timing::dur_us,
    universe::{Observation, Restrictions, Sample},
};

use qsuite_factor::MISSING_GROUP;

use std::collections::VecDeque;
use std::time::{Duration, Instant};

#[cfg(test)]
use qsuite_data_engine::quotes::{at_lower, at_upper, execution_quote};
pub(crate) fn period_return(a: f64, b: f64) -> Option<f64> {
    if a <= 0.0 || !a.is_finite() || b <= 0.0 {
        return None;
    }
    let r = b / a - 1.0;
    r.is_finite().then_some(r)
}
pub use qsuite_factor_types::eval::{ConstraintStats, DailyEvalRow};
pub(crate) struct Simulation {
    pub daily: Vec<DailyEvalRow>,
    pub constraints: ConstraintStats,
    pub quantiles: [Vec<f64>; 5],
    pub ic: Vec<crate::IcPeriodRow>,
}
#[derive(Default)]
pub(crate) struct GroupMeans {
    slots: Vec<(f64, usize)>,
}

impl GroupMeans {
    fn index(group: u16) -> usize {
        match group {
            MISSING_GROUP => 0,
            _ => usize::from(group) + 1,
        }
    }

    pub(crate) fn compute(
        &mut self,
        obs: &Observation<'_>,
        values: &[f64],
        capped: Option<&[bool]>,
    ) {
        self.slots.clear();
        for &i in &obs.members {
            let slot = Self::index(obs.groups[i]);
            if slot >= self.slots.len() {
                self.slots.resize(slot + 1, (-0.0, 0));
            }
            let (sum, free) = &mut self.slots[slot];
            *sum += values[i];
            *free += usize::from(capped.is_none_or(|caps| !caps[i]));
        }
        for (sum, free) in &mut self.slots {
            if *free > 0 {
                *sum /= *free as f64;
            }
        }
    }

    pub(crate) fn get(&self, group: u16) -> Option<f64> {
        self.slots
            .get(Self::index(group))
            .and_then(|&(mean, free)| (free > 0).then_some(mean))
    }

    pub(crate) fn demean(
        &mut self,
        obs: &Observation<'_>,
        values: &mut [f64],
        capped: Option<&[bool]>,
    ) {
        self.compute(obs, values, capped);
        for &i in &obs.members {
            if capped.is_none_or(|caps| !caps[i]) {
                values[i] -= self.slots[Self::index(obs.groups[i])].0;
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
fn truncate(
    w: &mut [f64],
    obs: &Observation<'_>,
    neutralizer: &mut CrossSectionNeutralizer,
    mode: NeutralizeMode,
    tau: f64,
) {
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
            neutralizer.project_weights(obs, mode, w, Some(&capped));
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
fn partition_quintiles(order: &mut [usize], alpha: &[f64]) {
    let n = order.len();
    let compare = |&a: &usize, &b: &usize| {
        alpha[b]
            .partial_cmp(&alpha[a])
            .expect("finite signal")
            .then(a.cmp(&b))
    };
    let mid = 2 * n / 5;
    order.select_nth_unstable_by(mid, compare);
    order[..mid].select_nth_unstable_by(n / 5, compare);
    let fourth = 4 * n / 5;
    order[mid..].select_nth_unstable_by(fourth - mid, compare);
    order[mid..fourth].select_nth_unstable_by(3 * n / 5 - mid, compare);
}

struct Quintiles {
    positions: Vec<[f64; 5]>,
    order: Vec<usize>,
    bucket: Vec<u8>,
}

impl Quintiles {
    fn new(n: usize) -> Self {
        Self {
            positions: vec![[0.0; 5]; n],
            order: Vec::with_capacity(n),
            bucket: vec![u8::MAX; n],
        }
    }

    fn prepare_order(
        &mut self,
        members: &[usize],
        alpha: &[f64],
        sorter: &mut qsuite_factor::RankSorter,
    ) -> Option<&[usize]> {
        self.order.clear();
        debug_assert!(members.is_sorted());
        if members.len() < 10
            || alpha.len() > usize::from(u16::MAX)
            || members.iter().any(|&i| alpha[i].is_nan())
        {
            return None;
        }
        // Reverse ascending members before stable total_cmp sort so partition()'s reverse yields ascending index ties.
        self.order.extend(members.iter().rev().copied());
        sorter.sort(alpha, &mut self.order);
        Some(&self.order)
    }

    fn partition(&mut self, members: &[usize], alpha: &[f64]) {
        if self.order.is_empty() {
            self.order.extend_from_slice(members);
            partition_quintiles(&mut self.order, alpha);
            return;
        }
        self.order.reverse();
        let n = self.order.len();
        // total_cmp splits +0.0 and -0.0. Re-sort a zero block crossing a cut to match partial_cmp tie-breaking.
        for cut in (1..5).map(|q| q * n / 5) {
            if alpha[self.order[cut - 1]] == 0.0 && alpha[self.order[cut]] == 0.0 {
                let lo = self.order.partition_point(|&i| alpha[i] > 0.0);
                let hi = self.order.partition_point(|&i| alpha[i] >= 0.0);
                if alpha[self.order[lo]].is_sign_negative()
                    != alpha[self.order[hi - 1]].is_sign_negative()
                {
                    self.order[lo..hi].sort_unstable();
                }
                break;
            }
        }
    }

    fn assign_buckets(&mut self, obs: &Observation<'_>, alpha: &[f64]) {
        let n = obs.members.len();
        if n >= 5 {
            self.partition(&obs.members, alpha);
            self.bucket.fill(u8::MAX);
            for q in 0..5 {
                for &i in &self.order[q * n / 5..(q + 1) * n / 5] {
                    self.bucket[i] = q as u8;
                }
            }
        }
        self.order.clear();
    }

    fn update(
        &mut self,
        series: &mut [Vec<f64>; 5],
        obs: &Observation<'_>,
        limits: &[Restrictions],
        excess: &[f64],
        book: f64,
        fee_rate: f64,
    ) {
        let n = obs.members.len();
        let mut weights = [0.; 5];
        if n >= 5 {
            for (q, weight) in weights.iter_mut().enumerate() {
                let count = (q + 1) * n / 5 - q * n / 5;
                *weight = book / count as f64;
            }
        }
        let mut pnl = [0.0; 5];
        let mut traded = [0.0; 5];
        let mut unused = ConstraintStats::default();
        for (i, positions) in self.positions.iter_mut().enumerate() {
            let mut target = [0.0; 5];
            if n < 5 {
                target = *positions;
            } else {
                let q = self.bucket[i] as usize;
                if q < 5 {
                    target[q] = weights[q];
                }
            }
            let prev = *positions;
            let limit = limits[i];
            if limit.delisted() || limit.suspended() || limit.up() || limit.down() {
                for q in 0..5 {
                    positions[q] = execute(target[q], positions[q], limit, &mut unused);
                }
            } else {
                *positions = target;
            }
            if fee_rate > 0.0 {
                for q in 0..5 {
                    traded[q] += (positions[q] - prev[q]).abs();
                }
            }
            for q in 0..5 {
                pnl[q] += positions[q] * excess[i];
            }
        }
        for (q, (returns, value)) in series.iter_mut().zip(pnl).enumerate() {
            if fee_rate > 0.0 {
                returns.push((value - traded[q] * fee_rate) / book);
            } else {
                returns.push(value / book);
            }
        }
    }
}
#[cfg(test)]
fn simulate(sample: &Sample<'_>, c: &EvalConfig, mode: NeutralizeMode) -> Simulation {
    simulate_with_timing(sample, c, mode, None, None).0
}

pub(crate) fn prepare_alpha(
    obs: &Observation<'_>,
    mode: NeutralizeMode,
    neutralizer: &mut CrossSectionNeutralizer,
    alpha: &mut [f64],
) {
    neutralizer.neutralize_signal(obs, mode, alpha);
}

struct IcEvaluator<'a> {
    workspace: crate::metrics::IcWorkspace,
    forward: Option<&'a crate::ForwardReturns>,
    horizon: usize,
    built: usize,
    reused: usize,
}

impl<'a> IcEvaluator<'a> {
    fn new(horizon: usize, forward: Option<&'a crate::ForwardReturns>) -> Self {
        debug_assert!(forward.is_none_or(|f| f.horizon == horizon));
        Self {
            workspace: Default::default(),
            forward,
            horizon,
            built: 0,
            reused: 0,
        }
    }

    fn cached_returns<'b>(
        &mut self,
        sample: &Sample<'_>,
        t: usize,
        returns: &'b mut [f64],
    ) -> Option<(&'b [f64], &'a [u16])> {
        let (order, built) = self
            .forward?
            .row(sample, t, returns, self.workspace.sorter());
        if built {
            self.built += 1;
        } else {
            self.reused += 1;
        }
        Some((returns, order))
    }

    fn rank_period(
        &mut self,
        sample: &Sample<'_>,
        t: usize,
        alpha: &[f64],
        returns: &mut [f64],
        quintiles: Option<&mut Quintiles>,
    ) -> Option<crate::metrics::RankedPeriod> {
        let obs = &sample.observations[sample.first + t];
        let cached = self.cached_returns(sample, t, returns);
        let signal =
            quintiles.and_then(|q| q.prepare_order(&obs.members, alpha, self.workspace.sorter()));
        self.workspace.rank_period(
            sample,
            t,
            self.horizon,
            alpha,
            crate::metrics::IcOrder {
                signal,
                returns: cached,
            },
        )
    }
}

pub(crate) struct PreparedIc {
    // Defer MAD + linear Pearson to survivors; slots align with t / ic_horizon.
    rows: Vec<Option<crate::metrics::RankedPeriod>>,
    buckets: Option<Vec<u8>>,
    pub(crate) avg_pool_count: f64,
}

impl PreparedIc {
    pub(crate) fn summary(&self, horizon: usize) -> crate::IcSummary {
        crate::metrics::ic_summary(self.daily_rank_ics(), horizon)
    }

    pub(crate) fn summary_with_ann(&self, horizon: usize, ann: f64) -> crate::IcSummary {
        crate::metrics::ic_summary_with_ann(self.daily_rank_ics(), horizon, ann)
    }

    pub(crate) fn daily_rank_ics(&self) -> Vec<f64> {
        self.rows.iter().flatten().map(|r| r.rank_ic).collect()
    }
}

pub(crate) fn prepare_ic(
    sample: &Sample<'_>,
    c: &EvalConfig,
    mode: NeutralizeMode,
    forward: Option<&crate::ForwardReturns>,
) -> (PreparedIc, SimTimingSummary) {
    const BUCKET_LIMIT: usize = 16 * 1024 * 1024;
    let started = Instant::now();
    let mut evaluator = IcEvaluator::new(c.ic_horizon, forward);
    let n = sample.prices[0].len();
    let mut neutralizer = CrossSectionNeutralizer::default();
    let mut alpha = vec![0.; n];
    let mut returns = vec![0.; n];
    let mut rows = Vec::new();
    let observations = &sample.observations[sample.first..];
    let pool_count = observations
        .iter()
        .map(|obs| obs.members.len())
        .sum::<usize>();
    let avg_pool_count = pool_count as f64 / observations.len() as f64;
    let mut quintiles = c.quantiles.then(|| Quintiles::new(n));
    let bytes = n.saturating_mul((sample.prices.len() - 1) / c.ic_horizon);
    let mut buckets = (c.quantiles && bytes <= BUCKET_LIMIT).then(|| Vec::with_capacity(bytes));
    for (t, obs) in observations.iter().enumerate().step_by(c.ic_horizon) {
        if t + c.ic_horizon >= sample.prices.len() {
            break;
        }
        prepare_alpha(obs, mode, &mut neutralizer, &mut alpha);
        rows.push(evaluator.rank_period(sample, t, &alpha, &mut returns, quintiles.as_mut()));
        if let (Some(saved), Some(q)) = (&mut buckets, &mut quintiles) {
            q.assign_buckets(obs, &alpha);
            saved.extend_from_slice(&q.bucket);
        }
    }
    let total_us = dur_us(started.elapsed());
    (
        PreparedIc {
            rows,
            buckets,
            avg_pool_count,
        },
        SimTimingSummary {
            ic_us: total_us,
            total_us,
            forward_rows_built: evaluator.built,
            forward_rows_reused: evaluator.reused,
            ..Default::default()
        },
    )
}

pub(crate) fn simulate_with_timing(
    sample: &Sample<'_>,
    c: &EvalConfig,
    mode: NeutralizeMode,
    forward: Option<&crate::ForwardReturns>,
    prepared: Option<PreparedIc>,
) -> (Simulation, SimTimingSummary) {
    let started = Instant::now();
    let mut weights_and_neutralize = Duration::ZERO;
    let mut ic = Duration::ZERO;
    let mut evaluator = IcEvaluator::new(c.ic_horizon, forward);
    let mut portfolio_exec = Duration::ZERO;
    let mut quantiles = Duration::ZERO;
    let fee_rate = {
        let bps = crate::normalize_fee_bps(c.fee_bps);
        if bps > 0.0 { bps / 10_000.0 } else { 0.0 }
    };
    let n = sample.prices[0].len();
    let mut prev = vec![0.0; n];
    let mut quintiles = c.quantiles.then(|| Quintiles::new(n));
    let mut result = Simulation {
        daily: vec![],
        constraints: ConstraintStats::default(),
        quantiles: Default::default(),
        ic: vec![],
    };
    let mut history = VecDeque::new();
    let mut cum = 0.0;
    let mut neutralizer = CrossSectionNeutralizer::default();
    let mut alpha = vec![0.0; n];
    let mut weights = vec![0.0; n];
    let mut returns = vec![0.0; n];
    let mut excess = vec![0.0; n];
    let mut last_group = vec![MISSING_GROUP; n];
    for (o, obs) in sample.observations.iter().enumerate() {
        let stage = Instant::now();
        prepare_alpha(obs, mode, &mut neutralizer, &mut alpha);
        weights.copy_from_slice(&alpha);
        normalize(&mut weights);
        truncate(&mut weights, obs, &mut neutralizer, mode, c.truncation);
        if c.decay > 1 {
            history.push_front(weights);
            weights = if history.len() > c.decay {
                history.pop_back().unwrap()
            } else {
                Vec::with_capacity(n)
            };
            weights.clear();
            weights.resize(n, 0.0);
            let denom = (c.decay * (c.decay + 1) / 2) as f64;
            for (k, past) in history.iter().enumerate() {
                for &i in &obs.members {
                    weights[i] += past[i] * (c.decay - k) as f64 / denom;
                }
            }
            if mode != NeutralizeMode::None {
                neutralizer.project_weights(obs, mode, &mut weights, None);
            }
            normalize(&mut weights);
        }
        weights_and_neutralize += stage.elapsed();
        let Some(t) = o.checked_sub(sample.first) else {
            continue;
        };
        let ic_day = t % c.ic_horizon == 0 && t + c.ic_horizon < sample.prices.len();
        let mut buckets_ready = false;
        if ic_day {
            let stage = Instant::now();
            let rank = if let Some(cache) = &prepared {
                let rank = cache.rows[t / c.ic_horizon];
                if (c.ic_horizon == 1 || rank.is_some())
                    && let Some(data) = forward
                {
                    // Refresh h == 1 forward returns even on None slot before NaN-to-0 PnL masking.
                    data.copy_prepared_returns(sample, t, &mut returns);
                }
                if rank.is_some() {
                    // Re-collect x/y in obs.members order before NaN zeroing for bit-exact linear IC.
                    evaluator.workspace.collect_pairs(
                        sample,
                        t,
                        c.ic_horizon,
                        &alpha,
                        forward.map(|_| returns.as_slice()),
                        false,
                    );
                }
                if let Some(q) = &mut quintiles {
                    if let Some(buckets) = &cache.buckets {
                        let start = t / c.ic_horizon * n;
                        q.bucket.copy_from_slice(&buckets[start..start + n]);
                        buckets_ready = true;
                    } else {
                        q.prepare_order(&obs.members, &alpha, evaluator.workspace.sorter());
                    }
                }
                rank
            } else {
                evaluator.rank_period(sample, t, &alpha, &mut returns, quintiles.as_mut())
            };
            if let Some(rank) = rank {
                result.ic.push(evaluator.workspace.finish_period(obs, rank));
            }
            ic += stage.elapsed();
        }
        let stage = Instant::now();
        if forward.is_some() && c.ic_horizon == 1 {
            for v in &mut returns {
                if v.is_nan() {
                    *v = 0.0;
                }
            }
        } else {
            for (i, value) in returns.iter_mut().enumerate() {
                *value = period_return(sample.price(t, i), sample.price(t + 1, i)).unwrap_or(0.0);
            }
        }
        let pool_mean =
            obs.members.iter().map(|&i| returns[i]).sum::<f64>() / obs.members.len().max(1) as f64;
        neutralizer.means.compute(obs, &returns, None);
        for i in 0..n {
            if obs.groups[i] != MISSING_GROUP {
                last_group[i] = obs.groups[i];
            }
            excess[i] = returns[i] - neutralizer.means.get(last_group[i]).unwrap_or(pool_mean);
        }
        let positive = weights.iter().map(|x| x.max(0.0)).sum::<f64>();
        let cap = if c.truncation > 0.0 {
            (2.0 * c.truncation).min(1.0)
        } else {
            1.0
        };
        let (mut raw, mut pnl, mut traded) = (0.0, 0.0, 0.0);
        let mut long_count = 0;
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
            long_count += usize::from(actual > 1e-9);
        }
        if fee_rate > 0.0 {
            let fee = traded * fee_rate;
            raw -= fee;
            pnl -= fee;
        }
        cum += pnl;
        result.daily.push(DailyEvalRow {
            date: sample.dates[t],
            excess_pnl: pnl,
            cum_excess_pnl: cum,
            raw_pnl: raw,
            one_sided_turnover: traded / (2.0 * c.booksize),
            two_sided_turnover: traded / c.booksize,
            long_count,
            pool_count: obs.members.len(),
        });
        portfolio_exec += stage.elapsed();
        if let Some(quintiles) = &mut quintiles {
            let stage = Instant::now();
            if !buckets_ready {
                quintiles.assign_buckets(obs, &alpha);
            }
            quintiles.update(
                &mut result.quantiles,
                obs,
                &sample.limits[t],
                &excess,
                c.booksize,
                fee_rate,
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
            forward_rows_built: evaluator.built,
            forward_rows_reused: evaluator.reused,
        },
    )
}
#[cfg(test)]
mod tests;
