use crate::{
    EvalConfig, EvalContext, EvalError, IcSummary, metrics::RankCorrelation, universe::Observation,
};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SignalHealthSummary {
    pub valid_days: usize,
    pub coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub rank_autocorr_1d: Option<f64>,
    pub max_pos_rank_ic: f64,
    pub max_pos_rank_ic_t_stat: f64,
    pub max_abs_rank_ic: f64,
    pub max_abs_rank_ic_t_stat: f64,
}

fn sampled<T>(items: &[T]) -> impl Iterator<Item = &T> {
    let n = items.len().min(64);
    (0..n).map(move |k| &items[k * items.len() / n])
}

fn ties(days: &[Observation<'_>]) -> f64 {
    let eligible: Vec<_> = days.iter().filter(|o| o.members.len() >= 5).collect();
    let mut bits = Vec::new();
    let mut total = 0.0;
    for day in sampled(&eligible) {
        bits.clear();
        bits.extend(day.members.iter().map(|&i| {
            let v = day.signal[i];
            if v == 0.0 {
                0.0f64.to_bits()
            } else {
                v.to_bits()
            }
        }));
        bits.sort_unstable();
        let max_run = bits
            .chunk_by(|a, b| a == b)
            .map(<[_]>::len)
            .max()
            .unwrap_or(0);
        total += max_run as f64 / bits.len() as f64;
    }
    total / eligible.len().clamp(1, 64) as f64
}

fn autocorrelation(days: &[Observation<'_>]) -> Option<f64> {
    let pairs: Vec<_> = days
        .windows(2)
        .filter(|pair| pair.iter().all(|o| o.members.len() >= 5))
        .collect();
    let mut ranks = RankCorrelation::default();
    let (mut x, mut y) = (Vec::new(), Vec::new());
    let (mut sum, mut count) = (0.0, 0);
    for pair in sampled(&pairs) {
        let (a, b) = (&pair[0], &pair[1]);
        x.clear();
        y.clear();
        let (mut i, mut j) = (0, 0);
        while i < a.members.len() && j < b.members.len() {
            let (left, right) = (a.members[i], b.members[j]);
            match left.cmp(&right) {
                Ordering::Less => i += 1,
                Ordering::Greater => j += 1,
                Ordering::Equal => {
                    x.push(a.signal[left]);
                    y.push(b.signal[right]);
                    i += 1;
                    j += 1;
                }
            }
        }
        if x.len() >= 5 {
            let corr = ranks.correlation_and_x_median(&x, &y).0;
            if corr.is_finite() {
                sum += corr;
                count += 1;
            }
        }
    }
    (count >= 3).then(|| sum / count as f64)
}

impl SignalHealthSummary {
    fn record_ic(&mut self, ic: &IcSummary, min_periods: usize) {
        if ic.periods >= min_periods
            && let (Some(mean), Some(t)) = (ic.mean, ic.t_stat)
            && mean.is_finite()
            && t.is_finite()
        {
            if mean > 0.0 {
                self.max_pos_rank_ic = self.max_pos_rank_ic.max(mean);
                self.max_pos_rank_ic_t_stat = self.max_pos_rank_ic_t_stat.max(t);
            }
            self.max_abs_rank_ic = self.max_abs_rank_ic.max(mean.abs());
            self.max_abs_rank_ic_t_stat = self.max_abs_rank_ic_t_stat.max(t.abs());
        }
    }
}

impl EvalContext<'_> {
    pub fn inspect_signal_health(
        &self,
        signal: &[f64],
        warmup_days: usize,
        config: &EvalConfig,
        primary_rank_ic: Option<&IcSummary>,
    ) -> Result<SignalHealthSummary, EvalError> {
        let sample = self.build_sample_from_factor_signal(signal, warmup_days)?;
        let days = &sample.observations[sample.first..];
        let pool =
            days.iter().map(|o| o.members.len()).sum::<usize>() as f64 / days.len().max(1) as f64;
        let universe = self.avg_universe_size();
        let mut result = SignalHealthSummary {
            valid_days: days.iter().filter(|o| o.members.len() >= 2).count(),
            coverage_ratio: if universe.is_finite()
                && universe > 0.0
                && pool.is_finite()
                && pool >= 0.0
            {
                pool / universe
            } else {
                0.0
            },
            max_tie_ratio: ties(days),
            rank_autocorr_1d: autocorrelation(days),
            max_pos_rank_ic: 0.0,
            max_pos_rank_ic_t_stat: 0.0,
            max_abs_rank_ic: 0.0,
            max_abs_rank_ic_t_stat: 0.0,
        };
        for h in [1, 5, 20] {
            if h == config.ic_horizon
                && let Some(primary) = primary_rank_ic
            {
                result.record_ic(primary, 1);
            } else if sample.prices.len().saturating_sub(1) / h >= 3 {
                let cfg = EvalConfig {
                    ic_horizon: h,
                    quantiles: false,
                    ..config.clone()
                };
                let (prepared, _) = crate::sim::prepare_ic(&sample, &cfg, self.mode(), None);
                result.record_ic(&prepared.summary(h), 3);
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NeutralizeMode, UniverseSpec};
    use qsuite_factor::{ColumnBuffer, UniverseMask};

    fn fixture(n: usize, width: usize) -> (qsuite_data_engine::DataView, EvalConfig) {
        let mut c = EvalConfig::new("2024-01-02".parse().unwrap());
        c.universe = UniverseSpec::AllStock;
        c.neutralize = Some(NeutralizeMode::None);
        c.ic_horizon = 1;
        let mut view = EvalContext::fingerprint_fixture(&c);
        let security = view.panel.securities[0].clone();
        view.panel.securities.resize(width, security);
        let dates: Vec<_> = (1..=n + 2)
            .map(|d| format!("2024-01-{d:02}").parse().unwrap())
            .collect();
        view.panel.dates = dates.clone();
        view.eval_dates = dates[1..].to_vec();
        view.obs_dates = dates[..n].to_vec();
        view.obs_groups = vec![vec![qsuite_factor::MISSING_GROUP; width]; n];
        view.prices = vec![vec![1.0; width]; n + 1];
        view.limits = vec![vec![Default::default(); width]; n];
        view.initial_price_history.resize(width, None);
        let cells = (n + 2) * width;
        view.mask = UniverseMask::new(n + 2, width, vec![true; cells]).unwrap();
        let normal = view.panel.risk_status.row(0)[0];
        view.panel.risk_status = ColumnBuffer::contiguous(vec![normal; cells], width);
        (view, c)
    }

    #[test]
    fn health_coverage_ties_and_reversals() {
        let (view, c) = fixture(8, 5);
        let ctx = EvalContext(&view);
        let inspect = |s: &[f64]| ctx.inspect_signal_health(s, 0, &c, None).unwrap();
        let row = [1., 2., 3., 4., 5.];
        let good = inspect(&row.repeat(8));
        assert_eq!(good.valid_days, 8);
        assert!((good.coverage_ratio - 1.0).abs() < 1e-12);
        assert!((good.max_tie_ratio - 0.2).abs() < 1e-12);
        assert_eq!(good.rank_autocorr_1d, Some(1.0));
        let ties = inspect(&[0., -0., 0., -0., 0.].repeat(8));
        assert!(ties.max_tie_ratio > 0.85);
        let mut sparse = [f64::NAN; 5];
        sparse[0] = 1.;
        let low = inspect(&sparse.repeat(8));
        assert_eq!(low.valid_days, 0);
        assert!((low.coverage_ratio - 0.2).abs() < 1e-12);
        assert!(low.max_tie_ratio.abs() < 1e-12);
        assert_eq!(low.rank_autocorr_1d, None);
        let alternating = inspect(&[1., 2., 3., 4., 5., 5., 4., 3., 2., 1.].repeat(4));
        assert!(alternating.rank_autocorr_1d.unwrap() < -0.25);
    }

    #[test]
    fn health_detects_five_day_ic() {
        let (mut view, c) = fixture(20, 10);
        let mut signal = Vec::new();
        for t in 0..20 {
            let sign = if t % 2 == 0 { 1. } else { -1. };
            for i in 0..10 {
                signal.push(if t == 10 && i < 2 {
                    (1 - i) as f64
                } else {
                    i as f64
                });
                view.prices[t + 1][i] = view.prices[t][i] * (1. + (sign + 0.3) * i as f64 * 0.01);
            }
        }
        let ctx = EvalContext(&view);
        let sample = ctx.build_sample_from_factor_signal(&signal, 0).unwrap();
        let daily = crate::sim::prepare_ic(&sample, &c, ctx.mode(), None)
            .0
            .summary(1);
        assert!(daily.mean.unwrap().abs() < 0.1);
        let health = ctx
            .inspect_signal_health(&signal, 0, &c, Some(&daily))
            .unwrap();
        assert!(health.max_pos_rank_ic > 0.9);
        assert!(health.max_pos_rank_ic_t_stat > 3.);
        assert_eq!(
            health,
            ctx.inspect_signal_health(&signal, 0, &c, None).unwrap()
        );
    }

    #[test]
    fn health_accepts_short_primary_only_with_finite_statistics() {
        let (view, c) = fixture(2, 5);
        let ctx = EvalContext(&view);
        let mut primary = crate::metrics::ic_summary(vec![-0.5], 1);
        primary.t_stat = Some(-2.);
        let inspect = |ic: &IcSummary| {
            ctx.inspect_signal_health(&[1.; 10], 0, &c, Some(ic))
                .unwrap()
        };
        let health = inspect(&primary);
        assert!(health.max_pos_rank_ic.abs() < 1e-12);
        assert!((health.max_abs_rank_ic - 0.5).abs() < 1e-12);
        assert!((health.max_abs_rank_ic_t_stat - 2.).abs() < 1e-12);
        primary.t_stat = Some(f64::NAN);
        assert!(inspect(&primary).max_abs_rank_ic.abs() < 1e-12);
    }
}
