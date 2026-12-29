use crate::{
    EvalConfig, EvalContext, EvalError, IcSummary, metrics::RankCorrelation, universe::Observation,
};

use std::cmp::Ordering;

pub use qsuite_factor_types::eval::SignalHealthSummary;

/// Pure-X signal health metrics computed without touching forward returns (Y).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SignalXHealthSummary {
    pub valid_days: usize,
    pub coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub rank_autocorr_1d: Option<f64>,
    pub min_input_coverage: f64,
}
fn sampled<T>(items: &[T]) -> impl Iterator<Item = &T> {
    let n = items.len().min(64);
    (0..n).map(move |k| &items[k * items.len() / n])
}

pub(crate) fn ties(days: &[Observation<'_>]) -> f64 {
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

pub(crate) fn autocorrelation(days: &[Observation<'_>]) -> Option<f64> {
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
    (count >= 3).then_some(sum / count as f64)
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
        Ok(self.inspect_sample_health(&sample, config, primary_rank_ic))
    }

    pub(crate) fn inspect_sample_health(
        &self,
        sample: &crate::universe::Sample<'_>,
        config: &EvalConfig,
        primary_rank_ic: Option<&IcSummary>,
    ) -> SignalHealthSummary {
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
                let (prepared, _) = crate::sim::prepare_ic(sample, &cfg, self.mode(), None);
                result.record_ic(&prepared.summary(h), 3);
            }
        }
        result
    }

    /// Computes pure-X signal health metrics and minimum input-field coverage
    /// without computing any forward-return IC statistics.
    pub fn inspect_signal_x_health(
        &self,
        signal: &[f64],
        warmup_days: usize,
        fields: &qsuite_factor::FieldSet,
    ) -> Result<SignalXHealthSummary, EvalError> {
        let sample = self.build_sample_from_factor_signal(signal, warmup_days)?;
        let days = &sample.observations[sample.first..];
        let pool =
            days.iter().map(|o| o.members.len()).sum::<usize>() as f64 / days.len().max(1) as f64;
        let universe = self.avg_universe_size();
        let coverage_ratio =
            if universe.is_finite() && universe > 0.0 && pool.is_finite() && pool >= 0.0 {
                pool / universe
            } else {
                0.0
            };
        let min_input_coverage = self.min_input_field_coverage(sample.first, fields);
        Ok(SignalXHealthSummary {
            valid_days: days.iter().filter(|o| o.members.len() >= 2).count(),
            coverage_ratio,
            max_tie_ratio: ties(days),
            rank_autocorr_1d: autocorrelation(days),
            min_input_coverage,
        })
    }

    fn min_input_field_coverage(&self, first_obs: usize, fields: &qsuite_factor::FieldSet) -> f64 {
        use qsuite_core::RiskStatus;
        use qsuite_factor::{BoolVal, MISSING_GROUP};

        if fields.is_empty() {
            return 1.0;
        }
        let n = self.security_count();
        let obs_count = self.obs_dates.len();
        if first_obs >= obs_count || n == 0 {
            return 0.0;
        }
        let mode = self.mode();
        let mut investable_total = 0usize;
        let mut field_list: Vec<_> = fields.iter().copied().collect();
        let mut non_missing = vec![0usize; field_list.len()];
        for o in first_obs..obs_count {
            let row = self.panel.eval_start_idx + o;
            let mask = self.sample_mask().row(row);
            let risk = self.panel.risk_status.row(row);
            let groups = &self.obs_groups[o];
            let circ_cap = if mode.uses_size() {
                self.panel
                    .loaded
                    .numeric
                    .get(&qsuite_factor::BuiltinField::CircCap)
                    .map(|col| col.row(row))
            } else {
                None
            };
            let day_cols: Vec<usize> = (0..n)
                .filter(|&i| {
                    mask[i]
                        && risk[i] == Some(RiskStatus::Normal)
                        && (!mode.grouped() || groups[i] != MISSING_GROUP)
                        && (!mode.uses_size()
                            || circ_cap.is_some_and(|r| r[i].is_finite() && r[i] > 0.0))
                })
                .collect();
            if day_cols.is_empty() {
                continue;
            }
            investable_total += day_cols.len();
            for (fi, field) in field_list.iter_mut().enumerate() {
                if let Some(col) = self.panel.loaded.numeric.get(field) {
                    if row < col.rows() && col.cols() >= n {
                        let r = col.row(row);
                        non_missing[fi] += day_cols.iter().filter(|&&i| r[i].is_finite()).count();
                    }
                } else if let Some(col) = self.panel.loaded.boolean.get(field)
                    && row < col.rows()
                    && col.cols() >= n
                {
                    let r = col.row(row);
                    non_missing[fi] += day_cols
                        .iter()
                        .filter(|&&i| r[i] != BoolVal::Missing)
                        .count();
                }
            }
        }
        if investable_total == 0 {
            return 0.0;
        }
        non_missing
            .into_iter()
            .map(|c| c as f64 / investable_total as f64)
            .fold(1.0_f64, f64::min)
    }
}

#[cfg(test)]
mod tests {
    mod gp_style_gate;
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
        let dates: Vec<_> = (0..n + 2)
            .map(|d| {
                let (m, day) = if d < 31 {
                    (1, d + 1)
                } else if d < 60 {
                    (2, d - 30)
                } else {
                    (3, d - 59)
                };
                format!("2024-{m:02}-{day:02}").parse().unwrap()
            })
            .collect();
        view.panel.bar_times = dates
            .iter()
            .copied()
            .map(qsuite_core::BarTime::from_cn_a_trade_date)
            .collect();
        view.dates = dates.clone();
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
    fn research_exposures_require_paired_samples_and_complete_past_windows() {
        use qsuite_factor::BuiltinField::{AdjClose, Amount, CircCap};
        for width in [29, 30, 100] {
            let (mut view, c) = fixture(21, width);
            let row = (1..=width).map(|i| i as f64).collect::<Vec<_>>();
            let signal = row.iter().map(|x| -x).collect::<Vec<_>>().repeat(21);
            let cols = &mut view.panel.loaded.numeric;
            cols.insert(CircCap, ColumnBuffer::contiguous(row.repeat(23), width));
            cols.insert(Amount, ColumnBuffer::contiguous(row.repeat(23), width));
            let mut prices = vec![100.; 23 * width];
            for (i, v) in prices[20 * width..21 * width].iter_mut().enumerate() {
                *v += i as f64;
            }
            cols.insert(AdjClose, ColumnBuffer::contiguous(prices, width));
            let compute = |view: &qsuite_data_engine::DataView| {
                let ctx = EvalContext(view);
                let sample = ctx.build_sample_from_factor_signal(&signal, 0).unwrap();
                let primary = crate::sim::prepare_ic(&sample, &c, ctx.mode(), None)
                    .0
                    .summary(1);
                crate::research::summarize(&ctx, &sample, &c, &primary, None)
            };
            let r = compute(&view);
            for corr in [r.corr_size, r.corr_liq, r.corr_vol] {
                if width < 30 {
                    assert!(corr.is_none());
                } else {
                    assert!((corr.unwrap() + 1.).abs() < 1e-12);
                }
            }
            view.panel.loaded.numeric.insert(
                CircCap,
                ColumnBuffer::contiguous(vec![2.; 23 * width], width),
            );
            assert!(compute(&view).corr_size.is_none());
        }
    }

    #[test]
    fn top5_rounds_up_ties_by_column_and_resets_turnover_after_empty_rebalance() {
        let (mut view, mut config) = fixture(16, 32);
        view.panel.loaded.numeric.clear();
        config.periods_per_year = Some(5.);
        let mut signal = vec![f64::NAN; 16 * 32];
        signal[..32].fill(1.);
        view.prices[5][0] = 2.;
        // Day 5 has no members. Day 10 has only two tied members.
        signal[10 * 32 + 2..10 * 32 + 4].fill(1.);
        view.prices[15][2] = 2.;
        let ctx = EvalContext(&view);
        let full = ctx
            .evaluate_signal_matrix(&signal, "ties", 0, &config)
            .unwrap()
            .research
            .unwrap();
        let (ann, ir, turnover) = crate::research::top5(&ctx, &signal, 0, 5, &config);
        // The two excess returns are 1/2 - 1/32 and 1 - 1/2.
        assert_eq!(ann.unwrap().to_bits(), (31.0_f64 / 64.).to_bits());
        assert!(ir.is_some_and(f64::is_finite));
        assert_eq!(turnover, None);
        assert_eq!(
            ann.map(f64::to_bits),
            full.top5_ann_excess_5d.map(f64::to_bits)
        );
        assert_eq!(ir.map(f64::to_bits), full.top5_ir_5d.map(f64::to_bits));
        assert_eq!(turnover, full.top5_one_sided_turnover_5d);
    }

    #[test]
    fn research_horizons_use_independent_signal_dates_and_drift_weights() {
        let (mut view, mut c) = fixture(10, 100);
        c.ic_horizon = 5;
        for p in &mut view.prices[1..] {
            p[0] = 2.;
        }
        let mut signal = (0..100).map(|i| -(i as f64)).collect::<Vec<_>>().repeat(10);
        for day in [1, 5, 6, 7, 8, 9] {
            signal[day * 100] = -100.;
        }
        let ctx = EvalContext(&view);
        let sample = ctx.build_sample_from_factor_signal(&signal, 0).unwrap();
        let direct = |h| {
            let mut cfg = c.clone();
            cfg.ic_horizon = h;
            crate::sim::prepare_ic(&sample, &cfg, ctx.mode(), None)
                .0
                .summary(h)
        };
        let r = crate::research::summarize(&ctx, &sample, &c, &direct(5), None);
        assert_eq!(r.rank_ic_1d, direct(1).mean);
        assert_eq!(r.rank_ic_5d, direct(5).mean);
        assert_eq!(r.rank_ic_10d, direct(10).mean);
        assert!((r.ic_decay_5d.unwrap() - 5.).abs() < 1e-10);
        assert!((r.top5_one_sided_turnover.unwrap() - 0.6 / 9.).abs() < 1e-12);
        assert!((r.top5_one_sided_turnover_5d.unwrap() - 1. / 3.).abs() < 1e-12);
        assert!((r.top10_one_sided_turnover_5d.unwrap() - 2. / 11.).abs() < 1e-12);
        assert!((r.top5_ann_excess_5d.unwrap() - 4.598).abs() < 1e-12);
        assert!((r.top5_ann_excess.unwrap() - 4.598).abs() < 1e-12);
        assert!(r.q1_spread_share.is_none() && r.corr_vol.is_none());
        let mut zero = direct(1);
        zero.mean = Some(1e-7);
        c.ic_horizon = 1;
        let r = crate::research::summarize(&ctx, &sample, &c, &zero, None);
        assert!(r.ic_decay_5d.is_none());
    }

    #[test]
    fn research_10d_and_20d_metrics_populated_on_sufficient_window() {
        let (mut view, mut c) = fixture(45, 40);
        view.panel.loaded.numeric.clear();
        c.ic_horizon = 5;
        for (t, p) in view.prices.iter_mut().enumerate() {
            for (i, v) in p.iter_mut().enumerate() {
                *v = 100.0 + (t as f64) * ((i + 1) as f64 * 0.05);
            }
        }
        let signal: Vec<f64> = (0..45).flat_map(|_| (0..40).map(|i| i as f64)).collect();
        let ctx = EvalContext(&view);
        let sample = ctx.build_sample_from_factor_signal(&signal, 0).unwrap();
        let direct = |h| {
            let mut cfg = c.clone();
            cfg.ic_horizon = h;
            crate::sim::prepare_ic(&sample, &cfg, ctx.mode(), None)
                .0
                .summary(h)
        };
        let r = crate::research::summarize(&ctx, &sample, &c, &direct(5), None);
        assert_eq!(r.rank_ic_1d, direct(1).mean);
        assert_eq!(r.rank_ic_5d, direct(5).mean);
        assert_eq!(r.rank_ic_10d, direct(10).mean);
        assert_eq!(r.rank_ic_20d, direct(20).mean);
        assert!(r.rank_ic_10d.unwrap() > 0.99);
        assert!(r.rank_ic_20d.unwrap() > 0.99);
        assert!(r.top5_ann_excess_10d.is_some());
        assert!(r.top5_ir_10d.is_some());
        assert!(r.top5_one_sided_turnover_10d.is_some());
        assert!(r.top10_ann_excess_10d.is_some());
        assert!(r.top10_ir_10d.is_some());
        assert!(r.top10_one_sided_turnover_10d.is_some());
        assert!(r.top5_ann_excess_20d.is_some());
        assert!(r.top5_ir_20d.is_some());
        assert!(r.top5_one_sided_turnover_20d.is_some());
        assert!(r.top10_ann_excess_20d.is_some());
        assert!(r.top10_ir_20d.is_some());
        assert!(r.top10_one_sided_turnover_20d.is_some());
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

    #[test]
    fn x_health_computes_input_coverage_and_exempts_only_sparse_fields() {
        use qsuite_factor::{BuiltinField, FieldSet};
        let (mut view, _c) = fixture(10, 10);
        let rows = view.panel.rows();
        let cols = view.panel.securities.len();
        // Sparse numeric field: only 1 of 10 securities present on half of days -> 5%
        let mut sparse = vec![f64::NAN; rows * cols];
        for t in 0..rows {
            if t % 2 == 0 {
                sparse[t * cols] = 1.0;
            }
        }
        view.panel.loaded.numeric.insert(
            BuiltinField::EvtForecastPchg,
            ColumnBuffer::contiguous(sparse, cols),
        );
        // Constant field set: empty -> min_input_coverage = 1.0
        let ctx = EvalContext(&view);
        let signal = vec![1.0; 10 * 10];
        let const_health = ctx
            .inspect_signal_x_health(&signal, 0, &FieldSet::new())
            .unwrap();
        assert_eq!(const_health.min_input_coverage, 1.0);
        assert_eq!(const_health.coverage_ratio, 1.0);
        assert_eq!(const_health.max_tie_ratio, 1.0);

        let mut sparse_fields = FieldSet::new();
        sparse_fields.insert(BuiltinField::EvtForecastPchg);
        let sparse_health = ctx
            .inspect_signal_x_health(&signal, 0, &sparse_fields)
            .unwrap();
        assert!(
            sparse_health.min_input_coverage < 0.10,
            "expected < 0.10, got {}",
            sparse_health.min_input_coverage
        );
    }

    #[test]
    fn x_health_handles_boolean_fields_empty_window_and_size_neutralize() {
        use qsuite_factor::{BoolVal, BuiltinField, FieldSet};
        let (mut view, _c) = fixture(6, 4);
        let rows = view.panel.rows();
        let cols = view.panel.securities.len();
        let mut bool_data = vec![BoolVal::False; rows * cols];
        // Make half the cells missing -> 50% coverage for boolean builtin field.
        for t in 0..rows {
            bool_data[t * cols] = BoolVal::Missing;
            bool_data[t * cols + 1] = BoolVal::Missing;
        }
        view.panel.loaded.boolean.insert(
            BuiltinField::IsSt,
            ColumnBuffer::contiguous(bool_data, cols),
        );
        view.sim_context = Some(qsuite_data_engine::SimContextRequest {
            scope_universe: None,
            neutralize: NeutralizeMode::SectorSize,
            exec_price: crate::ExecPriceMode::Open,
            decay: 1,
            history_days: None,
        });
        view.obs_groups = vec![vec![1; cols]; 6];
        let mut circ = vec![100.0; rows * cols];
        for t in 0..rows {
            circ[t * cols + 3] = f64::NAN;
        }
        view.panel
            .loaded
            .numeric
            .insert(BuiltinField::CircCap, ColumnBuffer::contiguous(circ, cols));
        let mut fields = FieldSet::new();
        fields.insert(BuiltinField::IsSt);
        let ctx = EvalContext(&view);
        let signal = [1.0, 2.0, 3.0, 4.0].repeat(6);
        let h = ctx.inspect_signal_x_health(&signal, 0, &fields).unwrap();
        // Investable columns exclude index 3 (NaN CircCap); indices 0,1 are Missing, 2 is False -> 1/3.
        assert!((h.min_input_coverage - (1.0 / 3.0)).abs() < 1e-12);

        // warmup_days exceeding context maximum fails with InvalidConfig cleanly.
        let empty = ctx.inspect_signal_x_health(&signal, 99, &fields);
        assert!(matches!(empty, Err(EvalError::InvalidConfig(_))));

        // Zero investable rows (all CircCap NaN) yields 0.0 min_input_coverage.
        view.panel.loaded.numeric.insert(
            BuiltinField::CircCap,
            ColumnBuffer::contiguous(vec![f64::NAN; rows * cols], cols),
        );
        let none_inv = EvalContext(&view)
            .inspect_signal_x_health(&signal, 0, &fields)
            .unwrap();
        assert_eq!(none_inv.min_input_coverage, 0.0);
    }
}
