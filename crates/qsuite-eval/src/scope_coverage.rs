//! Coverage of raw model outputs on the observation grid, before portfolio simulation.
use crate::{EvalContext, EvalError, FactorEvalReport};
use qsuite_data_engine::SamplePool;
use qsuite_factor::fill_base_investable_row;
use qsuite_factor_types::{
    combine::Sampling,
    eval::{ScopeCoverage, ScopeCoverageDay},
};

#[expect(
    clippy::float_arithmetic,
    reason = "coverage divides counts only for nonempty populations"
)]
fn coverage(daily: Vec<ScopeCoverageDay>) -> ScopeCoverage {
    let finite = daily.iter().map(|d| d.signal_count).sum::<usize>();
    let ratio = |count: usize| match count {
        0 => None,
        _ => Some(finite as f64 / count as f64),
    };
    ScopeCoverage {
        prediction_ratio: ratio(daily.iter().map(|d| d.prediction_count).sum()),
        universe_ratio: ratio(daily.iter().map(|d| d.universe_count).sum()),
        daily,
    }
}

impl EvalContext<'_> {
    pub fn record_scope_coverage(
        &self,
        report: &mut FactorEvalReport,
        signals: &[f64],
        sampling: Option<Sampling>,
    ) -> Result<(), EvalError> {
        let Some(policy) = sampling.filter(|s| s.scope_universe.is_some()) else {
            return Ok(());
        };
        let pool = self.sample_pool(Some(policy), false)?;
        self.record_pool_coverage(report, signals, pool.as_ref())
    }

    pub fn record_pool_coverage(
        &self,
        report: &mut FactorEvalReport,
        signals: &[f64],
        pool: Option<&SamplePool>,
    ) -> Result<(), EvalError> {
        let Some(pool) = pool.filter(|s| s.policy.scope_universe.is_some()) else {
            return Ok(());
        };
        let panel = self.panel();
        let n = panel.securities.len();
        if signals.len() != self.obs_dates().len() * n || pool.members.len() != panel.rows() * n {
            return Err(EvalError::InvalidConfig(
                "inconsistent model coverage grid".into(),
            ));
        }
        let mut base = vec![false; n];
        let mut daily = Vec::with_capacity(self.sample_observation_range().len());
        for day in self.sample_observation_range() {
            let row = panel.eval_start_idx + day;
            fill_base_investable_row(panel, self.mask(), row, &mut base);
            let mut counts = ScopeCoverageDay {
                date: self.obs_dates()[day],
                universe_count: 0,
                prediction_count: 0,
                signal_count: 0,
            };
            for (col, &member) in base.iter().enumerate() {
                if member {
                    counts.universe_count += 1;
                    if pool.predicts(row * n + col) {
                        counts.prediction_count += 1;
                        counts.signal_count += usize::from(signals[day * n + col].is_finite());
                    }
                }
            }
            daily.push(counts);
        }
        report.scope_coverage = Some(coverage(daily));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregates_counts_and_leaves_zero_denominators_empty() {
        let row = |day: &str, universe_count, prediction_count, signal_count| ScopeCoverageDay {
            date: day.parse().unwrap(),
            universe_count,
            prediction_count,
            signal_count,
        };
        let summary = coverage(vec![
            row("2024-01-02", 10, 2, 1),
            row("2024-01-03", 10, 8, 7),
        ]);
        assert_eq!(summary.prediction_ratio, Some(0.8));
        assert_eq!(summary.universe_ratio, Some(0.4));
        let empty = coverage(vec![row("2024-01-04", 2, 0, 0)]);
        assert_eq!(empty.prediction_ratio, None);
        assert_eq!(empty.universe_ratio, Some(0.0));
        assert_eq!(coverage(Vec::new()).universe_ratio, None);
    }
}
