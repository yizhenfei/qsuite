use crate::{
    ComputePool, EvalConfig, EvalContext, EvalError, FactorEvalReport, FactorEvalRunTiming,
    HeadMetrics, IcSummary, forward::ForwardReturns, research, timing::dur_us,
};
use qsuite_data_engine::DataView;
use qsuite_factor::{CheckedFactor, FactorSpec, SharedExpressions};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Instant;

const POOL_LIMIT: usize = 768 * 1024 * 1024;
const EXPRESSION_LIMIT: usize = 192 * 1024 * 1024;

struct Reservation {
    used: Arc<AtomicUsize>,
    bytes: usize,
}

impl Reservation {
    fn reserve(&mut self, min: usize, max: usize) -> usize {
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            let grant = max.min(POOL_LIMIT - used);
            if grant < min {
                return 0;
            }
            match self.used.compare_exchange_weak(
                used,
                used + grant,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.bytes += grant;
                    return grant;
                }
                Err(current) => used = current,
            }
        }
    }

    fn release(&mut self, bytes: usize) {
        self.bytes -= bytes;
        self.used.fetch_sub(bytes, Ordering::Relaxed);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.release(self.bytes);
    }
}

struct ForwardGroup {
    returns: Arc<ForwardReturns>,
    _reservation: Reservation,
    owners: Vec<Arc<DataView>>,
}

impl ForwardGroup {
    fn matches(&self, view: &Arc<DataView>, horizon: usize) -> bool {
        if self.returns.horizon != horizon {
            return false;
        }
        let owner = &self.owners[0];
        Arc::ptr_eq(owner, view)
            || (owner.securities().len() == view.securities().len()
                && owner.initial_price_history == view.initial_price_history
                && owner.prices.len() == view.prices.len()
                && owner.limits == view.limits
                && owner.prices.iter().zip(&view.prices).all(|(a, b)| {
                    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.to_bits() == y.to_bits())
                }))
    }
}

#[derive(Clone, Default)]
pub(crate) struct ForwardRegistry(Arc<Mutex<Vec<ForwardGroup>>>);

struct ForwardLease {
    registry: ForwardRegistry,
    returns: Arc<ForwardReturns>,
    owner: Arc<DataView>,
    shared: bool,
}

impl ForwardLease {
    fn acquire(pool: &ComputePool, view: &Arc<DataView>, horizon: usize) -> Option<Self> {
        let registry = &pool.active_returns;
        let mut groups = registry.0.lock().unwrap_or_else(|e| e.into_inner());
        // Keep strong DataView refs only while batches are live and never clone them past the mutex, so JobDataSession::prepare's Arc::get_mut never spuriously fails.
        let (returns, shared) =
            if let Some(group) = groups.iter_mut().find(|g| g.matches(view, horizon)) {
                group.owners.push(view.clone());
                (group.returns.clone(), true)
            } else {
                let data = ForwardReturns::new(
                    view.prices.len(),
                    view.securities().len(),
                    horizon,
                    &view.initial_price_history,
                )?;
                let mut reservation = Reservation {
                    used: pool.reserved_bytes.clone(),
                    bytes: 0,
                };
                if reservation.reserve(data.bytes, data.bytes) == 0 {
                    return None;
                }
                let returns = Arc::new(data);
                groups.push(ForwardGroup {
                    returns: returns.clone(),
                    _reservation: reservation,
                    owners: vec![view.clone()],
                });
                (returns, false)
            };
        Some(Self {
            registry: registry.clone(),
            returns,
            owner: view.clone(),
            shared,
        })
    }
}

impl Drop for ForwardLease {
    fn drop(&mut self) {
        let mut groups = self.registry.0.lock().unwrap_or_else(|e| e.into_inner());
        let group = groups
            .iter()
            .position(|g| Arc::ptr_eq(&g.returns, &self.returns))
            .expect("active returns group");
        let owners = &mut groups[group].owners;
        let index = owners
            .iter()
            .position(|owner| Arc::ptr_eq(&self.owner, owner))
            .expect("active returns owner");
        owners.swap_remove(index);
        if owners.is_empty() {
            // Release quota before unlocking so the next acquire cannot miss both the removed group and its bytes.
            groups.swap_remove(group);
        }
    }
}

pub struct ScreenedEvaluation {
    pub signal: Vec<f64>,
    pub rank_ic: IcSummary,
    pub report: Option<FactorEvalReport>,
    pub timing: FactorEvalRunTiming,
    pub screen_us: u64,
}

pub struct EvalBatch {
    view: Arc<DataView>,
    config: EvalConfig,
    forward: Option<ForwardLease>,
    pub(crate) expressions: Option<SharedExpressions>,
    reservation: Reservation,
}

impl EvalBatch {
    pub fn new(
        pool: &ComputePool,
        view: Arc<DataView>,
        config: EvalConfig,
        batch_size: usize,
    ) -> Self {
        let mut batch = Self::without_forward_returns(pool, view, config);
        if batch_size >= 2 {
            batch.forward = ForwardLease::acquire(pool, &batch.view, batch.config.ic_horizon);
        }
        batch
    }

    /// Head-only screening never computes IC. Keep the expression budget
    /// without reserving a full panel of IC forward returns.
    pub fn without_forward_returns(
        pool: &ComputePool,
        view: Arc<DataView>,
        config: EvalConfig,
    ) -> Self {
        let reservation = Reservation {
            used: pool.reserved_bytes.clone(),
            bytes: 0,
        };
        Self {
            view,
            config,
            forward: None,
            expressions: None,
            reservation,
        }
    }

    pub fn with_shared_expressions<'a>(
        mut self,
        factors: impl IntoIterator<Item = &'a CheckedFactor>,
    ) -> Self {
        if self.expressions.is_some() {
            return self;
        }
        let budget = self.reservation.reserve(1, EXPRESSION_LIMIT);
        if budget == 0 {
            return self;
        }
        self.expressions = if self.config.param_overrides.is_empty() {
            SharedExpressions::new(self.view.clone(), factors, budget)
        } else {
            let effective = factors
                .into_iter()
                .map(|f| crate::prepare_factor(&f.spec, &self.config).map(|(_, c)| c))
                .collect::<Result<Vec<_>, _>>();
            effective
                .ok()
                .and_then(|factors| SharedExpressions::new(self.view.clone(), &factors, budget))
        };
        let retained = self
            .expressions
            .as_ref()
            .map_or(0, SharedExpressions::reserved_bytes);
        self.reservation.release(budget - retained);
        self
    }

    pub fn reserved_bytes(&self) -> usize {
        self.reservation.bytes + self.forward.as_ref().map_or(0, |lease| lease.returns.bytes)
    }

    pub fn shared_forward_returns(&self) -> bool {
        self.forward.as_ref().is_some_and(|lease| lease.shared)
    }

    pub(crate) fn forward(&self) -> Option<&ForwardReturns> {
        self.forward.as_ref().map(|lease| lease.returns.as_ref())
    }

    pub fn context(&self) -> EvalContext<'_> {
        EvalContext(&self.view)
    }

    pub fn config(&self) -> &EvalConfig {
        &self.config
    }

    /// Evaluate the built-in top 5% at a 1, 5, 10 or 20 day horizon.
    pub fn evaluate_top5(
        &self,
        spec: &FactorSpec,
        horizon: usize,
    ) -> Result<HeadMetrics, EvalError> {
        self.evaluate_top5_observed(spec, horizon, None)
    }

    pub fn evaluate_top5_observed(
        &self,
        spec: &FactorSpec,
        horizon: usize,
        probe: Option<&qsuite_factor::RankObservation>,
    ) -> Result<HeadMetrics, EvalError> {
        if !research::HORIZONS.contains(&horizon) {
            return Err(EvalError::InvalidConfig(format!(
                "invalid Top 5% horizon {horizon}, expected 1, 5, 10 or 20"
            )));
        }
        let ctx = self.context();
        ctx.check_config(&self.config)?;
        let (_, checked) = crate::prepare_factor(spec, &self.config)?;
        ctx.check_warmup(checked.warmup_days)?;
        let mut rows = vec![false; ctx.panel.rows()];
        // Rebalance dates are relative to the sample, after the decay prefix.
        for (_, o) in research::top5_observations(&ctx, horizon) {
            rows[ctx.panel.eval_start_idx + o] = true;
        }
        let values = match &self.expressions {
            Some(plan) => plan.evaluate_rows_observed(&checked, &rows, probe)?,
            None => qsuite_factor::evaluate_rows_observed(
                &checked,
                ctx.panel_view(),
                ctx.mask(),
                &rows,
                probe,
            )?,
        };
        let values = ctx.observation_values(&values, checked.warmup_days)?;
        Ok(research::top5(
            &ctx,
            values,
            checked.warmup_days,
            horizon,
            &self.config,
        ))
    }

    pub fn evaluate_screened(
        &self,
        spec: &FactorSpec,
        signal: Option<Vec<f64>>,
        proceed: impl FnOnce(&IcSummary, f64) -> bool,
    ) -> Result<ScreenedEvaluation, EvalError> {
        let started = Instant::now();
        let ctx = self.context();
        ctx.check_config(&self.config)?;
        let mut timing = FactorEvalRunTiming::default();
        let stage = Instant::now();
        let (effective, checked) = crate::prepare_factor(spec, &self.config)?;
        timing.check_factor_us = dur_us(stage.elapsed());
        let values = if let Some(signal) = signal {
            signal
        } else {
            let (signal, expr) = ctx.evaluate_batch_signal(&checked, Some(self))?;
            timing.expr_eval = expr;
            signal
        };
        let stage = Instant::now();
        let sample = ctx.build_sample_from_factor_signal(&values, checked.warmup_days)?;
        timing.build_observations_us = dur_us(stage.elapsed());
        let forward = self.forward();
        let (prepared, screen) = crate::sim::prepare_ic(&sample, &self.config, ctx.mode(), forward);
        let rank_ic = prepared.summary(self.config.ic_horizon);
        let screen_us = screen.total_us;
        let report = if proceed(&rank_ic, prepared.avg_pool_count) {
            let (report, mut sim, metrics) = ctx.evaluate_sample_for_spec(
                &effective,
                checked,
                &self.config,
                &sample,
                forward,
                Some(prepared),
            );
            sim.total_us += screen.total_us;
            sim.ic_us += screen.ic_us;
            sim.forward_rows_built += screen.forward_rows_built;
            sim.forward_rows_reused += screen.forward_rows_reused;
            timing.simulate = sim;
            timing.compute_metrics_us = metrics;
            Some(report)
        } else {
            timing.simulate = screen;
            None
        };
        drop(sample);
        timing.total_us = dur_us(started.elapsed());
        Ok(ScreenedEvaluation {
            signal: values,
            rank_ic,
            report,
            timing,
            screen_us,
        })
    }

    pub fn evaluate_with_signal_and_timing(
        &self,
        spec: &FactorSpec,
    ) -> Result<(FactorEvalReport, Vec<f64>, FactorEvalRunTiming), EvalError> {
        self.context()
            .evaluate_with_signal_inner(spec, &self.config, Some(self))
    }

    pub fn evaluate_signal_for_spec_with_timing(
        &self,
        spec: &FactorSpec,
        values: &[f64],
    ) -> Result<(FactorEvalReport, FactorEvalRunTiming), EvalError> {
        self.context()
            .evaluate_signal_inner(spec, values, &self.config, self.forward())
    }

    #[allow(
        clippy::too_many_arguments,
        clippy::float_arithmetic,
        clippy::float_cmp
    )]
    pub fn evaluate_gp_fast(
        &self,
        spec: &FactorSpec,
        subperiod_count: usize,
        min_coverage_ratio: f64,
        max_tie_ratio: f64,
        min_ic_periods: usize,
        min_rank_autocorr: f64,
        style_gate: &qsuite_factor_types::gate::StyleGateConfig,
        auto_flip_sign: bool,
    ) -> Result<(qsuite_factor_types::gp::GpFastMetrics, Vec<f64>, usize), EvalError> {
        let ctx = self.context();
        ctx.check_config(&self.config)?;
        let (_effective, checked) = crate::prepare_factor(spec, &self.config)?;
        let (values, _timing) = ctx.evaluate_batch_signal(&checked, Some(self))?;
        let sample = ctx.build_sample_from_factor_signal(&values, checked.warmup_days)?;
        let (prepared, _sim_timing) =
            crate::sim::prepare_ic(&sample, &self.config, ctx.mode(), self.forward());
        let daily_ics = prepared.daily_rank_ics();
        let rank_ic = crate::metrics::ic_summary(daily_ics.clone(), self.config.ic_horizon);
        let health = ctx.inspect_sample_health(&sample, &self.config, Some(&rank_ic));
        let finite_ics: Vec<f64> = daily_ics.into_iter().filter(|v| v.is_finite()).collect();
        let ic_mean = rank_ic.mean.filter(|v| v.is_finite());
        let ic_std = rank_ic.std.filter(|v| v.is_finite());
        let ic_ann_ir = rank_ic.annualized_ir.filter(|v| v.is_finite());
        let pos_subperiod_ratio = match ic_mean {
            Some(mean) if !finite_ics.is_empty() && mean != 0.0 => {
                let chunks = subperiod_count.clamp(1, finite_ics.len());
                let sign = if mean > 0.0 { 1.0 } else { -1.0 };
                let mut matched = 0usize;
                let mut total = 0usize;
                for k in 0..chunks {
                    let start = k * finite_ics.len() / chunks;
                    let end = (k + 1) * finite_ics.len() / chunks;
                    if start >= end {
                        continue;
                    }
                    let chunk_mean =
                        finite_ics[start..end].iter().sum::<f64>() / (end - start) as f64;
                    total += 1;
                    if chunk_mean * sign > 0.0 {
                        matched += 1;
                    }
                }
                if total == 0 {
                    0.0
                } else {
                    matched as f64 / total as f64
                }
            }
            _ => 0.0,
        };
        let rank_autocorr_1d = health.rank_autocorr_1d.filter(|v| v.is_finite());
        let coverage_ratio_finite = health.coverage_ratio.is_finite();
        let max_tie_ratio_finite = health.max_tie_ratio.is_finite();
        let pos_subperiod_finite = pos_subperiod_ratio.is_finite();
        let viable = coverage_ratio_finite
            && health.coverage_ratio >= min_coverage_ratio
            && max_tie_ratio_finite
            && health.max_tie_ratio <= max_tie_ratio
            && rank_ic.periods >= min_ic_periods
            && rank_autocorr_1d.is_some_and(|v| v >= min_rank_autocorr)
            && ic_std.is_some_and(|v| v > 1e-12)
            && ic_ann_ir.is_some()
            && pos_subperiod_finite
            && research::passes_gp_style_gate(
                &ctx,
                &sample,
                style_gate,
                auto_flip_sign && ic_ann_ir.is_some_and(|ir| ir < 0.0),
            );
        drop(sample);
        let metrics = qsuite_factor_types::gp::GpFastMetrics {
            coverage_ratio: if coverage_ratio_finite {
                health.coverage_ratio
            } else {
                0.0
            },
            max_tie_ratio: if max_tie_ratio_finite {
                health.max_tie_ratio
            } else {
                1.0
            },
            ic_periods: rank_ic.periods,
            rank_ic_mean: ic_mean,
            rank_ic_std: ic_std,
            rank_ic_ann_ir: ic_ann_ir,
            pos_subperiod_ratio: if pos_subperiod_finite {
                pos_subperiod_ratio
            } else {
                0.0
            },
            rank_autocorr_1d,
            viable,
        };
        Ok((metrics, values, checked.warmup_days))
    }
}

#[cfg(test)]
mod tests {
    mod observation;
    use super::*;
    use qsuite_factor::{ColumnBuffer, UniverseMask, check_factor, evaluate_on_panel};

    fn checked(expr: &str) -> CheckedFactor {
        check_factor(&FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap())
            .unwrap()
    }

    fn fixture() -> (Arc<DataView>, EvalConfig) {
        let c = EvalConfig::new("2024-01-04".parse().unwrap());
        (Arc::new(EvalContext::fingerprint_fixture(&c)), c)
    }

    fn bits(v: &[f64]) -> Vec<u64> {
        v.iter().map(|x| x.to_bits()).collect()
    }

    #[test]
    fn top5_rejects_invalid_horizons_and_preserves_missing_metrics() {
        let (view, config) = fixture();
        let spec = checked("cs_rank(close)").spec;
        let batch = EvalBatch::new(&ComputePool::new(1), view, config, 1);
        for horizon in [0, 2, 3, 6, 15, 21, usize::MAX] {
            assert!(matches!(
                batch.evaluate_top5(&spec, horizon),
                Err(EvalError::InvalidConfig(msg)) if msg.contains("horizon")
            ));
        }
        assert!(matches!(
            batch.evaluate_top5(&checked("ts_delta(close, 3)").spec, 1),
            Err(EvalError::InvalidConfig(msg)) if msg.contains("warmup")
        ));
        let r = batch
            .evaluate_with_signal_and_timing(&spec)
            .unwrap()
            .0
            .research
            .unwrap();
        let single = batch.evaluate_top5(&spec, 1).unwrap();
        assert_eq!(single, (Some(0.), None, None));
        assert_eq!(
            single,
            (r.top5_ann_excess, r.top5_ir, r.top5_one_sided_turnover)
        );
        assert_eq!(batch.evaluate_top5(&spec, 5).unwrap(), (None, None, None));
    }

    #[test]
    fn cached_cross_section_retains_warmup_for_other_temporal_consumers() {
        use qsuite_factor::{BuiltinField, evaluate_on_panel_from};
        let (mut view, _) = fixture();
        let p = Arc::make_mut(&mut view);
        let width = p.securities().len();
        let rows = p.panel.rows();
        assert!(p.panel.eval_start_idx >= 2);
        p.mask = UniverseMask::new(rows, width, vec![true; width * rows]).unwrap();
        p.panel.loaded.numeric.insert(
            BuiltinField::AdjClose,
            ColumnBuffer::contiguous(
                (0..rows * width)
                    .map(|i| ((i + i / width) % width) as f64 + 1.)
                    .collect(),
                width,
            ),
        );
        let factors = [
            checked("cs_rank(close)"),
            checked("ts_mean(cs_rank(close),2)"),
            checked("ts_sma(cs_rank(close),2,1)"),
            checked("ts_delta(cs_rank(close),2)+cs_rank(close)"),
        ];
        for sequences in [[0, 1, 2, 3], [1, 0, 3, 2], [2, 3, 0, 1]] {
            let plan =
                SharedExpressions::new(view.clone(), &factors, width * rows * size_of::<f64>())
                    .unwrap();
            for (pass, i) in sequences.into_iter().enumerate() {
                let (output, timing) = plan.evaluate(&factors[i]).unwrap();
                let full =
                    evaluate_on_panel_from(&factors[i], view.panel(), view.mask(), 0).unwrap();
                assert!(output.values.iter().any(|v| v.is_finite()));
                assert_eq!(
                    bits(&output.values),
                    bits(&full.values[view.panel.eval_start_idx * width..])
                );
                if pass == 0 {
                    assert_eq!(timing.shared_builds, 1);
                } else {
                    assert!(timing.shared_hits > 0);
                }
            }
        }
    }

    #[test]
    fn one_initializer_per_shared_subtree_even_across_parallel_evaluations() {
        let (view, _) = fixture();
        let common = "cs_rank(fill_nan(close, 0))";
        let factors: Vec<_> = (1..=4)
            .map(|w| checked(&format!("ts_mean({common}, {w})")))
            .collect();
        let bytes = view.dates().len() * view.securities().len() * size_of::<f64>();
        let plan = SharedExpressions::new(view.clone(), &factors, bytes).unwrap();
        assert_eq!(plan.reserved_bytes(), bytes);
        let barrier = std::sync::Barrier::new(factors.len());
        let results = std::thread::scope(|scope| {
            let jobs: Vec<_> = factors
                .iter()
                .map(|f| {
                    scope.spawn(|| {
                        barrier.wait();
                        plan.evaluate(f).unwrap()
                    })
                })
                .collect();
            jobs.into_iter()
                .map(|j| j.join().unwrap())
                .collect::<Vec<_>>()
        });
        for (f, (result, _)) in factors.iter().zip(&results) {
            let reference = evaluate_on_panel(f, view.panel(), view.mask()).unwrap();
            assert_eq!(bits(&result.values), bits(&reference.values));
        }
        assert_eq!(
            results.iter().map(|(_, t)| t.shared_builds).sum::<usize>(),
            1
        );
        assert_eq!(results.iter().map(|(_, t)| t.shared_hits).sum::<usize>(), 3);
        assert_eq!(
            results
                .iter()
                .flat_map(|(_, t)| &t.op_timings)
                .filter(|op| op.op == qsuite_factor::Op::CsRank)
                .map(|op| op.calls)
                .sum::<usize>(),
            1
        );
    }

    #[test]
    fn raw_cached_values_respect_adjustments_masks_and_effective_parameters() {
        let (mut view, _) = fixture();
        let p = Arc::make_mut(&mut view);
        p.panel.adj_factor = ColumnBuffer::contiguous(vec![2.0; 30], 5);
        let spec = FactorSpec::parse_toml(
            "[params]\nw = 2\n[steps]\noutput = 'ts_mean(ts_sma(ts_mean(close, 2), 2, 1), w)'",
        )
        .unwrap();
        let a = check_factor(&spec).unwrap();
        let b = check_factor(
            &spec
                .with_param_overrides(&[("w".into(), "3".into())])
                .unwrap(),
        )
        .unwrap();
        assert_eq!(a.expr_hash, b.expr_hash);
        let variants = [
            a,
            b,
            checked("ts_sma(ts_mean(close, 2), 2, 1)"),
            checked("cs_rank(ts_sma(ts_mean(close, 2), 2, 1))"),
        ];
        let unshareable = [
            checked("ts_sma(close, 2, 1)"),
            checked("cs_rank(ts_sma(close, 2, 1))"),
            checked("ts_mean(cs_rank(ts_sma(close, 2, 1)), 3)"),
        ];
        assert!(SharedExpressions::new(view.clone(), &unshareable, usize::MAX).is_none());
        let width = 30 * size_of::<f64>();
        assert!(SharedExpressions::new(view.clone(), &variants, width - 1).is_none());
        let plan = SharedExpressions::new(view.clone(), &variants, width).unwrap();
        for f in &variants {
            let (value, _) = plan.evaluate(f).unwrap();
            let reference = evaluate_on_panel(f, view.panel(), view.mask()).unwrap();
            assert_eq!(bits(&value.values), bits(&reference.values));
        }
        let mut next = (*view).clone();
        next.mask = UniverseMask::new(6, 5, vec![false; 30]).unwrap();
        let other = SharedExpressions::new(Arc::new(next), &variants, width).unwrap();
        assert_eq!(other.evaluate(&variants[0]).unwrap().1.shared_builds, 1);
        assert!(
            other
                .evaluate(&variants[3])
                .unwrap()
                .0
                .values
                .iter()
                .all(|v| v.is_nan())
        );
        let missing = checked("cs_rank(volume)");
        assert_eq!(
            plan.evaluate(&missing).unwrap_err(),
            evaluate_on_panel(&missing, view.panel(), view.mask()).unwrap_err()
        );
    }

    #[test]
    fn reservation_is_bounded_across_batches_and_released_on_drop() {
        let pool = ComputePool::new(1);
        let (view, cfg) = fixture();
        let mut occupied = Reservation {
            used: pool.reserved_bytes.clone(),
            bytes: 0,
        };
        let variants = [checked("cs_rank(close)"), checked("-cs_rank(close)")];
        assert_eq!(occupied.reserve(POOL_LIMIT, POOL_LIMIT), POOL_LIMIT);
        assert_eq!(occupied.reserve(1, 1), 0);
        let uncached =
            EvalBatch::new(&pool, view.clone(), cfg.clone(), 2).with_shared_expressions(&variants);
        assert_eq!(uncached.reserved_bytes(), 0);
        drop(occupied);
        let cached = EvalBatch::new(&pool, view, cfg, 2).with_shared_expressions(&variants);
        assert!(cached.forward.is_some() && cached.expressions.is_some());
        assert_eq!(
            cached.reserved_bytes(),
            pool.reserved_bytes.load(Ordering::Relaxed)
        );
        for factor in &variants {
            let (r1, v1, _) = uncached
                .evaluate_with_signal_and_timing(&factor.spec)
                .unwrap();
            let (r2, v2, _) = cached
                .evaluate_with_signal_and_timing(&factor.spec)
                .unwrap();
            assert_eq!(bits(&v1), bits(&v2));
            assert_eq!(format!("{r1:?}"), format!("{r2:?}"));
        }
        drop(cached);
        assert_eq!(pool.reserved_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn active_batches_share_only_identical_forward_inputs() {
        let pool = ComputePool::new(1);
        let (mut a, cfg) = fixture();
        let view = Arc::get_mut(&mut a).unwrap();
        view.prices[0][0] = 0.;
        view.prices[1][0] = f64::NAN;
        let mut b = Arc::new((*a).clone());
        let first = EvalBatch::new(&pool, a.clone(), cfg.clone(), 2);
        let second = EvalBatch::new(&pool, b.clone(), cfg.clone(), 2);
        assert!(first.forward().is_some() && !first.shared_forward_returns());
        assert!(second.shared_forward_returns());
        assert_eq!(
            pool.reserved_bytes.load(Ordering::Relaxed),
            first.reserved_bytes()
        );
        let spec = checked("cs_rank(close)").spec;
        let (r, _, t) = first.evaluate_with_signal_and_timing(&spec).unwrap();
        assert!(t.simulate.forward_rows_built > 0);
        drop(first);
        assert!(Arc::get_mut(&mut a).is_some());
        let (s, _, u) = second.evaluate_with_signal_and_timing(&spec).unwrap();
        assert_eq!(u.simulate.forward_rows_built, 0);
        assert_eq!(
            u.simulate.forward_rows_reused,
            t.simulate.forward_rows_built
        );
        assert_eq!(format!("{r:?}"), format!("{s:?}"));
        for change in 0..7 {
            let mut v = (*b).clone();
            let mut c = cfg.clone();
            match change {
                0 => c.ic_horizon = 2,
                1 => v.prices[0][0] = -0.,
                2 => v.prices[1][0] = f64::from_bits(f64::NAN.to_bits() + 1),
                3 => {
                    v.limits[0][2] =
                        qsuite_data_engine::Restrictions::from_flags(false, false, false, true)
                }
                4 => v.initial_price_history[3] = Some((1, 1)),
                5 => {
                    v.panel.securities.pop();
                }
                _ => v.prices[2][4] = 1.0_f64.next_up(),
            }
            let different = EvalBatch::new(&pool, Arc::new(v), c, 2);
            assert!(
                different.forward().is_some() && !different.shared_forward_returns(),
                "{change}"
            );
        }
        let third = EvalBatch::new(&pool, b.clone(), cfg.clone(), 2);
        drop(second);
        assert!(EvalBatch::new(&pool, a.clone(), cfg.clone(), 2).shared_forward_returns());
        assert!(EvalBatch::new(&pool, a.clone(), cfg, 1).forward().is_none());
        drop(third);
        assert!(Arc::get_mut(&mut b).is_some());
        assert!(pool.active_returns.0.lock().unwrap().is_empty());
        assert_eq!(pool.reserved_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn parallel_batches_reserve_a_single_forward_table_and_cleanup_on_unwind() {
        let pool = ComputePool::new(1);
        let (view, cfg) = fixture();
        let barrier = std::sync::Barrier::new(15);
        let shared = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..15 {
                scope.spawn(|| {
                    let mut local = Arc::new((*view).clone());
                    barrier.wait();
                    let batch = EvalBatch::new(&pool, local.clone(), cfg.clone(), 3);
                    shared.fetch_add(
                        usize::from(batch.shared_forward_returns()),
                        Ordering::Relaxed,
                    );
                    barrier.wait();
                    assert_eq!(
                        pool.reserved_bytes.load(Ordering::Relaxed),
                        batch.reserved_bytes()
                    );
                    drop(batch);
                    assert!(Arc::get_mut(&mut local).is_some());
                });
            }
        });
        assert_eq!(shared.load(Ordering::Relaxed), 14);
        assert_eq!(pool.reserved_bytes.load(Ordering::Relaxed), 0);
        let mut local = Arc::new((*view).clone());
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _batch = EvalBatch::new(&pool, local.clone(), cfg, 4);
            panic!("evaluation error");
        }));
        assert!(panic.is_err());
        assert!(Arc::get_mut(&mut local).is_some());
        assert!(pool.active_returns.0.lock().unwrap().is_empty());
        assert_eq!(pool.reserved_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn shared_plans_apply_eval_overrides_before_selecting_common_nodes() {
        let (view, mut config) = fixture();
        config.param_overrides = vec![("fixed".into(), "1".into())];
        let factors: Vec<_> = [1, 2]
            .into_iter()
            .map(|n| {
                let spec = FactorSpec::parse_toml(&format!(
                    "[params]\nfixed={n}\n[steps]\noutput='cs_rank(ts_mean(close, fixed))'"
                ))
                .unwrap();
                check_factor(&spec).unwrap()
            })
            .collect();
        let pool = ComputePool::new(2);
        let batch = EvalBatch::new(&pool, view.clone(), config.clone(), 2)
            .with_shared_expressions(&factors);
        for (i, f) in factors.iter().enumerate() {
            let (_, actual, timing) = batch.evaluate_with_signal_and_timing(&f.spec).unwrap();
            let (_, expected) = EvalContext(&view)
                .evaluate_with_signal(&f.spec, &config)
                .unwrap();
            assert_eq!(bits(&actual), bits(&expected));
            assert_eq!(timing.expr_eval.shared_hits, i);
        }
    }

    #[test]
    fn concurrent_reservations_never_exceed_the_pool_limit() {
        let pool = ComputePool::new(1);
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let mut slot = Reservation {
                        used: pool.reserved_bytes.clone(),
                        bytes: 0,
                    };
                    let grant = slot.reserve(1, POOL_LIMIT / 4);
                    barrier.wait();
                    assert_eq!(pool.reserved_bytes.load(Ordering::Relaxed), POOL_LIMIT);
                    assert!(grant == 0 || grant == POOL_LIMIT / 4);
                    barrier.wait();
                });
            }
        });
        assert_eq!(pool.reserved_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn evaluate_gp_fast_matches_ic_summary_and_flags_viability() {
        let (view, config) = fixture();
        let spec = FactorSpec::parse_toml("[steps]\noutput='cs_rank(close)'").unwrap();
        let pool = ComputePool::new(2);
        let batch = EvalBatch::new(&pool, view.clone(), config.clone(), 2);
        let (fast, values, warmup) = batch
            .evaluate_gp_fast(&spec, 2, 0.0, 1.0, 1, -1.0, &Default::default(), true)
            .unwrap();
        assert!(!values.is_empty());
        assert_eq!(warmup, 0);
        let full = EvalContext(&view).evaluate(&spec, &config).unwrap();
        assert_eq!(fast.ic_periods, full.rank_ic.periods);
        if let Some(mean) = full.rank_ic.mean {
            assert!((fast.rank_ic_mean.unwrap() - mean).abs() < 1e-12);
        } else {
            assert!(fast.rank_ic_mean.is_none());
        }
        if let Some(ir) = full.rank_ic.annualized_ir {
            assert!((fast.rank_ic_ann_ir.unwrap() - ir).abs() < 1e-12);
        } else {
            assert!(fast.rank_ic_ann_ir.is_none());
        }
        // Impossible min_ic_periods forces viable=false without error.
        let (strict, _, _) = batch
            .evaluate_gp_fast(
                &spec,
                2,
                0.0,
                1.0,
                usize::MAX,
                -1.0,
                &Default::default(),
                true,
            )
            .unwrap();
        assert!(!strict.viable);

        // Constant signal produces missing/degenerate IC stats without leaking NaN into GpFastMetrics.
        let const_spec = FactorSpec::parse_toml("[steps]\noutput='close - close'").unwrap();
        let (degenerate, _, _) = batch
            .evaluate_gp_fast(&const_spec, 2, 0.0, 1.0, 1, -1.0, &Default::default(), true)
            .unwrap();
        assert!(!degenerate.viable);
        assert!(degenerate.rank_ic_ann_ir.is_none() || degenerate.rank_autocorr_1d.is_none());
        assert!(degenerate.coverage_ratio.is_finite());
        assert!(degenerate.max_tie_ratio.is_finite());
        assert!(degenerate.pos_subperiod_ratio.is_finite());
        for val in [
            degenerate.rank_ic_mean,
            degenerate.rank_ic_std,
            degenerate.rank_ic_ann_ir,
            degenerate.rank_autocorr_1d,
        ] {
            assert!(val.is_none_or(f64::is_finite));
        }
        let encoded = serde_json::to_string(&degenerate).unwrap();
        let decoded: qsuite_factor_types::gp::GpFastMetrics =
            serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, degenerate);
    }
}
