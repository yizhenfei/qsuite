use crate::{
    ComputePool, EvalConfig, EvalContext, EvalError, FactorEvalReport, FactorEvalRunTiming,
    forward::ForwardReturns,
};
use qsuite_data_engine::DataView;
use qsuite_factor::{CheckedFactor, FactorSpec, SharedExpressions};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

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

pub struct EvalBatch {
    view: Arc<DataView>,
    config: EvalConfig,
    pub(crate) forward: Option<ForwardReturns>,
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
        let mut reservation = Reservation {
            used: pool.reserved_bytes.clone(),
            bytes: 0,
        };
        let forward = if batch_size >= 2 {
            ForwardReturns::new(
                view.prices.len(),
                view.securities().len(),
                config.ic_horizon,
                &view.initial_price_history,
            )
            .filter(|data| reservation.reserve(data.bytes, data.bytes) == data.bytes)
        } else {
            None
        };
        Self {
            view,
            config,
            forward,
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
        self.reservation.bytes
    }

    pub fn context(&self) -> EvalContext<'_> {
        EvalContext(&self.view)
    }

    pub fn config(&self) -> &EvalConfig {
        &self.config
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
            .evaluate_signal_inner(spec, values, &self.config, self.forward.as_ref())
    }
}

#[cfg(test)]
mod tests {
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
            "[params]\nw = 2\n[steps]\noutput = 'ts_mean(ts_sma(close, 2, 1), w)'",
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
            checked("ts_sma(close, 2, 1)"),
            checked("cs_rank(ts_sma(close, 2, 1))"),
        ];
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
}
