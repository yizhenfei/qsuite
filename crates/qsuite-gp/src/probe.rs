#[expect(
    clippy::float_arithmetic,
    reason = "GP window probe evaluates floating-point RankIC and fitness metrics"
)]
mod inner {
    use crate::tree::{GpExpr, is_rolling_op};
    use qsuite_factor::Op;
    use qsuite_factor_types::gate::{QualityGateConfig, WindowProbeConfig};
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeSet;

    /// Returns the window argument position for a rolling operator call, if any.
    fn window_arg_index(op: Op, args_len: usize) -> Option<usize> {
        match op {
            Op::TsSma => Some(1),
            Op::TsRegBetaIf => Some(3),
            _ if is_rolling_op(op) => args_len.checked_sub(1),
            _ => None,
        }
    }

    /// Returns `Some(w)` iff `expr` uses at least one rolling window parameter and every
    /// rolling window parameter is the same positive integer literal `w`.
    pub fn find_single_window_in_expr(expr: &GpExpr) -> Option<i64> {
        let mut windows = BTreeSet::new();
        let mut stack = vec![expr];
        while let Some(cur) = stack.pop() {
            if let Ok(Some((op, args))) = cur.as_op() {
                if let Some(idx) = window_arg_index(op, args.len()) {
                    match args.get(idx) {
                        Some(GpExpr::IntLit(w)) if *w > 0 => {
                            windows.insert(*w);
                        }
                        _ => return None,
                    }
                }
                for (i, arg) in args.iter().enumerate() {
                    if window_arg_index(op, args.len()) != Some(i) {
                        stack.push(arg);
                    }
                }
            }
        }
        if windows.len() == 1 {
            windows.into_iter().next()
        } else {
            None
        }
    }

    /// Rewrites every rolling window integer literal in `expr` to `new_window`.
    pub fn rewrite_window_in_expr(expr: &GpExpr, new_window: i64) -> GpExpr {
        match expr {
            GpExpr::Call { op, args } => {
                let win_idx = Op::from_func_name(op).and_then(|o| window_arg_index(o, args.len()));
                let new_args = args
                    .iter()
                    .enumerate()
                    .map(|(i, arg)| {
                        if win_idx == Some(i) && matches!(arg, GpExpr::IntLit(_)) {
                            GpExpr::IntLit(new_window)
                        } else {
                            rewrite_window_in_expr(arg, new_window)
                        }
                    })
                    .collect();
                GpExpr::Call {
                    op: op.clone(),
                    args: new_args,
                }
            }
            other => other.clone(),
        }
    }

    /// Mirrors `qsuite_mining::probe::should_trigger_window_probe` for GP elites without
    /// pulling `qsuite-worker-proto` into `qsuite-gp`.
    pub fn should_trigger_gp_window_probe(
        passed: bool,
        has_blocking_failure: bool,
        rank_ic_mean: Option<f64>,
        quality_cfg: &QualityGateConfig,
        probe_cfg: &WindowProbeConfig,
    ) -> bool {
        let directional_ok = rank_ic_mean.is_some_and(|ic| {
            if !ic.is_finite() {
                return false;
            }
            if quality_cfg.auto_flip_sign {
                ic.abs() >= quality_cfg.min_rank_ic_mean * 0.5
            } else {
                ic > 0.0 && ic >= quality_cfg.min_rank_ic_mean * 0.5
            }
        });
        probe_cfg.enabled && !passed && !has_blocking_failure && directional_ok
    }

    #[derive(Debug, Clone)]
    pub struct GpProbeSample {
        pub window: i64,
        pub raw_rank_ic_mean: f64,
        pub passed: bool,
        pub fitness: f64,
        pub two_sided_turnover: f64,
    }

    /// Selects the highest-fitness passing probe window distinct from `default_window`,
    /// enforcing neighbor directional support when `probe_cfg.require_neighbor_support` is set.
    pub fn select_best_gp_probe_window(
        samples: &[GpProbeSample],
        default_window: i64,
        quality_cfg: &QualityGateConfig,
        probe_cfg: &WindowProbeConfig,
    ) -> Option<i64> {
        let mut sorted: Vec<_> = samples.iter().collect();
        sorted.sort_unstable_by_key(|s| s.window);
        sorted
            .iter()
            .enumerate()
            .filter(|(i, s)| {
                if !s.passed || s.window == default_window {
                    return false;
                }
                let ic = s.raw_rank_ic_mean;
                if !quality_cfg.auto_flip_sign && (!ic.is_finite() || ic <= 0.0) {
                    return false;
                }
                if !probe_cfg.require_neighbor_support {
                    return true;
                }
                ic != 0.0
                    && ic.is_finite()
                    && [
                        i.checked_sub(1).and_then(|j| sorted.get(j)),
                        sorted.get(i + 1),
                    ]
                    .into_iter()
                    .flatten()
                    .any(|n| {
                        n.raw_rank_ic_mean * ic.signum() >= quality_cfg.min_rank_ic_mean * 0.25
                    })
            })
            .map(|(_, s)| s)
            .min_by(|a, b| {
                b.fitness
                    .total_cmp(&a.fitness)
                    .then_with(|| a.two_sided_turnover.total_cmp(&b.two_sided_turnover))
                    .then_with(|| a.window.cmp(&b.window))
            })
            .map(|s| s.window)
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct GpWindowProbeAudit {
        pub original_window: i64,
        pub selected_window: Option<i64>,
        pub candidate_windows: Vec<i64>,
        pub tested_windows: Vec<i64>,
    }
}

pub use inner::*;
