#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use crate::ProtoError;
use qsuite_eval::{FactorEvalReport, IcSummary};
use qsuite_factor::{AstComplexity, FactorSpec, measure_complexity};
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComplexityFailure {
    TooManyNodes { actual: usize, max: usize },
    TooDeep { actual: usize, max: usize },
    TooManyParams { actual: usize, max: usize },
}

pub fn check_complexity_gate(
    spec: &FactorSpec,
    cfg: &ComplexityGateConfig,
) -> Result<AstComplexity, Vec<ComplexityFailure>> {
    let complexity = measure_complexity(spec);
    let mut failures = Vec::new();
    macro_rules! check {
        ($field:ident, $limit:ident, $reason:ident) => {
            let (actual, max) = (complexity.$field, cfg.$limit);
            if actual > max {
                failures.push(ComplexityFailure::$reason { actual, max });
            }
        };
    }
    check!(nodes, max_ast_nodes, TooManyNodes);
    check!(depth, max_ast_depth, TooDeep);
    check!(params, max_params, TooManyParams);
    failures.is_empty().then_some(complexity).ok_or(failures)
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QualityFailure {
    LowCoverage,
    InsufficientPeriods,
    HighExecutionFriction,
    WeakRankIc,
    LowRankIcIr,
    LowRankIcTStat,
    PoorMonotonicity,
    LowPortfolioIr,
    LowFitness,
    LowTurnoverMargin,
    HighTurnover,
    UnstablePeriods,
    SinglePeriodConcentration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityVerdict {
    pub passed: bool,
    pub coverage_ratio: f64,
    pub positive_period_ratio: f64,
    pub max_single_period_share: f64,
    pub failures: Vec<QualityFailure>,
}

fn at_least(value: Option<f64>, min: f64) -> bool {
    value.is_some_and(|x| x.is_finite() && x >= min)
}

fn signal_checks(
    ic: &IcSummary,
    avg_pool_count: f64,
    universe_avg_size: f64,
    cfg: &QualityGateConfig,
) -> (f64, [bool; 5]) {
    let coverage = avg_pool_count / universe_avg_size;
    let valid =
        valid_nonnegative(coverage) && universe_avg_size.is_finite() && universe_avg_size > 0.0;
    (
        if valid { coverage } else { 0.0 },
        [
            valid && coverage >= cfg.min_coverage_ratio,
            ic.periods >= cfg.min_ic_periods,
            at_least(ic.mean, cfg.min_rank_ic_mean),
            at_least(ic.annualized_ir, cfg.min_rank_ic_ann_ir),
            at_least(ic.t_stat, cfg.min_rank_ic_t_stat),
        ],
    )
}

pub fn passes_signal_gate(
    ic: &IcSummary,
    avg_pool_count: f64,
    universe_avg_size: f64,
    cfg: &QualityGateConfig,
) -> bool {
    signal_checks(ic, avg_pool_count, universe_avg_size, cfg)
        .1
        .into_iter()
        .all(|passed| passed)
}

pub fn evaluate_quality_gate(
    report: &FactorEvalReport,
    universe_avg_size: f64,
    cfg: &QualityGateConfig,
) -> QualityVerdict {
    let p = &report.portfolio;
    let ic = &report.rank_ic;
    let (coverage_ratio, [coverage, periods, mean, ir, t_stat]) =
        signal_checks(ic, p.avg_pool_count, universe_avg_size, cfg);
    let (mut positive, mut total, mut largest) = (0, 0.0, 0.0_f64);
    let years = &report.yearly_breakdown;
    let yearly_valid = !years.is_empty() && years.iter().all(|y| y.excess_pnl.is_finite());
    for pnl in years.iter().map(|y| y.excess_pnl).filter(|&pnl| pnl > 0.0) {
        positive += 1;
        total += pnl;
        largest = largest.max(pnl);
    }
    let positive_period_ratio = if yearly_valid {
        positive as f64 / years.len() as f64
    } else {
        0.0
    };
    let share_valid = yearly_valid && total.is_finite() && total > 0.0;
    let max_single_period_share = if share_valid { largest / total } else { 1.0 };
    let at_most = |v: Option<f64>, max| v.is_some_and(|x| x.is_finite() && x <= max);
    let monotonicity = report.quantiles.as_ref().and_then(|q| q.monotonicity_corr);
    let turnover_ok = cfg
        .max_two_sided_turnover
        .is_none_or(|max| at_most(p.two_sided_turnover, max));
    let mut failures = Vec::new();
    macro_rules! check {
        ($($reason:ident: $passed:expr,)*) => {
            $(if !($passed) {
                failures.push(QualityFailure::$reason);
            })*
        };
    }
    let blocked = report.constraints.limit_up_blocked_ratio;
    check! {
        LowCoverage: coverage,
        InsufficientPeriods: periods,
        HighExecutionFriction: at_most(Some(blocked), cfg.max_limit_up_blocked_ratio),
        WeakRankIc: mean,
        LowRankIcIr: ir,
        LowRankIcTStat: t_stat,
        PoorMonotonicity: at_least(monotonicity, cfg.min_monotonicity_corr),
        LowPortfolioIr: at_least(p.ir, cfg.min_ir),
        LowFitness: at_least(p.fitness, cfg.min_fitness),
        LowTurnoverMargin: at_least(p.margin_bps, cfg.min_margin_bps),
        HighTurnover: turnover_ok,
        UnstablePeriods: yearly_valid && positive_period_ratio >= cfg.min_positive_year_ratio,
        SinglePeriodConcentration: share_valid && max_single_period_share <= cfg.max_single_year_pnl_share,
    }
    QualityVerdict {
        passed: failures.is_empty(),
        coverage_ratio,
        positive_period_ratio,
        max_single_period_share,
        failures,
    }
}

pub fn should_flip_sign(report: &FactorEvalReport, cfg: &QualityGateConfig) -> bool {
    should_flip_mean(report.rank_ic.mean, cfg)
}

pub fn should_flip_mean(mean: Option<f64>, cfg: &QualityGateConfig) -> bool {
    cfg.auto_flip_sign && mean.is_some_and(|m| m.is_finite() && m <= -cfg.min_rank_ic_mean)
}

pub fn negate_factor_toml(raw_toml: &str) -> Result<String, ProtoError> {
    let mut table: toml::Table =
        toml::from_str(raw_toml).map_err(|e| ProtoError::Parse(e.to_string()))?;
    let output = table
        .get_mut("steps")
        .and_then(|steps| steps.get_mut("output"))
        .ok_or_else(|| ProtoError::Parse("missing [steps].output".into()))?;
    let expression = output
        .as_str()
        .ok_or_else(|| ProtoError::Parse("output must be a string".into()))?;
    *output = toml::Value::String(format!("-({expression})"));
    let negated = toml::to_string(&table).map_err(|e| ProtoError::Parse(e.to_string()))?;
    FactorSpec::parse_toml(&negated)?;
    Ok(negated)
}

pub fn should_replace_existing(
    new_report: &FactorEvalReport,
    old_fitness: Option<f64>,
    old_turnover: Option<f64>,
    cfg: &DedupGateConfig,
) -> bool {
    let p = &new_report.portfolio;
    let (gain, ratio) = (cfg.replace_min_fitness_gain, cfg.replace_max_turnover_ratio);
    cfg.allow_replace
        && p.fitness.zip(old_fitness).is_some_and(|(new, old)| {
            new.is_finite() && old.is_finite() && old > 0.0 && new >= old * (1.0 + gain)
        })
        && p.two_sided_turnover
            .zip(old_turnover)
            .is_some_and(|(new, old)| {
                valid_nonnegative(new) && valid_nonnegative(old) && new <= old * ratio
            })
}

fn valid_nonnegative(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}

pub const INGRESS_MIN_COVERAGE_RATIO: f64 = 0.20;
pub const INGRESS_MAX_TIE_RATIO: f64 = 0.85;
pub const INGRESS_MIN_RANK_AUTOCORR_1D: f64 = -0.25;
pub const INGRESS_NEAR_MISS_MIN_IC: f64 = 0.015;
pub const INGRESS_NEAR_MISS_MIN_T_STAT: f64 = 2.0;
pub const INGRESS_CLONE_CORR_CUTOFF: f64 = 0.92;

pub fn passes_panel_health(health: &qsuite_eval::SignalHealthSummary) -> bool {
    health.coverage_ratio.is_finite()
        && health.coverage_ratio >= INGRESS_MIN_COVERAGE_RATIO
        && health.max_tie_ratio.is_finite()
        && health.max_tie_ratio <= INGRESS_MAX_TIE_RATIO
        && health
            .rank_autocorr_1d
            .is_none_or(|r| r.is_finite() && r >= INGRESS_MIN_RANK_AUTOCORR_1D)
}

pub fn should_persist_rejected_quality(
    report: &FactorEvalReport,
    universe_avg_size: f64,
    health: &qsuite_eval::SignalHealthSummary,
    cfg: &QualityGateConfig,
) -> bool {
    if !passes_panel_health(health) {
        return false;
    }
    if passes_signal_gate(
        &report.rank_ic,
        report.portfolio.avg_pool_count,
        universe_avg_size,
        cfg,
    ) {
        return true;
    }
    if cfg.auto_flip_sign {
        health.max_abs_rank_ic >= INGRESS_NEAR_MISS_MIN_IC
            && health.max_abs_rank_ic_t_stat >= INGRESS_NEAR_MISS_MIN_T_STAT
    } else {
        health.max_pos_rank_ic >= INGRESS_NEAR_MISS_MIN_IC
            && health.max_pos_rank_ic_t_stat >= INGRESS_NEAR_MISS_MIN_T_STAT
    }
}

pub fn should_persist_correlated_reserve(
    corr: f64,
    health: &qsuite_eval::SignalHealthSummary,
) -> bool {
    corr.is_finite() && corr < INGRESS_CLONE_CORR_CUTOFF && passes_panel_health(health)
}
macro_rules! section {
    ($name:ident, $section:literal, $($(#[$attr:meta])* $field:ident: $ty:ty = $value:expr $(=> |$input:ident| $valid:expr)?,)+) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name { $( $(#[$attr])* pub $field: $ty,)* }
        impl $name {
            pub fn validate(&self) -> Result<(), ProtoError> {
                $($(
                    let $input = &self.$field;
                    if !($valid) {
                        return Err(ProtoError::Config(concat!($section, ".", stringify!($field)).into()));
                    }
                )?)*
                Ok(())
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Self { $($field: $value,)* }
            }
        }
    };
}

section! { ComplexityGateConfig, "complexity_gate",
    max_ast_nodes: usize = 64 => |v| *v > 0,
    max_ast_depth: usize = 10 => |v| *v > 0,
    max_params: usize = 6,
}

section! { QualityGateConfig, "quality_gate",
    auto_flip_sign: bool = true,
    min_coverage_ratio: f64 = 0.70 => |v| (0.0..=1.0).contains(v),
    min_ic_periods: usize = 200,
    max_limit_up_blocked_ratio: f64 = 0.05 => |v| (0.0..=1.0).contains(v),
    min_rank_ic_mean: f64 = 0.015 => |v| (0.0..=1.0).contains(v),
    min_rank_ic_ann_ir: f64 = 1.00 => |v| v.is_finite(),
    min_rank_ic_t_stat: f64 = 2.00 => |v| v.is_finite(),
    min_monotonicity_corr: f64 = 0.70 => |v| (-1.0..=1.0).contains(v),
    min_ir: f64 = 0.80 => |v| v.is_finite(),
    min_fitness: f64 = 0.25 => |v| v.is_finite(),
    min_margin_bps: f64 = 2.0 => |v| v.is_finite(),
    max_two_sided_turnover: Option<f64> = Some(1.20) => |v| v.is_none_or(nonnegative),
    min_positive_year_ratio: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
    max_single_year_pnl_share: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
}

section! { DedupGateConfig, "dedup_gate",
    max_abs_rank_corr: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
    coarse_margin: f64 = 0.10 => |v| (0.0..=1.0).contains(v),
    sample_days: usize = 60 => |v| *v > 0,
    low_coverage_fallback: f64 = 0.50 => |v| (0.0..=1.0).contains(v),
    allow_replace: bool = false,
    replace_min_fitness_gain: f64 = 0.20 => |v| nonnegative(*v),
    replace_max_turnover_ratio: f64 = 1.10 => |v| nonnegative(*v),
}

fn nonnegative(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}
