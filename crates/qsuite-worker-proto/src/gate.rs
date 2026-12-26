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
    LowRankAutocorr,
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

fn at_most(value: Option<f64>, max: f64) -> bool {
    value.is_some_and(|x| x.is_finite() && x <= max)
}

fn yearly_period_stats(report: &FactorEvalReport) -> (bool, bool, f64, f64) {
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
    (
        yearly_valid,
        share_valid,
        positive_period_ratio,
        max_single_period_share,
    )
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
    let (yearly_valid, share_valid, positive_period_ratio, max_single_period_share) =
        yearly_period_stats(report);
    let monotonicity = report.quantiles.as_ref().and_then(|q| q.monotonicity);
    let turnover_ok = cfg
        .max_two_sided_turnover
        .is_none_or(|max| at_most(p.two_sided_turnover, max));
    let rank_autocorr_1d = report.research.as_ref().and_then(|r| r.rank_autocorr_1d);
    let autocorr_ok = cfg
        .min_rank_autocorr_1d
        .is_none_or(|min| at_least(rank_autocorr_1d, min));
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
        LowRankAutocorr: autocorr_ok,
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

/// Evaluates only the mining arena's configured cross-sectional admission gates
/// (`min_margin_bps`, `max_two_sided_turnover`, `min_rank_autocorr_1d`).
/// Used by single-run GRU `train` inside a gated arena so it can never bypass arena gates
/// without spuriously applying multi-trial `mine` defaults on ungated arenas.
pub fn evaluate_arena_admission_gate(
    report: &FactorEvalReport,
    universe_avg_size: f64,
    gate: &ArenaAdmissionGate,
) -> QualityVerdict {
    let p = &report.portfolio;
    let coverage = p.avg_pool_count / universe_avg_size;
    let coverage_ratio = if valid_nonnegative(coverage)
        && universe_avg_size.is_finite()
        && universe_avg_size > 0.0
    {
        coverage
    } else {
        0.0
    };
    let (_, _, positive_period_ratio, max_single_period_share) = yearly_period_stats(report);
    let rank_autocorr_1d = report.research.as_ref().and_then(|r| r.rank_autocorr_1d);
    let mut failures = Vec::new();
    if let Some(min_margin) = gate.min_margin_bps
        && !at_least(p.margin_bps, min_margin)
    {
        failures.push(QualityFailure::LowTurnoverMargin);
    }
    if let Some(max_turnover) = gate.max_two_sided_turnover
        && !at_most(p.two_sided_turnover, max_turnover)
    {
        failures.push(QualityFailure::HighTurnover);
    }
    if let Some(min_autocorr) = gate.min_rank_autocorr_1d
        && !at_least(rank_autocorr_1d, min_autocorr)
    {
        failures.push(QualityFailure::LowRankAutocorr);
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

/// Gate 1 failure codes for crypto / CTA time-series factor evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeSeriesQualityFailure {
    Bankrupted,
    LowValidCoverage,
    LowActiveExposure,
    LowNetSharpe,
    LowProfitFactor,
    LowNetBpsPerTurnover,
    UnstableSubperiods,
    ExcessiveDrawdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeSeriesQualityVerdict {
    pub passed: bool,
    pub failures: Vec<TimeSeriesQualityFailure>,
}

pub fn evaluate_time_series_quality_gate(
    report: &qsuite_eval::TimeSeriesEvalReport,
    cfg: &TimeSeriesQualityGateConfig,
) -> TimeSeriesQualityVerdict {
    let m = &report.metrics;
    let mut failures = Vec::new();
    if m.bankrupted {
        failures.push(TimeSeriesQualityFailure::Bankrupted);
    }
    if !m.valid_coverage_ratio.is_finite() || m.valid_coverage_ratio < cfg.min_valid_coverage_ratio
    {
        failures.push(TimeSeriesQualityFailure::LowValidCoverage);
    }
    if !m.active_exposure_ratio.is_finite()
        || m.active_exposure_ratio < cfg.min_active_exposure_ratio
    {
        failures.push(TimeSeriesQualityFailure::LowActiveExposure);
    }
    if !at_least(m.net_sharpe, cfg.min_net_sharpe) {
        failures.push(TimeSeriesQualityFailure::LowNetSharpe);
    }
    if !at_least(m.profit_factor, cfg.min_profit_factor) {
        failures.push(TimeSeriesQualityFailure::LowProfitFactor);
    }
    if !at_least(m.net_bps_per_turnover, cfg.min_net_bps_per_turnover) {
        failures.push(TimeSeriesQualityFailure::LowNetBpsPerTurnover);
    }
    if !m.positive_subperiod_ratio.is_finite()
        || m.positive_subperiod_ratio < cfg.min_positive_subperiod_ratio
    {
        failures.push(TimeSeriesQualityFailure::UnstableSubperiods);
    }
    if let Some(max_dd) = cfg.max_drawdown
        && (!m.max_drawdown.is_finite() || m.max_drawdown > max_dd)
    {
        failures.push(TimeSeriesQualityFailure::ExcessiveDrawdown);
    }
    TimeSeriesQualityVerdict {
        passed: failures.is_empty(),
        failures,
    }
}

pub fn should_flip_time_series_sign(
    report: &qsuite_eval::TimeSeriesEvalReport,
    cfg: &TimeSeriesQualityGateConfig,
) -> bool {
    cfg.auto_flip_sign
        && report
            .metrics
            .net_sharpe
            .is_some_and(|s| s.is_finite() && s <= -cfg.min_net_sharpe)
}

pub fn passes_time_series_dedup(
    abs_pos_corr: f64,
    pnl_corr: f64,
    cfg: &TimeSeriesDedupGateConfig,
) -> bool {
    abs_pos_corr.is_finite() && pnl_corr.is_finite() && abs_pos_corr.max(pnl_corr) <= cfg.max_corr
}

pub use qsuite_factor_types::gate::*;

#[cfg(test)]
mod ts_gate_tests {
    use super::*;
    use qsuite_eval::{TimeSeriesEvalMetrics, TimeSeriesEvalReport, TimeSeriesPositionMode};

    fn sample_report(net_sharpe: Option<f64>) -> TimeSeriesEvalReport {
        TimeSeriesEvalReport {
            expr_hash: "h".into(),
            eval_config_hash: "c".into(),
            interval: "1h".into(),
            instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
            position_mode: TimeSeriesPositionMode::LongShort,
            fee_bps: 5.0,
            start_time_ms: 0,
            end_time_ms: 3_600_000,
            data_cutoff_time_ms: 3_600_000,
            metrics: TimeSeriesEvalMetrics {
                bars: 1000,
                days: 41.6,
                total_net_return: 0.25,
                total_gross_return: 0.30,
                total_funding_drag: 0.01,
                total_fee_drag: 0.04,
                ann_net_return: 0.80,
                net_sharpe,
                gross_sharpe: Some(1.6),
                net_sortino: Some(1.8),
                net_calmar: Some(4.0),
                max_drawdown: 0.15,
                max_dd_duration_days: 5.0,
                profit_factor: Some(1.35),
                net_bps_per_turnover: Some(4.0),
                daily_turnover: 0.5,
                long_net_sharpe: Some(0.9),
                long_net_return: 0.15,
                short_net_sharpe: Some(0.6),
                short_net_return: 0.10,
                benchmark_net_return: 0.10,
                excess_vs_hodl: 0.15,
                positive_subperiod_ratio: 0.75,
                worst_subperiod_sharpe: Some(0.1),
                active_exposure_ratio: 0.5,
                valid_coverage_ratio: 1.0,
                first_valid_time_ms: Some(0),
                signal_half_life_bars: Some(12.0),
                bankrupted: false,
                bankruptcy_time_ms: None,
            },
            subperiods: vec![],
            daily_curve: vec![],
        }
    }

    #[test]
    fn ts_quality_flip_and_dedup_gates() {
        let cfg = TimeSeriesQualityGateConfig::default();
        assert!(evaluate_time_series_quality_gate(&sample_report(Some(1.4)), &cfg).passed);

        let mut bad = sample_report(Some(-1.2));
        bad.metrics.profit_factor = Some(0.9);
        bad.metrics.net_bps_per_turnover = Some(0.5);
        bad.metrics.positive_subperiod_ratio = 0.25;
        bad.metrics.active_exposure_ratio = 0.05;
        bad.metrics.valid_coverage_ratio = 0.10;
        bad.metrics.bankrupted = true;
        let v = evaluate_time_series_quality_gate(&bad, &cfg);
        assert!(!v.passed);
        assert!(v.failures.contains(&TimeSeriesQualityFailure::Bankrupted));
        assert!(v.failures.contains(&TimeSeriesQualityFailure::LowNetSharpe));
        assert!(
            v.failures
                .contains(&TimeSeriesQualityFailure::LowProfitFactor)
        );
        assert!(should_flip_time_series_sign(&bad, &cfg));

        let dcfg = TimeSeriesDedupGateConfig::default();
        assert!(passes_time_series_dedup(0.4, 0.75, &dcfg));
        assert!(!passes_time_series_dedup(0.8, 0.2, &dcfg));
        assert!(!passes_time_series_dedup(0.1, 0.76, &dcfg));
    }
}
