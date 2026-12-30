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
    UnstableMonths,
    SingleMonthConcentration,
    StyleExposure,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityVerdict {
    pub passed: bool,
    pub coverage_ratio: f64,
    pub positive_period_ratio: f64,
    pub max_single_period_share: f64,
    #[serde(default)]
    pub positive_month_ratio: Option<f64>,
    #[serde(default)]
    pub max_single_month_pnl_share: Option<f64>,
    pub failures: Vec<QualityFailure>,
}

fn at_least(value: Option<f64>, min: f64) -> bool {
    value.is_some_and(|x| x.is_finite() && x >= min)
}

fn at_most(value: Option<f64>, max: f64) -> bool {
    value.is_some_and(|x| x.is_finite() && x <= max)
}

fn period_stats(pnls: impl ExactSizeIterator<Item = f64>) -> (Option<f64>, Option<f64>) {
    let count = pnls.len();
    let (mut positive, mut total, mut largest) = (0_usize, 0.0, 0.0_f64);
    for pnl in pnls {
        if !pnl.is_finite() {
            return (None, None);
        }
        if pnl > 0.0 {
            positive += 1;
            total += pnl;
            largest = largest.max(pnl);
        }
    }
    if count == 0 {
        return (None, None);
    }
    let share = if total.is_finite() && total > 0.0 {
        Some(largest / total)
    } else {
        None
    };
    (Some(positive as f64 / count as f64), share)
}

struct StabilityLimits {
    min_positive_year_ratio: Option<f64>,
    max_single_year_pnl_share: Option<f64>,
    min_positive_month_ratio: Option<f64>,
    max_single_month_pnl_share: Option<f64>,
}

fn finish_verdict(
    report: &FactorEvalReport,
    coverage_ratio: f64,
    mut failures: Vec<QualityFailure>,
    limits: StabilityLimits,
) -> QualityVerdict {
    let (year_ratio, year_share) =
        period_stats(report.yearly_breakdown.iter().map(|y| y.excess_pnl));
    // Older reports can still be evaluated when the original daily series is available.
    let from_daily;
    let months = if report.monthly_breakdown.is_empty() {
        from_daily = qsuite_eval::monthly_breakdown(&report.daily);
        &from_daily
    } else {
        &report.monthly_breakdown
    };
    let (month_ratio, month_share) = period_stats(months.iter().map(|m| m.excess_pnl));
    if limits
        .min_positive_year_ratio
        .is_some_and(|min| !at_least(year_ratio, min))
    {
        failures.push(QualityFailure::UnstablePeriods);
    }
    if limits
        .max_single_year_pnl_share
        .is_some_and(|max| !at_most(year_share, max))
    {
        failures.push(QualityFailure::SinglePeriodConcentration);
    }
    // Monthly gates require positive excess P&L even at a zero win-rate floor.
    if limits
        .min_positive_month_ratio
        .is_some_and(|min| month_share.is_none() || !at_least(month_ratio, min))
    {
        failures.push(QualityFailure::UnstableMonths);
    }
    if limits
        .max_single_month_pnl_share
        .is_some_and(|max| !at_most(month_share, max))
    {
        failures.push(QualityFailure::SingleMonthConcentration);
    }
    QualityVerdict {
        passed: failures.is_empty(),
        coverage_ratio,
        positive_period_ratio: year_ratio.unwrap_or(0.0),
        max_single_period_share: year_share.unwrap_or(1.0),
        positive_month_ratio: month_ratio,
        max_single_month_pnl_share: month_share,
        failures,
    }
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
            cfg.min_ic_periods.is_none_or(|min| ic.periods >= min),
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
    // Scoped GRU search measures completeness within the requested prediction domain.
    let (pool_count, universe_count) = match &report.scope_coverage {
        Some(coverage) => (coverage.prediction_ratio.unwrap_or(f64::NAN), 1.0),
        None => (p.avg_pool_count, universe_avg_size),
    };
    let (coverage_ratio, [coverage, periods, mean, ir, t_stat]) =
        signal_checks(ic, pool_count, universe_count, cfg);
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
    }
    finish_verdict(
        report,
        coverage_ratio,
        failures,
        StabilityLimits {
            min_positive_year_ratio: cfg.min_positive_year_ratio,
            max_single_year_pnl_share: cfg.max_single_year_pnl_share,
            min_positive_month_ratio: cfg.min_positive_month_ratio,
            max_single_month_pnl_share: cfg.max_single_month_pnl_share,
        },
    )
}

/// Evaluates only the mining arena's configured cross-sectional admission gates
/// including its optional style constraints.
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
    let rank_autocorr_1d = report.research.as_ref().and_then(|r| r.rank_autocorr_1d);
    let mut failures = Vec::new();
    if gate
        .min_ic_periods
        .flatten()
        .is_some_and(|min| report.rank_ic.periods < min)
    {
        failures.push(QualityFailure::InsufficientPeriods);
    }
    if let Some(min_ic) = gate.min_rank_ic
        && !at_least(report.rank_ic.mean, min_ic)
    {
        failures.push(QualityFailure::WeakRankIc);
    }
    if let Some(min_ir) = gate.min_rank_ic_ann_ir
        && !at_least(report.rank_ic.annualized_ir, min_ir)
    {
        failures.push(QualityFailure::LowRankIcIr);
    }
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
    if !gate.style_gate().evaluate(report).is_empty() {
        failures.push(QualityFailure::StyleExposure);
    }
    finish_verdict(
        report,
        coverage_ratio,
        failures,
        StabilityLimits {
            min_positive_year_ratio: gate.min_positive_year_ratio.flatten(),
            max_single_year_pnl_share: gate.max_single_year_pnl_share.flatten(),
            min_positive_month_ratio: gate.min_positive_month_ratio.flatten(),
            max_single_month_pnl_share: gate.max_single_month_pnl_share.flatten(),
        },
    )
}

/// Keep a task's stricter style or period limits out of the shared rejection
/// cache. An unconfigured arena retains its legacy period rejection policy.
pub fn is_task_only_rejection(
    style_failures: &[StyleFailure],
    verdict: &QualityVerdict,
    report: &FactorEvalReport,
    universe_avg: f64,
    arena: Option<&ArenaAdmissionGate>,
) -> bool {
    use QualityFailure::*;
    let defaults = QualityGateConfig::defaults_for_horizon(report.config.ic_horizon);
    let restricted = !style_failures.is_empty()
        || verdict.failures.iter().any(|failure| match failure {
            UnstableMonths | SingleMonthConcentration => true,
            InsufficientPeriods => {
                arena.is_some_and(|g| g.min_ic_periods.is_some())
                    || defaults
                        .min_ic_periods
                        .is_none_or(|n| report.rank_ic.periods >= n)
            }
            UnstablePeriods => {
                arena.is_some_and(|g| g.min_positive_year_ratio.is_some())
                    || defaults
                        .min_positive_year_ratio
                        .is_none_or(|n| verdict.positive_period_ratio >= n)
            }
            SinglePeriodConcentration => {
                arena.is_some_and(|g| g.max_single_year_pnl_share.is_some())
                    || defaults
                        .max_single_year_pnl_share
                        .is_none_or(|n| verdict.max_single_period_share <= n)
            }
            _ => false,
        });
    restricted
        && arena.is_none_or(|gate| evaluate_arena_admission_gate(report, universe_avg, gate).passed)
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
    HighTurnover,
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
    if let Some(max_to) = cfg.max_daily_turnover
        && (!m.daily_turnover.is_finite() || m.daily_turnover > max_to)
    {
        failures.push(TimeSeriesQualityFailure::HighTurnover);
    }
    TimeSeriesQualityVerdict {
        passed: failures.is_empty(),
        failures,
    }
}

fn is_valid_non_zero_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit()) && s.bytes().any(|c| c != b'0')
}

pub fn validate_time_series_eval_contract(
    instruments: &[String],
    eval_config: &qsuite_eval::TimeSeriesEvalConfig,
    report: &qsuite_eval::TimeSeriesEvalReport,
) -> Result<(), ProtoError> {
    if report.instruments != instruments {
        return Err(ProtoError::Invalid(
            "time-series eval response instruments mismatch",
        ));
    }
    if report.interval != eval_config.interval.as_str() {
        return Err(ProtoError::Invalid(
            "time-series eval response interval mismatch",
        ));
    }
    if report.position_mode != eval_config.position_mode {
        return Err(ProtoError::Invalid(
            "time-series eval response position_mode mismatch",
        ));
    }
    if let Some(ep) = report.exec_price
        && ep != eval_config.exec_price
    {
        return Err(ProtoError::Invalid(
            "time-series eval response exec_price mismatch",
        ));
    }
    if !report.fee_bps.is_finite() || report.fee_bps.to_bits() != eval_config.fee_bps.to_bits() {
        return Err(ProtoError::Invalid(
            "time-series eval response fee_bps mismatch",
        ));
    }
    if report.start_time_ms > report.end_time_ms
        || report.start_time_ms < eval_config.start_time_ms
        || eval_config
            .end_time_ms
            .is_some_and(|end| report.end_time_ms > end)
    {
        return Err(ProtoError::Invalid(
            "time-series eval response time window mismatch",
        ));
    }
    if !is_valid_non_zero_sha256_hex(&report.eval_config_hash) {
        return Err(ProtoError::Invalid(
            "time-series eval response eval_config_hash invalid",
        ));
    }
    let expected_hash = qsuite_eval::time_series_eval_config_hash(
        &report.expr_hash,
        instruments,
        eval_config,
        report.data_cutoff_time_ms,
    )
    .map_err(|_| ProtoError::Invalid("time-series eval request hash computation failed"))?;
    if report.eval_config_hash != expected_hash {
        return Err(ProtoError::Invalid(
            "time-series eval response eval_config_hash mismatch",
        ));
    }
    Ok(())
}

pub fn validate_crypto_eval_report(
    req: &crate::EvalCryptoFactorRequest,
    report: &qsuite_eval::TimeSeriesEvalReport,
) -> Result<(), ProtoError> {
    let spec = FactorSpec::parse_toml(&req.spec_toml)
        .map_err(|_| ProtoError::Invalid("crypto eval request spec_toml invalid"))?;
    let overrides: Vec<(String, String)> = req
        .params
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let effective = spec
        .with_param_overrides(&overrides)
        .map_err(|_| ProtoError::Invalid("crypto eval request params invalid"))?;
    let checked =
        qsuite_factor::check_factor_for_market(&effective, qsuite_core::MarketDomain::Crypto)
            .map_err(|_| ProtoError::Invalid("crypto eval request factor check failed"))?;
    if report.expr_hash != checked.expr_hash {
        return Err(ProtoError::Invalid(
            "crypto eval response expr_hash mismatch",
        ));
    }
    let mut effective_cfg = req.eval_config.clone();
    effective_cfg.param_overrides = overrides;
    validate_time_series_eval_contract(&req.instruments, &effective_cfg, report)?;
    Ok(())
}

pub fn validate_cross_sectional_eval_report(
    expected_expr_hash: &str,
    expected: &qsuite_eval::EvalConfig,
    expected_params: &std::collections::BTreeMap<String, serde_json::Value>,
    manifest_id: &str,
    report: &FactorEvalReport,
) -> Result<(), ProtoError> {
    if report.expr_hash != expected_expr_hash {
        return Err(ProtoError::Invalid(
            "cross-sectional eval response expr_hash mismatch",
        ));
    }
    if manifest_id.trim().is_empty() {
        return Err(ProtoError::Invalid(
            "cross-sectional eval response missing trusted manifest_id",
        ));
    }
    if !is_valid_non_zero_sha256_hex(&report.eval_config_hash) {
        return Err(ProtoError::Invalid(
            "cross-sectional eval response eval_config_hash invalid",
        ));
    }
    let expected_neutralize = expected
        .neutralize
        .unwrap_or_else(|| qsuite_eval::NeutralizeMode::default_for(&expected.universe));
    let expected_universe = expected.sample_universe();
    let expected_benchmark = expected.resolved_benchmark().to_string();
    let expected_fee_bps = qsuite_eval::normalize_fee_bps(expected.fee_bps);
    if !report.config.fee_bps.is_finite()
        || report.config.universe != expected_universe
        || report.config.benchmark != expected_benchmark
        || report.config.min_list_days != expected.min_list_days
        || report.config.neutralize != expected_neutralize
        || report.config.exec_price != expected.exec_price
        || qsuite_eval::normalize_fee_bps(report.config.fee_bps).to_bits()
            != expected_fee_bps.to_bits()
        || report.config.truncation.to_bits() != expected.truncation.to_bits()
        || report.config.decay != expected.decay
        || report.config.booksize.to_bits() != expected.booksize.to_bits()
        || report.config.ic_horizon != expected.ic_horizon
        || report.config.quantiles != expected.quantiles
    {
        return Err(ProtoError::Invalid(
            "cross-sectional eval response contract mismatch",
        ));
    }
    if report.config.start_date > report.config.end_date
        || report.config.start_date < expected.start
        || expected.end.is_some_and(|end| report.config.end_date > end)
        || report.config.end_date > report.config.data_latest_date
    {
        return Err(ProtoError::Invalid(
            "cross-sectional eval response date window mismatch",
        ));
    }
    let reported_params: std::collections::BTreeMap<String, serde_json::Value> =
        serde_json::from_str(&report.param_overrides_json).map_err(|_| {
            ProtoError::Invalid("cross-sectional eval response param_overrides_json invalid")
        })?;
    let expected_params_json = serde_json::to_string(expected_params).map_err(|_| {
        ProtoError::Invalid("cross-sectional eval expected param_overrides serialization failed")
    })?;
    if reported_params != *expected_params || report.param_overrides_json != expected_params_json {
        return Err(ProtoError::Invalid(
            "cross-sectional eval response param_overrides_json mismatch",
        ));
    }
    let expected_summary = qsuite_eval::EvalSummaryConfig {
        start_date: report.config.start_date,
        end_date: report.config.end_date,
        data_latest_date: report.config.data_latest_date,
        trading_days: report.config.trading_days,
        warmup_days: report.config.warmup_days,
        universe: expected_universe,
        benchmark: expected_benchmark,
        min_list_days: expected.min_list_days,
        neutralize: expected_neutralize,
        exec_price: expected.exec_price,
        fee_bps: expected_fee_bps,
        truncation: expected.truncation,
        decay: expected.decay,
        booksize: expected.booksize,
        ic_horizon: expected.ic_horizon,
        quantiles: expected.quantiles,
    };
    let expected_hash = qsuite_eval::cross_sectional_eval_config_hash(
        &expected_summary,
        expected_params,
        manifest_id,
        Some((expected.custom_head, expected.periods_per_year)),
    )
    .map_err(|_| ProtoError::Invalid("cross-sectional eval hash computation failed"))?;
    if report.eval_config_hash != expected_hash {
        return Err(ProtoError::Invalid(
            "cross-sectional eval response eval_config_hash mismatch",
        ));
    }
    Ok(())
}

pub fn validate_candidate_eval_report(
    expr_toml: &str,
    expected: &qsuite_eval::EvalConfig,
    manifest_id: &str,
    report: &FactorEvalReport,
) -> Result<(), ProtoError> {
    let spec = FactorSpec::parse_toml(expr_toml)
        .map_err(|_| ProtoError::Invalid("candidate eval expr_toml invalid"))?;
    let effective = spec
        .with_param_overrides(&expected.param_overrides)
        .map_err(|_| ProtoError::Invalid("candidate eval param_overrides invalid"))?;
    let checked =
        qsuite_factor::check_factor_for_market(&effective, qsuite_core::MarketDomain::CnA)
            .map_err(|_| ProtoError::Invalid("candidate eval factor check failed"))?;
    let expected_params =
        qsuite_eval::canonical_param_overrides(&effective, &expected.param_overrides);
    validate_cross_sectional_eval_report(
        &checked.expr_hash,
        expected,
        &expected_params,
        manifest_id,
        report,
    )
}

pub fn validate_single_factor_eval_report(
    req: &crate::EvalSingleFactorRequest,
    manifest_id: &str,
    report: &FactorEvalReport,
) -> Result<(), ProtoError> {
    let spec = FactorSpec::parse_toml(&req.spec_toml)
        .map_err(|_| ProtoError::Invalid("single factor eval request spec_toml invalid"))?;
    let overrides: Vec<(String, String)> = req
        .params
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let effective = spec
        .with_param_overrides(&overrides)
        .map_err(|_| ProtoError::Invalid("single factor eval request params invalid"))?;
    let checked =
        qsuite_factor::check_factor_for_market(&effective, qsuite_core::MarketDomain::CnA)
            .map_err(|_| ProtoError::Invalid("single factor eval request factor check failed"))?;
    let expected_params = qsuite_eval::canonical_param_overrides(&effective, &overrides);
    validate_cross_sectional_eval_report(
        &checked.expr_hash,
        &req.eval_config,
        &expected_params,
        manifest_id,
        report,
    )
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

/// Verifies that a worker-returned cross-sectional evaluation report matches the
/// requested `fee_bps` contract (normalizing `-0.0` to `0.0`).
pub fn verify_eval_report_fee_bps(
    report: &FactorEvalReport,
    expected_fee_bps: f64,
) -> Result<(), ProtoError> {
    let expected = qsuite_eval::validate_fee_bps(expected_fee_bps)
        .map_err(|e| ProtoError::Config(e.to_string()))?;
    let actual = qsuite_eval::validate_fee_bps(report.config.fee_bps)
        .map_err(|e| ProtoError::Config(e.to_string()))?;
    if actual.to_bits() != expected.to_bits() {
        return Err(ProtoError::Config(format!(
            "evaluation report fee_bps mismatch: expected {expected}, got {actual}"
        )));
    }
    Ok(())
}

pub use qsuite_factor_types::gate::*;

#[cfg(test)]
mod period_tests;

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
            exec_price: Some(qsuite_eval::ExecPriceMode::Open),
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

        let mut capped = cfg.clone();
        capped.max_daily_turnover = Some(0.30);
        let to_verdict = evaluate_time_series_quality_gate(&sample_report(Some(1.4)), &capped);
        assert!(!to_verdict.passed);
        assert!(
            to_verdict
                .failures
                .contains(&TimeSeriesQualityFailure::HighTurnover)
        );
    }

    #[test]
    fn crypto_and_cross_sectional_eval_contract_validators_enforce_all_fields() {
        let expr = "[steps]\noutput = 'to_raw_number(volume)'";
        let checked_crypto =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, expr).unwrap();
        let ts_cfg = qsuite_eval::TimeSeriesEvalConfig {
            interval: qsuite_core::BarInterval::H1,
            start_time_ms: 0,
            end_time_ms: Some(3_600_000),
            fee_bps: 5.0,
            ..qsuite_eval::TimeSeriesEvalConfig::new(qsuite_core::BarInterval::H1, 0)
        };
        let req = crate::EvalCryptoFactorRequest {
            spec_toml: expr.into(),
            params: Default::default(),
            instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
            eval_config: ts_cfg.clone(),
            include_series: false,
        };
        let mut rep = sample_report(Some(1.5));
        rep.expr_hash = checked_crypto.expr_hash.clone();
        rep.eval_config_hash = qsuite_eval::time_series_eval_config_hash(
            &rep.expr_hash,
            &req.instruments,
            &ts_cfg,
            rep.data_cutoff_time_ms,
        )
        .unwrap();
        validate_crypto_eval_report(&req, &rep).unwrap();

        // Reject all-zero eval_config_hash.
        let mut zero_hash = rep.clone();
        zero_hash.eval_config_hash = "0".repeat(64);
        assert!(validate_crypto_eval_report(&req, &zero_hash).is_err());

        // Reject VWAP request matched with Open report (exec_price + eval_config_hash mismatch).
        let mut vwap_req = req.clone();
        vwap_req.eval_config.exec_price = qsuite_eval::ExecPriceMode::Vwap;
        assert!(validate_crypto_eval_report(&vwap_req, &rep).is_err());
        let mut open_no_field = rep.clone();
        open_no_field.exec_price = None;
        assert!(
            validate_crypto_eval_report(&vwap_req, &open_no_field).is_err(),
            "even when exec_price is None, eval_config_hash must reject VWAP vs Open"
        );

        let mut bad_hash = rep.clone();
        bad_hash.expr_hash = "wrong".into();
        assert!(validate_crypto_eval_report(&req, &bad_hash).is_err());

        let mut bad_inst = rep.clone();
        bad_inst.instruments = vec!["ETHUSDT-PERP.BINANCE".into()];
        assert!(validate_crypto_eval_report(&req, &bad_inst).is_err());

        let mut bad_interval = rep.clone();
        bad_interval.interval = "4h".into();
        assert!(validate_crypto_eval_report(&req, &bad_interval).is_err());

        let mut bad_fee = rep.clone();
        bad_fee.fee_bps = 10.0;
        assert!(validate_crypto_eval_report(&req, &bad_fee).is_err());

        let mut bad_time = rep.clone();
        bad_time.end_time_ms = 3_600_001;
        assert!(validate_crypto_eval_report(&req, &bad_time).is_err());

        // Cross-sectional single factor & candidate contract checks.
        let cs_expr = "[steps]\noutput = 'close'";
        let checked_cs =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, cs_expr).unwrap();
        let mut cs_cfg = qsuite_eval::EvalConfig::new("2024-01-01".parse().unwrap());
        cs_cfg.end = Some("2024-12-31".parse().unwrap());
        let cs_req = crate::EvalSingleFactorRequest {
            spec_toml: cs_expr.into(),
            params: Default::default(),
            eval_config: cs_cfg.clone(),
            include_series: false,
        };
        let mut cs_rep: FactorEvalReport = serde_json::from_value(serde_json::json!({
            "expr_hash": checked_cs.expr_hash,
            "eval_config_hash": "0".repeat(64),
            "param_overrides_json": "{}",
            "config": {
                "start_date": "2024-01-02",
                "end_date": "2024-12-30",
                "data_latest_date": "2024-12-30",
                "trading_days": 240,
                "warmup_days": 0,
                "universe": cs_cfg.universe.to_string(),
                "benchmark": cs_cfg.resolved_benchmark().to_string(),
                "min_list_days": cs_cfg.min_list_days,
                "neutralize": "sector",
                "exec_price": "open",
                "truncation": 0.08,
                "decay": 0,
                "booksize": 10000000.0,
                "ic_horizon": 1,
                "quantiles": true
            },
            "ic": {"periods": 0, "mean": null, "std": null, "ir": null, "ann_ir": null, "t_stat": null, "win_rate": null},
            "rank_ic": {"periods": 0, "mean": null, "std": null, "ir": null, "ann_ir": null, "t_stat": null, "win_rate": null},
            "portfolio": {
                "total_excess_return": 0.0, "ann_excess_return": 0.0, "ann_raw_return": 0.0,
                "ann_excess_vol": 0.0, "ir": 0.0, "max_drawdown": 0.0, "max_dd_days": 0,
                "calmar": 0.0, "win_days_ratio": 0.0, "fitness": 0.0,
                "avg_long_count": 0.0, "avg_pool_count": 0.0,
                "one_sided_turnover": 0.0, "two_sided_turnover": 0.0, "margin_bps": 0.0,
                "excess_pnl": 0.0, "rank_autocorr_1d": null
            },
            "constraints": {
                "limit_up_blocked_count": 0,
                "limit_down_blocked_count": 0,
                "suspended_blocked_count": 0,
                "blocked_buy_amt": 0.0,
                "intended_buy_amt": 0.0,
                "limit_up_blocked_ratio": 0.0
            },
            "yearly_breakdown": [],
            "quantiles": null,
            "daily": [],
            "ic_series": []
        }))
        .unwrap();
        // All-zero eval_config_hash must be rejected on both paths.
        assert!(validate_single_factor_eval_report(&cs_req, "m1", &cs_rep).is_err());
        assert!(validate_candidate_eval_report(cs_expr, &cs_cfg, "m1", &cs_rep).is_err());

        // Valid-looking 64x 'f' hash must be rejected on both paths.
        cs_rep.eval_config_hash = "f".repeat(64);
        assert!(validate_single_factor_eval_report(&cs_req, "m1", &cs_rep).is_err());
        assert!(validate_candidate_eval_report(cs_expr, &cs_cfg, "m1", &cs_rep).is_err());

        cs_rep.eval_config_hash = qsuite_eval::cross_sectional_eval_config_hash(
            &cs_rep.config,
            &std::collections::BTreeMap::new(),
            "m1",
            None,
        )
        .unwrap();
        validate_single_factor_eval_report(&cs_req, "m1", &cs_rep).unwrap();
        validate_candidate_eval_report(cs_expr, &cs_cfg, "m1", &cs_rep).unwrap();
        assert!(validate_single_factor_eval_report(&cs_req, "", &cs_rep).is_err());
        assert!(validate_candidate_eval_report(cs_expr, &cs_cfg, "  ", &cs_rep).is_err());
        assert!(validate_single_factor_eval_report(&cs_req, "wrong-manifest", &cs_rep).is_err());

        // Self-reported param_overrides_json (e.g. {"win":2}) must be rejected even if the worker
        // re-hashed its own fabricated params!
        let mut forged_params_rep = cs_rep.clone();
        let forged_params =
            std::collections::BTreeMap::from([("win".to_owned(), serde_json::Value::from(2_i64))]);
        forged_params_rep.param_overrides_json = serde_json::to_string(&forged_params).unwrap();
        forged_params_rep.eval_config_hash = qsuite_eval::cross_sectional_eval_config_hash(
            &forged_params_rep.config,
            &forged_params,
            "m1",
            None,
        )
        .unwrap();
        assert!(validate_single_factor_eval_report(&cs_req, "m1", &forged_params_rep).is_err());
        assert!(
            validate_candidate_eval_report(cs_expr, &cs_cfg, "m1", &forged_params_rep).is_err()
        );

        // Legitimate request-specified param override must succeed when matched and fail when dropped.
        let param_expr = "[params]\nwin = 5\n[steps]\noutput = 'ts_mean(close, win)'";
        let mut param_req = cs_req.clone();
        param_req.spec_toml = param_expr.into();
        param_req.params.insert("win".into(), "2".into());
        let param_spec = FactorSpec::parse_toml(param_expr)
            .unwrap()
            .with_param_overrides(&[("win".into(), "2".into())])
            .unwrap();
        let param_checked =
            qsuite_factor::check_factor_for_market(&param_spec, qsuite_core::MarketDomain::CnA)
                .unwrap();
        let mut param_rep = forged_params_rep.clone();
        param_rep.expr_hash = param_checked.expr_hash;
        validate_single_factor_eval_report(&param_req, "m1", &param_rep).unwrap();
        let mut dropped_param_rep = param_rep.clone();
        dropped_param_rep.param_overrides_json = "{}".into();
        dropped_param_rep.eval_config_hash = qsuite_eval::cross_sectional_eval_config_hash(
            &dropped_param_rep.config,
            &std::collections::BTreeMap::new(),
            "m1",
            None,
        )
        .unwrap();
        assert!(validate_single_factor_eval_report(&param_req, "m1", &dropped_param_rep).is_err());

        cs_rep.config.universe = "000905.SH".into();
        assert!(validate_single_factor_eval_report(&cs_req, "m1", &cs_rep).is_err());
        cs_rep.config.universe = cs_cfg.universe.to_string();

        cs_rep.config.end_date = "2025-01-02".parse().unwrap();
        assert!(validate_candidate_eval_report(cs_expr, &cs_cfg, "m1", &cs_rep).is_err());
        cs_rep.config.end_date = "2024-12-30".parse().unwrap();

        cs_rep.expr_hash = "wrong".into();
        assert!(validate_candidate_eval_report(cs_expr, &cs_cfg, "m1", &cs_rep).is_err());
    }

    pub(super) fn sample_cross_sectional_report() -> FactorEvalReport {
        let day = "2024-01-02".parse().unwrap();
        let ic = IcSummary {
            periods: 0,
            mean: None,
            std: None,
            ir: None,
            annualized_ir: None,
            t_stat: None,
            win_rate: None,
        };
        FactorEvalReport {
            scope_coverage: None,
            research: None,
            expr_hash: "h".into(),
            eval_config_hash: "c".into(),
            param_overrides_json: "{}".into(),
            config: qsuite_eval::EvalSummaryConfig {
                start_date: day,
                end_date: day,
                data_latest_date: day,
                trading_days: 1,
                warmup_days: 0,
                universe: "all-stock".into(),
                benchmark: "000300.SH".into(),
                min_list_days: 0,
                neutralize: qsuite_eval::NeutralizeMode::None,
                exec_price: qsuite_eval::ExecPriceMode::Open,
                fee_bps: -0.0,
                truncation: 0.08,
                decay: 0,
                booksize: 10_000_000.0,
                ic_horizon: 1,
                quantiles: false,
            },
            ic: ic.clone(),
            rank_ic: ic,
            portfolio: qsuite_eval::PortfolioMetrics {
                excess_pnl: 0.0,
                total_excess_return: 0.0,
                ann_excess_return: 0.0,
                ann_raw_return: 0.0,
                ann_excess_vol: None,
                ir: None,
                max_drawdown: 0.0,
                max_dd_days: 0,
                calmar: None,
                win_days_ratio: 0.0,
                avg_long_count: 0.0,
                avg_pool_count: 0.0,
                one_sided_turnover: None,
                two_sided_turnover: None,
                margin_bps: None,
                fitness: None,
            },
            constraints: Default::default(),
            yearly_breakdown: vec![],
            monthly_breakdown: vec![],
            quantiles: None,
            daily: vec![],
            ic_series: vec![],
        }
    }

    #[test]
    fn verify_eval_report_fee_bps_enforces_exact_normalized_match() {
        let mut report = sample_cross_sectional_report();
        let day = report.config.start_date;
        assert!(verify_eval_report_fee_bps(&report, 0.0).is_ok());
        assert!(verify_eval_report_fee_bps(&report, 15.0).is_err());
        report.config.fee_bps = 15.0;
        assert!(verify_eval_report_fee_bps(&report, 15.0).is_ok());
        assert!(verify_eval_report_fee_bps(&report, 0.0).is_err());
        assert!(verify_eval_report_fee_bps(&report, f64::NAN).is_err());
        report.config.fee_bps = 500.1;
        assert!(verify_eval_report_fee_bps(&report, 15.0).is_err());

        // Cross-sectional contract gate also enforces fee_bps match & hash consistency.
        let mut expected = qsuite_eval::EvalConfig::new(day);
        expected.end = Some(day);
        expected.universe = qsuite_eval::UniverseSpec::AllStock;
        expected.min_list_days = 0;
        expected.neutralize = Some(qsuite_eval::NeutralizeMode::None);
        expected.quantiles = false;
        expected.fee_bps = 15.0;
        report.config.fee_bps = 15.0;
        let params = std::collections::BTreeMap::new();
        report.eval_config_hash = qsuite_eval::cross_sectional_eval_config_hash(
            &report.config,
            &params,
            "manifest-fee",
            Some((expected.custom_head, expected.periods_per_year)),
        )
        .unwrap();
        assert!(
            validate_cross_sectional_eval_report(
                &report.expr_hash,
                &expected,
                &params,
                "manifest-fee",
                &report,
            )
            .is_ok()
        );
        report.config.fee_bps = 0.0;
        assert!(
            validate_cross_sectional_eval_report(
                &report.expr_hash,
                &expected,
                &params,
                "manifest-fee",
                &report,
            )
            .is_err()
        );
    }
}
