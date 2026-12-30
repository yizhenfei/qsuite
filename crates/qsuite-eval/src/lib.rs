mod batch;
pub mod cne5;
pub use batch::{BatchMeter, BatchPoolStats, ComputePool, default_compute_threads, evaluate_batch};
use qsuite_core::TradeDate;
mod config;
mod eval_batch;
mod forward;
pub use eval_batch::{EvalBatch, ScreenedEvaluation};
use forward::ForwardReturns;
mod dedup;
#[cfg(test)]
mod fingerprint_tests;
#[allow(clippy::float_arithmetic)]
mod health;
mod metrics;
#[cfg(test)]
mod scope_universe_tests;
pub use health::{SignalHealthSummary, SignalXHealthSummary};
pub(crate) mod neutralize;
mod research;
pub use research::HeadMetrics;
mod scope_coverage;
mod sim;
pub mod time_series;
mod timing;
mod universe;

pub use config::*;
pub use dedup::*;
pub use metrics::{
    IcPeriodRow, IcSummary, MonthlyMetrics, PortfolioMetrics, QuantileBucketMetrics,
    QuantileSummary, YearlyMetrics, monthly_breakdown,
};
pub use time_series::{
    TimeSeriesDailyRow, TimeSeriesEvalConfig, TimeSeriesEvalMetrics, TimeSeriesEvalReport,
    TimeSeriesFingerprint, TimeSeriesPositionMode, TimeSeriesSubperiodMetric,
    build_time_series_fingerprint, evaluate_time_series_factor, evaluate_time_series_on_view,
    evaluate_time_series_positions, map_signals_to_positions, time_series_eval_config_hash,
    time_series_fingerprint_similarity,
};

use qsuite_data_engine::DataEngine;
pub use qsuite_data_engine::{DataEngineError as EvalError, PrepareStats};
use qsuite_factor::{CheckedFactor, FactorSpec, FieldSet, ParamValue, check_factor};

use sha2::{Digest, Sha256};
pub use sim::{ConstraintStats, DailyEvalRow};
use std::collections::BTreeMap;
use std::time::Instant;
use timing::dur_us;
pub use timing::{
    ContextLoadTiming, EvalTiming, ExprEvalTimingSummary, FactorEvalRunTiming, OpTimingSummary,
    PanelLoadTimingSummary, SampleBuildTimingSummary, SimTimingSummary,
};
pub use universe::EvalContext;

pub use qsuite_factor_types::eval::{
    EvalSummaryConfig, FactorEvalReport, normalize_fee_bps, validate_fee_bps,
};
fn fingerprint(
    c: &EvalSummaryConfig,
    params: &BTreeMap<String, serde_json::Value>,
    manifest_id: &str,
    extra: Option<(Option<qsuite_factor_types::eval::HeadEvalSpec>, Option<f64>)>,
) -> String {
    config_hash(c, params, manifest_id, extra).expect("serializable eval config")
}

pub fn cross_sectional_eval_config_hash(
    c: &EvalSummaryConfig,
    params: &BTreeMap<String, serde_json::Value>,
    manifest_id: &str,
    extra: Option<(Option<qsuite_factor_types::eval::HeadEvalSpec>, Option<f64>)>,
) -> Result<String, serde_json::Error> {
    config_hash(c, params, manifest_id, extra)
}

fn config_hash(
    c: &EvalSummaryConfig,
    params: &BTreeMap<String, serde_json::Value>,
    manifest_id: &str,
    extra: Option<(Option<qsuite_factor_types::eval::HeadEvalSpec>, Option<f64>)>,
) -> Result<String, serde_json::Error> {
    let base = (
        "eval_v4",
        manifest_id,
        c.start_date.to_string(),
        c.end_date.to_string(),
        c.data_latest_date.to_string(),
        &c.universe,
        &c.benchmark,
        c.min_list_days,
        c.neutralize,
        c.exec_price,
        c.truncation.abs().to_bits(),
        c.decay,
        c.booksize.to_bits(),
        c.ic_horizon,
        c.quantiles,
        params,
    );
    let fee_bps = normalize_fee_bps(c.fee_bps);
    let bytes = if fee_bps > 0.0 {
        let (ch, ann) = extra.unwrap_or((None, None));
        serde_json::to_vec(&(
            "eval_v4_fee",
            base,
            ch.map(|s| (s.horizon, s.head_quantile.to_bits())),
            ann.map(f64::to_bits),
            fee_bps.to_bits(),
        ))?
    } else {
        match extra {
            Some((ch, ann)) if ch.is_some() || ann.is_some() => serde_json::to_vec(&(
                base,
                ch.map(|s| (s.horizon, s.head_quantile.to_bits())),
                ann.map(f64::to_bits),
            ))?,
            _ => serde_json::to_vec(&base)?,
        }
    };
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub fn seed_config_hash(
    view: &qsuite_data_engine::DataView,
    c: &EvalConfig,
) -> Result<String, serde_json::Error> {
    let summary = EvalSummaryConfig {
        start_date: view.eval_dates[0],
        end_date: *view.eval_dates.last().unwrap(),
        data_latest_date: view.latest,
        trading_days: view.eval_dates.len(),
        warmup_days: 0,
        universe: c.sample_universe(),
        benchmark: view.benchmark.to_string(),
        min_list_days: c.min_list_days,
        neutralize: c.neutralize.unwrap(),
        exec_price: c.exec_price,
        fee_bps: normalize_fee_bps(c.fee_bps),
        truncation: c.truncation,
        decay: c.decay,
        booksize: c.booksize,
        ic_horizon: c.ic_horizon,
        quantiles: c.quantiles,
    };
    config_hash(
        &summary,
        &BTreeMap::new(),
        view.manifest_id.as_str(),
        Some((c.custom_head, c.periods_per_year)),
    )
}

pub fn evaluate_factor_report(
    store: &mut DataEngine,
    spec: &FactorSpec,
    config: &EvalConfig,
) -> Result<FactorEvalReport, EvalError> {
    evaluate_factor_report_with_timing(store, spec, config).map(|(report, _)| report)
}

pub fn evaluate_factor_report_with_timing(
    store: &mut DataEngine,
    spec: &FactorSpec,
    config: &EvalConfig,
) -> Result<(FactorEvalReport, EvalTiming), EvalError> {
    let started = Instant::now();
    config.validate_mode()?;
    let (effective, checked) = prepare_factor(spec, config)?;
    let check_factor_us = dur_us(started.elapsed());
    let (ctx, load) = EvalContext::load_with_timing(
        store,
        config,
        checked.warmup_days,
        FieldSet::from_checked(&checked),
    )?;
    let (report, run) = ctx.evaluate_checked_with_timing(&effective, checked, config)?;
    Ok((
        report,
        EvalTiming {
            total_us: dur_us(started.elapsed()),
            check_factor_us,
            load_metadata_us: load.load_metadata_us,
            panel_load: load.panel_load,
            build_universe_mask_us: load.build_universe_mask_us,
            expr_eval: run.expr_eval,
            sample_build: SampleBuildTimingSummary {
                total_us: load.read_industry_us
                    + run.build_observations_us
                    + load.build_prices_limits_us,
                read_industry_us: load.read_industry_us,
                build_observations_us: run.build_observations_us,
                build_prices_limits_us: load.build_prices_limits_us,
            },
            simulate: run.simulate,
            compute_metrics_us: run.compute_metrics_us,
        },
    ))
}

fn prepare_factor(
    spec: &FactorSpec,
    config: &EvalConfig,
) -> Result<(FactorSpec, CheckedFactor), EvalError> {
    let effective = spec
        .with_param_overrides(&config.param_overrides)
        .map_err(|e| EvalError::InvalidConfig(e.to_string()))?;
    let checked = check_factor(&effective)?;
    Ok((effective, checked))
}

impl EvalContext<'_> {
    pub fn evaluate_signal_matrix(
        &self,
        signal_values: &[f64],
        signal_hash: &str,
        warmup_days: usize,
        config: &EvalConfig,
    ) -> Result<FactorEvalReport, EvalError> {
        self.check_config(config)?;
        let sample = self.build_sample_from_values(signal_values, warmup_days)?;
        let (sim, _) = sim::simulate_with_timing(&sample, config, self.mode(), None, None);
        Ok(build_report(
            self,
            &sample,
            sim,
            signal_hash.to_owned(),
            warmup_days,
            BTreeMap::new(),
            config,
        ))
    }

    pub fn evaluate(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
    ) -> Result<FactorEvalReport, EvalError> {
        self.evaluate_with_timing(spec, config)
            .map(|(report, _)| report)
    }

    pub fn evaluate_with_timing(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
    ) -> Result<(FactorEvalReport, FactorEvalRunTiming), EvalError> {
        let started = Instant::now();
        self.check_config(config)?;
        let stage = Instant::now();
        let (effective, checked) = prepare_factor(spec, config)?;
        let check_factor_us = dur_us(stage.elapsed());
        let (report, mut timing) =
            self.evaluate_checked_with_timing(&effective, checked, config)?;
        timing.check_factor_us = check_factor_us;
        timing.total_us = dur_us(started.elapsed());
        Ok((report, timing))
    }

    pub fn evaluate_with_signal(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
    ) -> Result<(FactorEvalReport, Vec<f64>), EvalError> {
        self.evaluate_with_signal_and_timing(spec, config)
            .map(|(report, values, _)| (report, values))
    }

    pub fn evaluate_with_signal_and_timing(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
    ) -> Result<(FactorEvalReport, Vec<f64>, FactorEvalRunTiming), EvalError> {
        self.evaluate_with_signal_inner(spec, config, None)
    }

    fn evaluate_batch_signal(
        &self,
        checked: &CheckedFactor,
        batch: Option<&EvalBatch>,
    ) -> Result<(Vec<f64>, ExprEvalTimingSummary), EvalError> {
        if let Some(plan) = batch.and_then(|b| b.expressions.as_ref()) {
            self.check_warmup(checked.warmup_days)?;
            let (output, timing) = plan.evaluate(checked)?;
            Ok((output.values, timing.into()))
        } else {
            self.evaluate_factor_signal(checked)
        }
    }

    fn evaluate_with_signal_inner(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
        batch: Option<&EvalBatch>,
    ) -> Result<(FactorEvalReport, Vec<f64>, FactorEvalRunTiming), EvalError> {
        let started = Instant::now();
        self.check_config(config)?;
        let stage = Instant::now();
        let (effective, checked) = prepare_factor(spec, config)?;
        let check_factor_us = dur_us(stage.elapsed());
        let (values, expr_eval) = self.evaluate_batch_signal(&checked, batch)?;
        let (report, mut timing) = self.evaluate_prepared_signal(
            &effective,
            checked,
            &values,
            config,
            batch.and_then(EvalBatch::forward),
        )?;
        timing.check_factor_us = check_factor_us;
        timing.expr_eval = expr_eval;
        timing.total_us = dur_us(started.elapsed());
        Ok((report, values, timing))
    }

    pub fn evaluate_signal_for_spec(
        &self,
        spec: &FactorSpec,
        values: &[f64],
        config: &EvalConfig,
    ) -> Result<FactorEvalReport, EvalError> {
        self.evaluate_signal_for_spec_with_timing(spec, values, config)
            .map(|(report, _)| report)
    }

    pub fn evaluate_signal_for_spec_with_timing(
        &self,
        spec: &FactorSpec,
        values: &[f64],
        config: &EvalConfig,
    ) -> Result<(FactorEvalReport, FactorEvalRunTiming), EvalError> {
        self.evaluate_signal_inner(spec, values, config, None)
    }

    fn evaluate_signal_inner(
        &self,
        spec: &FactorSpec,
        values: &[f64],
        config: &EvalConfig,
        forward: Option<&ForwardReturns>,
    ) -> Result<(FactorEvalReport, FactorEvalRunTiming), EvalError> {
        let started = Instant::now();
        self.check_config(config)?;
        let stage = Instant::now();
        let (effective, checked) = prepare_factor(spec, config)?;
        let check_factor_us = dur_us(stage.elapsed());
        let (report, mut timing) =
            self.evaluate_prepared_signal(&effective, checked, values, config, forward)?;
        timing.check_factor_us = check_factor_us;
        timing.total_us = dur_us(started.elapsed());
        Ok((report, timing))
    }

    fn evaluate_prepared_signal(
        &self,
        effective: &FactorSpec,
        checked: CheckedFactor,
        values: &[f64],
        config: &EvalConfig,
        forward: Option<&ForwardReturns>,
    ) -> Result<(FactorEvalReport, FactorEvalRunTiming), EvalError> {
        let stage = Instant::now();
        let sample = self.build_sample_from_factor_signal(values, checked.warmup_days)?;
        let build_observations_us = dur_us(stage.elapsed());
        let (report, simulate, compute_metrics_us) =
            self.evaluate_sample_for_spec(effective, checked, config, &sample, forward, None);
        Ok((
            report,
            FactorEvalRunTiming {
                build_observations_us,
                simulate,
                compute_metrics_us,
                ..Default::default()
            },
        ))
    }

    fn evaluate_checked_with_timing(
        &self,
        effective: &FactorSpec,
        checked: CheckedFactor,
        config: &EvalConfig,
    ) -> Result<(FactorEvalReport, FactorEvalRunTiming), EvalError> {
        let started = Instant::now();
        let (values, expr_eval) = self.evaluate_factor_signal(&checked)?;
        let stage = Instant::now();
        let sample = self.build_sample_from_factor_signal(&values, checked.warmup_days)?;
        let build_observations_us = dur_us(stage.elapsed());
        let (report, simulate, compute_metrics_us) =
            self.evaluate_sample_for_spec(effective, checked, config, &sample, None, None);
        Ok((
            report,
            FactorEvalRunTiming {
                total_us: dur_us(started.elapsed()),
                check_factor_us: 0,
                expr_eval,
                build_observations_us,
                simulate,
                compute_metrics_us,
            },
        ))
    }

    fn evaluate_sample_for_spec(
        &self,
        effective: &FactorSpec,
        checked: CheckedFactor,
        config: &EvalConfig,
        sample: &universe::Sample<'_>,
        forward: Option<&ForwardReturns>,
        prepared: Option<sim::PreparedIc>,
    ) -> (FactorEvalReport, SimTimingSummary, u64) {
        let (sim, simulate) =
            sim::simulate_with_timing(sample, config, self.mode(), forward, prepared);
        let stage = Instant::now();
        let report = build_report(
            self,
            sample,
            sim,
            checked.expr_hash,
            checked.warmup_days,
            report_params(effective, config),
            config,
        );
        (report, simulate, dur_us(stage.elapsed()))
    }
}

pub fn canonical_param_overrides(
    effective: &FactorSpec,
    param_overrides: &[(String, String)],
) -> BTreeMap<String, serde_json::Value> {
    let mut params = BTreeMap::new();
    for (key, value) in &effective.effective_params {
        if param_overrides.iter().any(|(k, _)| k == key) {
            let value = match value {
                ParamValue::Int(v) => serde_json::Value::from(*v),
                ParamValue::Float(bits) => {
                    let f = bits.as_f64();
                    serde_json::Value::from(if f.to_bits() == (-0.0_f64).to_bits() {
                        0.0
                    } else {
                        f
                    })
                }
            };
            params.insert(key.clone(), value);
        }
    }
    params
}

fn report_params(
    effective: &FactorSpec,
    config: &EvalConfig,
) -> BTreeMap<String, serde_json::Value> {
    canonical_param_overrides(effective, &config.param_overrides)
}

fn summary_config(
    context: &EvalContext,
    config: &EvalConfig,
    dates: &[TradeDate],
    trading_days: usize,
    warmup_days: usize,
) -> EvalSummaryConfig {
    EvalSummaryConfig {
        start_date: dates[0],
        end_date: *dates.last().expect("settlement date"),
        data_latest_date: context.latest,
        trading_days,
        warmup_days,
        universe: config.sample_universe(),
        benchmark: context.benchmark.to_string(),
        min_list_days: config.min_list_days,
        neutralize: context.mode(),
        exec_price: config.exec_price,
        fee_bps: normalize_fee_bps(config.fee_bps),
        truncation: config.truncation,
        decay: config.decay,
        booksize: config.booksize,
        ic_horizon: config.ic_horizon,
        quantiles: config.quantiles,
    }
}

impl EvalContext<'_> {
    pub fn base_eval_config_hash(&self, config: &EvalConfig) -> String {
        let summary = summary_config(
            self,
            config,
            &self.eval_dates,
            self.obs_dates.len(),
            self.max_warmup_days,
        );
        fingerprint(
            &summary,
            &BTreeMap::new(),
            self.0.manifest_id.as_str(),
            Some((config.custom_head, config.periods_per_year)),
        )
    }
}

fn build_report(
    context: &EvalContext,
    sample: &universe::Sample<'_>,
    sim: sim::Simulation,
    expr_hash: String,
    warmup_days: usize,
    params: BTreeMap<String, serde_json::Value>,
    config: &EvalConfig,
) -> FactorEvalReport {
    let ann = config.periods_per_year.unwrap_or(metrics::ANN);
    let summary = summary_config(context, config, &sample.dates, sim.daily.len(), warmup_days);
    let rank_ic = metrics::ic_summary_with_ann(
        sim.ic.iter().map(|r| r.rank_ic).collect(),
        config.ic_horizon,
        ann,
    );
    let quantiles = config
        .quantiles
        .then(|| metrics::quantiles_with_ann(sim.quantiles, ann));
    let research = research::summarize(context, sample, config, &rank_ic, quantiles.as_ref());
    FactorEvalReport {
        scope_coverage: None,
        research: Some(research),
        expr_hash,
        eval_config_hash: fingerprint(
            &summary,
            &params,
            context.0.manifest_id.as_str(),
            Some((config.custom_head, config.periods_per_year)),
        ),
        param_overrides_json: serde_json::to_string(&params).expect("serializable parameters"),
        config: summary,
        ic: metrics::ic_summary_with_ann(
            sim.ic.iter().map(|r| r.ic).collect(),
            config.ic_horizon,
            ann,
        ),
        rank_ic,
        portfolio: metrics::portfolio_with_ann(&sim.daily, config.booksize, true, ann),
        constraints: sim.constraints,
        yearly_breakdown: metrics::yearly_with_ann(&sim.daily, config.booksize, ann),
        monthly_breakdown: monthly_breakdown(&sim.daily),
        quantiles,
        daily: sim.daily,
        ic_series: sim.ic,
    }
}
