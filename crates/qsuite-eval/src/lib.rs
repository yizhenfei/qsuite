mod batch;
pub use batch::{BatchPoolStats, ComputePool, default_compute_threads, evaluate_batch};
mod config;
mod eval_batch;
mod forward;
pub use eval_batch::{EvalBatch, ScreenedEvaluation};
use forward::ForwardReturns;
mod dedup;
pub mod display_serde {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::{fmt::Display, str::FromStr};
    pub fn serialize<T: Display, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(v)
    }
    pub fn deserialize<'de, T: FromStr, D: Deserializer<'de>>(d: D) -> Result<T, D::Error>
    where
        T::Err: Display,
    {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod fingerprint_tests;
#[allow(clippy::float_arithmetic)]
mod health;
mod metrics;
pub use health::SignalHealthSummary;
mod sim;
mod timing;
mod universe;

pub use config::*;
pub use dedup::*;
pub use metrics::{
    IcPeriodRow, IcSummary, PortfolioMetrics, QuantileBucketMetrics, QuantileSummary, YearlyMetrics,
};
use qsuite_core::TradeDate;
use qsuite_data_engine::DataEngine;
pub use qsuite_data_engine::{DataEngineError as EvalError, PrepareStats};
use qsuite_factor::{CheckedFactor, FactorSpec, FieldSet, ParamValue, check_factor};
use serde::{Deserialize, Serialize};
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSummaryConfig {
    #[serde(with = "crate::display_serde")]
    pub start_date: TradeDate,
    #[serde(with = "crate::display_serde")]
    pub end_date: TradeDate,
    #[serde(with = "crate::display_serde")]
    pub data_latest_date: TradeDate,
    pub trading_days: usize,
    pub warmup_days: usize,
    pub universe: String,
    #[serde(default = "default_benchmark_string")]
    pub benchmark: String,
    pub min_list_days: i32,
    pub neutralize: NeutralizeMode,
    pub exec_price: ExecPriceMode,
    pub truncation: f64,
    pub decay: usize,
    pub booksize: f64,
    pub ic_horizon: usize,
    pub quantiles: bool,
}
fn default_benchmark_string() -> String {
    qsuite_factor::DEFAULT_BENCHMARK_INDEX.to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorEvalReport {
    pub expr_hash: String,
    pub eval_config_hash: String,
    pub param_overrides_json: String,
    pub config: EvalSummaryConfig,
    pub ic: IcSummary,
    pub rank_ic: IcSummary,
    pub portfolio: PortfolioMetrics,
    pub constraints: ConstraintStats,
    pub yearly_breakdown: Vec<YearlyMetrics>,
    pub quantiles: Option<QuantileSummary>,
    pub daily: Vec<DailyEvalRow>,
    pub ic_series: Vec<IcPeriodRow>,
}
fn fingerprint(c: &EvalSummaryConfig, params: &BTreeMap<String, serde_json::Value>) -> String {
    let bytes = serde_json::to_vec(&(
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
    ))
    .expect("serializable eval config");
    format!("{:x}", Sha256::digest(bytes))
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
    config.mode()?;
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

fn report_params(
    effective: &FactorSpec,
    config: &EvalConfig,
) -> BTreeMap<String, serde_json::Value> {
    let mut params = BTreeMap::new();
    for (key, value) in &effective.effective_params {
        if config.param_overrides.iter().any(|(k, _)| k == key) {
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
        universe: config.universe.to_string(),
        benchmark: context.benchmark.to_string(),
        min_list_days: config.min_list_days,
        neutralize: context.mode(),
        exec_price: config.exec_price,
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
        fingerprint(&summary, &BTreeMap::new())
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
    let summary = summary_config(context, config, &sample.dates, sim.daily.len(), warmup_days);
    FactorEvalReport {
        expr_hash,
        eval_config_hash: fingerprint(&summary, &params),
        param_overrides_json: serde_json::to_string(&params).expect("serializable parameters"),
        config: summary,
        ic: metrics::ic_summary(sim.ic.iter().map(|r| r.ic).collect(), config.ic_horizon),
        rank_ic: metrics::ic_summary(
            sim.ic.iter().map(|r| r.rank_ic).collect(),
            config.ic_horizon,
        ),
        portfolio: metrics::portfolio(&sim.daily, config.booksize, true),
        constraints: sim.constraints,
        yearly_breakdown: metrics::yearly(&sim.daily, config.booksize),
        quantiles: config.quantiles.then(|| metrics::quantiles(sim.quantiles)),
        daily: sim.daily,
        ic_series: sim.ic,
    }
}
