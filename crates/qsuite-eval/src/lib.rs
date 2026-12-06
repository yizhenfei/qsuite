mod config;
mod display_serde {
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
mod error;
#[cfg(test)]
mod fingerprint_tests;
mod metrics;
mod sim;
mod universe;

pub use config::*;
pub use error::*;
pub use metrics::{
    IcPeriodRow, IcSummary, PortfolioMetrics, QuantileBucketMetrics, QuantileSummary, YearlyMetrics,
};
use qsuite_core::TradeDate;
use qsuite_factor::{FactorSpec, ParamValue, check_factor};
use qsuite_store::DataStore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
pub use sim::{ConstraintStats, DailyEvalRow};
use std::collections::BTreeMap;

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
    pub min_list_days: i32,
    pub neutralize: NeutralizeMode,
    pub exec_price: ExecPriceMode,
    pub truncation: f64,
    pub decay: usize,
    pub booksize: f64,
    pub ic_horizon: usize,
    pub quantiles: bool,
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
    store: &DataStore,
    spec: &FactorSpec,
    config: &EvalConfig,
) -> Result<FactorEvalReport, EvalError> {
    let mode = config.mode()?;
    let effective = spec
        .with_param_overrides(&config.param_overrides)
        .map_err(|e| EvalError::InvalidConfig(e.to_string()))?;
    let checked = check_factor(&effective)?;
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
    let sample = universe::load(store, config, mode, &checked)?;
    let sim = sim::simulate(&sample, config, mode);
    let summary = EvalSummaryConfig {
        start_date: sample.dates[0],
        end_date: *sample.dates.last().expect("settlement date"),
        data_latest_date: sample.latest,
        trading_days: sim.daily.len(),
        warmup_days: checked.warmup_days,
        universe: config.universe.to_string(),
        min_list_days: config.min_list_days,
        neutralize: mode,
        exec_price: config.exec_price,
        truncation: config.truncation,
        decay: config.decay,
        booksize: config.booksize,
        ic_horizon: config.ic_horizon,
        quantiles: config.quantiles,
    };
    Ok(FactorEvalReport {
        expr_hash: checked.expr_hash,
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
    })
}
