use crate::EvalError;
use qsuite_core::{SecurityId, TradeDate};
use qsuite_data_engine::{DataRequest, SimContextRequest};
pub use qsuite_data_engine::{ExecPriceMode, NeutralizeMode, UniverseSpec};
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct EvalConfig {
    #[serde(with = "crate::display_serde")]
    pub start: TradeDate,
    #[serde(default, with = "optional_display")]
    pub end: Option<TradeDate>,
    pub universe: UniverseSpec,
    #[serde(default, with = "optional_display")]
    pub benchmark: Option<SecurityId>,
    pub min_list_days: i32,
    pub neutralize: Option<NeutralizeMode>,
    pub exec_price: ExecPriceMode,
    pub truncation: f64,
    pub decay: usize,
    pub booksize: f64,
    pub ic_horizon: usize,
    pub quantiles: bool,
    pub param_overrides: Vec<(String, String)>,
}
impl EvalConfig {
    pub fn new(start: TradeDate) -> Self {
        Self {
            start,
            end: None,
            universe: "000300.SH".parse().expect("valid index"),
            benchmark: None,
            min_list_days: 60,
            neutralize: None,
            exec_price: ExecPriceMode::Open,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: true,
            param_overrides: vec![],
        }
    }
    pub fn resolved_benchmark(&self) -> SecurityId {
        self.benchmark.unwrap_or_else(|| self.default_benchmark())
    }
    pub(crate) fn default_benchmark(&self) -> SecurityId {
        match self.universe {
            UniverseSpec::Index(id) => id,
            _ => qsuite_factor::DEFAULT_BENCHMARK_INDEX
                .parse()
                .expect("valid default benchmark"),
        }
    }
    pub(crate) fn mode(&self) -> Result<NeutralizeMode, EvalError> {
        let mode = self
            .neutralize
            .unwrap_or_else(|| NeutralizeMode::default_for(&self.universe));
        for (invalid, field) in [
            (self.min_list_days < 0, "min_list_days"),
            (!(0.0..=0.5).contains(&self.truncation), "truncation"),
            (self.decay > 60, "decay"),
            (
                !self.booksize.is_finite() || self.booksize <= 0.0,
                "booksize",
            ),
            (!(1..=60).contains(&self.ic_horizon), "ic_horizon"),
            (
                matches!(self.universe, UniverseSpec::AllEtf) && mode.grouped(),
                "neutralize for all-etf",
            ),
        ] {
            if invalid {
                return Err(EvalError::InvalidConfig(format!("invalid {field}")));
            }
        }
        Ok(mode)
    }
}

impl EvalConfig {
    pub fn data_request(
        &self,
        warmup_days: usize,
        fields: qsuite_factor::FieldSet,
    ) -> Result<DataRequest, EvalError> {
        Ok(DataRequest {
            eval_start: self.start,
            eval_end: self.end,
            warmup_days,
            fields,
            universe: self.universe.clone(),
            benchmark: self.benchmark,
            min_list_days: self.min_list_days,
            sim_context: Some(SimContextRequest {
                neutralize: self.mode()?,
                exec_price: self.exec_price,
                decay: self.decay,
                history_days: None,
            }),
        })
    }
}

pub mod optional_display {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::{fmt::Display, str::FromStr};
    pub fn serialize<T: Display, S: Serializer>(v: &Option<T>, s: S) -> Result<S::Ok, S::Error> {
        v.as_ref().map(ToString::to_string).serialize(s)
    }
    pub fn deserialize<'de, T: FromStr, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error>
    where
        T::Err: Display,
    {
        Option::<String>::deserialize(d)?
            .map(|s| s.parse().map_err(serde::de::Error::custom))
            .transpose()
    }
}
