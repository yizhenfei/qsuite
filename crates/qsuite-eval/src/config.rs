use crate::EvalError;
use qsuite_core::{SecurityId, TradeDate};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UniverseSpec {
    Index(#[serde(with = "crate::display_serde")] SecurityId),
    AllStock,
    AllEtf,
}
impl FromStr for UniverseSpec {
    type Err = EvalError;
    fn from_str(s: &str) -> Result<Self, EvalError> {
        match s {
            "all-stock" => Ok(Self::AllStock),
            "all-etf" => Ok(Self::AllEtf),
            _ => s
                .parse()
                .map(Self::Index)
                .map_err(|_| EvalError::InvalidConfig(format!("invalid universe {s}"))),
        }
    }
}
impl fmt::Display for UniverseSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AllStock => f.write_str("all-stock"),
            Self::AllEtf => f.write_str("all-etf"),
            Self::Index(id) => id.fmt(f),
        }
    }
}
macro_rules! modes {
    ($name:ident { $($variant:ident => $label:literal),+ })=>{
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all="lowercase")]
        pub enum $name { $($variant),+ }
        impl fmt::Display for $name {
            fn fmt(&self,f:&mut fmt::Formatter<'_>)->fmt::Result{
                f.write_str(match self {$(Self::$variant => $label),+})
            }
        }
        impl FromStr for $name {
            type Err=EvalError;
            fn from_str(s:&str)->Result<Self,EvalError>{
                match s {$($label=>Ok(Self::$variant),)+ _=>Err(EvalError::InvalidConfig(format!("invalid {} {s}",stringify!($name))))}
            }
        }
    }
}
modes!(NeutralizeMode {Sector=>"sector",Industry=>"industry",Market=>"market",None=>"none"});
modes!(ExecPriceMode {Open=>"open",Vwap=>"vwap"});
impl NeutralizeMode {
    pub fn default_for(u: &UniverseSpec) -> Self {
        if matches!(u, UniverseSpec::AllEtf) {
            Self::Market
        } else {
            Self::Sector
        }
    }
    pub(crate) fn grouped(self) -> bool {
        matches!(self, Self::Sector | Self::Industry)
    }
}
#[derive(Debug, Clone)]
pub struct EvalConfig {
    pub start: TradeDate,
    pub end: Option<TradeDate>,
    pub universe: UniverseSpec,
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
