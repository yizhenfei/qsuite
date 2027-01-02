//! Statistical outputs shared by the offline market builder, worker and APIs.
use crate::{SecurityId, TradeDate};
use serde::{Deserialize, Serialize};

pub const SPEC_VERSION: &str = "cne5_cn_v1_hist";
/// Minimum fitting rows per projected feature, shared by both input modes.
pub const MIN_FEATURE_NEUTRALIZE_SAMPLES: usize = 30;
pub const STYLE_NAMES: [&str; 10] = [
    "size",
    "beta",
    "momentum",
    "resvol",
    "nlsize",
    "bp",
    "liquidity",
    "ey",
    "growth",
    "leverage",
];
pub const SECTOR_CODES: [u32; 31] = [
    801010, 801030, 801040, 801050, 801080, 801110, 801120, 801130, 801140, 801150, 801160, 801170,
    801180, 801200, 801210, 801230, 801710, 801720, 801730, 801740, 801750, 801760, 801770, 801780,
    801790, 801880, 801890, 801950, 801960, 801970, 801980,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(usize)]
pub enum Cne5Style {
    Size,
    Beta,
    Momentum,
    Resvol,
    Nlsize,
    Bp,
    Liquidity,
    Ey,
    Growth,
    Leverage,
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum Cne5ReturnKind {
    C2c,
    #[default]
    O2o,
}

impl Cne5ReturnKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::C2c => "c2c",
            Self::O2o => "o2o",
        }
    }
}

impl std::fmt::Display for Cne5ReturnKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for Cne5ReturnKind {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "c2c" => Ok(Self::C2c),
            "o2o" => Ok(Self::O2o),
            _ => Err(format!("invalid CNE5 return kind {s}")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Cne5ExposureRow {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub styles: [f32; 10],
    pub sector_code: u32,
    pub in_est_universe: bool,
    pub est_weight: f64,
    pub specific_ret_c2c: Option<f64>,
    pub specific_ret_o2o: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Cne5FactorReturnRow {
    pub trade_date: TradeDate,
    pub ret_kind: Cne5ReturnKind,
    pub country: f64,
    pub styles: [f64; 10],
    pub industries: [f64; 31],
    pub r2: f64,
    pub adj_r2: f64,
    pub sample_count: i32,
}

/// The compressed signal curve preserves missing outcomes as explicit nulls.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cne5Day {
    pub date: TradeDate,
    pub styles: [f32; 10],
    pub r2_total: f32,
    pub raw_ic_1d: Option<f32>,
    pub pure_ic_1d: Option<f32>,
    pub fm_ret: Option<f32>,
}
