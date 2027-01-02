mod feature_neutralize;
mod feature_summary;
pub use feature_neutralize::*;
pub use feature_summary::FeatureNeutralizeSummary;
mod folds;
pub use folds::*;
mod sampling;
use crate::eval::{FactorEvalReport, UniverseSpec};
use qsuite_core::TradeDate;
use qsuite_factor::FactorSpec;
pub use sampling::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::c_int;
use std::{fmt, str::FromStr};

#[derive(Debug, thiserror::Error)]
pub enum TrainTypeError {
    #[error("invalid LightGBM input: {0}")]
    InvalidInput(String),
}
#[derive(Debug, thiserror::Error)]
pub enum CombineTypeError {
    #[error("invalid combination configuration: {0}")]
    InvalidConfig(String),
    #[error(transparent)]
    Lgbm(#[from] TrainTypeError),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Objective {
    #[serde(rename = "regression")]
    Regression,
    #[serde(rename = "huber")]
    Huber,
    #[serde(rename = "lambdarank")]
    LambdaRank,
    #[serde(rename = "rank_xendcg")]
    RankXendcg,
}

impl Objective {
    pub fn is_ranking(self) -> bool {
        matches!(self, Self::LambdaRank | Self::RankXendcg)
    }
}

impl fmt::Display for Objective {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Regression => "regression",
            Self::Huber => "huber",
            Self::LambdaRank => "lambdarank",
            Self::RankXendcg => "rank_xendcg",
        })
    }
}

impl FromStr for Objective {
    type Err = TrainTypeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "regression" => Ok(Self::Regression),
            "huber" => Ok(Self::Huber),
            "lambdarank" => Ok(Self::LambdaRank),
            "rank_xendcg" => Ok(Self::RankXendcg),
            _ => Err(TrainTypeError::InvalidInput(format!(
                "unknown objective {value:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportanceType {
    Split,
    Gain,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TrainParams {
    pub objective: Objective,
    pub num_boost_round: usize,
    pub early_stopping_rounds: usize,
    pub learning_rate: f64,
    pub num_leaves: i32,
    pub max_depth: i32,
    pub min_data_in_leaf: i32,
    pub feature_fraction: f64,
    pub bagging_fraction: f64,
    pub bagging_freq: i32,
    pub lambda_l1: f64,
    pub lambda_l2: f64,
    pub seed: i32,
    pub num_threads: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lambdarank_truncation_level: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monotone_constraints: Option<Vec<i8>>,
}

impl Default for TrainParams {
    fn default() -> Self {
        Self {
            objective: Objective::Regression,
            num_boost_round: 100,
            early_stopping_rounds: 30,
            learning_rate: 0.05,
            num_leaves: 15,
            max_depth: 5,
            min_data_in_leaf: 50,
            feature_fraction: 0.8,
            bagging_fraction: 0.8,
            bagging_freq: 1,
            lambda_l1: 0.0,
            lambda_l2: 1.0,
            seed: 42,
            num_threads: 0,
            lambdarank_truncation_level: None,
            monotone_constraints: None,
        }
    }
}

impl TrainParams {
    pub fn validate(&self) -> Result<(), TrainTypeError> {
        checked_int(self.num_boost_round, "num_boost_round")?;
        let checks = [
            (self.num_boost_round > 0, "num_boost_round must be positive"),
            (
                self.learning_rate.is_finite() && self.learning_rate > 0.0,
                "learning_rate must be positive and finite",
            ),
            (
                (2..=131_072).contains(&self.num_leaves),
                "num_leaves must be in 2..=131072",
            ),
            (
                self.max_depth == -1 || self.max_depth > 0,
                "max_depth must be -1 or positive",
            ),
            (
                self.min_data_in_leaf > 0,
                "min_data_in_leaf must be positive",
            ),
            (
                self.feature_fraction > 0.0 && self.feature_fraction <= 1.0,
                "feature_fraction must be in (0, 1]",
            ),
            (
                self.bagging_fraction > 0.0 && self.bagging_fraction <= 1.0,
                "bagging_fraction must be in (0, 1]",
            ),
            (self.bagging_freq >= 0, "bagging_freq must be nonnegative"),
            (
                self.lambda_l1.is_finite() && self.lambda_l1 >= 0.0,
                "lambda_l1 must be finite and nonnegative",
            ),
            (
                self.lambda_l2.is_finite() && self.lambda_l2 >= 0.0,
                "lambda_l2 must be finite and nonnegative",
            ),
            (self.num_threads >= 0, "num_threads must be nonnegative"),
        ];
        for (valid, message) in checks {
            if !valid {
                return Err(TrainTypeError::InvalidInput(message.into()));
            }
        }
        if let Some(level) = self.lambdarank_truncation_level {
            if self.objective != Objective::LambdaRank {
                return Err(TrainTypeError::InvalidInput(
                    "lambdarank_truncation_level is only valid with objective=lambdarank".into(),
                ));
            }
            if level <= 0 {
                return Err(TrainTypeError::InvalidInput(
                    "lambdarank_truncation_level must be positive".into(),
                ));
            }
        }
        if let Some(constraints) = &self.monotone_constraints {
            if constraints.is_empty() {
                return Err(TrainTypeError::InvalidInput(
                    "monotone_constraints must not be empty".into(),
                ));
            }
            if constraints.iter().any(|&v| !(-1..=1).contains(&v)) {
                return Err(TrainTypeError::InvalidInput(
                    "monotone_constraints values must be -1, 0, or 1".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn to_param_string(&self) -> String {
        let metric = match self.objective {
            Objective::Regression => "l2",
            Objective::Huber => "huber",
            Objective::LambdaRank | Objective::RankXendcg => "ndcg",
        };
        let mut s = format!(
            "objective={} metric={metric} num_iterations={} learning_rate={} num_leaves={} \
             max_depth={} min_data_in_leaf={} feature_fraction={} bagging_fraction={} \
             bagging_freq={} lambda_l1={} lambda_l2={} seed={} num_threads={} \
             verbose=-1 force_col_wise=true deterministic=true",
            self.objective,
            self.num_boost_round,
            self.learning_rate,
            self.num_leaves,
            self.max_depth,
            self.min_data_in_leaf,
            self.feature_fraction,
            self.bagging_fraction,
            self.bagging_freq,
            self.lambda_l1,
            self.lambda_l2,
            self.seed,
            self.num_threads,
        );
        if self.objective.is_ranking() {
            s.push_str(" eval_at=30");
        }
        if self.objective == Objective::LambdaRank {
            let level = self.lambdarank_truncation_level.unwrap_or(30);
            s.push_str(&format!(" lambdarank_truncation_level={level}"));
        }
        if let Some(constraints) = &self.monotone_constraints {
            let encoded = constraints
                .iter()
                .map(i8::to_string)
                .collect::<Vec<_>>()
                .join(",");
            s.push_str(&format!(" monotone_constraints={encoded}"));
        }
        s
    }
}
fn checked_int(value: usize, name: &str) -> Result<c_int, TrainTypeError> {
    c_int::try_from(value).map_err(|_| {
        TrainTypeError::InvalidInput(format!("{name} exceeds the LightGBM integer range"))
    })
}

str_enum!(
    WindowMode {
        Rolling => "rolling",
        Expanding => "expanding",
    },
    rename_all = "snake_case",
    err = CombineTypeError,
    make_err = |name, value| CombineTypeError::InvalidConfig(format!("invalid {name} {value:?}"))
);
str_enum!(
    LabelMode {
        ExcessReturn => "excess_return",
        CsRank => "cs_rank",
        VolScaledReturn => "vol_scaled_return",
    },
    rename_all = "snake_case",
    err = CombineTypeError,
    make_err = |name, value| CombineTypeError::InvalidConfig(format!("invalid {name} {value:?}"))
);
str_enum!(
    FeaturePreprocess {
        None => "none",
        CsZscore => "cs_zscore",
        CsRank => "cs_rank",
        TsZscore => "ts_zscore",
    },
    rename_all = "snake_case",
    err = CombineTypeError,
    make_err = |name, value| CombineTypeError::InvalidConfig(format!("invalid {name} {value:?}"))
);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CombineModelKind {
    #[default]
    Lgbm,
    Linear,
}
impl fmt::Display for CombineModelKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Lgbm => "lgbm",
            Self::Linear => "linear",
        })
    }
}
impl FromStr for CombineModelKind {
    type Err = CombineTypeError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "lgbm" => Ok(Self::Lgbm),
            "linear" => Ok(Self::Linear),
            _ => Err(CombineTypeError::InvalidConfig(format!(
                "invalid CombineModelKind {value:?}"
            ))),
        }
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinearLoss {
    #[default]
    Squared,
    Huber,
}
impl fmt::Display for LinearLoss {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Squared => "squared",
            Self::Huber => "huber",
        })
    }
}
impl FromStr for LinearLoss {
    type Err = CombineTypeError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "squared" => Ok(Self::Squared),
            "huber" => Ok(Self::Huber),
            _ => Err(CombineTypeError::InvalidConfig(format!(
                "invalid LinearLoss {value:?}"
            ))),
        }
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinearValidMetric {
    #[default]
    RankIc,
    Loss,
}
impl fmt::Display for LinearValidMetric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::RankIc => "rank_ic",
            Self::Loss => "loss",
        })
    }
}
impl FromStr for LinearValidMetric {
    type Err = CombineTypeError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "rank_ic" => Ok(Self::RankIc),
            "loss" => Ok(Self::Loss),
            _ => Err(CombineTypeError::InvalidConfig(format!(
                "invalid LinearValidMetric {value:?}"
            ))),
        }
    }
}

pub const DEFAULT_HUBER_DELTA: f64 = 1.35;
pub const DEFAULT_WINSOR_CLIP_SIGMA: f64 = 3.0;
pub const DEFAULT_IC_IR_SHRINKAGE: f64 = 0.0;
pub const MAX_COMBINE_DEPTH: usize = 4;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinearMethod {
    #[default]
    Regularized,
    EqualRank,
    WinsorZscore,
    IcIrLinear,
    FixedWeights,
}

impl fmt::Display for LinearMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Regularized => "regularized",
            Self::EqualRank => "equal_rank",
            Self::WinsorZscore => "winsor_zscore",
            Self::IcIrLinear => "ic_ir_linear",
            Self::FixedWeights => "fixed_weights",
        })
    }
}

impl FromStr for LinearMethod {
    type Err = CombineTypeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "regularized" => Ok(Self::Regularized),
            "equal_rank" => Ok(Self::EqualRank),
            "winsor_zscore" => Ok(Self::WinsorZscore),
            "ic_ir_linear" => Ok(Self::IcIrLinear),
            "fixed_weights" => Ok(Self::FixedWeights),
            _ => Err(CombineTypeError::InvalidConfig(format!(
                "invalid LinearMethod {value:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissingLegPolicy {
    #[default]
    ZeroFill,
    Renormalize,
}

impl fmt::Display for MissingLegPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ZeroFill => "zero_fill",
            Self::Renormalize => "renormalize",
        })
    }
}

impl FromStr for MissingLegPolicy {
    type Err = CombineTypeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "zero_fill" => Ok(Self::ZeroFill),
            "renormalize" => Ok(Self::Renormalize),
            _ => Err(CombineTypeError::InvalidConfig(format!(
                "invalid MissingLegPolicy {value:?}"
            ))),
        }
    }
}

fn is_default_missing_leg_policy(policy: &MissingLegPolicy) -> bool {
    *policy == MissingLegPolicy::ZeroFill
}

fn deserialize_opt_factor_weights<'de, D>(
    deserializer: D,
) -> Result<Option<BTreeMap<i64, f64>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct WeightsMapVisitor;

    impl<'de> serde::de::Visitor<'de> for WeightsMapVisitor {
        type Value = BTreeMap<i64, f64>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map of positive factor id keys to finite numeric weights")
        }

        fn visit_map<A>(self, mut access: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            let mut out = BTreeMap::new();
            while let Some((k, v)) = access.next_entry::<String, f64>()? {
                let id = k.parse::<i64>().map_err(|_| {
                    serde::de::Error::custom(format!(
                        "invalid factor id key {k:?} in linear.weights"
                    ))
                })?;
                if out.insert(id, v).is_some() {
                    return Err(serde::de::Error::custom(format!(
                        "duplicate factor id {id} in linear.weights"
                    )));
                }
            }
            Ok(out)
        }
    }

    struct OptWeightsVisitor;

    impl<'de> serde::de::Visitor<'de> for OptWeightsVisitor {
        type Value = Option<BTreeMap<i64, f64>>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("null or a map of factor id keys to weights")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            deserializer.deserialize_map(WeightsMapVisitor).map(Some)
        }

        fn visit_map<A>(self, access: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::MapAccess<'de>,
        {
            WeightsMapVisitor.visit_map(access).map(Some)
        }
    }

    deserializer.deserialize_option(OptWeightsVisitor)
}

fn is_default_linear_method(method: &LinearMethod) -> bool {
    *method == LinearMethod::Regularized
}

fn default_true() -> bool {
    true
}

fn default_linear_alpha() -> f64 {
    1.0
}

fn default_linear_max_iter() -> usize {
    1000
}

fn default_linear_tol() -> f64 {
    1e-7
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LinearTrainParams {
    #[serde(default, skip_serializing_if = "is_default_linear_method")]
    pub method: LinearMethod,
    pub loss: LinearLoss,
    #[serde(default = "default_linear_alpha")]
    pub alpha: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alpha_grid: Option<Vec<f64>>,
    pub valid_metric: LinearValidMetric,
    pub l1_ratio: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub huber_delta: Option<f64>,
    #[serde(default = "default_true")]
    pub standardize_features: bool,
    #[serde(default = "default_true")]
    pub fit_intercept: bool,
    /// `None` resolves to `false` for `Regularized` and `true` for `IcIrLinear`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_negative: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_decay_halflife: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clip_sigma: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shrinkage: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_factor_weights"
    )]
    pub weights: Option<BTreeMap<i64, f64>>,
    #[serde(default, skip_serializing_if = "is_default_missing_leg_policy")]
    pub missing_policy: MissingLegPolicy,
    pub min_valid_feature_ratio: f64,
    #[serde(default = "default_linear_max_iter")]
    pub max_iter: usize,
    #[serde(default = "default_linear_tol")]
    pub tol: f64,
}

impl Default for LinearTrainParams {
    fn default() -> Self {
        Self {
            method: LinearMethod::Regularized,
            loss: LinearLoss::Squared,
            alpha: default_linear_alpha(),
            alpha_grid: None,
            valid_metric: LinearValidMetric::RankIc,
            l1_ratio: 0.0,
            huber_delta: None,
            standardize_features: true,
            fit_intercept: true,
            non_negative: None,
            time_decay_halflife: None,
            clip_sigma: None,
            shrinkage: None,
            weights: None,
            missing_policy: MissingLegPolicy::ZeroFill,
            min_valid_feature_ratio: 0.0,
            max_iter: default_linear_max_iter(),
            tol: default_linear_tol(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CanonicalWeightEntry {
    id: i64,
    d_p: u32,
    d_q: u32,
    r_red: u64,
}

fn gcd_u64(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    a
}

fn decompose_shortest_decimal(w: f64) -> Option<(i8, i32, i32, u64)> {
    if !w.is_finite() || w == 0.0 {
        return None;
    }
    let sign = if w < 0.0 { -1 } else { 1 };
    let formatted = format!("{:e}", w.abs());
    let (mant, exp_str) = formatted.split_once('e')?;
    let exp: i32 = exp_str.parse().ok()?;
    let mut digits = 0_u64;
    let mut frac_digits = 0_i32;
    let mut seen_dot = false;
    for b in mant.bytes() {
        match b {
            b'.' => seen_dot = true,
            b'0'..=b'9' => {
                digits = digits.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
                if seen_dot {
                    frac_digits += 1;
                }
            }
            _ => return None,
        }
    }
    if digits == 0 {
        return None;
    }
    let e10 = exp - frac_digits;
    let p2 = digits.trailing_zeros() as i32;
    digits >>= p2 as u32;
    let mut p5 = 0_i32;
    while digits.is_multiple_of(5) {
        digits /= 5;
        p5 += 1;
    }
    Some((sign, p2 + e10, p5 + e10, digits))
}

fn canonical_positive_weight_ratios(raw: &BTreeMap<i64, f64>) -> Option<Vec<CanonicalWeightEntry>> {
    if raw.len() < 2 || raw.len() > 256 {
        return None;
    }
    let mut decomposed = Vec::with_capacity(raw.len());
    let mut p_min = i32::MAX;
    let mut q_min = i32::MAX;
    let mut g = 0_u64;
    for (&id, &w) in raw {
        if id <= 0 || !w.is_finite() || w <= 0.0 {
            return None;
        }
        let (_, p, q, r) = decompose_shortest_decimal(w)?;
        p_min = p_min.min(p);
        q_min = q_min.min(q);
        g = if g == 0 { r } else { gcd_u64(g, r) };
        decomposed.push((id, p, q, r));
    }
    let mut out = Vec::with_capacity(decomposed.len());
    for (id, p, q, r) in decomposed {
        out.push(CanonicalWeightEntry {
            id,
            d_p: (p - p_min) as u32,
            d_q: (q - q_min) as u32,
            r_red: r / g,
        });
    }
    Some(out)
}

fn checked_pow_u128(base: u128, mut exp: u32) -> Option<u128> {
    let mut acc = 1_u128;
    let mut factor = base;
    while exp > 0 {
        if exp & 1 == 1 {
            acc = acc.checked_mul(factor)?;
        }
        exp >>= 1;
        if exp > 0 {
            factor = factor.checked_mul(factor)?;
        }
    }
    Some(acc)
}

#[expect(
    clippy::float_arithmetic,
    reason = "exact integer ratio division to normalized f64 weights"
)]
fn normalized_from_exact_u128(entries: &[CanonicalWeightEntry]) -> Option<BTreeMap<i64, f64>> {
    let mut ints = Vec::with_capacity(entries.len());
    let mut sum = 0_u128;
    for e in entries {
        let p2 = checked_pow_u128(2, e.d_p)?;
        let p5 = checked_pow_u128(5, e.d_q)?;
        let c = u128::from(e.r_red).checked_mul(p2)?.checked_mul(p5)?;
        sum = sum.checked_add(c)?;
        ints.push((e.id, c));
    }
    let sum_f = sum as f64;
    let mut out = BTreeMap::new();
    for (id, c) in ints {
        let norm = (c as f64) / sum_f;
        if !norm.is_finite() || norm <= 0.0 {
            return None;
        }
        out.insert(id, norm);
    }
    Some(out)
}

fn frexp_normal(x: f64) -> (f64, i32) {
    let bits = x.to_bits();
    let exp = ((bits >> 52) & 0x7ff) as i32 - 1023;
    let mant = f64::from_bits((bits & 0x000f_ffff_ffff_ffff) | (1023_u64 << 52));
    (mant, exp)
}

#[expect(
    clippy::float_arithmetic,
    reason = "overflow-free exponent-split power of 5 for extreme fixed_weights ratios"
)]
fn pow5_scaled(mut q: u32) -> (f64, i32) {
    let (mut acc_m, mut acc_e) = (1.0_f64, 0_i32);
    let (mut base_m, mut base_e) = frexp_normal(5.0);
    while q > 0 {
        if q & 1 == 1 {
            let (m, e) = frexp_normal(acc_m * base_m);
            acc_m = m;
            acc_e += base_e + e;
        }
        q >>= 1;
        if q > 0 {
            let (m, e) = frexp_normal(base_m * base_m);
            base_m = m;
            base_e = base_e * 2 + e;
        }
    }
    (acc_m, acc_e)
}

#[expect(
    clippy::float_arithmetic,
    reason = "exact IEEE-754 power-of-two scaling for exponent-split normalization"
)]
fn scale_neg_pow2(mut x: f64, mut exp2: i32) -> f64 {
    let pow2_neg_512 = f64::from_bits(((1023 - 512) as u64) << 52);
    while exp2 <= -512 {
        x *= pow2_neg_512;
        exp2 += 512;
    }
    if exp2 != 0 {
        x *= f64::from_bits(((1023 + exp2) as u64) << 52);
    }
    x
}

#[expect(
    clippy::float_arithmetic,
    reason = "overflow-free exponent-split normalization for extreme fixed_weights ratios"
)]
fn normalized_from_exponent_split(entries: &[CanonicalWeightEntry]) -> Option<BTreeMap<i64, f64>> {
    let mut parts = Vec::with_capacity(entries.len());
    let mut max_e2 = i32::MIN;
    for e in entries {
        let (m5, e5) = pow5_scaled(e.d_q);
        let (mr, er) = frexp_normal(e.r_red as f64);
        let (m, ep) = frexp_normal(m5 * mr);
        let e2 = e5
            .checked_add(er)?
            .checked_add(ep)?
            .checked_add(i32::try_from(e.d_p).ok()?)?;
        max_e2 = max_e2.max(e2);
        parts.push((e.id, m, e2));
    }
    let mut scaled = Vec::with_capacity(parts.len());
    let mut sum = 0.0_f64;
    for (id, m, e2) in parts {
        let delta = e2 - max_e2;
        if delta < -1075 {
            return None;
        }
        let s = scale_neg_pow2(m, delta);
        if !s.is_finite() || s <= 0.0 {
            return None;
        }
        sum += s;
        scaled.push((id, s));
    }
    let mut out = BTreeMap::new();
    for (id, s) in scaled {
        let norm = s / sum;
        if !norm.is_finite() || norm <= 0.0 {
            return None;
        }
        out.insert(id, norm);
    }
    Some(out)
}

impl LinearTrainParams {
    pub fn resolved_huber_delta(&self) -> f64 {
        self.huber_delta.unwrap_or(DEFAULT_HUBER_DELTA)
    }

    pub fn resolved_non_negative(&self) -> bool {
        self.non_negative
            .unwrap_or(self.method == LinearMethod::IcIrLinear)
    }

    pub fn resolved_clip_sigma(&self) -> f64 {
        self.clip_sigma.unwrap_or(DEFAULT_WINSOR_CLIP_SIGMA)
    }

    pub fn resolved_shrinkage(&self) -> f64 {
        self.shrinkage.unwrap_or(DEFAULT_IC_IR_SHRINKAGE)
    }

    pub fn normalized_weights(&self) -> Option<BTreeMap<i64, f64>> {
        let raw = self.weights.as_ref()?;
        let entries = canonical_positive_weight_ratios(raw)?;
        if let Some(exact) = normalized_from_exact_u128(&entries) {
            return Some(exact);
        }
        normalized_from_exponent_split(&entries)
    }

    /// Exact shortest-decimal rational canonical representation of `weights`.
    /// Decomposes each finite non-zero weight via its unique shortest round-trip decimal
    /// (`format!("{:e}", w.abs())`) into `sign * 2^P * 5^Q * r` (`gcd(r, 10) = 1`, `r < 10^17`),
    /// then reduces by the exact rational GCD `2^P_min * 5^Q_min * gcd(r_i)`.
    /// This forms a true equivalence relation (no floating-point rounding bucket or epsilon
    /// threshold) shared directly with `normalized_weights()` so scaled-equivalent positive
    /// inputs (e.g. `4:43`, `8:86`, `0.4:4.3`, `59:81`, `0.59:0.81`) share identical dedup
    /// identity AND bit-exact normalized `f64` weights, while opposite signs and true
    /// near-neighbor ratio differences remain strictly distinct.
    pub fn canonical_weight_hash_entries(&self) -> BTreeMap<String, String> {
        let Some(raw) = self.weights.as_ref() else {
            return BTreeMap::new();
        };
        let mut p_min = i32::MAX;
        let mut q_min = i32::MAX;
        let mut g = 0_u64;
        let mut parsed = Vec::with_capacity(raw.len());
        for (&id, &w) in raw {
            let dec = decompose_shortest_decimal(w);
            if let Some((_, p, q, r)) = dec {
                p_min = p_min.min(p);
                q_min = q_min.min(q);
                g = if g == 0 { r } else { gcd_u64(g, r) };
            }
            parsed.push((id, w, dec));
        }
        let g = g.max(1);
        parsed
            .into_iter()
            .map(|(id, w, dec)| {
                let token = match dec {
                    Some((sign, p, q, r)) => format!(
                        "{}:{}:{}:{}",
                        if sign < 0 { "-" } else { "+" },
                        (p - p_min) as u32,
                        (q - q_min) as u32,
                        r / g
                    ),
                    None if w == 0.0 => "0".into(),
                    None => "non_finite".into(),
                };
                (id.to_string(), token)
            })
            .collect()
    }

    pub fn resolved_alpha_grid(&self) -> Vec<f64> {
        let mut grid = self.alpha_grid.clone().unwrap_or_else(|| vec![self.alpha]);
        grid.sort_by(|a, b| b.total_cmp(a));
        grid
    }

    pub fn validate(&self, valid_window: usize) -> Result<(), CombineTypeError> {
        if !(self.min_valid_feature_ratio.is_finite()
            && (0.0..=1.0).contains(&self.min_valid_feature_ratio))
        {
            return Err(CombineTypeError::InvalidConfig(
                "linear.min_valid_feature_ratio must be finite and in [0, 1]".into(),
            ));
        }
        if let Some(sigma) = self.clip_sigma {
            if !matches!(
                self.method,
                LinearMethod::WinsorZscore | LinearMethod::FixedWeights
            ) {
                return Err(CombineTypeError::InvalidConfig(
                    "linear.clip_sigma is only valid with linear.method=winsor_zscore or fixed_weights"
                        .into(),
                ));
            }
            if !(sigma.is_finite() && sigma > 0.0) {
                return Err(CombineTypeError::InvalidConfig(
                    "linear.clip_sigma must be finite and positive".into(),
                ));
            }
        }
        if let Some(shrinkage) = self.shrinkage {
            if self.method != LinearMethod::IcIrLinear {
                return Err(CombineTypeError::InvalidConfig(
                    "linear.shrinkage is only valid with linear.method=ic_ir_linear".into(),
                ));
            }
            if !(shrinkage.is_finite() && (0.0..=1.0).contains(&shrinkage)) {
                return Err(CombineTypeError::InvalidConfig(
                    "linear.shrinkage must be finite and in [0, 1]".into(),
                ));
            }
        }
        if self.weights.is_some() && self.method != LinearMethod::FixedWeights {
            return Err(CombineTypeError::InvalidConfig(
                "linear.weights is only valid with linear.method=fixed_weights".into(),
            ));
        }
        if self.missing_policy != MissingLegPolicy::ZeroFill
            && self.method != LinearMethod::FixedWeights
        {
            return Err(CombineTypeError::InvalidConfig(
                "linear.missing_policy is only valid with linear.method=fixed_weights".into(),
            ));
        }
        match self.method {
            LinearMethod::EqualRank | LinearMethod::WinsorZscore => {
                if self.alpha_grid.is_some()
                    || self.huber_delta.is_some()
                    || self.time_decay_halflife.is_some()
                    || self.non_negative.is_some()
                    || self.shrinkage.is_some()
                {
                    return Err(CombineTypeError::InvalidConfig(format!(
                        "linear.method={} does not support alpha_grid, huber_delta, time_decay_halflife, non_negative, or shrinkage",
                        self.method
                    )));
                }
                return Ok(());
            }
            LinearMethod::FixedWeights => {
                if self.alpha_grid.is_some()
                    || self.huber_delta.is_some()
                    || self.time_decay_halflife.is_some()
                    || self.non_negative.is_some()
                    || self.shrinkage.is_some()
                {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.method=fixed_weights does not support alpha_grid, huber_delta, time_decay_halflife, non_negative, or shrinkage"
                            .into(),
                    ));
                }
                let Some(weights) = &self.weights else {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.method=fixed_weights requires linear.weights".into(),
                    ));
                };
                if weights.len() < 2 || weights.len() > 256 {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.weights must contain between 2 and 256 factor entries".into(),
                    ));
                }
                let mut max_abs = 0.0_f64;
                for (&id, &w) in weights {
                    if id <= 0 {
                        return Err(CombineTypeError::InvalidConfig(format!(
                            "linear.weights factor id {id} must be positive"
                        )));
                    }
                    if !(w.is_finite() && w > 0.0) {
                        return Err(CombineTypeError::InvalidConfig(format!(
                            "linear.weights[#{id}] must be finite and positive"
                        )));
                    }
                    max_abs = max_abs.max(w.abs());
                }
                if !max_abs.is_finite() || max_abs <= 0.0 || self.normalized_weights().is_none() {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.weights dynamic range underflows or overflows during normalization"
                            .into(),
                    ));
                }
                return Ok(());
            }
            LinearMethod::IcIrLinear => {
                if self.alpha_grid.is_some() || self.huber_delta.is_some() {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.method=ic_ir_linear does not support alpha_grid or huber_delta"
                            .into(),
                    ));
                }
                if let Some(halflife) = self.time_decay_halflife
                    && !(halflife.is_finite() && halflife > 0.0)
                {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.time_decay_halflife must be finite and positive".into(),
                    ));
                }
                return Ok(());
            }
            LinearMethod::Regularized => {}
        }
        if !(self.alpha.is_finite() && self.alpha > 0.0) {
            return Err(CombineTypeError::InvalidConfig(
                "linear.alpha must be finite and positive".into(),
            ));
        }
        if !(self.l1_ratio.is_finite() && (0.0..=1.0).contains(&self.l1_ratio)) {
            return Err(CombineTypeError::InvalidConfig(
                "linear.l1_ratio must be finite and in [0, 1]".into(),
            ));
        }
        if let Some(delta) = self.huber_delta {
            if self.loss != LinearLoss::Huber {
                return Err(CombineTypeError::InvalidConfig(
                    "linear.huber_delta is only valid with linear.loss=huber".into(),
                ));
            }
            if !(delta.is_finite() && delta > 0.0) {
                return Err(CombineTypeError::InvalidConfig(
                    "linear.huber_delta must be finite and positive".into(),
                ));
            }
        }
        if let Some(grid) = &self.alpha_grid {
            if valid_window == 0 {
                return Err(CombineTypeError::InvalidConfig(
                    "linear.alpha_grid requires valid_window > 0".into(),
                ));
            }
            if grid.is_empty() || grid.len() > 32 {
                return Err(CombineTypeError::InvalidConfig(
                    "linear.alpha_grid must contain between 1 and 32 values".into(),
                ));
            }
            for (i, &val) in grid.iter().enumerate() {
                if !(val.is_finite() && val > 0.0) {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.alpha_grid values must be finite and positive".into(),
                    ));
                }
                if grid[..i].contains(&val) {
                    return Err(CombineTypeError::InvalidConfig(format!(
                        "duplicate linear.alpha_grid value {val}"
                    )));
                }
            }
        }
        if let Some(halflife) = self.time_decay_halflife
            && !(halflife.is_finite() && halflife > 0.0)
        {
            return Err(CombineTypeError::InvalidConfig(
                "linear.time_decay_halflife must be finite and positive".into(),
            ));
        }
        if !(1..=100_000).contains(&self.max_iter) {
            return Err(CombineTypeError::InvalidConfig(
                "linear.max_iter must be in 1..=100000".into(),
            ));
        }
        if !(self.tol.is_finite() && self.tol > 0.0 && self.tol < 1.0) {
            return Err(CombineTypeError::InvalidConfig(
                "linear.tol must be finite and in (0, 1)".into(),
            ));
        }
        Ok(())
    }
}

mod f64_bits {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(v.to_bits())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        Ok(f64::from_bits(u64::deserialize(d)?))
    }
}

mod f64_vec_bits {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(v: &[f64], s: S) -> Result<S::Ok, S::Error> {
        let bits: Vec<u64> = v.iter().map(|x| x.to_bits()).collect();
        bits.serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<f64>, D::Error> {
        let bits = Vec::<u64>::deserialize(d)?;
        Ok(bits.into_iter().map(f64::from_bits).collect())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LinearFoldModel {
    #[serde(with = "f64_bits")]
    pub intercept: f64,
    #[serde(with = "f64_vec_bits")]
    pub weights: Vec<f64>,
    #[serde(with = "f64_vec_bits")]
    pub feature_means: Vec<f64>,
    #[serde(with = "f64_vec_bits")]
    pub feature_scales: Vec<f64>,
    #[serde(with = "f64_bits")]
    pub selected_alpha: f64,
    #[serde(default, with = "f64_bits")]
    pub min_valid_feature_ratio: f64,
    #[serde(default, skip_serializing_if = "is_default_missing_leg_policy")]
    pub missing_policy: MissingLegPolicy,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LabelNeutralize {
    #[default]
    None,
    Sector,
    SectorSize,
}
impl fmt::Display for LabelNeutralize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::None => "none",
            Self::Sector => "sector",
            Self::SectorSize => "sector_size",
        })
    }
}
impl FromStr for LabelNeutralize {
    type Err = CombineTypeError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "none" => Ok(Self::None),
            "sector" => Ok(Self::Sector),
            "sector_size" => Ok(Self::SectorSize),
            _ => Err(CombineTypeError::InvalidConfig(format!(
                "invalid LabelNeutralize {value:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SampleWeightMode {
    #[default]
    Uniform,
    TopHeavy,
}
impl fmt::Display for SampleWeightMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Uniform => "uniform",
            Self::TopHeavy => "top_heavy",
        })
    }
}
impl FromStr for SampleWeightMode {
    type Err = CombineTypeError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "uniform" => Ok(Self::Uniform),
            "top_heavy" => Ok(Self::TopHeavy),
            _ => Err(CombineTypeError::InvalidConfig(format!(
                "invalid SampleWeightMode {value:?}"
            ))),
        }
    }
}
fn is_default_label_neutralize(v: &LabelNeutralize) -> bool {
    *v == LabelNeutralize::None
}
fn is_default_sample_weight_mode(v: &SampleWeightMode) -> bool {
    *v == SampleWeightMode::Uniform
}
fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

pub const DEFAULT_TS_NORM_WINDOW: usize = 240;
pub const DEFAULT_POST_NEUTRALIZE_LOOKBACK_DAYS: usize = 20;
pub const MIN_POST_NEUTRALIZE_LOOKBACK_DAYS: usize = 5;
pub const MAX_POST_NEUTRALIZE_LOOKBACK_DAYS: usize = 250;

fn default_post_neutralize_lookback_days() -> usize {
    DEFAULT_POST_NEUTRALIZE_LOOKBACK_DAYS
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostNeutralizeStyle {
    Vol,
    Size,
    VolSize,
}

impl PostNeutralizeStyle {
    pub fn has_size(self) -> bool {
        matches!(self, Self::Size | Self::VolSize)
    }

    pub fn has_vol(self) -> bool {
        matches!(self, Self::Vol | Self::VolSize)
    }

    pub fn default_controls(self) -> PostNeutralizeControls {
        if self.has_size() {
            PostNeutralizeControls::Sector
        } else {
            PostNeutralizeControls::SectorSize
        }
    }
}

impl fmt::Display for PostNeutralizeStyle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Vol => "vol",
            Self::Size => "size",
            Self::VolSize => "vol_size",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostNeutralizeControls {
    #[default]
    SectorSize,
    None,
    Sector,
}

impl fmt::Display for PostNeutralizeControls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SectorSize => "sector_size",
            Self::None => "none",
            Self::Sector => "sector",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PostNeutralizeConfig {
    pub style: PostNeutralizeStyle,
    pub lookback_days: usize,
    pub strength: f64,
    pub controls: PostNeutralizeControls,
}

impl<'de> Deserialize<'de> for PostNeutralizeConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Input {
            style: PostNeutralizeStyle,
            #[serde(default = "default_post_neutralize_lookback_days")]
            lookback_days: usize,
            strength: f64,
            controls: Option<PostNeutralizeControls>,
        }
        let input = Input::deserialize(deserializer)?;
        Ok(Self {
            style: input.style,
            lookback_days: input.lookback_days,
            strength: input.strength,
            controls: input
                .controls
                .unwrap_or_else(|| input.style.default_controls()),
        })
    }
}

impl PostNeutralizeConfig {
    pub fn needs_circ_cap(&self) -> bool {
        self.style.has_size() || self.controls == PostNeutralizeControls::SectorSize
    }

    pub fn warmup_days(&self) -> usize {
        if self.style.has_vol() {
            self.lookback_days
        } else {
            0
        }
    }

    pub fn validate_for_universe(&self, universe: &UniverseSpec) -> Result<(), CombineTypeError> {
        self.validate()?;
        self.check_universe(universe)
    }

    fn check_universe(&self, universe: &UniverseSpec) -> Result<(), CombineTypeError> {
        if self.style.has_size() && *universe == UniverseSpec::AllEtf {
            return Err(CombineTypeError::InvalidConfig(
                "post_neutralize.style size and vol_size are not supported for all-etf".into(),
            ));
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), CombineTypeError> {
        if self.style.has_size() && self.controls == PostNeutralizeControls::SectorSize {
            return Err(CombineTypeError::InvalidConfig(
                "post_neutralize.controls sector_size conflicts with style size or vol_size".into(),
            ));
        }
        if !(MIN_POST_NEUTRALIZE_LOOKBACK_DAYS..=MAX_POST_NEUTRALIZE_LOOKBACK_DAYS)
            .contains(&self.lookback_days)
        {
            return Err(CombineTypeError::InvalidConfig(format!(
                "post_neutralize.lookback_days must be in {MIN_POST_NEUTRALIZE_LOOKBACK_DAYS}..={MAX_POST_NEUTRALIZE_LOOKBACK_DAYS}"
            )));
        }
        if !(self.strength.is_finite() && self.strength > 0.0 && self.strength <= 1.0) {
            return Err(CombineTypeError::InvalidConfig(
                "post_neutralize.strength must be finite and in (0, 1]".into(),
            ));
        }
        Ok(())
    }
}

impl fmt::Display for PostNeutralizeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(lookback={}, strength={}, controls={})",
            self.style, self.lookback_days, self.strength, self.controls
        )
    }
}

pub const COMBINE_CONFIG_FIELDS: &[&str] = &[
    "window_mode",
    "train_window",
    "valid_window",
    "retrain_every",
    "embargo_days",
    "label_horizon",
    "label_mode",
    "preprocess",
    "feature_neutralize",
    "label_neutralize",
    "sample_weight_mode",
    "ensemble_seeds",
    "signal_ema_halflife",
    "post_neutralize",
    "scope_universe",
    "sample_filter",
    "rank_within_filtered",
    "predict_scope",
    "extra_factor_ids",
    "ts_zscore_factor_ids",
    "ts_norm_window",
    "monotone_by_factor",
    "vol_halflife_bars",
    "lgbm",
    "linear",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CombineConfig {
    pub window_mode: WindowMode,
    pub train_window: usize,
    pub valid_window: usize,
    pub retrain_every: usize,
    pub embargo_days: Option<usize>,
    pub label_horizon: usize,
    pub label_mode: LabelMode,
    pub preprocess: FeaturePreprocess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_neutralize: Option<FeatureNeutralizeConfig>,
    #[serde(default, skip_serializing_if = "is_default_label_neutralize")]
    pub label_neutralize: LabelNeutralize,
    #[serde(default, skip_serializing_if = "is_default_sample_weight_mode")]
    pub sample_weight_mode: SampleWeightMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ensemble_seeds: Option<Vec<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_ema_halflife: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub post_neutralize: Option<PostNeutralizeConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope_universe: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sample_filter: Option<Box<crate::combine::SampleFilter>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank_within_filtered: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predict_scope: Option<crate::combine::PredictScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_factor_ids: Option<Vec<i64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_zscore_factor_ids: Option<Vec<i64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_norm_window: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monotone_by_factor: Option<BTreeMap<i64, i8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vol_halflife_bars: Option<usize>,
    pub lgbm: TrainParams,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linear: Option<LinearTrainParams>,
}

impl Default for CombineConfig {
    fn default() -> Self {
        Self {
            window_mode: WindowMode::Rolling,
            train_window: 240,
            valid_window: 40,
            retrain_every: 20,
            embargo_days: None,
            label_horizon: 5,
            label_mode: LabelMode::CsRank,
            preprocess: FeaturePreprocess::CsZscore,
            feature_neutralize: None,
            label_neutralize: LabelNeutralize::None,
            sample_weight_mode: SampleWeightMode::Uniform,
            ensemble_seeds: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            scope_universe: None,
            sample_filter: None,
            rank_within_filtered: None,
            predict_scope: None,
            extra_factor_ids: None,
            ts_zscore_factor_ids: None,
            ts_norm_window: None,
            monotone_by_factor: None,
            vol_halflife_bars: None,
            lgbm: TrainParams::default(),
            linear: None,
        }
    }
}

impl CombineConfig {
    pub fn model_kind(&self) -> CombineModelKind {
        if self.linear.is_some() {
            CombineModelKind::Linear
        } else {
            CombineModelKind::Lgbm
        }
    }

    pub fn is_linear(&self) -> bool {
        self.linear.is_some()
    }

    pub fn linear_method(&self) -> Option<LinearMethod> {
        self.linear.as_ref().map(|l| l.method)
    }

    pub fn is_zero_param_linear(&self) -> bool {
        matches!(
            self.linear_method(),
            Some(LinearMethod::EqualRank | LinearMethod::WinsorZscore | LinearMethod::FixedWeights)
        )
    }

    pub fn is_fixed_weights(&self) -> bool {
        self.linear_method() == Some(LinearMethod::FixedWeights)
    }

    pub fn auto_name_prefix(&self) -> &'static str {
        let Some(linear) = &self.linear else {
            return "lgbm";
        };
        match linear.method {
            LinearMethod::EqualRank => "eqrank",
            LinearMethod::WinsorZscore => "wzscore",
            LinearMethod::IcIrLinear => "icir",
            LinearMethod::FixedWeights => "fw",
            LinearMethod::Regularized => match linear.loss {
                LinearLoss::Huber => "huber",
                LinearLoss::Squared => {
                    if linear.l1_ratio > 0.0 {
                        "enet"
                    } else {
                        "ridge"
                    }
                }
            },
        }
    }

    pub fn auto_name_base(&self, feature_count: usize) -> String {
        let prefix = self.auto_name_prefix();
        if self.is_zero_param_linear() {
            format!("{prefix}_f{feature_count}_v")
        } else {
            format!("{prefix}_{}d_f{feature_count}_v", self.label_horizon)
        }
    }

    pub fn effective_preprocess(&self) -> FeaturePreprocess {
        match self.linear_method() {
            Some(LinearMethod::EqualRank) => FeaturePreprocess::CsRank,
            Some(LinearMethod::WinsorZscore) => FeaturePreprocess::CsZscore,
            _ => self.preprocess,
        }
    }

    pub fn effective_winsor_clip_sigma(&self) -> Option<f64> {
        self.linear
            .as_ref()
            .filter(|l| {
                l.method == LinearMethod::WinsorZscore
                    || (l.method == LinearMethod::FixedWeights
                        && self.preprocess == FeaturePreprocess::CsZscore)
            })
            .map(LinearTrainParams::resolved_clip_sigma)
    }

    /// Canonical config view shared by `combo_hash` (for linear models without rolling/extra/column
    /// overrides) and enqueue-time duplicate matching (`canonical_dedup_key`).
    pub fn linear_config_hash_view(&self) -> serde_json::Value {
        let mut view = if self.is_fixed_weights() {
            let linear = self.linear.as_ref().expect("fixed_weights has linear");
            let normalized = linear.canonical_weight_hash_entries();
            serde_json::json!({
                "effective_preprocess": self.effective_preprocess(),
                "winsor_clip_sigma": self.effective_winsor_clip_sigma(),
                "signal_ema_halflife": self.signal_ema_halflife,
                "sample_filter": self.sample_filter,
                "rank_within_filtered": self.rank_within_filtered,
                "predict_scope": self.predict_scope,
                "linear": {
                    "method": LinearMethod::FixedWeights,
                    "weights": normalized,
                    "missing_policy": linear.missing_policy,
                    "min_valid_feature_ratio": linear.min_valid_feature_ratio,
                },
            })
        } else if self.is_zero_param_linear() {
            serde_json::json!({
                "effective_preprocess": self.effective_preprocess(),
                "winsor_clip_sigma": self.effective_winsor_clip_sigma(),
                "signal_ema_halflife": self.signal_ema_halflife,
                "sample_filter": self.sample_filter,
                "rank_within_filtered": self.rank_within_filtered,
                "predict_scope": self.predict_scope,
                "linear": self.linear,
            })
        } else {
            serde_json::json!({
                "window_mode": self.window_mode,
                "train_window": self.train_window,
                "valid_window": self.valid_window,
                "retrain_every": self.retrain_every,
                "embargo_days": self.embargo_days,
                "label_horizon": self.label_horizon,
                "label_mode": self.label_mode,
                "preprocess": self.effective_preprocess(),
                "winsor_clip_sigma": self.effective_winsor_clip_sigma(),
                "label_neutralize": self.label_neutralize,
                "sample_weight_mode": self.sample_weight_mode,
                "signal_ema_halflife": self.signal_ema_halflife,
                "sample_filter": self.sample_filter,
                "rank_within_filtered": self.rank_within_filtered,
                "predict_scope": self.predict_scope,
                "ts_norm_window": self.ts_norm_window,
                "vol_halflife_bars": self.vol_halflife_bars,
                "linear": self.linear,
            })
        };
        if let Some(scope) = &self.scope_universe {
            view["scope_universe"] = serde_json::Value::String(scope.clone());
        }
        if let Some(feature) = &self.feature_neutralize {
            view["feature_neutralize"] = serde_json::json!(feature);
            view["feature_neutralize_version"] = FEATURE_NEUTRALIZE_VERSION.into();
        }
        if let Some(pn) = &self.post_neutralize {
            view.as_object_mut()
                .expect("linear hash view is object")
                .insert(
                    "post_neutralize".into(),
                    serde_json::to_value(pn).expect("serializable post_neutralize"),
                );
        }
        view
    }

    /// Canonical serialized identity key for enqueue-time duplicate checks and stale-fee model reuse.
    pub fn canonical_dedup_key(&self) -> Result<String, serde_json::Error> {
        let mut config = self.clone();
        if config.sample_filter.is_some() || config.scope_universe.is_some() {
            config.predict_scope = Some(config.predict_scope.unwrap_or_default());
            config.rank_within_filtered = Some(config.rank_within_filtered.unwrap_or(true));
        } else {
            config.predict_scope = None;
            config.rank_within_filtered = None;
        }
        config.ts_norm_window = (config.has_ts_zscore_factors()
            || config.effective_preprocess() == FeaturePreprocess::TsZscore)
            .then(|| config.resolved_ts_norm_window());
        if config.label_mode != LabelMode::VolScaledReturn {
            config.vol_halflife_bars = None;
        }
        config.embargo_days = Some(config.resolved_embargo());
        if let Some(linear) = &mut config.linear {
            match linear.method {
                LinearMethod::FixedWeights => {
                    // `linear_config_hash_view()` canonicalizes scaled weights, clip_sigma,
                    // missing_policy, and min_valid_feature_ratio directly.
                }
                LinearMethod::EqualRank | LinearMethod::WinsorZscore => {
                    *linear = LinearTrainParams {
                        method: linear.method,
                        clip_sigma: (linear.method == LinearMethod::WinsorZscore)
                            .then(|| linear.resolved_clip_sigma()),
                        min_valid_feature_ratio: linear.min_valid_feature_ratio,
                        ..Default::default()
                    };
                }
                LinearMethod::IcIrLinear => {
                    *linear = LinearTrainParams {
                        method: linear.method,
                        shrinkage: Some(linear.resolved_shrinkage()),
                        non_negative: Some(linear.resolved_non_negative()),
                        min_valid_feature_ratio: linear.min_valid_feature_ratio,
                        time_decay_halflife: linear.time_decay_halflife,
                        ..Default::default()
                    };
                }
                LinearMethod::Regularized => {
                    linear.non_negative = Some(linear.resolved_non_negative());
                    if linear.loss == LinearLoss::Huber {
                        linear.huber_delta = Some(linear.resolved_huber_delta());
                    }
                    let grid = linear.resolved_alpha_grid();
                    linear.alpha = grid.first().copied().unwrap_or(linear.alpha);
                    linear.alpha_grid = Some(grid);
                }
            }
            return serde_json::to_string(&(
                "linear",
                config.linear_config_hash_view(),
                &config.extra_factor_ids,
                &config.ts_zscore_factor_ids,
                config.ts_norm_window,
            ));
        }
        if config.ensemble_seeds.is_some() {
            config.lgbm.seed = 0;
        }
        if config.lgbm.objective == Objective::LambdaRank {
            config.lgbm.lambdarank_truncation_level.get_or_insert(30);
        }
        if config.valid_window == 0 {
            config.lgbm.early_stopping_rounds = 0;
        }
        if config.feature_neutralize.is_some() {
            return serde_json::to_string(&("lgbm", config, FEATURE_NEUTRALIZE_VERSION));
        }
        serde_json::to_string(&("lgbm", config))
    }

    pub fn resolved_seeds(&self) -> Result<Vec<i32>, CombineTypeError> {
        if self.is_linear() {
            return Ok(vec![0]);
        }
        let Some(seeds) = &self.ensemble_seeds else {
            return Ok(vec![self.lgbm.seed]);
        };
        if seeds.is_empty() || seeds.len() > 8 {
            return Err(CombineTypeError::InvalidConfig(
                "ensemble_seeds must contain between 1 and 8 seeds".into(),
            ));
        }
        let mut out = Vec::with_capacity(seeds.len());
        for &seed in seeds {
            let value = i32::try_from(seed).map_err(|_| {
                CombineTypeError::InvalidConfig(format!(
                    "ensemble seed {seed} cannot fit in nonnegative i32"
                ))
            })?;
            if out.contains(&value) {
                return Err(CombineTypeError::InvalidConfig(format!(
                    "duplicate ensemble seed {value}"
                )));
            }
            out.push(value);
        }
        Ok(out)
    }
    pub fn sampling(&self) -> Option<Sampling> {
        (self.sample_filter.is_some() || self.scope_universe.is_some()).then(|| Sampling {
            scope_universe: self.scope_universe.clone(),
            filter: self.sample_filter.clone().unwrap_or_default(),
            rank_within_filtered: self.rank_within_filtered.unwrap_or(true),
            predict_scope: self.predict_scope.unwrap_or_default(),
        })
    }
    pub fn resolved_ts_norm_window(&self) -> usize {
        self.ts_norm_window.unwrap_or(DEFAULT_TS_NORM_WINDOW)
    }

    pub fn has_extra_factors(&self) -> bool {
        self.extra_factor_ids
            .as_ref()
            .is_some_and(|ids| !ids.is_empty())
    }

    pub fn has_ts_zscore_factors(&self) -> bool {
        self.ts_zscore_factor_ids
            .as_ref()
            .is_some_and(|ids| !ids.is_empty())
    }

    pub fn projection(&self) -> Projection {
        Projection {
            preprocess: self.effective_preprocess(),
            feature_neutralize: self.feature_neutralize.clone(),
            sampling: self.sampling(),
            signal_ema_halflife: self.signal_ema_halflife,
            post_neutralize: self.post_neutralize.clone(),
            winsor_clip_sigma: self.effective_winsor_clip_sigma(),
            ts_zscore_col_indices: Vec::new(),
            ts_norm_window: self
                .has_ts_zscore_factors()
                .then(|| self.resolved_ts_norm_window()),
        }
    }
    pub fn resolved_embargo(&self) -> usize {
        self.embargo_days
            .unwrap_or_else(|| self.label_horizon.saturating_add(1))
    }

    pub fn required_history_days(&self) -> usize {
        self.checked_history_days().unwrap_or(usize::MAX)
    }

    fn checked_history_days(&self) -> Option<usize> {
        if self.is_zero_param_linear() {
            return Some(0);
        }
        let embargo = self.resolved_embargo();
        let history = self.train_window.checked_add(embargo)?;
        if self.valid_window == 0 {
            Some(history)
        } else {
            history.checked_add(self.valid_window)?.checked_add(embargo)
        }
    }

    pub fn validate_for_universe(&self, universe: &UniverseSpec) -> Result<(), CombineTypeError> {
        self.validate()?;
        if let Some(feature) = &self.feature_neutralize {
            feature.check_universe(universe)?;
        }
        if self.scope_universe.is_some() && *universe != UniverseSpec::AllStock {
            return Err(CombineTypeError::InvalidConfig(
                "scope_universe requires an all-stock parent".into(),
            ));
        }
        if let Some(pn) = &self.post_neutralize {
            pn.check_universe(universe)?;
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), CombineTypeError> {
        if let Some(feature) = &self.feature_neutralize {
            feature.validate()?;
            if self.preprocess == FeaturePreprocess::TsZscore {
                return Err(CombineTypeError::InvalidConfig(
                    "feature_neutralize conflicts with preprocess=ts_zscore".into(),
                ));
            }
            if self.label_mode == LabelMode::VolScaledReturn {
                return Err(CombineTypeError::InvalidConfig(
                    "feature_neutralize conflicts with label_mode=vol_scaled_return".into(),
                ));
            }
        }
        if !self.is_zero_param_linear() {
            for (value, name) in [
                (self.train_window, "train_window"),
                (self.retrain_every, "retrain_every"),
                (self.label_horizon, "label_horizon"),
            ] {
                if value == 0 {
                    return Err(CombineTypeError::InvalidConfig(format!(
                        "{name} must be positive"
                    )));
                }
            }
            if self.resolved_embargo() <= self.label_horizon {
                return Err(CombineTypeError::InvalidConfig(
                    "embargo_days must be at least label_horizon + 1".into(),
                ));
            }
            if self.checked_history_days().is_none() {
                return Err(CombineTypeError::InvalidConfig(
                    "required history exceeds the supported range".into(),
                ));
            }
        }
        if let Some(sampling) = self.sampling() {
            sampling.validate()?;
            if self.sample_filter.is_none() && self.rank_within_filtered == Some(false) {
                return Err(CombineTypeError::InvalidConfig(
                    "rank_within_filtered=false requires sample_filter".into(),
                ));
            }
        } else if self.rank_within_filtered == Some(false)
            || self.predict_scope == Some(PredictScope::All)
        {
            return Err(CombineTypeError::InvalidConfig(
                "non-default rank_within_filtered or predict_scope requires sample_filter".into(),
            ));
        }
        if let Some(halflife) = self.signal_ema_halflife
            && !(halflife.is_finite() && halflife > 0.0)
        {
            return Err(CombineTypeError::InvalidConfig(
                "signal_ema_halflife must be finite and positive".into(),
            ));
        }
        if let Some(post_neutralize) = &self.post_neutralize {
            post_neutralize.validate()?;
            if self.preprocess == FeaturePreprocess::TsZscore
                || self.label_mode == LabelMode::VolScaledReturn
            {
                return Err(CombineTypeError::InvalidConfig(
                    "post_neutralize is only supported for cross-sectional combine".into(),
                ));
            }
        }
        if let Some(extra_ids) = &self.extra_factor_ids {
            if extra_ids.is_empty() || extra_ids.len() > 32 {
                return Err(CombineTypeError::InvalidConfig(
                    "extra_factor_ids must contain between 1 and 32 factor IDs".into(),
                ));
            }
            for (i, &id) in extra_ids.iter().enumerate() {
                if id <= 0 {
                    return Err(CombineTypeError::InvalidConfig(
                        "extra_factor_ids must contain only positive integers".into(),
                    ));
                }
                if extra_ids[..i].contains(&id) {
                    return Err(CombineTypeError::InvalidConfig(format!(
                        "duplicate extra factor id {id}"
                    )));
                }
            }
        }
        if let Some(ts_ids) = &self.ts_zscore_factor_ids {
            if ts_ids.is_empty() || ts_ids.len() > 256 {
                return Err(CombineTypeError::InvalidConfig(
                    "ts_zscore_factor_ids must contain between 1 and 256 factor IDs".into(),
                ));
            }
            for (i, &id) in ts_ids.iter().enumerate() {
                if id <= 0 {
                    return Err(CombineTypeError::InvalidConfig(
                        "ts_zscore_factor_ids must contain only positive integers".into(),
                    ));
                }
                if ts_ids[..i].contains(&id) {
                    return Err(CombineTypeError::InvalidConfig(format!(
                        "duplicate ts_zscore factor id {id}"
                    )));
                }
            }
            let win = self.resolved_ts_norm_window();
            if !(10..=2500).contains(&win) {
                return Err(CombineTypeError::InvalidConfig(
                    "ts_norm_window for ts_zscore_factor_ids must be in 10..=2500".into(),
                ));
            }
        }
        if let Some(linear) = &self.linear {
            if self.ensemble_seeds.is_some() {
                return Err(CombineTypeError::InvalidConfig(
                    "ensemble_seeds is not supported for linear combine models".into(),
                ));
            }
            if matches!(
                linear.method,
                LinearMethod::EqualRank
                    | LinearMethod::WinsorZscore
                    | LinearMethod::IcIrLinear
                    | LinearMethod::FixedWeights
            ) && (self.preprocess == FeaturePreprocess::TsZscore
                || self.label_mode == LabelMode::VolScaledReturn)
            {
                return Err(CombineTypeError::InvalidConfig(format!(
                    "linear.method={} only supports cross-sectional combine",
                    linear.method
                )));
            }
            if linear.method == LinearMethod::FixedWeights {
                if !matches!(
                    self.preprocess,
                    FeaturePreprocess::CsZscore | FeaturePreprocess::CsRank
                ) {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.method=fixed_weights requires preprocess=cs_zscore or cs_rank"
                            .into(),
                    ));
                }
                if linear.clip_sigma.is_some() && self.preprocess != FeaturePreprocess::CsZscore {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.clip_sigma is only valid with preprocess=cs_zscore for fixed_weights"
                            .into(),
                    ));
                }
                if self.has_extra_factors() || self.has_ts_zscore_factors() {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.method=fixed_weights does not support extra_factor_ids or ts_zscore_factor_ids"
                            .into(),
                    ));
                }
                if self.scope_universe.is_some()
                    || self.sample_filter.is_some()
                    || self.rank_within_filtered.is_some()
                    || self.predict_scope.is_some()
                {
                    return Err(CombineTypeError::InvalidConfig(
                        "linear.method=fixed_weights does not support sample_filter, rank_within_filtered, predict_scope or scope_universe"
                            .into(),
                    ));
                }
            }
            if self.lgbm.monotone_constraints.is_some() || self.monotone_by_factor.is_some() {
                return Err(CombineTypeError::InvalidConfig(
                    "monotone constraints are not supported for linear combine models".into(),
                ));
            }
            linear.validate(self.valid_window)?;
            return Ok(());
        }
        if let Some(mono) = &self.monotone_by_factor {
            if self.lgbm.monotone_constraints.is_some() {
                return Err(CombineTypeError::InvalidConfig(
                    "cannot specify both monotone_by_factor and lgbm.monotone_constraints".into(),
                ));
            }
            if mono.is_empty() {
                return Err(CombineTypeError::InvalidConfig(
                    "monotone_by_factor must not be empty".into(),
                ));
            }
            for (&id, &v) in mono {
                if id <= 0 {
                    return Err(CombineTypeError::InvalidConfig(
                        "monotone_by_factor keys must be positive factor IDs".into(),
                    ));
                }
                if !(-1..=1).contains(&v) {
                    return Err(CombineTypeError::InvalidConfig(
                        "monotone_by_factor values must be -1, 0, or 1".into(),
                    ));
                }
            }
        }
        self.resolved_seeds()?;
        if self.lgbm.objective.is_ranking() && self.sample_weight_mode != SampleWeightMode::Uniform
        {
            return Err(CombineTypeError::InvalidConfig(
                "ranking objectives only support uniform sample_weight_mode".into(),
            ));
        }
        self.lgbm.validate()?;
        Ok(())
    }
}
#[derive(Debug, Clone)]
pub struct CombineInputFactor {
    pub id: Option<i64>,
    pub name: String,
    pub spec: FactorSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CombineFactorMeta {
    pub id: Option<i64>,
    pub name: String,
    pub expr_hash: String,
    pub warmup_days: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FoldSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_neutralize: Option<FeatureNeutralizeSummary>,
    pub fold_index: usize,
    pub train_start: TradeDate,
    pub train_end: TradeDate,
    #[serde(default)]
    pub valid_start: Option<TradeDate>,
    #[serde(default)]
    pub valid_end: Option<TradeDate>,
    pub pred_start: TradeDate,
    pub pred_end: TradeDate,
    pub train_samples: usize,
    pub valid_samples: usize,
    pub pred_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<crate::combine::PoolSummary>,
    pub iterations_run: usize,
    pub best_iteration: usize,
    pub best_valid_loss: Option<f64>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub neutralize_fallbacks: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub member_best_iterations: Vec<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_alpha: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_features: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_seq: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldMemberModel {
    pub seed: i32,
    pub best_iteration: usize,
    pub model_str: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FoldModelSnapshot {
    pub fold_index: usize,
    pub pred_start: TradeDate,
    pub pred_end: TradeDate,
    pub best_iteration: usize,
    pub model_str: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<FoldMemberModel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linear: Option<LinearFoldModel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_input_indices: Option<Vec<u16>>,
}

impl FoldModelSnapshot {
    pub fn member_models(&self) -> Vec<(Option<i32>, usize, &str)> {
        if self.members.is_empty() {
            vec![(None, self.best_iteration, self.model_str.as_str())]
        } else {
            self.members
                .iter()
                .map(|m| (Some(m.seed), m.best_iteration, m.model_str.as_str()))
                .collect()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LgbmFoldMeta {
    pub fold_index: usize,
    pub pred_start: TradeDate,
    pub pred_end: TradeDate,
    pub best_iteration: usize,
}

#[cfg(feature = "codec")]
#[derive(Serialize, Deserialize)]
struct ModelBundle<T> {
    version: u32,
    folds: T,
}

const MODEL_BUNDLE_VERSION_V1: u32 = 1;
const MODEL_BUNDLE_VERSION_V2: u32 = 2;
const MODEL_BUNDLE_VERSION_V3: u32 = 3;

fn bundle_error(error: impl fmt::Display) -> CombineTypeError {
    CombineTypeError::InvalidConfig(format!("invalid fold model bundle: {error}"))
}

pub fn validate_linear_fold_model(model: &LinearFoldModel) -> Result<usize, CombineTypeError> {
    let f = model.weights.len();
    if f < 2 || model.feature_means.len() != f || model.feature_scales.len() != f {
        return Err(bundle_error(
            "linear fold model requires matching feature arrays of length >= 2",
        ));
    }
    if !model.intercept.is_finite()
        || !model.selected_alpha.is_finite()
        || model.selected_alpha < 0.0
        || !model.min_valid_feature_ratio.is_finite()
        || !(0.0..=1.0).contains(&model.min_valid_feature_ratio)
    {
        return Err(bundle_error("invalid linear fold model scalar metadata"));
    }
    for j in 0..f {
        let w = model.weights[j];
        let m = model.feature_means[j];
        let s = model.feature_scales[j];
        if !w.is_finite() || !m.is_finite() || !s.is_finite() || s < 0.0 {
            return Err(bundle_error(
                "non-finite or negative linear model parameter",
            ));
        }
        if s == 0.0 && w != 0.0 {
            return Err(bundle_error(
                "inactive linear feature (scale=0) must have zero weight",
            ));
        }
    }
    Ok(f)
}

fn validate_active_indices(indices: &[u16]) -> Result<(), CombineTypeError> {
    if indices.len() < 2 {
        return Err(bundle_error(
            "active_input_indices must contain at least 2 feature indices",
        ));
    }
    let mut sorted = indices.to_vec();
    sorted.sort_unstable();
    if sorted.windows(2).any(|w| w[0] == w[1]) {
        return Err(bundle_error(
            "active_input_indices must not contain duplicates",
        ));
    }
    Ok(())
}

pub fn validate_fold_models(folds: &[FoldModelSnapshot]) -> Result<u32, CombineTypeError> {
    let Some(first) = folds.first() else {
        return Err(bundle_error("empty folds"));
    };
    for fold in folds {
        if let Some(indices) = &fold.active_input_indices {
            validate_active_indices(indices)?;
        }
    }
    if let Some(first_linear) = &first.linear {
        let expected_features = validate_linear_fold_model(first_linear)?;
        for fold in folds {
            if !fold.members.is_empty() || !fold.model_str.is_empty() {
                return Err(bundle_error(
                    "linear fold snapshot must not carry LightGBM model data",
                ));
            }
            let Some(linear) = &fold.linear else {
                return Err(bundle_error("missing linear payload in fold snapshot"));
            };
            let f = validate_linear_fold_model(linear)?;
            if let Some(indices) = &fold.active_input_indices {
                if f != indices.len() {
                    return Err(bundle_error(
                        "linear feature dimension must match active_input_indices length",
                    ));
                }
            } else if f != expected_features {
                return Err(bundle_error(
                    "linear feature dimension mismatch across folds",
                ));
            }
        }
        return Ok(MODEL_BUNDLE_VERSION_V3);
    }
    if first.members.is_empty() {
        for fold in folds {
            if fold.linear.is_some() || !fold.members.is_empty() || fold.model_str.is_empty() {
                return Err(bundle_error(
                    "inconsistent or empty single-model fold snapshot",
                ));
            }
        }
        return Ok(MODEL_BUNDLE_VERSION_V1);
    }
    let expected_seeds: Vec<i32> = first.members.iter().map(|m| m.seed).collect();
    for (i, &seed) in expected_seeds.iter().enumerate() {
        if seed < 0 || expected_seeds[..i].contains(&seed) {
            return Err(bundle_error("invalid or duplicate ensemble member seed"));
        }
    }
    for fold in folds {
        if fold.linear.is_some() || fold.members.len() != expected_seeds.len() {
            return Err(bundle_error("ensemble member count mismatch across folds"));
        }
        for (member, &expected_seed) in fold.members.iter().zip(&expected_seeds) {
            if member.seed != expected_seed || member.model_str.is_empty() {
                return Err(bundle_error("ensemble member seed mismatch or empty model"));
            }
        }
    }
    Ok(MODEL_BUNDLE_VERSION_V2)
}

#[cfg(feature = "codec")]
pub const MAX_FOLD_MODELS_JSON_BYTES: usize = 512 * 1024 * 1024;

#[cfg(feature = "codec")]
pub fn encode_fold_models_blob(folds: &[FoldModelSnapshot]) -> Result<Vec<u8>, CombineTypeError> {
    let version = validate_fold_models(folds)?;
    let json = serde_json::to_vec(&ModelBundle { version, folds }).map_err(bundle_error)?;
    zstd::stream::encode_all(json.as_slice(), 3).map_err(bundle_error)
}

#[cfg(feature = "codec")]
fn decode_fold_models_blob_with_limit(
    bytes: &[u8],
    max_bytes: usize,
) -> Result<Vec<FoldModelSnapshot>, CombineTypeError> {
    use std::io::Read;
    let cursor = std::io::Cursor::new(bytes);
    let mut decoder = zstd::stream::read::Decoder::with_buffer(cursor).map_err(bundle_error)?;
    let mut json = Vec::new();
    decoder
        .by_ref()
        .take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut json)
        .map_err(bundle_error)?;
    if json.len() > max_bytes {
        return Err(bundle_error(
            "fold model bundle exceeds maximum decompressed size",
        ));
    }
    let mut probe = [0u8; 1];
    if decoder.read(&mut probe).map_err(bundle_error)? != 0 {
        return Err(bundle_error("fold model bundle has trailing bytes"));
    }
    let cursor = decoder.finish();
    if cursor.position() as usize != bytes.len() {
        return Err(bundle_error("zstd stream has trailing data"));
    }
    let bundle: ModelBundle<Vec<FoldModelSnapshot>> =
        serde_json::from_slice(&json).map_err(bundle_error)?;
    let expected_version = validate_fold_models(&bundle.folds)?;
    if bundle.version != expected_version {
        return Err(bundle_error(format!(
            "unsupported version {} for bundle shape (expected {expected_version})",
            bundle.version
        )));
    }
    Ok(bundle.folds)
}

#[cfg(feature = "codec")]
pub fn decode_fold_models_blob(bytes: &[u8]) -> Result<Vec<FoldModelSnapshot>, CombineTypeError> {
    decode_fold_models_blob_with_limit(bytes, MAX_FOLD_MODELS_JSON_BYTES)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeatureImportanceRow {
    #[serde(default)]
    pub active_folds: usize,
    #[serde(default)]
    pub total_folds: usize,
    pub factor_id: Option<i64>,
    pub name: String,
    pub expr_hash: String,
    pub gain: f64,
    pub gain_share: f64,
    pub split: f64,
    pub split_share: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_coef: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coef_std: Option<f64>,
    #[serde(
        default,
        alias = "is_context",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub is_extra: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CombineReport {
    pub combo_hash: String,
    pub factors: Vec<CombineFactorMeta>,
    #[serde(
        default,
        alias = "context_factors",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub extra_factors: Vec<CombineFactorMeta>,
    pub combine_config: CombineConfig,
    pub eval: FactorEvalReport,
    pub folds: Vec<FoldSummary>,
    #[serde(skip_serializing, default)]
    pub fold_models: Vec<FoldModelSnapshot>,
    pub feature_importance: Vec<FeatureImportanceRow>,
    pub oos_predicted_cells: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TsFoldSummary {
    pub fold_index: usize,
    pub train_start_ms: i64,
    pub train_end_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_start_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_end_ms: Option<i64>,
    pub pred_start_ms: i64,
    pub pred_end_ms: i64,
    pub train_samples: usize,
    pub valid_samples: usize,
    pub pred_samples: usize,
    pub iterations_run: usize,
    pub best_iteration: usize,
    pub best_valid_loss: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_alpha: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_features: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TsFoldModelSnapshot {
    pub fold_index: usize,
    pub pred_start_ms: i64,
    pub pred_end_ms: i64,
    pub best_iteration: usize,
    pub model_str: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linear: Option<LinearFoldModel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TsCombineReport {
    pub combo_hash: String,
    pub factors: Vec<CombineFactorMeta>,
    pub combine_config: CombineConfig,
    pub eval: crate::eval::TimeSeriesEvalReport,
    pub folds: Vec<TsFoldSummary>,
    #[serde(skip_serializing, default)]
    pub fold_models: Vec<TsFoldModelSnapshot>,
    pub feature_importance: Vec<FeatureImportanceRow>,
    pub oos_predicted_cells: usize,
}

#[cfg(all(test, feature = "codec"))]
mod bundle_tests {
    use super::*;

    #[test]
    fn deterministic_model_bundle_roundtrip() {
        let folds = [FoldModelSnapshot {
            fold_index: 0,
            pred_start: "2025-01-02".parse().unwrap(),
            pred_end: "2025-01-03".parse().unwrap(),
            best_iteration: 7,
            model_str: "tree\nmodel=测试\n".into(),
            members: Vec::new(),
            linear: None,
            active_input_indices: None,
        }];
        let bytes = encode_fold_models_blob(&folds).unwrap();
        assert_eq!(bytes, encode_fold_models_blob(&folds).unwrap());
        assert_eq!(decode_fold_models_blob(&bytes).unwrap(), folds);
        assert!(decode_fold_models_blob(b"bad").is_err());
        assert!(decode_fold_models_blob_with_limit(&bytes, 8).is_err());
        let mut trailing = bytes.clone();
        trailing.extend_from_slice(b"junk");
        assert!(decode_fold_models_blob(&trailing).is_err());
        for json in [
            serde_json::json!({"version": 2, "folds": folds}),
            serde_json::json!({"version": 1, "folds": []}),
            serde_json::json!({"version": 3, "folds": folds}),
            serde_json::json!({"version": 4, "folds": folds}),
        ] {
            let bytes = zstd::stream::encode_all(json.to_string().as_bytes(), 3).unwrap();
            assert!(decode_fold_models_blob(&bytes).is_err());
        }

        // Ensemble v2 bundle round-trip and missing-member rejection
        let ensemble = [
            FoldModelSnapshot {
                fold_index: 0,
                pred_start: "2025-01-02".parse().unwrap(),
                pred_end: "2025-01-03".parse().unwrap(),
                best_iteration: 5,
                model_str: String::new(),
                members: vec![
                    FoldMemberModel {
                        seed: 42,
                        best_iteration: 5,
                        model_str: "m1".into(),
                    },
                    FoldMemberModel {
                        seed: 1024,
                        best_iteration: 6,
                        model_str: "m2".into(),
                    },
                ],
                linear: None,
                active_input_indices: None,
            },
            FoldModelSnapshot {
                fold_index: 1,
                pred_start: "2025-01-06".parse().unwrap(),
                pred_end: "2025-01-07".parse().unwrap(),
                best_iteration: 4,
                model_str: String::new(),
                members: vec![
                    FoldMemberModel {
                        seed: 42,
                        best_iteration: 4,
                        model_str: "m3".into(),
                    },
                    FoldMemberModel {
                        seed: 1024,
                        best_iteration: 7,
                        model_str: "m4".into(),
                    },
                ],
                linear: None,
                active_input_indices: None,
            },
        ];
        let v2 = encode_fold_models_blob(&ensemble).unwrap();
        assert_eq!(decode_fold_models_blob(&v2).unwrap(), ensemble);

        // Reject missing member in second fold
        let mut incomplete = ensemble.clone();
        incomplete[1].members.pop();
        assert!(encode_fold_models_blob(&incomplete).is_err());
        // Reject duplicate seed
        let mut dup = ensemble.clone();
        dup[0].members[1].seed = 42;
        assert!(encode_fold_models_blob(&dup).is_err());
        // Reject empty member model
        let mut empty = ensemble;
        empty[0].members[0].model_str.clear();
        assert!(encode_fold_models_blob(&empty).is_err());
    }

    #[test]
    fn config_defaults_omit_new_fields_and_validate_constraints() {
        let json = serde_json::to_string(&CombineConfig::default()).unwrap();
        for absent in [
            "label_neutralize",
            "sample_weight_mode",
            "ensemble_seeds",
            "signal_ema_halflife",
            "post_neutralize",
            "lambdarank_truncation_level",
            "linear",
        ] {
            assert!(
                !json.contains(absent),
                "unexpected field {absent} in {json}"
            );
        }
        for bad_seeds in [
            vec![],
            vec![1, 1],
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9],
            vec![u64::MAX],
        ] {
            let cfg = CombineConfig {
                ensemble_seeds: Some(bad_seeds),
                ..Default::default()
            };
            assert!(cfg.validate().is_err());
        }
        for bad_h in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            let cfg = CombineConfig {
                signal_ema_halflife: Some(bad_h),
                ..Default::default()
            };
            assert!(cfg.validate().is_err());
        }
        let rank_weighted = CombineConfig {
            sample_weight_mode: SampleWeightMode::TopHeavy,
            lgbm: TrainParams {
                objective: Objective::LambdaRank,
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(rank_weighted.validate().is_err());
        let bad_trunc = CombineConfig {
            lgbm: TrainParams {
                objective: Objective::RankXendcg,
                lambdarank_truncation_level: Some(30),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(bad_trunc.validate().is_err());
        let good = CombineConfig {
            label_neutralize: LabelNeutralize::SectorSize,
            sample_weight_mode: SampleWeightMode::Uniform,
            ensemble_seeds: Some(vec![42, 1024, 2025]),
            signal_ema_halflife: Some(2.0),
            post_neutralize: Some(PostNeutralizeConfig {
                style: PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength: 0.5,
                controls: PostNeutralizeControls::SectorSize,
            }),
            lgbm: TrainParams {
                objective: Objective::LambdaRank,
                lambdarank_truncation_level: Some(50),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(good.validate().is_ok());
        assert_eq!(good.projection().post_neutralize, good.post_neutralize);
        assert_eq!(
            good.post_neutralize.as_ref().unwrap().to_string(),
            "vol(lookback=20, strength=0.5, controls=sector_size)"
        );
        assert_eq!(PostNeutralizeControls::None.to_string(), "none");

        // Null / omitted post_neutralize round-trips to None without polluting JSON
        let null_pn: CombineConfig = serde_json::from_str(r#"{"post_neutralize":null}"#).unwrap();
        assert_eq!(null_pn.post_neutralize, None);
        assert!(
            !serde_json::to_string(&null_pn)
                .unwrap()
                .contains("post_neutralize")
        );

        // Defaults fill lookback_days=20 and controls=sector_size
        let default_pn: CombineConfig =
            serde_json::from_str(r#"{"post_neutralize":{"style":"vol","strength":0.6}}"#).unwrap();
        assert_eq!(
            default_pn.post_neutralize,
            Some(PostNeutralizeConfig {
                style: PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength: 0.6,
                controls: PostNeutralizeControls::SectorSize,
            })
        );
        assert!(default_pn.validate().is_ok());
        assert!(
            serde_json::from_str::<CombineConfig>(
                r#"{"post_neutralize":{"style":"vol","strength":0.6,"bogus":1}}"#
            )
            .is_err()
        );

        // Invalid lookback_days and strength
        for bad_lb in [0, 4, 251] {
            let cfg = CombineConfig {
                post_neutralize: Some(PostNeutralizeConfig {
                    style: PostNeutralizeStyle::Vol,
                    lookback_days: bad_lb,
                    strength: 0.5,
                    controls: PostNeutralizeControls::SectorSize,
                }),
                ..Default::default()
            };
            assert!(cfg.validate().is_err(), "lookback_days={bad_lb}");
        }
        for bad_s in [0.0, -0.1, 1.01, f64::NAN, f64::INFINITY] {
            let cfg = CombineConfig {
                post_neutralize: Some(PostNeutralizeConfig {
                    style: PostNeutralizeStyle::Vol,
                    lookback_days: 20,
                    strength: bad_s,
                    controls: PostNeutralizeControls::None,
                }),
                ..Default::default()
            };
            assert!(cfg.validate().is_err(), "strength={bad_s}");
        }
        // Time-series modes reject post_neutralize
        let ts_cfg = CombineConfig {
            preprocess: FeaturePreprocess::TsZscore,
            post_neutralize: Some(PostNeutralizeConfig {
                style: PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength: 0.5,
                controls: PostNeutralizeControls::None,
            }),
            ..Default::default()
        };
        assert!(ts_cfg.validate().is_err());
        assert_eq!(good.resolved_seeds().unwrap(), [42, 1024, 2025]);
        assert!(good.lgbm.to_param_string().contains("objective=lambdarank"));
        assert!(good.lgbm.to_param_string().contains("metric=ndcg"));
        assert!(good.lgbm.to_param_string().contains("eval_at=30"));
        assert!(
            good.lgbm
                .to_param_string()
                .contains("lambdarank_truncation_level=50")
        );
    }

    #[test]
    fn linear_bundle_v3_and_param_validation() {
        let lin_fold = |idx: usize, w0: f64| FoldModelSnapshot {
            fold_index: idx,
            pred_start: "2025-01-02".parse().unwrap(),
            pred_end: "2025-01-03".parse().unwrap(),
            best_iteration: 1,
            model_str: String::new(),
            members: Vec::new(),
            linear: Some(LinearFoldModel {
                intercept: 0.01,
                weights: vec![w0, 0.0],
                feature_means: vec![0.0, 1.0],
                feature_scales: vec![1.0, 0.0],
                selected_alpha: 10.0,
                min_valid_feature_ratio: 0.5,
                missing_policy: MissingLegPolicy::ZeroFill,
            }),
            active_input_indices: None,
        };
        let v3_folds = [lin_fold(0, 0.25), lin_fold(1, -0.15)];
        let encoded = encode_fold_models_blob(&v3_folds).unwrap();
        assert_eq!(encoded, encode_fold_models_blob(&v3_folds).unwrap());
        assert_eq!(decode_fold_models_blob(&encoded).unwrap(), v3_folds);

        // Reject mixed linear + lgbm
        let mut mixed = v3_folds.clone();
        mixed[1].linear = None;
        mixed[1].model_str = "tree".into();
        assert!(encode_fold_models_blob(&mixed).is_err());

        // Reject non-zero weight on inactive (scale=0) feature
        let mut bad_inactive = v3_folds.clone();
        bad_inactive[0].linear.as_mut().unwrap().weights[1] = 0.1;
        assert!(encode_fold_models_blob(&bad_inactive).is_err());

        // Reject dimension mismatch across folds
        let mut bad_dim = v3_folds;
        let l = bad_dim[1].linear.as_mut().unwrap();
        l.weights.push(0.0);
        l.feature_means.push(0.0);
        l.feature_scales.push(1.0);
        assert!(encode_fold_models_blob(&bad_dim).is_err());

        // Parameter validation
        let mut cfg = CombineConfig {
            linear: Some(LinearTrainParams::default()),
            ..Default::default()
        };
        assert_eq!(cfg.model_kind(), CombineModelKind::Linear);
        assert!(cfg.validate().is_ok());

        // Reject ensemble_seeds with linear
        cfg.ensemble_seeds = Some(vec![42]);
        assert!(cfg.validate().is_err());
        cfg.ensemble_seeds = None;

        // Ignore invalid lgbm params when linear is selected
        cfg.lgbm.num_leaves = 0;
        assert!(cfg.validate().is_ok());

        // Reject huber_delta on squared loss
        cfg.linear.as_mut().unwrap().huber_delta = Some(1.35);
        assert!(cfg.validate().is_err());
        cfg.linear.as_mut().unwrap().loss = LinearLoss::Huber;
        assert!(cfg.validate().is_ok());

        // Reject alpha_grid without valid_window
        cfg.valid_window = 0;
        cfg.linear.as_mut().unwrap().alpha_grid = Some(vec![0.1, 1.0, 10.0]);
        assert!(cfg.validate().is_err());
        cfg.valid_window = 20;
        assert!(cfg.validate().is_ok());
        assert_eq!(
            cfg.linear.as_ref().unwrap().resolved_alpha_grid(),
            vec![10.0, 1.0, 0.1]
        );

        // Reject duplicate alpha_grid values
        cfg.linear.as_mut().unwrap().alpha_grid = Some(vec![1.0, 1.0]);
        assert!(cfg.validate().is_err());

        // Reject invalid l1_ratio / alpha / min_valid_feature_ratio / time_decay_halflife / max_iter / tol
        for mutate in [
            |p: &mut LinearTrainParams| p.alpha = 0.0,
            |p: &mut LinearTrainParams| p.l1_ratio = 1.2,
            |p: &mut LinearTrainParams| p.time_decay_halflife = Some(-1.0),
            |p: &mut LinearTrainParams| p.min_valid_feature_ratio = -0.1,
            |p: &mut LinearTrainParams| p.max_iter = 0,
            |p: &mut LinearTrainParams| p.tol = 1.0,
        ] {
            let mut bad = LinearTrainParams::default();
            mutate(&mut bad);
            assert!(bad.validate(20).is_err());
        }
    }

    #[test]
    fn linear_method_roundtrip_and_statistical_validation_errors() {
        use std::str::FromStr;

        for (raw, expected) in [
            ("regularized", LinearMethod::Regularized),
            ("equal_rank", LinearMethod::EqualRank),
            ("winsor_zscore", LinearMethod::WinsorZscore),
            ("ic_ir_linear", LinearMethod::IcIrLinear),
        ] {
            assert_eq!(expected.to_string(), raw);
            assert_eq!(LinearMethod::from_str(raw).unwrap(), expected);
        }
        assert!(LinearMethod::from_str("bogus_method").is_err());

        for bad in [
            LinearTrainParams {
                method: LinearMethod::WinsorZscore,
                clip_sigma: Some(0.0),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::WinsorZscore,
                clip_sigma: Some(f64::NAN),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                shrinkage: Some(1.5),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                shrinkage: Some(-0.1),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                time_decay_halflife: Some(0.0),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                time_decay_halflife: Some(f64::INFINITY),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::EqualRank,
                clip_sigma: Some(2.5),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::EqualRank,
                non_negative: Some(true),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::Regularized,
                shrinkage: Some(0.2),
                ..Default::default()
            },
            LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                alpha_grid: Some(vec![1.0]),
                ..Default::default()
            },
        ] {
            assert!(bad.validate(20).is_err(), "expected error for {bad:?}");
        }

        let overflow = CombineConfig {
            train_window: usize::MAX,
            embargo_days: Some(10),
            ..Default::default()
        };
        assert!(overflow.validate().is_err());
    }

    #[test]
    fn monotone_constraints_and_extra_ts_zscore_validation() {
        // TrainParams monotone_constraints validation
        let mut p = TrainParams {
            monotone_constraints: Some(vec![]),
            ..Default::default()
        };
        assert!(p.validate().is_err());
        p.monotone_constraints = Some(vec![1, 2]);
        assert!(p.validate().is_err());
        p.monotone_constraints = Some(vec![-1, 0, 1]);
        assert!(p.validate().is_ok());

        // CombineConfig extra_factor_ids / ts_zscore_factor_ids / monotone_by_factor helpers
        let base_cfg = CombineConfig::default();
        assert!(!base_cfg.has_extra_factors());
        assert!(!base_cfg.has_ts_zscore_factors());
        assert_eq!(base_cfg.projection().ts_norm_window, None);

        let mixed_cfg = CombineConfig {
            extra_factor_ids: Some(vec![10, 20]),
            ts_zscore_factor_ids: Some(vec![10, 20]),
            ts_norm_window: Some(120),
            monotone_by_factor: Some(BTreeMap::from([(10, 1), (20, -1)])),
            ..Default::default()
        };
        assert!(mixed_cfg.has_extra_factors());
        assert!(mixed_cfg.has_ts_zscore_factors());
        assert_eq!(mixed_cfg.projection().ts_norm_window, Some(120));
        assert!(mixed_cfg.validate().is_ok());

        // Linear allows extra_factor_ids + ts_zscore_factor_ids, rejects monotone_by_factor
        let linear_ok = CombineConfig {
            extra_factor_ids: Some(vec![10]),
            ts_zscore_factor_ids: Some(vec![10]),
            linear: Some(LinearTrainParams::default()),
            ..Default::default()
        };
        assert!(linear_ok.validate().is_ok());
        let linear_bad = CombineConfig {
            monotone_by_factor: Some(BTreeMap::from([(10, 1)])),
            linear: Some(LinearTrainParams::default()),
            ..Default::default()
        };
        assert!(linear_bad.validate().is_err());

        // Mutual exclusivity of monotone_by_factor and lgbm.monotone_constraints
        let both_mono = CombineConfig {
            monotone_by_factor: Some(BTreeMap::from([(1, 1)])),
            lgbm: TrainParams {
                monotone_constraints: Some(vec![1]),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(both_mono.validate().is_err());

        // Invalid monotone_by_factor entries
        for bad_mono in [
            BTreeMap::new(),
            BTreeMap::from([(0, 1)]),
            BTreeMap::from([(-1, 1)]),
            BTreeMap::from([(1, 2)]),
        ] {
            let bad = CombineConfig {
                monotone_by_factor: Some(bad_mono),
                ..Default::default()
            };
            assert!(bad.validate().is_err());
        }

        // Invalid extra_factor_ids / ts_zscore_factor_ids / ts_norm_window
        for bad_ids in [
            vec![],
            (1..=33).collect::<Vec<_>>(),
            vec![0],
            vec![-5],
            vec![7, 7],
        ] {
            let bad = CombineConfig {
                extra_factor_ids: Some(bad_ids),
                ..Default::default()
            };
            assert!(bad.validate().is_err());
        }
        for bad_ids in [vec![], vec![0], vec![-1], vec![5, 5]] {
            let bad = CombineConfig {
                ts_zscore_factor_ids: Some(bad_ids),
                ..Default::default()
            };
            assert!(bad.validate().is_err());
        }
        for bad_win in [9, 2501] {
            let bad = CombineConfig {
                ts_zscore_factor_ids: Some(vec![1]),
                ts_norm_window: Some(bad_win),
                ..Default::default()
            };
            assert!(bad.validate().is_err());
        }

        // Variable-width linear folds with active_input_indices pass validation
        let mk_lin = |idx: usize, active: Vec<u16>| FoldModelSnapshot {
            fold_index: idx,
            pred_start: "2025-01-02".parse().unwrap(),
            pred_end: "2025-01-03".parse().unwrap(),
            best_iteration: 1,
            model_str: String::new(),
            members: Vec::new(),
            linear: Some(LinearFoldModel {
                intercept: 0.0,
                weights: vec![0.1; active.len()],
                feature_means: vec![0.0; active.len()],
                feature_scales: vec![1.0; active.len()],
                selected_alpha: 1.0,
                min_valid_feature_ratio: 0.0,
                missing_policy: MissingLegPolicy::ZeroFill,
            }),
            active_input_indices: Some(active),
        };
        assert!(validate_fold_models(&[mk_lin(0, vec![0, 1]), mk_lin(1, vec![0, 2, 3])]).is_ok());
        // Non-ascending distinct indices are allowed for remapped continuation folds.
        assert!(validate_fold_models(&[mk_lin(0, vec![2, 1])]).is_ok());
        assert!(validate_fold_models(&[mk_lin(0, vec![1, 1])]).is_err());
        assert!(validate_fold_models(&[mk_lin(0, vec![0])]).is_err());
    }

    #[test]
    fn combine_config_auto_name_prefix_and_base() {
        let lgbm = CombineConfig::default();
        assert_eq!(lgbm.auto_name_prefix(), "lgbm");
        assert_eq!(lgbm.auto_name_base(87), "lgbm_5d_f87_v");

        let ridge = CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::Regularized,
                loss: LinearLoss::Squared,
                l1_ratio: 0.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(ridge.auto_name_prefix(), "ridge");
        assert_eq!(ridge.auto_name_base(87), "ridge_5d_f87_v");

        let enet = CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::Regularized,
                loss: LinearLoss::Squared,
                l1_ratio: 0.5,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(enet.auto_name_prefix(), "enet");
        assert_eq!(enet.auto_name_base(87), "enet_5d_f87_v");

        let lasso = CombineConfig {
            label_horizon: 10,
            linear: Some(LinearTrainParams {
                method: LinearMethod::Regularized,
                loss: LinearLoss::Squared,
                l1_ratio: 1.0,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(lasso.auto_name_prefix(), "enet");
        assert_eq!(lasso.auto_name_base(12), "enet_10d_f12_v");

        for l1_ratio in [0.0, 0.3] {
            let huber = CombineConfig {
                linear: Some(LinearTrainParams {
                    method: LinearMethod::Regularized,
                    loss: LinearLoss::Huber,
                    l1_ratio,
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert_eq!(huber.auto_name_prefix(), "huber");
            assert_eq!(huber.auto_name_base(87), "huber_5d_f87_v");
        }

        let icir = CombineConfig {
            valid_window: 0,
            linear: Some(LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(icir.auto_name_prefix(), "icir");
        assert_eq!(icir.auto_name_base(87), "icir_5d_f87_v");

        for horizon in [5, 0] {
            let eqrank = CombineConfig {
                label_horizon: horizon,
                linear: Some(LinearTrainParams {
                    method: LinearMethod::EqualRank,
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert_eq!(eqrank.auto_name_prefix(), "eqrank");
            assert_eq!(eqrank.auto_name_base(87), "eqrank_f87_v");
        }

        let wzscore = CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::WinsorZscore,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(wzscore.auto_name_prefix(), "wzscore");
        assert_eq!(wzscore.auto_name_base(87), "wzscore_f87_v");
    }
}
