mod sampling;
use crate::eval::FactorEvalReport;
use qsuite_core::TradeDate;
use qsuite_factor::FactorSpec;
pub use sampling::*;
use serde::{Deserialize, Serialize};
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
#[serde(rename_all = "lowercase")]
pub enum Objective {
    Regression,
    Huber,
}

impl fmt::Display for Objective {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Regression => "regression",
            Self::Huber => "huber",
        })
    }
}

impl FromStr for Objective {
    type Err = TrainTypeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "regression" => Ok(Self::Regression),
            "huber" => Ok(Self::Huber),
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
        Ok(())
    }

    pub fn to_param_string(&self) -> String {
        let metric = match self.objective {
            Objective::Regression => "l2",
            Objective::Huber => "huber",
        };
        format!(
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
        )
    }
}
fn checked_int(value: usize, name: &str) -> Result<c_int, TrainTypeError> {
    c_int::try_from(value).map_err(|_| {
        TrainTypeError::InvalidInput(format!("{name} exceeds the LightGBM integer range"))
    })
}

macro_rules! modes {
    ($name:ident { $($variant:ident => $label:literal),+ }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            $($variant),+
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self {
                    $(Self::$variant => $label),+
                })
            }
        }

        impl FromStr for $name {
            type Err = CombineTypeError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($label => Ok(Self::$variant),)+
                    _ => Err(CombineTypeError::InvalidConfig(format!(
                        "invalid {} {value:?}", stringify!($name)
                    ))),
                }
            }
        }
    };
}

modes!(WindowMode { Rolling => "rolling", Expanding => "expanding" });
modes!(LabelMode { ExcessReturn => "excess_return", CsRank => "cs_rank" });
modes!(FeaturePreprocess { None => "none", CsZscore => "cs_zscore", CsRank => "cs_rank" });

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CombineConfig {
    pub window_mode: WindowMode,
    pub train_window: usize,
    pub valid_window: usize,
    pub retrain_every: usize,
    pub embargo_days: Option<usize>,
    pub label_horizon: usize,
    pub label_mode: LabelMode,
    pub preprocess: FeaturePreprocess,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sample_filter: Option<Box<crate::combine::SampleFilter>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank_within_filtered: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predict_scope: Option<crate::combine::PredictScope>,
    pub lgbm: TrainParams,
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
            sample_filter: None,
            rank_within_filtered: None,
            predict_scope: None,
            lgbm: TrainParams::default(),
        }
    }
}

impl CombineConfig {
    pub fn sampling(&self) -> Option<Sampling> {
        self.sample_filter.as_ref().map(|filter| Sampling {
            filter: filter.clone(),
            rank_within_filtered: self.rank_within_filtered.unwrap_or(true),
            predict_scope: self.predict_scope.unwrap_or_default(),
        })
    }
    pub fn projection(&self) -> Projection {
        Projection {
            preprocess: self.preprocess,
            sampling: self.sampling(),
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
        let embargo = self.resolved_embargo();
        let history = self.train_window.checked_add(embargo)?;
        if self.valid_window == 0 {
            Some(history)
        } else {
            history.checked_add(self.valid_window)?.checked_add(embargo)
        }
    }

    pub fn validate(&self) -> Result<(), CombineTypeError> {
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
        if let Some(sampling) = self.sampling() {
            sampling.validate()?;
        } else if self.rank_within_filtered == Some(false)
            || self.predict_scope == Some(PredictScope::All)
        {
            return Err(CombineTypeError::InvalidConfig(
                "non-default rank_within_filtered or predict_scope requires sample_filter".into(),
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
    pub fold_index: usize,
    #[serde(with = "display_serde")]
    pub train_start: TradeDate,
    #[serde(with = "display_serde")]
    pub train_end: TradeDate,
    #[serde(default, with = "display_serde::optional")]
    pub valid_start: Option<TradeDate>,
    #[serde(default, with = "display_serde::optional")]
    pub valid_end: Option<TradeDate>,
    #[serde(with = "display_serde")]
    pub pred_start: TradeDate,
    #[serde(with = "display_serde")]
    pub pred_end: TradeDate,
    pub train_samples: usize,
    pub valid_samples: usize,
    pub pred_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<crate::combine::PoolSummary>,
    pub iterations_run: usize,
    pub best_iteration: usize,
    pub best_valid_loss: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldModelSnapshot {
    pub fold_index: usize,
    #[serde(with = "display_serde")]
    pub pred_start: TradeDate,
    #[serde(with = "display_serde")]
    pub pred_end: TradeDate,
    pub best_iteration: usize,
    pub model_str: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LgbmFoldMeta {
    pub fold_index: usize,
    #[serde(with = "display_serde")]
    pub pred_start: TradeDate,
    #[serde(with = "display_serde")]
    pub pred_end: TradeDate,
    pub best_iteration: usize,
}

#[derive(Serialize, Deserialize)]
struct ModelBundle<T> {
    version: u32,
    folds: T,
}

const MODEL_BUNDLE_VERSION: u32 = 1;

fn bundle_error(error: impl fmt::Display) -> CombineTypeError {
    CombineTypeError::InvalidConfig(format!("invalid fold model bundle: {error}"))
}

pub fn encode_fold_models_blob(folds: &[FoldModelSnapshot]) -> Result<Vec<u8>, CombineTypeError> {
    if folds.is_empty() {
        return Err(bundle_error("empty folds"));
    }
    let json = serde_json::to_vec(&ModelBundle {
        version: MODEL_BUNDLE_VERSION,
        folds,
    })
    .map_err(bundle_error)?;
    zstd::stream::encode_all(json.as_slice(), 3).map_err(bundle_error)
}

pub fn decode_fold_models_blob(bytes: &[u8]) -> Result<Vec<FoldModelSnapshot>, CombineTypeError> {
    let json = zstd::stream::decode_all(bytes).map_err(bundle_error)?;
    let bundle: ModelBundle<Vec<FoldModelSnapshot>> =
        serde_json::from_slice(&json).map_err(bundle_error)?;
    if bundle.version != MODEL_BUNDLE_VERSION {
        return Err(bundle_error(format!(
            "unsupported version {}",
            bundle.version
        )));
    }
    if bundle.folds.is_empty() {
        return Err(bundle_error("empty folds"));
    }
    Ok(bundle.folds)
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CombineReport {
    pub combo_hash: String,
    pub factors: Vec<CombineFactorMeta>,
    pub combine_config: CombineConfig,
    pub eval: FactorEvalReport,
    pub folds: Vec<FoldSummary>,
    #[serde(skip_serializing, default)]
    pub fold_models: Vec<FoldModelSnapshot>,
    pub feature_importance: Vec<FeatureImportanceRow>,
    pub oos_predicted_cells: usize,
}

pub(crate) mod display_serde {
    use super::TradeDate;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(date: &TradeDate, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(date)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TradeDate, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }

    pub mod optional {
        use super::*;
        use serde::Serialize;

        pub fn serialize<S: Serializer>(
            date: &Option<TradeDate>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            date.map(|date| date.to_string()).serialize(serializer)
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<TradeDate>, D::Error> {
            Option::<String>::deserialize(deserializer)?
                .map(|date| date.parse().map_err(D::Error::custom))
                .transpose()
        }
    }
}

#[cfg(test)]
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
        }];
        let bytes = encode_fold_models_blob(&folds).unwrap();
        assert_eq!(bytes, encode_fold_models_blob(&folds).unwrap());
        assert_eq!(decode_fold_models_blob(&bytes).unwrap(), folds);
        assert!(decode_fold_models_blob(b"bad").is_err());
        for json in [
            serde_json::json!({"version": 2, "folds": folds}),
            serde_json::json!({"version": 1, "folds": []}),
        ] {
            let bytes = zstd::stream::encode_all(json.to_string().as_bytes(), 3).unwrap();
            assert!(decode_fold_models_blob(&bytes).is_err());
        }
    }
}
