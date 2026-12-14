mod config;
mod engine;
mod preprocess;

pub use config::{CombineConfig, FeaturePreprocess, LabelMode, WindowMode};
pub use engine::{
    compute_factor_signals, predict_combo_signals, predict_on_view, run_combine,
    run_combine_with_hooks, run_combine_with_library, run_combine_with_runtime, select_fold_index,
};

use qsuite_core::TradeDate;
use qsuite_eval::{EvalError, FactorEvalReport};
use qsuite_factor::{FactorError, FactorSpec};
use qsuite_lgbm::LgbmError;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CombineError {
    #[error("combination training cancelled")]
    Cancelled,
    #[error("invalid combination configuration: {0}")]
    InvalidConfig(String),
    #[error("insufficient history: need {required} observation days, found {available}")]
    InsufficientHistory { required: usize, available: usize },
    #[error(transparent)]
    Factor(#[from] FactorError),
    #[error(transparent)]
    Eval(#[from] EvalError),
    #[error(transparent)]
    Lgbm(#[from] LgbmError),
    #[error("combination data error: {0}")]
    Data(String),
}

#[derive(Debug, Clone)]
pub struct CombineFoldProgress {
    pub done_folds: usize,
    pub total_folds: usize,
    pub fold: FoldSummary,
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
pub struct StoredModelArtifact {
    pub fold_index: usize,
    #[serde(with = "display_serde")]
    pub pred_start: TradeDate,
    #[serde(with = "display_serde")]
    pub pred_end: TradeDate,
    pub best_iteration: usize,
    pub model_path: String,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeatureImportanceRow {
    pub factor_id: Option<i64>,
    pub name: String,
    pub expr_hash: String,
    pub gain: f64,
    pub gain_share: f64,
    pub split: f64,
    pub split_share: f64,
    #[serde(default)]
    pub active_folds: usize,
    #[serde(default)]
    pub total_folds: usize,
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

mod display_serde {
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
