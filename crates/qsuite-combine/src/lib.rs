mod config;
mod engine;
mod preprocess;

pub use config::{CombineConfig, FeaturePreprocess, LabelMode, WindowMode};
pub use engine::{
    compute_factor_signals, predict_combo_signals, predict_on_view, run_combine,
    run_combine_with_library, select_fold_index,
};

use qsuite_eval::EvalError;
use qsuite_factor::FactorError;
use qsuite_lgbm::LgbmError;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum CombineError {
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

pub use qsuite_factor_types::combine::{
    CombineFactorMeta, CombineInputFactor, CombineReport, CombineTypeError, FeatureImportanceRow,
    FoldModelSnapshot, FoldSummary, StoredModelArtifact,
};

impl From<CombineTypeError> for CombineError {
    fn from(err: CombineTypeError) -> Self {
        match err {
            CombineTypeError::InvalidConfig(message) => Self::InvalidConfig(message),
            CombineTypeError::Lgbm(err) => Self::Lgbm(err.into()),
        }
    }
}
