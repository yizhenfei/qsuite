mod engine;
mod preprocess;
pub use engine::{Fold, schedule_strict};
pub use preprocess::{preprocess_section, rank, standardize, zscore};

pub use engine::{
    CombineFoldProgress, CombineProgressEvent, compute_factor_signals,
    compute_factor_signals_cancellable, predict_combo_signals, predict_combo_signals_cancellable,
    predict_combo_signals_with_threads, predict_on_view, predict_on_view_with_progress,
    predict_on_view_with_runtime, run_combine, run_combine_with_hooks, run_combine_with_lease,
    run_combine_with_library, run_combine_with_progress, run_combine_with_runtime,
    select_fold_index, signal_matrix,
};
pub use qsuite_factor_types::combine::*;

use qsuite_eval::EvalError;
use qsuite_factor::FactorError;
use qsuite_lgbm::LgbmError;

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

impl From<CombineTypeError> for CombineError {
    fn from(err: CombineTypeError) -> Self {
        match err {
            CombineTypeError::InvalidConfig(message) => Self::InvalidConfig(message),
            CombineTypeError::Lgbm(err) => Self::Lgbm(err.into()),
        }
    }
}
