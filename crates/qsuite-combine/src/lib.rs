mod engine;
mod feature_projection;
pub use feature_projection::{FeaturePlan, FeatureProjector};
mod linear;
mod post_neutralize;
mod preprocess;
pub use engine::{
    combine_fields, combine_fields_for_config, combine_fields_for_projection,
    combine_fields_with_extra, combine_inference_warmup, combine_inference_warmup_for_projection,
    fill_forward_label_row, finalize_combine_with_signals, resolve_ts_zscore_col_indices,
    run_combine_with_signals, run_fixed_weights_with_signals, schedule_strict,
};
pub use linear::{predict_linear_matrix, predict_linear_row, predict_linear_row_f64};
pub use preprocess::{
    preprocess_section, rank, standardize, ts_zscore_column, vol_scaled_forward_labels, zscore,
};

pub use engine::{
    CombineFoldProgress, CombinePrepareInfo, CombineProgressEvent, CombineRuntimeOptions,
    CombineShardFinalInput, CombineShardResult, CombineThreadLease, MAX_FEATURE_THREADS,
    ScratchAdmission, ScratchLease, ScratchVolumeStats, adaptive_combine_memory_limit_bytes,
    combine_scratch_required_bytes, compute_factor_signals, compute_factor_signals_cancellable,
    decode_signals_blob, default_scratch_dir, detect_physical_cores, encode_signals_blob,
    estimate_combine_window_bytes, finalize_combine_shards, finalize_combine_shards_with_extra,
    predict_combo_signals, predict_combo_signals_cancellable, predict_combo_signals_with_threads,
    predict_on_view, predict_on_view_for_window, predict_on_view_with_progress,
    predict_on_view_with_runtime, predict_precomputed_legs_on_view, prepare_combine_schedule,
    prepare_combine_schedule_with_extra, probe_scratch_volume, run_combine,
    run_combine_shard_with_extra_options, run_combine_shard_with_options,
    run_combine_with_extra_options, run_combine_with_hooks, run_combine_with_lease,
    run_combine_with_lease_and_scratch, run_combine_with_library, run_combine_with_options,
    run_combine_with_progress, run_combine_with_runtime, run_precomputed_fixed_weights,
    run_time_series_combine, scratch_reserve_bytes, select_fold_index, signal_matrix,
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
    #[error("temporary scratch space busy: {0}")]
    ScratchBusy(String),
    #[error("insufficient temporary scratch space: {0}")]
    InsufficientScratch(String),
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
