pub const CURRENT_DB_VERSION: i32 = 29;

mod error;
#[macro_use]
mod types;
mod store;

pub use error::FactorStoreError;
pub use store::convergence::converge_factor_tasks_in;
pub use store::factor_sets::{
    FactorSetBuildCandidate, FactorSetBuildPlan, FactorSetFingerprint, FactorSetProgress,
    is_editable_study, passes_factor_set_scalar, sort_factor_set_items,
};
pub use store::mining::*;
pub use store::{
    AcceptedExprFpMeta, EXPR_ANALYSIS_VERSION, FACTOR_MIGRATIONS, FactorStore,
    PreparedRawFingerprint, RawFingerprintRow, SHARD_CHECKPOINT_KEY, SegmentEvalTaskRecord,
    ShardCheckpointState, active_blob_hashes_in, active_fingerprint_blob_hashes_in,
    active_model_blob_hashes_in, active_shard_checkpoint_blob_hashes_in, curation,
    fingerprint_control_plane_codec_ops, gp, migrate_factor_namespace,
    migrate_factor_namespace_with_paths, migrate_factor_pre_convergence_with_paths,
    migrate_factor_schema,
};
pub use types::*;

#[cfg(test)]
mod tests;
