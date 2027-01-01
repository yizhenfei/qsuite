pub const CURRENT_DB_VERSION: i32 = 47;

mod error;
mod facades;
mod quota;
#[macro_use]
mod types;
mod store;

pub use error::FactorServiceError;
pub use facades::{
    FactorCurationService, FactorEvalArchive, FactorRegistry, FactorSyncPort, MiningArenaService,
    StudyService,
};
pub use quota::{QuotaTracker, count_field_groups, select_indices_with_quotas};
pub use store::convergence::converge_factor_tasks_in;
pub use store::curation::{
    CurationBatch, ResearchSession, SeedCandidate, SeedCheckpoint, SeedExecution, check_stop,
};
pub use store::factor_sets::arena::*;
pub use store::factor_sets::{
    FactorSetBuildCandidate, FactorSetBuildPlan, FactorSetFingerprint, FactorSetProgress,
    ROLLING_CHECKPOINT_KEY, ROLLING_STAGE, RollingBuildProgress, RollingPhase, RollingPosition,
    RollingSliceScope, RollingWindow, StudyDispatchGuard, is_editable_study,
    passes_factor_set_incumbent_hygiene, passes_factor_set_scalar,
    passes_factor_set_scalar_for_study, passes_factor_set_scalar_with_ann, sort_factor_set_items,
    sort_factor_set_items_with_ann,
};
pub use store::gp::{
    CreateGpMiningRunInput, GpGenerationStatRecord, GpMiningEliteRecord, GpMiningRunDetail,
    GpMiningRunRecord, InsertGpEliteInput,
};
pub use store::mining::*;
pub use store::{
    AcceptedExprFpMeta, Cne5Archive, Cne5Inputs, EXPR_ANALYSIS_VERSION, FACTOR_MIGRATIONS,
    FactorService, PreparedRawFingerprint, SHARD_CHECKPOINT_KEY, SegmentEvalTaskRecord,
    ShardCheckpointState, active_blob_hashes_in, active_fingerprint_blob_hashes_in,
    active_model_blob_hashes_in, active_shard_checkpoint_blob_hashes_in,
    fingerprint_control_plane_codec_ops, migrate_factor_namespace,
    migrate_factor_namespace_with_paths, migrate_factor_pre_convergence_with_paths,
    migrate_factor_schema, migrate_factor_to_version_with_paths, resolve_ts_zscore_col_indices,
};
pub use types::*;

#[cfg(test)]
mod tests;
