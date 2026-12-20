pub const CURRENT_DB_VERSION: i32 = 18;

mod error;
#[macro_use]
mod types;
mod store;

pub use error::FactorStoreError;
pub use store::convergence::converge_factor_tasks_in;
pub use store::factor_sets::{
    FactorSetBuildCandidate, FactorSetBuildPlan, FactorSetFingerprint, FactorSetProgress,
    is_editable_study,
};
pub use store::mining::*;
pub use store::{
    FACTOR_MIGRATIONS, FactorStore, RawFingerprintRow, SegmentEvalTaskRecord,
    active_blob_hashes_in, active_fingerprint_blob_hashes_in, active_model_blob_hashes_in,
    curation, migrate_factor_namespace, migrate_factor_namespace_with_paths,
    migrate_factor_pre_convergence_with_paths, migrate_factor_schema,
};
pub use types::*;

#[cfg(test)]
mod tests;
