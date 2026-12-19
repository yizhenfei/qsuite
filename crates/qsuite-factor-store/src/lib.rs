pub const CURRENT_DB_VERSION: i32 = 14;

mod error;
#[macro_use]
mod types;
mod store;

pub use error::FactorStoreError;
pub use store::mining::*;
pub use store::{
    FACTOR_MIGRATIONS, FactorStore, RawFingerprintRow, active_model_blob_hashes_in, curation,
    migrate_factor_namespace, migrate_factor_namespace_with_paths, migrate_factor_schema,
};
pub use types::*;

#[cfg(test)]
mod tests;
