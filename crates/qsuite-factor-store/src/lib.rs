pub const CURRENT_DB_VERSION: i32 = 13;

mod error;
#[macro_use]
mod types;
mod store;

pub use error::FactorStoreError;
pub use store::mining::*;
pub use store::{
    FACTOR_MIGRATIONS, FactorStore, RawFingerprintRow, curation, migrate_factor_namespace,
    migrate_factor_schema,
};
pub use types::*;

#[cfg(test)]
mod tests;
