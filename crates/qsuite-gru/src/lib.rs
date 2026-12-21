pub mod error;
pub mod features;
pub mod model;
pub mod train;

pub use error::GruError;
pub use features::{
    FeatureGrid, SequenceBatch, TsFeatureGrid, feature_fields, required_warmup_days,
};
pub use model::{GruModel, resolve_device};
pub use train::*;

pub use qsuite_factor_types::gru::*;
pub fn probe_gru_backend() -> GruBackendCapability {
    #[cfg(feature = "cuda")]
    if candle_core::Device::new_cuda(0).is_ok() {
        return GruBackendCapability::Cuda;
    }
    #[cfg(feature = "metal")]
    if candle_core::Device::new_metal(0).is_ok() {
        return GruBackendCapability::Metal;
    }
    GruBackendCapability::Cpu
}

#[cfg(test)]
mod tests;
