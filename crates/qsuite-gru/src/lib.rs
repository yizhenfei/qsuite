pub mod error;
pub mod features;
pub mod model;
mod observation;
pub use observation::TrainObservation;
pub mod train;

pub use error::GruError;
pub use features::{
    FeatureGrid, SequenceBatch, TsFeatureGrid, feature_fields, feature_fields_for_config,
    required_warmup_days,
};
pub use model::{GruInferenceView, GruModel, resolve_device};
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

/// Returns the CPU thread count currently used by `candle-core` (responds to `RAYON_NUM_THREADS`).
pub fn candle_cpu_threads() -> usize {
    candle_core::utils::get_num_threads()
}

/// Returns whether the resolved device for `preference` is CPU.
pub fn is_cpu_device(preference: DevicePreference) -> Result<bool, GruError> {
    Ok(matches!(
        resolve_device(preference)?,
        candle_core::Device::Cpu
    ))
}

#[cfg(test)]
mod tests;
