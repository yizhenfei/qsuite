pub use qsuite_worker_proto::gate::*;
pub fn negate_factor_toml(raw_toml: &str) -> Result<String, crate::LlmError> {
    Ok(qsuite_worker_proto::negate_factor_toml(raw_toml)?)
}
