pub use qsuite_factor_types::eval::{EvalTypeError, ExecPriceMode, NeutralizeMode, UniverseSpec};
impl From<EvalTypeError> for crate::DataEngineError {
    fn from(EvalTypeError::InvalidConfig(message): EvalTypeError) -> Self {
        Self::InvalidConfig(message)
    }
}
