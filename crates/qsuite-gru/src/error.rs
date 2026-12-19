#[derive(Debug, thiserror::Error)]
pub enum GruError {
    #[error("GRU cancelled")]
    Cancelled,
    #[error(transparent)]
    Contract(#[from] crate::GruTypeError),
    #[error("invalid GRU configuration: {0}")]
    InvalidConfig(String),
    #[error("insufficient history: need {required} observation days, found {available}")]
    InsufficientHistory { required: usize, available: usize },
    #[error("GRU device {0:?} is unavailable: {1}")]
    DeviceUnavailable(crate::DevicePreference, String),
    #[error("GRU data error: {0}")]
    Data(String),
    #[error(transparent)]
    Factor(#[from] qsuite_factor::FactorError),
    #[error(transparent)]
    Eval(#[from] qsuite_eval::EvalError),
    #[error(transparent)]
    Combine(#[from] qsuite_combine::CombineError),
    #[error(transparent)]
    Candle(#[from] candle_core::Error),
    #[error(transparent)]
    SafeTensors(#[from] safetensors::SafeTensorError),
}
