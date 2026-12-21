use qsuite_factor::FactorError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum GpError {
    #[error("invalid GP configuration: {0}")]
    InvalidConfig(String),
    #[error("no valid seed factors available for seed_only mode")]
    NoValidSeeds,
    #[error("all generations have already completed")]
    GenerationExhausted,
    #[error("invalid GP expression: {0}")]
    InvalidExpr(String),
    #[error(transparent)]
    Factor(#[from] FactorError),
    #[error("checkpoint error: {0}")]
    Checkpoint(String),
}
