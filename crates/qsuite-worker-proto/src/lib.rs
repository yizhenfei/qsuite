mod backend;
pub use backend::*;
pub mod frame;
pub mod gate;
pub mod hw;
pub mod kernel;
mod memory;
mod perf;
pub mod protocol;
pub mod ws;
pub use frame::*;
pub use hw::*;
pub use kernel::*;
pub use protocol::*;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
pub const QSUITE_BUILD_ID: &str = env!("QSUITE_RESOLVED_BUILD_ID");
pub const PROTOCOL_VERSION: u32 = 1;
pub const EXIT_UPGRADE_REQUIRED: i32 = 75;
pub fn verify_auth_token(expected: &str, provided: &str) -> bool {
    !expected.trim().is_empty()
        && bool::from(
            Sha256::digest(expected.as_bytes()).ct_eq(&Sha256::digest(provided.as_bytes())),
        )
}
#[derive(thiserror::Error, Debug)]
pub enum ProtoError {
    #[error("worker upgrade required (HTTP {status}): {body}")]
    UpgradeRequired { status: u16, body: String },
    #[error("worker authentication failed (HTTP 401)")]
    Unauthorized,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("invalid frame: {0}")]
    Invalid(&'static str),
    #[error("message exceeds size limit")]
    TooLarge,
    #[error(transparent)]
    Factor(#[from] qsuite_factor::FactorError),
    #[error(transparent)]
    Eval(#[from] qsuite_eval::EvalError),
    #[error("parse error: {0}")]
    Parse(String),
    #[error("invalid mining config: {0}")]
    Config(String),
    #[error("compute cancelled")]
    Cancelled,
}
#[test]
fn auth() {
    assert!(verify_auth_token("secret", "secret"));
    assert!(!verify_auth_token("secret", "secre"));
    assert!(!verify_auth_token("secret", "Secret"));
    assert!(!verify_auth_token(" ", " "));
}
