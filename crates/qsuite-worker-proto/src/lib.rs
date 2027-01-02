mod backend;
pub use backend::*;
pub mod frame;
pub mod gate;
pub mod hw;
pub mod kernel;
mod memory;
pub mod observe;
pub mod pack;
mod perf;
pub mod protocol;
pub mod ws;
pub use frame::*;
pub use hw::*;
pub use kernel::*;
pub use pack::*;
pub use protocol::*;
pub use qsuite_backtest_types::{
    FutureCommissionMode, FutureProductRuleOverride, SubPortfolioConfig, SubPortfolioKind,
};
pub use qsuite_combine::{
    ScratchVolumeStats, adaptive_combine_memory_limit_bytes, combine_scratch_required_bytes,
    default_scratch_dir, estimate_combine_window_bytes, probe_scratch_volume,
    scratch_reserve_bytes,
};
pub use qsuite_gru::{
    adaptive_gru_memory_limit_bytes, candle_cpu_threads, estimate_gru_fold_bytes, is_cpu_device,
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
pub const QSUITE_BUILD_ID: &str = env!("QSUITE_RESOLVED_BUILD_ID");
pub const PROTOCOL_VERSION: u32 = 59;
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
    #[error("{0}")]
    Storage(String),
    /// Local admission failure before a worker request exists. Never sent on the wire.
    #[error("market snapshot binding timed out after {0}s (data store lock busy)")]
    MarketLockTimeout(u64),
    #[error("InsufficientMemory: {0}")]
    InsufficientMemory(String),
    #[error("ResourceBusy: {0}")]
    ResourceBusy(String),
    #[error("ResourceLimitExceeded: {0}")]
    ResourceLimitExceeded(String),
    #[error("InsufficientTemporaryDisk: {0}")]
    InsufficientTemporaryDisk(String),
    #[error("CapabilityUnavailable: {0}")]
    CapabilityUnavailable(String),
    #[error("AbiMismatch: {0}")]
    AbiMismatch(String),
    #[error("PluginCacheMiss: {0}")]
    PluginCacheMiss(String),
    #[error("ManifestMismatch: {0}")]
    ManifestMismatch(String),
    #[error("cannot decode stored fingerprint for factor {0}")]
    UnreadableFingerprint(i64),
    #[error("worker is draining and rejected request")]
    DrainingRejected,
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

impl From<qsuite_combine::CombineError> for ProtoError {
    fn from(error: qsuite_combine::CombineError) -> Self {
        use qsuite_combine::CombineError::*;
        use qsuite_lgbm::LgbmError;
        match error {
            Cancelled | Lgbm(LgbmError::Cancelled) => Self::Cancelled,
            Lgbm(LgbmError::LibraryLoad(_)) => Self::CapabilityUnavailable(error.to_string()),
            ScratchBusy(msg) => Self::ResourceBusy(msg),
            InsufficientScratch(msg) => Self::InsufficientTemporaryDisk(msg),
            Eval(e) => Self::Eval(e),
            Factor(e) => Self::Factor(e),
            _ => Self::Parse(error.to_string()),
        }
    }
}

#[test]
fn combine_errors_keep_cancellation_and_storage_retryability() {
    use qsuite_combine::CombineError;
    assert!(matches!(
        ProtoError::from(CombineError::Cancelled),
        ProtoError::Cancelled
    ));
    let wire = |e| ComputeErrorWire::from(ProtoError::from(e));
    let load = wire(CombineError::Lgbm(qsuite_lgbm::LgbmError::LibraryLoad(
        "missing library".into(),
    )));
    assert_eq!(load.kind, ErrorKind::CapabilityUnavailable);
    assert!(load.message.contains("missing library"));
    for e in [
        CombineError::Data("feature grid temporary file: operation=write kind=ENOSPC os_error=28 planned_bytes=16 written_bytes=0 page_range=0..0 high_water_bytes=0 available_bytes=unknown".into()),
        CombineError::InvalidConfig("invalid horizon".into()),
        CombineError::InsufficientHistory {
            required: 10,
            available: 2,
        },
    ] {
        let message = e.to_string();
        let failure = wire(e);
        assert!(!failure.cancelled && !failure.retryable);
        assert_eq!(failure.message, message);
    }
}
