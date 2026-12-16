pub use qsuite_data_engine::{ContextLoadTiming, PanelLoadTimingSummary};
use std::time::Duration;
pub(crate) fn dur_us(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

pub use qsuite_factor_types::eval::{
    EvalTiming, ExprEvalTimingSummary, FactorEvalRunTiming, OpTimingSummary,
    SampleBuildTimingSummary, SimTimingSummary,
};
