use super::PanelLoadTiming;
pub use qsuite_factor_types::eval::{ContextLoadTiming, PanelLoadTimingSummary};
use std::time::Duration;
pub(crate) fn dur_us(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

impl From<PanelLoadTiming> for PanelLoadTimingSummary {
    fn from(timing: PanelLoadTiming) -> Self {
        Self {
            total_us: dur_us(timing.total),
            init_and_meta_us: dur_us(timing.init_and_meta),
            read_corporate_action_us: dur_us(timing.read_corporate_action),
            read_daily_bar_us: dur_us(timing.read_daily_bar),
            read_index_bar_us: dur_us(timing.read_index_bar),
            populate_matrix_us: dur_us(timing.populate_matrix),
            rows: timing.rows,
            cols: timing.cols,
            daily_bar_rows: timing.daily_bar_rows,
        }
    }
}
