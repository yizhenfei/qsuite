use super::PanelLoadTiming;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PanelLoadTimingSummary {
    pub total_us: u64,
    pub init_and_meta_us: u64,
    pub read_corporate_action_us: u64,
    pub read_daily_bar_us: u64,
    pub read_index_bar_us: u64,
    pub populate_matrix_us: u64,
    pub rows: usize,
    pub cols: usize,
    pub daily_bar_rows: usize,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContextLoadTiming {
    pub total_us: u64,
    pub load_metadata_us: u64,
    pub panel_load: PanelLoadTimingSummary,
    pub build_universe_mask_us: u64,
    pub read_industry_us: u64,
    pub build_prices_limits_us: u64,
}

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
