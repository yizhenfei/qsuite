//! Independent risk diagnostics. These are never embedded in the primary evaluation.
pub use qsuite_core::cne5::Cne5Day;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Cne5Extra {
    pub top_industries: Vec<(u32, f64)>,
    pub exp_std: [Option<f64>; 10],
    pub head_exposures: [Option<f64>; 10],
    /// Raw annualized ICIR in 1, 5 and 10 trading day order.
    pub raw_rank_ic_ann_ir: [Option<f64>; 3],
    pub ridge_days: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Cne5SignalSummary {
    pub valid_days: usize,
    pub avg_coverage: f64,
    pub r2_total_mean: Option<f64>,
    pub r2_style_mean: Option<f64>,
    pub exp_mean: [Option<f64>; 10],
    pub exp_tstat: [Option<f64>; 10],
    pub raw_rank_ic_1d: Option<f64>,
    pub pure_rank_ic_1d: Option<f64>,
    pub pure_rank_ic_ann_ir_1d: Option<f64>,
    pub raw_rank_ic_5d: Option<f64>,
    pub pure_rank_ic_5d: Option<f64>,
    pub pure_rank_ic_ann_ir_5d: Option<f64>,
    pub raw_rank_ic_10d: Option<f64>,
    pub pure_rank_ic_10d: Option<f64>,
    pub pure_rank_ic_ann_ir_10d: Option<f64>,
    pub ic_retention_5d: Option<f64>,
    pub fm_ann_return: Option<f64>,
    pub fm_ir: Option<f64>,
    pub fm_nw_tstat: Option<f64>,
    pub pure_top5_ann_excess_5d: Option<f64>,
    pub pure_top5_ir_5d: Option<f64>,
    pub extra: Cne5Extra,
}

mod screening;
pub use screening::*;
