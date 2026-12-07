use qsuite_factor::{ExprEvalTiming, PanelLoadTiming};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OpTimingSummary {
    pub op: String,
    pub calls: usize,
    pub duration_us: u64,
}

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
pub struct ExprEvalTimingSummary {
    pub total_us: u64,
    pub compile_us: u64,
    pub execute_us: u64,
    pub slice_output_us: u64,
    pub executed_nodes: usize,
    pub op_timings: Vec<OpTimingSummary>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SampleBuildTimingSummary {
    pub total_us: u64,
    pub read_industry_us: u64,
    pub build_observations_us: u64,
    pub build_prices_limits_us: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SimTimingSummary {
    pub total_us: u64,
    pub weights_and_neutralize_us: u64,
    pub ic_us: u64,
    pub portfolio_exec_us: u64,
    pub quantiles_us: u64,
    pub observation_days: usize,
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FactorEvalRunTiming {
    pub total_us: u64,
    pub check_factor_us: u64,
    pub expr_eval: ExprEvalTimingSummary,
    pub build_observations_us: u64,
    pub simulate: SimTimingSummary,
    pub compute_metrics_us: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EvalTiming {
    pub total_us: u64,
    pub check_factor_us: u64,
    pub load_metadata_us: u64,
    pub panel_load: PanelLoadTimingSummary,
    pub build_universe_mask_us: u64,
    pub expr_eval: ExprEvalTimingSummary,
    pub sample_build: SampleBuildTimingSummary,
    pub simulate: SimTimingSummary,
    pub compute_metrics_us: u64,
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

impl From<ExprEvalTiming> for ExprEvalTimingSummary {
    fn from(timing: ExprEvalTiming) -> Self {
        Self {
            total_us: dur_us(timing.total),
            compile_us: dur_us(timing.compile),
            execute_us: dur_us(timing.execute),
            slice_output_us: dur_us(timing.slice_output),
            executed_nodes: timing.executed_nodes,
            op_timings: timing
                .op_timings
                .into_iter()
                .map(|op| OpTimingSummary {
                    op: format!("{:?}", op.op),
                    calls: op.calls,
                    duration_us: dur_us(op.total),
                })
                .collect(),
        }
    }
}
