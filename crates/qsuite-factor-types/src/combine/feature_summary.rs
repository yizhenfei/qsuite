use serde::{Deserialize, Serialize};

/// Counts cover out-of-sample columns from this fold only. Physical work on
/// overlapping histories is tracked separately from these logical counts.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FeatureNeutralizeSummary {
    pub column_days: u64,
    pub reference_cells: u64,
    pub missing_features: u64,
    pub uncovered_exposures: u64,
    pub valid_cells: u64,
    pub insufficient_columns: u64,
    pub zero_columns: u64,
    pub rank_deficient_columns: u64,
    pub recomputed_columns: u64,
    pub max_error_f64: f64,
    pub max_error_f32: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_digest: Option<String>,
}
