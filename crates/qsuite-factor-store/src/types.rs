use crate::FactorStoreError;
use qsuite_combine::{
    CombineConfig, CombineReport, FeatureImportanceRow, FoldSummary, StoredModelArtifact,
};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

macro_rules! controlled_enum {
    ($name:ident, $case:literal, $($variant:ident => $label:literal),+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = $case)]
        pub enum $name { $($variant),+ }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self { $(Self::$variant => $label),+ })
            }
        }
        impl FromStr for $name {
            type Err = FactorStoreError;
            fn from_str(raw: &str) -> std::result::Result<Self, Self::Err> {
                match raw { $($label => Ok(Self::$variant),)+ _ => Err(FactorStoreError::InvalidInput(format!("invalid {}: {raw}", stringify!($name)))) }
            }
        }
    };
}
controlled_enum!(FactorKind, "lowercase", Expr => "expr", Lgbm => "lgbm");
controlled_enum!(FactorStatus, "lowercase", Draft => "draft", Evaluated => "evaluated", Accepted => "accepted", Rejected => "rejected");
controlled_enum!(FactorSource, "lowercase", Manual => "manual", Llm => "llm");
controlled_enum!(
    FactorSortField,
    "snake_case",
    Id => "id",
    Ir => "ir",
    Fitness => "fitness",
    RankIcIr => "rank_ic_ir",
    AnnExcessReturn => "ann_excess_return",
    MaxDrawdown => "max_drawdown",
    TwoSidedTurnover => "two_sided_turnover",
    CreatedAt => "created_at",
    UpdatedAt => "updated_at"
);
controlled_enum!(FactorSortOrder, "lowercase", Asc => "asc", Desc => "desc");

pub fn validate_factor_name(name: &str) -> Result<(), FactorStoreError> {
    let mut bytes = name.bytes();
    if bytes.next().is_some_and(|b| b.is_ascii_lowercase())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        Ok(())
    } else {
        Err(FactorStoreError::InvalidInput(format!(
            "invalid factor name {name:?}"
        )))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetRef {
    Id(i64),
    Name(String),
}
impl TargetRef {
    pub fn parse(raw: &str) -> Result<Self, FactorStoreError> {
        let raw = raw.trim();
        if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
            return raw
                .parse::<i64>()
                .ok()
                .filter(|&id| id > 0)
                .map(Self::Id)
                .ok_or_else(|| FactorStoreError::InvalidInput(format!("invalid factor id {raw}")));
        }
        validate_factor_name(raw)?;
        Ok(Self::Name(raw.to_owned()))
    }
}

pub struct CreateFactorInput<'a> {
    pub expr_toml: &'a str,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub parents: &'a [String],
    pub source: FactorSource,
    pub source_model: Option<&'a str>,
}
pub struct UpdateStatusInput<'a> {
    pub target: &'a str,
    pub new_status: FactorStatus,
    pub status_note: Option<&'a str>,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
}
#[derive(Debug, Serialize)]
pub struct UpdateFactorInput<'a> {
    pub target: &'a str,
    pub status: Option<FactorStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<Option<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<Option<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status_note: Option<Option<&'a str>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorRecord {
    pub id: i64,
    pub kind: FactorKind,
    pub name: Option<String>,
    pub description: Option<String>,
    pub expr_toml: String,
    pub expr_hash: String,
    pub canonical_hash: Option<String>,
    pub status: FactorStatus,
    pub status_note: Option<String>,
    pub source: FactorSource,
    pub source_model: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub parent_ids: Vec<i64>,
}

#[derive(Debug, Clone)]
pub struct ListFactorsQuery {
    pub study_id: Option<i64>,
    pub segment_seq: Option<i32>,
    pub kind: Option<FactorKind>,
    pub status: Option<FactorStatus>,
    pub universe: Option<String>,
    pub source: Option<FactorSource>,
    pub since: Option<String>,
    pub query: Option<String>,
    pub sort: FactorSortField,
    pub order: Option<FactorSortOrder>,
    pub limit: usize,
    pub offset: usize,
}
impl Default for ListFactorsQuery {
    fn default() -> Self {
        Self {
            study_id: None,
            segment_seq: None,
            kind: None,
            status: None,
            universe: None,
            source: None,
            since: None,
            query: None,
            sort: FactorSortField::Id,
            order: None,
            limit: 50,
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEvalDetail {
    pub yearly_breakdown: Vec<qsuite_eval::YearlyMetrics>,
    pub quantiles: Option<qsuite_eval::QuantileSummary>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorListItem {
    pub factor: FactorRecord,
    pub eval: Option<FactorEvalSummary>,
    #[serde(default)]
    pub segment_evals: Vec<FactorSegmentEval>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactorStatusCounts {
    pub total: usize,
    pub draft: usize,
    pub evaluated: usize,
    pub accepted: usize,
    pub rejected: usize,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FactorPage {
    pub items: Vec<FactorListItem>,
    pub total: usize,
    pub universes: Vec<String>,
    pub status_counts: FactorStatusCounts,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelatedFactorSummary {
    pub id: i64,
    pub kind: FactorKind,
    pub name: Option<String>,
    pub status: FactorStatus,
    pub universe: Option<String>,
    pub ir: Option<f64>,
    pub fitness: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LgbmInputFactorSnapshot {
    pub id: Option<i64>,
    pub name: String,
    pub expr_hash: String,
    pub warmup_days: usize,
    pub expr_toml: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LgbmFactorSpec {
    pub train_universe: String,
    pub train_benchmark: String,
    pub train_min_list_days: i32,
    pub train_start_date: String,
    pub train_end_date: String,
    pub combine_config: CombineConfig,
    pub input_factors: Vec<LgbmInputFactorSnapshot>,
    pub model_artifacts: Vec<StoredModelArtifact>,
    pub folds: Vec<FoldSummary>,
    pub feature_importance: Vec<FeatureImportanceRow>,
    pub oos_predicted_cells: usize,
}

pub struct CreateLgbmFactorInput<'a> {
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub parent_ids: &'a [i64],
    pub train_min_list_days: i32,
    pub input_factors: &'a [LgbmInputFactorSnapshot],
    pub model_artifacts: &'a [StoredModelArtifact],
    pub report: &'a CombineReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorDetail {
    pub factor: FactorRecord,
    pub parents: Vec<RelatedFactorSummary>,
    pub children: Vec<RelatedFactorSummary>,
    #[serde(default)]
    pub segment_evals: Vec<FactorSegmentEval>,
    pub evals: Vec<FactorEvalSummary>,
    pub lgbm_spec: Option<LgbmFactorSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorEvalWithDetail {
    #[serde(flatten)]
    pub summary: FactorEvalSummary,
    pub detail: StoredEvalDetail,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorFullDetail {
    pub factor: FactorRecord,
    pub parents: Vec<RelatedFactorSummary>,
    pub children: Vec<RelatedFactorSummary>,
    #[serde(default)]
    pub segment_evals: Vec<FactorSegmentEval>,
    pub evals: Vec<FactorEvalWithDetail>,
    pub lgbm_spec: Option<LgbmFactorSpec>,
}

fn default_benchmark() -> String {
    qsuite_factor::DEFAULT_BENCHMARK_INDEX.to_string()
}

macro_rules! eval_summary {
    ($($field:ident : $ty:ty),+ $(,)?) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        pub struct FactorEvalSummary {
            #[serde(default = "default_benchmark")]
            pub benchmark: String,
            $(pub $field: $ty),+
        }
        impl FactorEvalSummary {
            pub(crate) fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
                Ok(Self {
                    benchmark: row.get("benchmark")?,
                    $($field: row.get(stringify!($field))?),+
                })
            }
        }
    }
}
eval_summary! {
    id: i64,
    eval_config_hash: String,
    data_latest_date: String,
    start_date: String,
    end_date: String,
    trading_days: i64,
    universe: String,
    min_list_days: i64,
    neutralize: String,
    exec_price: String,
    truncation: f64,
    decay: i64,
    booksize: f64,
    ic_horizon: i64,
    param_overrides_json: String,
    ic_periods: i64,
    ic_mean: Option<f64>,
    ic_ann_ir: Option<f64>,
    rank_ic_mean: Option<f64>,
    rank_ic_ir: Option<f64>,
    rank_ic_ann_ir: Option<f64>,
    excess_pnl: f64,
    total_excess_return: f64,
    ann_excess_return: f64,
    ann_raw_return: f64,
    ann_excess_vol: Option<f64>,
    ir: Option<f64>,
    max_drawdown: f64,
    max_dd_days: i64,
    calmar: Option<f64>,
    win_days_ratio: f64,
    fitness: Option<f64>,
    avg_long_count: f64,
    avg_pool_count: f64,
    one_sided_turnover: Option<f64>,
    two_sided_turnover: Option<f64>,
    margin_bps: Option<f64>,
    monotonicity_corr: Option<f64>,
    top_bottom_spread_ann: Option<f64>,
    evaluated_at: String,
}

controlled_enum!(StudyStatus, "lowercase", Active => "active", Completed => "completed", Voided => "voided");
controlled_enum!(PhaseKind, "snake_case", FactorMining => "factor_mining", FactorCombine => "factor_combine", StrategyBacktest => "strategy_backtest", HoldoutAudit => "holdout_audit");
controlled_enum!(StudyFactorOrigin, "lowercase", Mined => "mined", Manual => "manual", Combined => "combined");

impl PhaseKind {
    pub const ALL: [Self; 4] = [
        Self::FactorMining,
        Self::FactorCombine,
        Self::StrategyBacktest,
        Self::HoldoutAudit,
    ];
    pub fn order(self) -> u8 {
        self as u8 + 1
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StudyTemplateSegment {
    pub seq: i32,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StudyPhaseBinding {
    pub phase_kind: PhaseKind,
    pub segment_seq: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StudyTemplateRecord {
    pub id: i64,
    pub key: String,
    pub name: String,
    pub description: String,
    pub is_default: bool,
    pub segments: Vec<StudyTemplateSegment>,
    pub phases: Vec<StudyPhaseBinding>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StudySegmentInput {
    pub name: String,
    pub start_date: String,
    pub end_date: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StudySegmentRecord {
    pub seq: i32,
    pub name: String,
    pub start_date: String,
    pub end_date: Option<String>,
    pub unlocked_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StudyRecord {
    pub id: i64,
    pub name: String,
    pub description: String,
    pub universe: String,
    pub benchmark: String,
    pub min_list_days: i32,
    pub neutralize: String,
    pub exec_price: String,
    pub current_segment_seq: i32,
    pub status: StudyStatus,
    pub is_default: bool,
    pub created_at: String,
    pub updated_at: String,
    pub segments: Vec<StudySegmentRecord>,
    pub phases: Vec<StudyPhaseBinding>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ListStudiesQuery {
    pub status: Option<StudyStatus>,
    pub universe: Option<String>,
    pub query: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct StudyStatusCounts {
    pub total: usize,
    pub active: usize,
    pub completed: usize,
    pub voided: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StudyListItem {
    pub study: StudyRecord,
    pub accepted_expr_count: usize,
    pub total_factor_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct StudyPage {
    pub items: Vec<StudyListItem>,
    pub total: usize,
    pub universes: Vec<String>,
    pub status_counts: StudyStatusCounts,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdvanceWarning {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StudyDetail {
    pub study: StudyRecord,
    pub accepted_expr_count: usize,
    pub total_factor_count: usize,
    pub advance_warnings: Vec<AdvanceWarning>,
    pub is_draft: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorSegmentEval {
    pub segment_seq: i32,
    pub segment_name: String,
    pub eval: FactorEvalSummary,
}

#[derive(Debug, Clone, Copy)]
pub struct CreateStudyInput<'a> {
    pub name: &'a str,
    pub description: &'a str,
    pub universe: &'a str,
    pub benchmark: &'a str,
    pub min_list_days: i32,
    pub neutralize: &'a str,
    pub exec_price: &'a str,
    pub segments: &'a [StudySegmentInput],
    pub phases: &'a [StudyPhaseBinding],
    pub set_default: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct UpdateStudyInput<'a> {
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub universe: Option<&'a str>,
    pub benchmark: Option<&'a str>,
    pub min_list_days: Option<i32>,
    pub neutralize: Option<&'a str>,
    pub exec_price: Option<&'a str>,
    pub segments: Option<&'a [StudySegmentInput]>,
    pub phases: Option<&'a [StudyPhaseBinding]>,
    pub status: Option<StudyStatus>,
}

impl Default for ListStudiesQuery {
    fn default() -> Self {
        Self {
            status: None,
            universe: None,
            query: None,
            limit: 50,
            offset: 0,
        }
    }
}
impl StudyRecord {
    pub fn segment(&self, seq: i32) -> Option<&StudySegmentRecord> {
        self.segments.iter().find(|s| s.seq == seq)
    }
    pub fn current_segment(&self) -> Option<&StudySegmentRecord> {
        self.segment(self.current_segment_seq)
    }
    pub fn phase_segment_seq(&self, kind: PhaseKind) -> Option<i32> {
        self.phases
            .iter()
            .find(|p| p.phase_kind == kind)
            .map(|p| p.segment_seq)
    }
    pub fn is_phase_active(&self, kind: PhaseKind) -> bool {
        self.status == StudyStatus::Active
            && self.phase_segment_seq(kind) == Some(self.current_segment_seq)
    }
}
