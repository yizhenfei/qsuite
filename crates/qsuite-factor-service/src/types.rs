use crate::FactorServiceError;
pub use qsuite_factor_types::cne5::{
    Cne5Coverage, Cne5Filter, Cne5Metrics, Cne5Selection, Cne5Summary,
};
use qsuite_factor_types::combine::{
    CombineConfig, CombineReport, FeatureImportanceRow, FoldSummary,
};
use qsuite_factor_types::gate::deserialize_override;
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
            type Err = FactorServiceError;
            fn from_str(raw: &str) -> std::result::Result<Self, Self::Err> {
                match raw { $($label => Ok(Self::$variant),)+ _ => Err(FactorServiceError::InvalidInput(format!("invalid {}: {raw}", stringify!($name)))) }
            }
        }
    };
}
controlled_enum!(FactorKind, "lowercase", Expr => "expr", Lgbm => "lgbm", Linear => "linear", Gru => "gru");
use qsuite_core::TradeDate;
use std::collections::BTreeMap;
pub const CURATION_VERSION: i32 = 2;
controlled_enum!(CurationVerdict,"snake_case",Keep => "keep",DupAlgebraic => "dup_algebraic",DupNearIdentical => "dup_near_identical",LowCoverage => "low_coverage",DegenerateTies => "degenerate_ties",MixedInvalid => "mixed_invalid");
controlled_enum!(CurationOverride,"snake_case",ForceKeep => "force_keep",ForceSkip => "force_skip");
controlled_enum!(CurationAssetScope,"snake_case",Universal => "universal",StockOnly => "stock_only",EtfOnly => "etf_only",MixedInvalid => "mixed_invalid");
controlled_enum!(CurationRunMode,"snake_case",Incremental => "incremental",FullRebuild => "full_rebuild");
controlled_enum!(CurationRunStatus,"lowercase",Running => "running",Completed => "completed",Failed => "failed");
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorCurationRecord {
    pub factor_id: i64,
    pub curation_version: i32,
    pub verdict: CurationVerdict,
    pub manual_override: Option<CurationOverride>,
    pub canonical_hash: String,
    pub oriented_canonical_hash: String,
    pub canonical_factor_id: Option<i64>,
    pub canonical_corr: Option<f64>,
    pub asset_scope: CurationAssetScope,
    pub field_groups: String,
    pub has_outer_ind_neut: bool,
    pub has_standard_windows: bool,
    pub ast_nodes: usize,
    pub ast_depth: usize,
    pub warmup_days: usize,
    pub fp_config_hash: Option<String>,
    pub coverage_ratio: Option<f64>,
    pub max_tie_ratio: Option<f64>,
    pub rank_autocorr_1d: Option<f64>,
    pub curated_at: String,
    pub folded_dup_count: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurationRunRecord {
    pub id: i64,
    pub market: String,
    pub mode: CurationRunMode,
    pub status: CurationRunStatus,
    pub curation_version: i32,
    pub anchor_config: qsuite_factor_types::CurationRunAnchorConfig,
    pub scanned_from_id: i64,
    pub scanned_to_id: i64,
    pub scanned_count: usize,
    pub kept_count: usize,
    pub dup_count: usize,
    pub low_quality_count: usize,
    pub elapsed_ms: u64,
    pub detail: BTreeMap<String, usize>,
    pub error_message: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FoldedVariantSummary {
    pub factor_id: i64,
    pub name: Option<String>,
    pub verdict: CurationVerdict,
    pub canonical_corr: Option<f64>,
    pub expr_toml: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorCurationDetail {
    pub curation: FactorCurationRecord,
    pub canonical_expr_toml: Option<String>,
    pub folded_variants: Vec<FoldedVariantSummary>,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CurationStats {
    pub total_expr_factors: usize,
    pub curated_factors: usize,
    pub pending_factors: usize,
    pub kept_count: usize,
    pub dup_count: usize,
    pub low_quality_count: usize,
    pub override_keep_count: usize,
    pub override_skip_count: usize,
    pub by_verdict: BTreeMap<String, usize>,
    pub by_asset_scope: BTreeMap<String, usize>,
    pub active_run: Option<CurationRunRecord>,
    pub last_completed_run: Option<CurationRunRecord>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurationProgress {
    pub stage: String,
    pub batch_scanned: usize,
    pub batch_kept: usize,
    pub batch_dup: usize,
    pub batch_low_quality: usize,
    pub total_remaining_at_start: usize,
    pub anchor_config: qsuite_factor_types::CurationRunAnchorConfig,
    pub detail_delta: BTreeMap<String, usize>,
}
pub type StageCallback = std::sync::Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Clone)]
pub struct CurateOptions {
    pub market: qsuite_core::MarketDomain,
    pub anchor_config: qsuite_factor_types::CurationAnchorConfig,
    pub reset_before_run: Option<bool>,
    pub batch_size: Option<usize>,
    pub stop: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    pub drain: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    pub on_stage: Option<StageCallback>,
    pub mode: CurationRunMode,
    pub dry_run: bool,
    pub compute_threads: Option<usize>,
    pub existing_run_id: Option<i64>,
}
impl fmt::Debug for CurateOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CurateOptions")
            .field("market", &self.market.as_str())
            .field("anchor_config", &self.anchor_config)
            .field("reset_before_run", &self.reset_before_run)
            .field("batch_size", &self.batch_size)
            .field("stop", &self.stop)
            .field("drain", &self.drain)
            .field("on_stage", &self.on_stage.is_some())
            .field("mode", &self.mode)
            .field("dry_run", &self.dry_run)
            .field("compute_threads", &self.compute_threads)
            .field("existing_run_id", &self.existing_run_id)
            .finish()
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StudySeedOptions {
    pub auto_curate: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StudySeedReport {
    pub study_id: i64,
    pub study_name: String,
    pub segment_seq: i32,
    pub candidates_eligible: usize,
    pub evaluated_count: usize,
    #[serde(default)]
    pub firewall_blocked_count: usize,
    pub eval_cache_hits: usize,
    pub synced_count: usize,
    pub synced_factor_ids: Vec<i64>,
    pub already_in_study_count: usize,
    pub elapsed_ms: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LegacyStudySeedReport {
    pub schema_version: i64,
    pub legacy_phase: Option<String>,
    pub legacy_options_json: String,
    pub signal_passed_count: Option<i64>,
    pub quality_passed_count: Option<i64>,
    pub deduped_count: Option<i64>,
    pub corr_rejected_count: Option<i64>,
    pub accepted_count: Option<i64>,
    pub flipped_count: Option<i64>,
    pub legacy_report_json: Option<String>,
}
controlled_enum!(StudySeedRunStatus, "snake_case", Queued => "queued", Running => "running",
    Completed => "completed", Cancelled => "cancelled", Failed => "failed");
controlled_enum!(StudySeedRunPhase, "snake_case", Queued => "queued", Curating => "curating",
    Selecting => "selecting", Evaluating => "evaluating",
    Completed => "completed", Cancelled => "cancelled", Failed => "failed");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StudySeedRunRecord {
    pub id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
    pub status: StudySeedRunStatus,
    pub phase: StudySeedRunPhase,
    pub options: StudySeedOptions,
    pub candidates_total: usize,
    #[serde(default)]
    pub firewall_blocked_count: usize,
    pub evaluated_count: usize,
    pub eval_cache_hits: usize,
    pub synced_count: usize,
    pub already_in_study_count: usize,
    pub consecutive_failures: usize,
    pub resume_count: usize,
    pub curation_task_id: Option<i64>,
    pub curation_target_max_factor_id: Option<i64>,
    pub report: Option<StudySeedReport>,
    pub legacy_report: Option<LegacyStudySeedReport>,
    pub error_message: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub updated_at: String,
    pub finished_at: Option<String>,
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum StudySeedExecutionOutcome {
    Completed(StudySeedRunRecord),
    Interrupted,
}

impl Default for CurateOptions {
    fn default() -> Self {
        Self {
            market: qsuite_core::MarketDomain::CnA,
            anchor_config: qsuite_factor_types::CurationAnchorConfig::default(),
            mode: CurationRunMode::Incremental,
            dry_run: false,
            compute_threads: None,
            existing_run_id: None,
            reset_before_run: None,
            batch_size: None,
            stop: None,
            drain: None,
            on_stage: None,
        }
    }
}
impl Default for StudySeedOptions {
    fn default() -> Self {
        Self { auto_curate: true }
    }
}
controlled_enum!(FactorStatus, "lowercase", Draft => "draft", Evaluated => "evaluated", Accepted => "accepted", Rejected => "rejected");
controlled_enum!(FactorSource, "lowercase", Manual => "manual", Llm => "llm", Gru => "gru", Gp => "gp", Combine => "combine");
pub use qsuite_factor_types::eval::ResearchMetrics;

// With serde_json's arbitrary_precision feature, serde's flatten buffer represents
// decimal tokens as maps. Restore JSON numbers before decoding the typed fields.
fn read_flat_metrics<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let fields = serde_json::Map::deserialize(deserializer)?;
    serde_json::from_value(serde_json::Value::Object(fields)).map_err(serde::de::Error::custom)
}

fn serialize_item_metrics<S>(metrics: &ResearchMetrics, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    let mut value = serde_json::to_value(metrics).map_err(serde::ser::Error::custom)?;
    if let Some(map) = value.as_object_mut() {
        map.remove("rank_autocorr_1d");
    }
    value.serialize(serializer)
}

macro_rules! research_sorts {
    ($($variant:ident => $field:ident = $label:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum FactorSortField {
            Id, Ir, Fitness, RankIcIr, AnnExcessReturn, MaxDrawdown, TwoSidedTurnover,
            #[serde(rename = "net_top5_excess_5d", alias = "net_top5_excess5d")]
            NetTop5Excess5d,
            #[serde(rename = "net_top5_excess_10d", alias = "net_top5_excess10d")]
            NetTop5Excess10d,
            CreatedAt, UpdatedAt,
            #[serde(rename="r2_total")]
            R2Total,
            #[serde(rename="r2_style")]
            R2Style,
            #[serde(rename="pure_rank_ic_ann_ir_5d")]
            PureRankIcAnnIr5d,
            #[serde(rename="ic_retention_5d")]
            IcRetention5d,
            $(#[serde(rename = $label)] $variant,)+
        }

        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum FactorSetPriority {
            #[default]
            Fitness, Ir, AbsRankIcIr, LowTurnover, Margin,
            #[serde(rename = "net_top5_excess_5d", alias = "net_top5_excess5d")]
            NetTop5Excess5d,
            #[serde(rename = "net_top5_excess_10d", alias = "net_top5_excess10d")]
            NetTop5Excess10d,
            CustomNetHeadExcess,
            #[serde(rename="pure_rank_ic_ann_ir_5d")]
            PureRankIcAnnIr5d,
            $(#[serde(rename = $label)] $variant,)+
        }

        impl FactorSetPriority {
            pub fn score(
                self,
                item: &FactorSetItemSummary,
                round_trip_cost_bps: f64,
            ) -> Option<f64> {
                self.score_with_ann(item, round_trip_cost_bps, 242.0, 10)
            }

            pub fn score_with_ann(
                self,
                item: &FactorSetItemSummary,
                round_trip_cost_bps: f64,
                periods_per_year: f64,
                custom_horizon: usize,
            ) -> Option<f64> {
                match self {
                    Self::Fitness => item.fitness,
                    Self::PureRankIcAnnIr5d => item.cne5?.pure_rank_ic_ann_ir_5d.filter(|v| v.is_finite()),
                    Self::Ir => item.ir,
                    Self::AbsRankIcIr => item.rank_ic_ir.map(f64::abs),
                    Self::LowTurnover => item.two_sided_turnover,
                    Self::Margin => item.margin_bps,
                    Self::NetTop5Excess5d => net_head_excess(
                        item.research.top5_ann_excess_5d,
                        item.research.top5_one_sided_turnover_5d,
                        5,
                        round_trip_cost_bps,
                        periods_per_year,
                    ),
                    Self::NetTop5Excess10d => net_head_excess(
                        item.research.top5_ann_excess_10d,
                        item.research.top5_one_sided_turnover_10d,
                        10,
                        round_trip_cost_bps,
                        periods_per_year,
                    ),
                    Self::CustomNetHeadExcess => net_head_excess(
                        item.research.custom_head_ann_excess,
                        item.research.custom_head_one_sided_turnover,
                        custom_horizon,
                        round_trip_cost_bps,
                        periods_per_year,
                    ),
                    $(Self::$variant => item.research.$field,)+
                }
            }
        }
    };
}

research_sorts! {
    RankIc1d => rank_ic_1d = "rank_ic_1d",
    RankIcIr1d => rank_ic_ir_1d = "rank_ic_ir_1d",
    RankIcIrAnn1d => rank_ic_ir_ann_1d = "rank_ic_ir_ann_1d",
    RankIc5d => rank_ic_5d = "rank_ic_5d",
    RankIcIr5d => rank_ic_ir_5d = "rank_ic_ir_5d",
    RankIcIrAnn5d => rank_ic_ir_ann_5d = "rank_ic_ir_ann_5d",
    RankIc10d => rank_ic_10d = "rank_ic_10d",
    RankIcIr10d => rank_ic_ir_10d = "rank_ic_ir_10d",
    RankIcIrAnn10d => rank_ic_ir_ann_10d = "rank_ic_ir_ann_10d",
    RankIc20d => rank_ic_20d = "rank_ic_20d",
    RankIcIr20d => rank_ic_ir_20d = "rank_ic_ir_20d",
    RankIcIrAnn20d => rank_ic_ir_ann_20d = "rank_ic_ir_ann_20d",
    IcDecay5d => ic_decay_5d = "ic_decay_5d",
    Top5AnnExcess => top5_ann_excess = "top5_ann_excess",
    Top5Ir => top5_ir = "top5_ir",
    Top5OneSidedTurnover => top5_one_sided_turnover = "top5_one_sided_turnover",
    Top5AnnExcess5d => top5_ann_excess_5d = "top5_ann_excess_5d",
    Top5Ir5d => top5_ir_5d = "top5_ir_5d",
    Top5OneSidedTurnover5d => top5_one_sided_turnover_5d = "top5_one_sided_turnover_5d",
    Top5AnnExcess10d => top5_ann_excess_10d = "top5_ann_excess_10d",
    Top5Ir10d => top5_ir_10d = "top5_ir_10d",
    Top5OneSidedTurnover10d => top5_one_sided_turnover_10d = "top5_one_sided_turnover_10d",
    Top5AnnExcess20d => top5_ann_excess_20d = "top5_ann_excess_20d",
    Top5Ir20d => top5_ir_20d = "top5_ir_20d",
    Top5OneSidedTurnover20d => top5_one_sided_turnover_20d = "top5_one_sided_turnover_20d",
    Top10AnnExcess => top10_ann_excess = "top10_ann_excess",
    Top10Ir => top10_ir = "top10_ir",
    Top10OneSidedTurnover => top10_one_sided_turnover = "top10_one_sided_turnover",
    Top10AnnExcess5d => top10_ann_excess_5d = "top10_ann_excess_5d",
    Top10Ir5d => top10_ir_5d = "top10_ir_5d",
    Top10OneSidedTurnover5d => top10_one_sided_turnover_5d = "top10_one_sided_turnover_5d",
    Top10AnnExcess10d => top10_ann_excess_10d = "top10_ann_excess_10d",
    Top10Ir10d => top10_ir_10d = "top10_ir_10d",
    Top10OneSidedTurnover10d => top10_one_sided_turnover_10d = "top10_one_sided_turnover_10d",
    Top10AnnExcess20d => top10_ann_excess_20d = "top10_ann_excess_20d",
    Top10Ir20d => top10_ir_20d = "top10_ir_20d",
    Top10OneSidedTurnover20d => top10_one_sided_turnover_20d = "top10_one_sided_turnover_20d",
    Q1SpreadShare => q1_spread_share = "q1_spread_share",
    CorrSize => corr_size = "corr_size",
    CorrLiq => corr_liq = "corr_liq",
    CorrVol => corr_vol = "corr_vol",
    Coverage => coverage = "coverage",
    TieRatio => tie_ratio = "tie_ratio",
}

impl FactorSortField {
    pub fn requires_cne5(self) -> bool {
        matches!(
            self,
            Self::R2Total | Self::R2Style | Self::PureRankIcAnnIr5d | Self::IcRetention5d
        )
    }
    pub fn cne5_value(self, m: &Cne5Metrics) -> Option<f64> {
        match self {
            Self::R2Total => m.r2_total_mean,
            Self::R2Style => m.r2_style_mean,
            Self::PureRankIcAnnIr5d => m.pure_rank_ic_ann_ir_5d,
            Self::IcRetention5d => m.ic_retention_5d,
            _ => None,
        }
        .filter(|v| v.is_finite())
    }
}

impl FactorSetPriority {
    pub fn requires_cne5(self) -> bool {
        self == Self::PureRankIcAnnIr5d
    }
}

impl fmt::Display for FactorSortField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = serde_json::to_value(self).map_err(|_| fmt::Error)?;
        f.write_str(name.as_str().ok_or(fmt::Error)?)
    }
}

impl FromStr for FactorSortField {
    type Err = FactorServiceError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        serde_json::from_value(s.into())
            .map_err(|_| FactorServiceError::InvalidInput(format!("invalid factor sort: {s}")))
    }
}

pub(crate) struct ResearchBound {
    pub key: &'static str,
    pub field: &'static str,
    pub limit: f64,
    pub upper: bool,
    pub absolute: bool,
    pub value: Option<f64>,
}

// One declaration drives both SQL list predicates and in-memory preview comparisons.
macro_rules! research_filters {
    ($($key:ident => $field:ident),+ $(,)?) => {
        #[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct ResearchFilter {
            #[serde(skip_serializing_if = "Option::is_none")]
            pub min_margin_bps: Option<f64>,
            $(
                #[serde(skip_serializing_if = "Option::is_none")]
                pub $key: Option<f64>,
            )+
        }

        // Decode the flat query object in one pass to keep duplicate- and
        // unknown-key rejection, including when arbitrary_precision is enabled.
        #[derive(Default, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct ListFactorFilter {
            min_margin_bps: Option<f64>,
            $($key: Option<f64>,)+
            max_r2_total: Option<f64>,
            max_r2_style: Option<f64>,
            min_pure_rank_ic_ann_ir_5d: Option<f64>,
            min_abs_pure_rank_ic_ann_ir_5d: Option<f64>,
        }

        impl ListFactorFilter {
            pub fn split(self, cne5_ret_kind: Option<qsuite_core::cne5::Cne5ReturnKind>) -> (ResearchFilter,Cne5Filter) {
                (ResearchFilter {
                    min_margin_bps: self.min_margin_bps,
                    $($key:self.$key,)+
                }, Cne5Filter {
                    max_r2_total:self.max_r2_total,
                    max_r2_style:self.max_r2_style,
                    min_pure_rank_ic_ann_ir_5d:self.min_pure_rank_ic_ann_ir_5d,
                    min_abs_pure_rank_ic_ann_ir_5d:self.min_abs_pure_rank_ic_ann_ir_5d,
                    cne5_ret_kind,
                })
            }
        }

        impl ResearchFilter {
            pub const FIELD_NAMES: &'static [&'static str] = &[
                "min_margin_bps",
                $(stringify!($key),)+
            ];

            fn bound_mut(&mut self, key: &str) -> Option<&mut Option<f64>> {
                match key {
                    "min_margin_bps" => Some(&mut self.min_margin_bps),
                    $(stringify!($key) => Some(&mut self.$key),)+
                    _ => None,
                }
            }

            pub(crate) fn bounds(&self, metrics: &ResearchMetrics, margin_bps: Option<f64>) -> impl Iterator<Item=ResearchBound> {
                [
                    ("min_margin_bps", "margin_bps", margin_bps, self.min_margin_bps),
                    $((stringify!($key), stringify!($field), metrics.$field, self.$key),)+
                ].into_iter().filter_map(|(key,field,value,limit)| Some(ResearchBound {
                    key, field, value, limit:limit?, upper:key.starts_with("max_"), absolute:key.contains("_abs_"),
                }))
            }
        }
    };
}

research_filters! {
    min_abs_rank_ic_5d => rank_ic_5d,
    min_rank_ic_ir_5d => rank_ic_ir_5d,
    min_rank_ic_10d => rank_ic_10d,
    min_abs_rank_ic_10d => rank_ic_10d,
    min_rank_ic_ir_10d => rank_ic_ir_10d,
    min_rank_ic_20d => rank_ic_20d,
    min_abs_rank_ic_20d => rank_ic_20d,
    min_rank_ic_ir_20d => rank_ic_ir_20d,
    min_ic_decay_5d => ic_decay_5d,
    min_coverage => coverage,
    max_tie_ratio => tie_ratio,
    min_corr_size => corr_size,
    max_corr_size => corr_size,
    max_abs_corr_size => corr_size,
    min_corr_liq => corr_liq,
    max_corr_liq => corr_liq,
    max_abs_corr_liq => corr_liq,
    min_corr_vol => corr_vol,
    max_corr_vol => corr_vol,
    max_abs_corr_vol => corr_vol,
    min_top5_ann_excess => top5_ann_excess,
    min_top5_ir => top5_ir,
    max_top5_one_sided_turnover => top5_one_sided_turnover,
    min_top5_ann_excess_5d => top5_ann_excess_5d,
    min_top5_ir_5d => top5_ir_5d,
    max_top5_one_sided_turnover_5d => top5_one_sided_turnover_5d,
    min_top5_ann_excess_10d => top5_ann_excess_10d,
    min_top5_ir_10d => top5_ir_10d,
    max_top5_one_sided_turnover_10d => top5_one_sided_turnover_10d,
    min_top5_ann_excess_20d => top5_ann_excess_20d,
    min_top5_ir_20d => top5_ir_20d,
    max_top5_one_sided_turnover_20d => top5_one_sided_turnover_20d,
    min_top10_ann_excess => top10_ann_excess,
    min_top10_ir => top10_ir,
    max_top10_one_sided_turnover => top10_one_sided_turnover,
    min_top10_ann_excess_5d => top10_ann_excess_5d,
    min_top10_ir_5d => top10_ir_5d,
    max_top10_one_sided_turnover_5d => top10_one_sided_turnover_5d,
    min_top10_ann_excess_10d => top10_ann_excess_10d,
    min_top10_ir_10d => top10_ir_10d,
    max_top10_one_sided_turnover_10d => top10_one_sided_turnover_10d,
    min_top10_ann_excess_20d => top10_ann_excess_20d,
    min_top10_ir_20d => top10_ir_20d,
    max_top10_one_sided_turnover_20d => top10_one_sided_turnover_20d,
}

#[test]
fn research_filter_accepts_json_decimal_tokens_in_nested_specs() {
    let raw = r#"{"name":"screen","spec":{"min_coverage":0.0,"min_margin_bps":15.0,"min_corr_size":-0.25}}"#;
    let create: CreateStudyFactorSetInput = serde_json::from_str(raw).unwrap();
    assert_eq!(create.spec.research.min_coverage, Some(0.0));
    assert_eq!(create.spec.research.min_margin_bps, Some(15.0));
    assert_eq!(create.spec.research.min_corr_size, Some(-0.25));
}

impl ResearchFilter {
    pub(crate) fn validate(&self) -> Result<(), FactorServiceError> {
        if self.bounds(&Default::default(), None).any(|b| {
            !b.limit.is_finite()
                || (b.absolute
                    || matches!(b.field, "coverage" | "tie_ratio")
                    || b.field.contains("turnover"))
                    && !(0.0..=1.0).contains(&b.limit)
                || (b.field.starts_with("rank_ic_")
                    && !b.field.contains("_ir_")
                    && !b.absolute
                    && !(-1.0..=1.0).contains(&b.limit))
        }) {
            return Err(FactorServiceError::InvalidInput(
                "invalid research filter bounds".into(),
            ));
        }
        for (min_opt, max_opt, abs_opt) in [
            (
                self.min_corr_size,
                self.max_corr_size,
                self.max_abs_corr_size,
            ),
            (self.min_corr_liq, self.max_corr_liq, self.max_abs_corr_liq),
            (self.min_corr_vol, self.max_corr_vol, self.max_abs_corr_vol),
        ] {
            let abs = abs_opt.unwrap_or(1.0);
            let min = min_opt.unwrap_or(-1.0);
            let max = max_opt.unwrap_or(1.0);
            if !(-1.0..=1.0).contains(&min)
                || !(-1.0..=1.0).contains(&max)
                || min > max
                || min > abs
                || (max < 0.0 && max.abs() > abs)
            {
                return Err(FactorServiceError::InvalidInput(
                    "invalid research filter bounds".into(),
                ));
            }
        }
        Ok(())
    }
}

controlled_enum!(FactorSortOrder, "lowercase", Asc => "asc", Desc => "desc");

pub fn validate_factor_name(name: &str) -> Result<(), FactorServiceError> {
    let mut bytes = name.bytes();
    if bytes.next().is_some_and(|b| b.is_ascii_lowercase())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        Ok(())
    } else {
        Err(FactorServiceError::InvalidInput(format!(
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
    pub fn parse(raw: &str) -> Result<Self, FactorServiceError> {
        let raw = raw.trim();
        if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
            return raw
                .parse::<i64>()
                .ok()
                .filter(|&id| id > 0)
                .map(Self::Id)
                .ok_or_else(|| {
                    FactorServiceError::InvalidInput(format!("invalid factor id {raw}"))
                });
        }
        validate_factor_name(raw)?;
        Ok(Self::Name(raw.to_owned()))
    }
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
    pub expr_toml: Option<String>,
    pub expr_hash: String,
    pub canonical_hash: Option<String>,
    #[serde(default)]
    pub oriented_canonical_hash: Option<String>,
    #[serde(default)]
    pub field_groups: Vec<FieldGroup>,
    pub status: FactorStatus,
    pub status_note: Option<String>,
    pub source: FactorSource,
    pub source_model: Option<String>,
    #[serde(default)]
    pub discovery_end_date: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub parent_ids: Vec<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum LineageVisibility {
    /// Admin / ReadOnly / internal callers: full read-only lineage visibility.
    #[default]
    All,
    /// Research principal: GP/GRU job_id visible; LLM job_id & proposal_id visible
    /// only when linked to a proposal submitted by `principal_id`.
    Research { principal_id: String },
}

impl LineageVisibility {
    pub fn research_principal(&self) -> Option<&str> {
        match self {
            Self::All => None,
            Self::Research { principal_id } => Some(principal_id.as_str()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Cne5Pending {
    pub study_id: i64,
    pub segment: i32,
    pub ret_kind: qsuite_core::cne5::Cne5ReturnKind,
    pub factor_ids: Vec<i64>,
    pub missing_count: usize,
}

#[derive(Debug, Clone)]
pub struct Cne5Window {
    pub study_id: i64,
    pub segment: i32,
    pub ret_kind: qsuite_core::cne5::Cne5ReturnKind,
    pub spec_hash: String,
    pub end: TradeDate,
}

#[derive(Debug, Clone)]
pub struct ListFactorsQuery {
    pub cne5: Cne5Filter,
    pub research: ResearchFilter,
    pub missing_research_after: Option<i64>,
    pub study_id: Option<i64>,
    pub segment_seq: Option<i32>,
    pub market: Option<String>,
    pub arena_id: Option<i64>,
    pub job_id: Option<i64>,
    pub proposal_id: Option<i64>,
    pub lineage_visibility: LineageVisibility,
    pub verdict: Option<String>,
    pub kind: Option<FactorKind>,
    pub kinds: Vec<FactorKind>,
    pub signal_role: Option<StudySignalRole>,
    pub status: Option<FactorStatus>,
    pub universe: Option<String>,
    pub source: Option<FactorSource>,
    pub exclude_sources: Vec<FactorSource>,
    pub field_groups: Vec<FieldGroup>,
    pub max_discovery_end_date: Option<TradeDate>,
    pub since: Option<String>,
    pub query: Option<String>,
    pub sort: FactorSortField,
    pub order: Option<FactorSortOrder>,
    pub limit: usize,
    pub offset: usize,
}
impl ListFactorsQuery {
    pub fn uses_cne5(&self) -> bool {
        !self.cne5.is_empty() || self.sort.requires_cne5()
    }
}
impl Default for ListFactorsQuery {
    fn default() -> Self {
        Self {
            study_id: None,
            segment_seq: None,
            market: None,
            arena_id: None,
            job_id: None,
            proposal_id: None,
            lineage_visibility: LineageVisibility::All,
            verdict: None,
            kind: None,
            kinds: Vec::new(),
            signal_role: None,
            status: None,
            universe: None,
            source: None,
            exclude_sources: Vec::new(),
            field_groups: Vec::new(),
            max_discovery_end_date: None,
            since: None,
            query: None,
            cne5: Cne5Filter::default(),
            research: ResearchFilter::default(),
            missing_research_after: None,
            sort: FactorSortField::Id,
            order: None,
            limit: 50,
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEvalDetail {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_coverage: Option<qsuite_factor_types::eval::ScopeCoverage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub research: Option<ResearchMetrics>,
    pub yearly_breakdown: Vec<qsuite_factor_types::eval::YearlyMetrics>,
    #[serde(default)]
    pub monthly_breakdown: Vec<qsuite_factor_types::eval::MonthlyMetrics>,
    pub quantiles: Option<qsuite_factor_types::eval::QuantileSummary>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorListItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5: Option<Cne5Metrics>,
    pub factor: FactorRecord,
    pub eval: Option<FactorEvalSummary>,
    #[serde(default, alias = "segment_evals")]
    pub segment_history: Vec<FactorSegmentEval>,
    #[serde(default)]
    pub curation: Option<FactorCurationRecord>,
    #[serde(default)]
    pub market: String,
    #[serde(default)]
    pub arena_ids: Vec<i64>,
    #[serde(default)]
    pub job_id: Option<i64>,
    #[serde(default)]
    pub proposal_id: Option<i64>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_coverage: Option<Cne5Coverage>,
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
    #[serde(default)]
    pub expr_hash: String,
    pub warmup_days: usize,
    #[serde(default)]
    pub expr_toml: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CombineInputIssueKind {
    Mismatch,
    Unverified,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CombineInputIssue {
    pub kind: CombineInputIssueKind,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LgbmFactorSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection_universe: Option<String>,
    pub factor_set_id: Option<i64>,
    pub factor_set_name: Option<String>,

    #[serde(default)]
    pub base_factor_id: Option<i64>,
    #[serde(default)]
    pub combine_diff: Option<CombineDiff>,
    pub train_universe: String,
    pub train_benchmark: String,
    pub train_min_list_days: i32,
    pub train_start_date: String,
    pub train_end_date: String,
    pub combine_config: CombineConfig,
    pub input_factors: Vec<LgbmInputFactorSnapshot>,
    #[serde(
        default,
        alias = "context_factors",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub extra_factors: Vec<LgbmInputFactorSnapshot>,
    pub model_blob_sha256: String,
    pub folds: Vec<FoldSummary>,
    pub feature_importance: Vec<FeatureImportanceRow>,
    pub oos_predicted_cells: usize,
}

#[derive(Serialize)]
pub struct CreateLgbmFactorInput<'a> {
    #[serde(default)]
    pub factor_set_id: Option<i64>,
    pub base_factor_id: Option<i64>,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub parent_ids: &'a [i64],
    pub train_min_list_days: i32,
    pub input_factors: &'a [LgbmInputFactorSnapshot],
    #[serde(default)]
    pub extra_factors: &'a [LgbmInputFactorSnapshot],
    pub model_blob_sha256: &'a str,
    pub report: &'a CombineReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentCombineModelRecord {
    pub factor_id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
    pub input_factors: Vec<LgbmInputFactorSnapshot>,
    pub extra_factors: Vec<LgbmInputFactorSnapshot>,
    pub model_blob_sha256: String,
    pub folds: Vec<FoldSummary>,
    pub oos_predicted_cells: usize,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentGruModelRecord {
    pub factor_id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
    pub extra_factors: Vec<GruExtraFactorSnapshot>,
    pub model_blob_sha256: String,
    pub folds: Vec<qsuite_factor_types::gru::GruFoldSummary>,
    pub oos_predicted_cells: usize,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorDetail {
    #[serde(default)]
    pub curation: Option<FactorCurationRecord>,
    pub factor: FactorRecord,
    #[serde(default)]
    pub eval: Option<FactorEvalSummary>,
    pub parents: Vec<RelatedFactorSummary>,
    pub children: Vec<RelatedFactorSummary>,
    #[serde(default, alias = "segment_evals")]
    pub segment_history: Vec<FactorSegmentEval>,
    pub evals: Vec<FactorEvalSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_issue: Option<CombineInputIssue>,
    pub lgbm_spec: Option<LgbmFactorSpec>,
    #[serde(default)]
    pub gru_spec: Option<FactorGruSpec>,
    #[serde(default)]
    pub arena_memberships: Vec<FactorArenaMembership>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorEvalWithDetail {
    #[serde(flatten)]
    pub summary: FactorEvalSummary,
    pub detail: StoredEvalDetail,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorFullDetail {
    #[serde(default)]
    pub curation: Option<FactorCurationRecord>,
    pub factor: FactorRecord,
    #[serde(default)]
    pub eval: Option<FactorEvalSummary>,
    pub parents: Vec<RelatedFactorSummary>,
    pub children: Vec<RelatedFactorSummary>,
    #[serde(default, alias = "segment_evals")]
    pub segment_history: Vec<FactorSegmentEval>,
    pub evals: Vec<FactorEvalWithDetail>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_issue: Option<CombineInputIssue>,
    pub lgbm_spec: Option<LgbmFactorSpec>,
    #[serde(default)]
    pub gru_spec: Option<FactorGruSpec>,
    #[serde(default)]
    pub arena_memberships: Vec<FactorArenaMembership>,
}

fn default_benchmark() -> String {
    qsuite_factor::DEFAULT_BENCHMARK_INDEX.to_string()
}

fn default_market_cn_a() -> String {
    "cn_a".to_string()
}

fn default_bar_interval_1d() -> String {
    "1d".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackfillTarget {
    pub eval_id: i64,
    pub evaluated_at: String,
    pub eval_config_hash: String,
}

macro_rules! eval_summary {
    ($($(#[$meta:meta])* $field:ident $(=> $col:literal)? : $ty:ty),+ $(,)?) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        pub struct FactorEvalSummary {
            #[serde(flatten, deserialize_with = "read_flat_metrics")]
            pub research: ResearchMetrics,
            #[serde(default = "default_benchmark")]
            pub benchmark: String,
            #[serde(default = "default_market_cn_a")]
            pub market: String,
            #[serde(default = "default_bar_interval_1d")]
            pub bar_interval: String,
            #[serde(default)]
            pub fee_bps: f64,
            #[serde(default)]
            pub ts_metrics_json: Option<String>,
            $($(#[$meta])* pub $field: $ty),+
        }
        impl FactorEvalSummary {
            pub(crate) fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
                Ok(Self {
                    research: {
                        #[derive(Deserialize)]
                        struct Slice { research: Option<ResearchMetrics> }
                        let idx = row.as_ref().column_index("detail_json")?;
                        let raw: String = row.get("detail_json")?;
                        serde_json::from_str::<Slice>(&raw).map_err(|err| rusqlite::Error::FromSqlConversionFailure(
                            idx, rusqlite::types::Type::Text, Box::new(err)
                        ))?.research.unwrap_or_default()
                    },
                    benchmark: row.get("benchmark")?,
                    market: row.get("market")?,
                    bar_interval: row.get("bar_interval")?,
                    fee_bps: row.get("fee_bps")?,
                    ts_metrics_json: row.get("ts_metrics_json")?,
                    $($field: row.get(eval_summary!(@col $field $(=> $col)?))?),+
                })
            }
        }
    };
    (@col $field:ident) => { stringify!($field) };
    (@col $field:ident => $col:literal) => { $col };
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
    #[serde(alias = "monotonicity_corr")]
    monotonicity => "monotonicity_corr": Option<f64>,
    top_bottom_spread_ann: Option<f64>,
    evaluated_at: String,
}

impl FactorEvalSummary {
    pub fn from_report(id: i64, report: &FactorEvalReport, evaluated_at: String) -> Self {
        let c = &report.config;
        let p = &report.portfolio;
        Self {
            research: report.research.unwrap_or_default(),
            benchmark: c.benchmark.clone(),
            market: default_market_cn_a(),
            bar_interval: default_bar_interval_1d(),
            fee_bps: qsuite_factor_types::eval::normalize_fee_bps(c.fee_bps),
            ts_metrics_json: None,
            id,
            eval_config_hash: report.eval_config_hash.clone(),
            data_latest_date: c.data_latest_date.to_string(),
            start_date: c.start_date.to_string(),
            end_date: c.end_date.to_string(),
            trading_days: c.trading_days as i64,
            universe: c.universe.clone(),
            min_list_days: i64::from(c.min_list_days),
            neutralize: c.neutralize.to_string(),
            exec_price: c.exec_price.to_string(),
            truncation: c.truncation,
            decay: c.decay as i64,
            booksize: c.booksize,
            ic_horizon: c.ic_horizon as i64,
            param_overrides_json: report.param_overrides_json.clone(),
            ic_periods: report.ic.periods as i64,
            ic_mean: report.ic.mean,
            ic_ann_ir: report.ic.annualized_ir,
            rank_ic_mean: report.rank_ic.mean,
            rank_ic_ir: report.rank_ic.ir,
            rank_ic_ann_ir: report.rank_ic.annualized_ir,
            excess_pnl: p.excess_pnl,
            total_excess_return: p.total_excess_return,
            ann_excess_return: p.ann_excess_return,
            ann_raw_return: p.ann_raw_return,
            ann_excess_vol: p.ann_excess_vol,
            ir: p.ir,
            max_drawdown: p.max_drawdown,
            max_dd_days: p.max_dd_days as i64,
            calmar: p.calmar,
            win_days_ratio: p.win_days_ratio,
            fitness: p.fitness,
            avg_long_count: p.avg_long_count,
            avg_pool_count: p.avg_pool_count,
            one_sided_turnover: p.one_sided_turnover,
            two_sided_turnover: p.two_sided_turnover,
            margin_bps: p.margin_bps,
            monotonicity: report.quantiles.as_ref().and_then(|q| q.monotonicity),
            top_bottom_spread_ann: report.quantiles.as_ref().map(|q| q.top_bottom_spread_ann),
            evaluated_at,
        }
    }
}

controlled_enum!(StudyStatus, "lowercase", Active => "active", Completed => "completed", Voided => "voided");
controlled_enum!(PhaseKind, "snake_case", FactorScreening => "factor_screening", FactorCombine => "factor_combine", StrategyBacktest => "strategy_backtest", HoldoutAudit => "holdout_audit");
controlled_enum!(StudyFactorOrigin, "lowercase", Mined => "mined", Manual => "manual", Combined => "combined", Seeded => "seeded");
controlled_enum!(StudySignalRole, "lowercase", Models => "models", Factors => "factors");
controlled_enum!(HoldoutCombinePolicy, "snake_case", FrozenLastFold => "frozen_last_fold", RollingContinuation => "rolling_continuation");

#[expect(
    clippy::derivable_impls,
    reason = "HoldoutCombinePolicy is generated by controlled_enum! macro which does not support #[default]"
)]
impl Default for HoldoutCombinePolicy {
    fn default() -> Self {
        Self::FrozenLastFold
    }
}

impl PhaseKind {
    pub const ALL: [Self; 4] = [
        Self::FactorScreening,
        Self::FactorCombine,
        Self::StrategyBacktest,
        Self::HoldoutAudit,
    ];
    pub fn order(self) -> u8 {
        self as u8 + 1
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HoldoutLockedEvalSettings {
    pub param_overrides_json: String,
    pub decay: usize,
    pub truncation: f64,
    pub booksize: f64,
    pub ic_horizon: usize,
}

impl Default for HoldoutLockedEvalSettings {
    fn default() -> Self {
        Self {
            param_overrides_json: "{}".into(),
            decay: 0,
            truncation: 0.08,
            booksize: 10_000_000.0,
            ic_horizon: 1,
        }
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StudyRecord {
    pub id: i64,
    pub market: String,
    pub bar_interval: String,
    pub fee_bps: f64,
    pub name: String,
    pub description: String,
    pub universe: String,
    pub benchmark: String,
    pub min_list_days: i32,
    pub neutralize: String,
    pub exec_price: String,
    #[serde(default)]
    pub ignore_discovery_watermark: bool,
    #[serde(default)]
    pub holdout_policy: HoldoutCombinePolicy,
    pub current_segment_seq: i32,
    pub status: StudyStatus,
    pub is_default: bool,
    pub created_at: String,
    pub updated_at: String,
    pub segments: Vec<StudySegmentRecord>,
    pub phases: Vec<StudyPhaseBinding>,
}

impl StudyRecord {
    pub fn market_domain(&self) -> std::result::Result<qsuite_core::MarketDomain, String> {
        self.market
            .parse()
            .map_err(|e| format!("invalid study.market {:?}: {e}", self.market))
    }

    pub fn bar_interval_typed(&self) -> std::result::Result<qsuite_core::BarInterval, String> {
        self.bar_interval
            .parse()
            .map_err(|e| format!("invalid study.bar_interval {:?}: {e}", self.bar_interval))
    }
}

controlled_enum!(
    StudySortField,
    "snake_case",
    UpdatedAt => "updated_at",
    Id => "id",
    Factors => "factors"
);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ListStudiesQuery {
    pub market: Option<String>,
    pub status: Option<StudyStatus>,
    pub universe: Option<String>,
    pub query: Option<String>,
    pub sort: Option<StudySortField>,
    pub order: Option<FactorSortOrder>,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StudyListItem {
    pub study: StudyRecord,
    pub evaluated_expr_count: usize,
    pub accepted_expr_count: usize,
    pub total_factor_count: usize,
    #[serde(default)]
    pub accepted_combo_count: usize,
    #[serde(default)]
    pub backtest_run_count: usize,
    #[serde(default)]
    pub active_task_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct HoldoutEvalStatus {
    pub accepted_model_count: usize,
    pub evaluated_model_count: usize,
    pub accepted_factor_count: usize,
    pub evaluated_factor_count: usize,
    pub active_eval_task_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StudyDetail {
    pub pending_sync_count: usize,
    #[serde(default)]
    pub firewall_blocked_count: usize,
    pub study: StudyRecord,
    pub evaluated_expr_count: usize,
    pub accepted_expr_count: usize,
    #[serde(default)]
    pub accepted_lgbm_count: usize,
    #[serde(default)]
    pub accepted_gru_count: usize,
    pub total_factor_count: usize,
    pub advance_warnings: Vec<AdvanceWarning>,
    #[serde(default)]
    pub complete_warnings: Vec<AdvanceWarning>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holdout_eval_status: Option<HoldoutEvalStatus>,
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
    pub market: &'a str,
    pub bar_interval: &'a str,
    pub fee_bps: f64,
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
    pub ignore_discovery_watermark: bool,
    pub holdout_policy: HoldoutCombinePolicy,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct UpdateStudyInput<'a> {
    pub bar_interval: Option<&'a str>,
    pub fee_bps: Option<f64>,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub universe: Option<&'a str>,
    pub benchmark: Option<&'a str>,
    pub min_list_days: Option<i32>,
    pub neutralize: Option<&'a str>,
    pub exec_price: Option<&'a str>,
    pub ignore_discovery_watermark: Option<bool>,
    pub holdout_policy: Option<HoldoutCombinePolicy>,
    pub segments: Option<&'a [StudySegmentInput]>,
    pub phases: Option<&'a [StudyPhaseBinding]>,
    pub status: Option<StudyStatus>,
}

impl Default for ListStudiesQuery {
    fn default() -> Self {
        Self {
            market: None,
            status: None,
            universe: None,
            query: None,
            sort: None,
            order: None,
            limit: 50,
            offset: 0,
        }
    }
}
impl StudyRecord {
    pub fn can_sync_factors(&self) -> bool {
        self.status == StudyStatus::Active
            && self.is_phase_active(
                if self.phase_segment_seq(PhaseKind::FactorScreening).is_some() {
                    PhaseKind::FactorScreening
                } else {
                    PhaseKind::FactorCombine
                },
            )
    }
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CombineFactorRef {
    pub id: i64,
    pub name: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CombineParamChange {
    pub field: String,
    pub label: String,
    pub before: String,
    pub after: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CombineDiff {
    pub base_factor_id: i64,
    pub base_factor_name: Option<String>,
    pub base_feature_count: usize,
    pub current_feature_count: usize,
    pub added_factors: Vec<CombineFactorRef>,
    pub removed_factors: Vec<CombineFactorRef>,
    pub param_changes: Vec<CombineParamChange>,
}
controlled_enum!(StudyCombineRunStatus,"snake_case",Queued=>"queued",Running=>"running",Completed=>"completed",Cancelled=>"cancelled",Failed=>"failed");

/// Trading dates through the market watermark. A missing snapshot cannot
/// establish which rolling slices a training run would use.
pub trait CombineCalendarSource: fmt::Debug + Send + Sync {
    fn trading_dates(&self, snapshot: Option<&str>) -> Option<Vec<TradeDate>>;

    fn cne5_observation_digest(
        &self,
        snapshot: &str,
        dates: &[TradeDate],
    ) -> Result<String, String> {
        let _ = (snapshot, dates);
        Err("CNE5 observation metadata unavailable".into())
    }

    fn current_snapshot(&self) -> Option<String> {
        None
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CreateStudyCombineRunInput {
    #[serde(default)]
    pub factor_set_id: Option<i64>,
    pub target_name: Option<String>,
    pub description: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub base_factor_id: Option<i64>,
    pub input_factor_ids: Option<Vec<i64>>,
    pub combine_config: CombineConfig,
}
/// Resolved in one read snapshot before preparing any worker request.
pub struct CombineExecution {
    pub study: StudyRecord,
    pub factors: Vec<FactorRecord>,
    pub slices: Vec<FactorSetSliceRecord>,
    pub reuse: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StudyCombineRunRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection_universe: Option<String>,
    pub factor_set_id: Option<i64>,
    pub factor_set_name: Option<String>,
    pub id: i64,
    #[serde(default)]
    pub task_id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
    pub status: StudyCombineRunStatus,
    pub target_name: Option<String>,
    pub description: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<String>,
    pub base_factor_id: Option<i64>,
    pub input_factor_ids: Vec<i64>,
    pub combine_config: CombineConfig,
    pub combine_diff: Option<CombineDiff>,
    pub done_folds: usize,
    pub total_folds: usize,
    pub result_factor_id: Option<i64>,
    pub result_factor_name: Option<String>,
    pub error_message: Option<String>,
    pub consecutive_failures: usize,
    pub created_at: String,
    pub started_at: Option<String>,
    pub updated_at: String,
    pub finished_at: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StudyCombineRunDetail {
    #[serde(flatten)]
    pub run: StudyCombineRunRecord,
    pub log_text: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleFactorBenchmark {
    pub factor_id: i64,
    pub name: Option<String>,
    pub segment_seq: i32,
    pub ir: Option<f64>,
    pub fitness: Option<f64>,
    pub rank_ic_ir: Option<f64>,
    pub ann_excess_return: f64,
}

controlled_enum!(FactorSetStatus, "snake_case", Queued => "queued", Running => "running", Ready => "ready", Cancelled => "cancelled", Failed => "failed");
controlled_enum!(FactorSetSourceKind,"snake_case",SeedImport=>"seed_import",Derived=>"derived",ModelPrune=>"model_prune",Manual=>"manual");
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactorSetCombineOp {
    Union,
    Intersect,
    #[serde(alias = "diff")]
    Subtract,
}
impl fmt::Display for FactorSetCombineOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Union => "union",
            Self::Intersect => "intersect",
            Self::Subtract => "subtract",
        })
    }
}
impl FromStr for FactorSetCombineOp {
    type Err = FactorServiceError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "union" => Ok(Self::Union),
            "intersect" => Ok(Self::Intersect),
            "subtract" | "diff" => Ok(Self::Subtract),
            _ => Err(FactorServiceError::InvalidInput(format!(
                "invalid factor set combine_op: {s}"
            ))),
        }
    }
}
fn default_derived_kind() -> FactorSetSourceKind {
    FactorSetSourceKind::Derived
}

pub const DEFAULT_ROUND_TRIP_COST_BPS: f64 = 35.0;
pub const DEFAULT_ROLLING_HEAD_QUANTILE: f64 = 0.05;

fn default_head_quantile() -> f64 {
    DEFAULT_ROLLING_HEAD_QUANTILE
}

fn default_true_flag() -> bool {
    true
}

controlled_enum!(
    RollingWatermarkMode,
    "snake_case",
    SliceEnd => "slice_end",
    SegmentEnd => "segment_end"
);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactorSetRollingSpec {
    pub step_bars: usize,
    pub window_bars: usize,
    pub eval_horizon: usize,
    #[serde(default = "default_head_quantile")]
    pub head_quantile: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_replacements: Option<usize>,
    #[serde(default = "default_true_flag")]
    pub auto_import_global: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark_mode: Option<RollingWatermarkMode>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldGroupQuota {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ratio: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedFieldGroupQuota {
    pub min: usize,
    pub max: Option<usize>,
}

impl FieldGroupQuota {
    pub fn resolve(
        &self,
        group: FieldGroup,
        max_factors: Option<usize>,
    ) -> std::result::Result<ResolvedFieldGroupQuota, String> {
        if self.min.is_none()
            && self.max.is_none()
            && self.min_ratio.is_none()
            && self.max_ratio.is_none()
        {
            return Err(format!(
                "field_group_quotas.{group} must specify at least one of min, max, min_ratio, or max_ratio"
            ));
        }
        if let Some(r) = self.min_ratio {
            if !r.is_finite() || !(0.0..=1.0).contains(&r) {
                return Err(format!(
                    "field_group_quotas.{group}.min_ratio must be finite and within [0.0, 1.0]"
                ));
            }
            if max_factors.is_none() {
                return Err(format!(
                    "field_group_quotas.{group}.min_ratio requires max_factors"
                ));
            }
        }
        if let Some(r) = self.max_ratio {
            if !r.is_finite() || !(0.0..=1.0).contains(&r) {
                return Err(format!(
                    "field_group_quotas.{group}.max_ratio must be finite and within [0.0, 1.0]"
                ));
            }
            if max_factors.is_none() {
                return Err(format!(
                    "field_group_quotas.{group}.max_ratio requires max_factors"
                ));
            }
        }
        let ratio_min = self
            .min_ratio
            .zip(max_factors)
            .map(|(r, cap)| resolve_ratio_bound(r, cap, true));
        let ratio_max = self
            .max_ratio
            .zip(max_factors)
            .map(|(r, cap)| resolve_ratio_bound(r, cap, false));
        let eff_min = match (self.min, ratio_min) {
            (Some(a), Some(b)) => a.max(b),
            (Some(a), None) | (None, Some(a)) => a,
            (None, None) => 0,
        };
        let eff_max = match (self.max, ratio_max) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        };
        if let Some(hi) = eff_max
            && eff_min > hi
        {
            return Err(format!(
                "field_group_quotas.{group} effective min ({eff_min}) exceeds effective max ({hi})"
            ));
        }
        if let Some(cap) = max_factors
            && eff_min > cap
        {
            return Err(format!(
                "field_group_quotas.{group} effective min ({eff_min}) exceeds max_factors ({cap})"
            ));
        }
        Ok(ResolvedFieldGroupQuota {
            min: eff_min,
            max: eff_max,
        })
    }
}

/// Exact decimal rational conversion of `ratio * cap` using Rust's shortest decimal
/// representation (`f64::to_string`) and overflow-free right-to-left `u128` digit multiplication.
/// Guarantees exact `floor` / `ceil` with zero IEEE-754 binary multiplication drift for all
/// `ratio` in `[0.0, 1.0]` and all `cap: usize`.
fn resolve_ratio_bound(ratio: f64, cap: usize, round_up: bool) -> usize {
    if ratio <= 0.0 || cap == 0 {
        return 0;
    }
    if ratio >= 1.0 {
        return cap;
    }
    let repr = ratio.to_string();
    let frac_digits = repr
        .split_once('.')
        .map(|(_, frac)| frac.trim_end_matches('0'))
        .unwrap_or("");
    if frac_digits.is_empty() {
        return 0;
    }
    let cap_u128 = cap as u128;
    let mut carry = 0u128;
    let mut has_nonzero_frac = false;
    for byte in frac_digits.bytes().rev() {
        let digit = u128::from(byte - b'0');
        let prod = cap_u128 * digit + carry;
        if !prod.is_multiple_of(10) {
            has_nonzero_frac = true;
        }
        carry = prod / 10;
    }
    let base = carry as usize;
    if round_up && has_nonzero_frac {
        base.saturating_add(1).min(cap)
    } else {
        base.min(cap)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldGroupQuotaShortfall {
    pub field_group: FieldGroup,
    pub required_min: usize,
    pub actual_count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FactorSetSliceRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5: Option<Cne5Selection>,
    pub set_id: i64,
    pub segment_seq: i32,
    pub slice_seq: usize,
    pub window_start: String,
    pub window_end: String,
    pub effective_date: String,
    pub eval_config_hash: String,
    pub factor_ids: Vec<i64>,
    #[serde(default)]
    pub field_group_counts: BTreeMap<FieldGroup, usize>,
    #[serde(default)]
    pub quota_shortfalls: Vec<FieldGroupQuotaShortfall>,
    pub replaced_count: usize,
    pub jaccard_prev: Option<f64>,
    pub created_at: String,
}

/// Resolves the additional post-hoc round-trip cost (bps) for factor-set screening/ranking.
///
/// - When `study_fee_bps == 0.0`, head excess returns are gross, so omitting `spec_round_trip_cost_bps`
///   preserves the legacy `DEFAULT_ROUND_TRIP_COST_BPS` (35.0 bps) default.
/// - When `study_fee_bps > 0.0`, the evaluation engine already deducts `study_fee_bps` natively from
///   head excess returns; omitting `spec_round_trip_cost_bps` therefore yields `0.0` to prevent double
///   counting, while an explicit positive override applies incremental stress/impact cost on top.
pub fn effective_round_trip_cost_bps(
    study_fee_bps: f64,
    spec_round_trip_cost_bps: Option<f64>,
) -> f64 {
    let study_fee = qsuite_factor_types::eval::normalize_fee_bps(study_fee_bps);
    if study_fee > 0.0 {
        spec_round_trip_cost_bps.unwrap_or(0.0)
    } else {
        spec_round_trip_cost_bps.unwrap_or(DEFAULT_ROUND_TRIP_COST_BPS)
    }
}

#[expect(
    clippy::float_arithmetic,
    reason = "research screening metric for annualized net-of-cost head excess return"
)]
pub fn net_head_excess(
    ann_excess: Option<f64>,
    one_sided_turnover: Option<f64>,
    horizon_bars: usize,
    round_trip_cost_bps: f64,
    periods_per_year: f64,
) -> Option<f64> {
    if horizon_bars == 0
        || !round_trip_cost_bps.is_finite()
        || !periods_per_year.is_finite()
        || periods_per_year <= 0.0
    {
        return None;
    }
    let excess = ann_excess.filter(|v| v.is_finite())?;
    let turnover = one_sided_turnover.filter(|v| v.is_finite())?;
    let val = excess
        - turnover * (periods_per_year / horizon_bars as f64) * (round_trip_cost_bps / 10_000.0);
    val.is_finite().then_some(val)
}

pub fn net_top5_excess(
    ann_excess: Option<f64>,
    one_sided_turnover: Option<f64>,
    horizon_days: usize,
    round_trip_cost_bps: f64,
) -> Option<f64> {
    net_head_excess(
        ann_excess,
        one_sided_turnover,
        horizon_days,
        round_trip_cost_bps,
        242.0,
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArenaSnapshotMember {
    pub factor_id: i64,
    pub discovery_end_date: String,
    pub expr_hash: String,
}

/// Immutable selection inputs. Parent and exclusion set IDs have been
/// resolved to members, so evaluation never needs a deleted dependency.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CombineRollingPlan {
    pub spec: FactorSetFilterSpec,
    pub parent_ids: Option<Vec<i64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot: Option<Vec<ArenaSnapshotMember>>,
    pub slices: Vec<FactorSetSliceRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Default)]
pub struct FactorSetFilterSpec {
    #[serde(flatten)]
    pub cne5: Cne5Filter,
    #[serde(flatten)]
    pub research: ResearchFilter,
    #[serde(default)]
    pub accepted_only: bool,
    pub parent_set_id: Option<i64>,
    /// Assigned by the store when the rolling build is submitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_version: Option<i64>,
    pub secondary_set_id: Option<i64>,
    pub combine_op: Option<FactorSetCombineOp>,
    /// Restricts evaluation and orthogonal selection, never the candidate ID list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_universe: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eval_start: Option<TradeDate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eval_end: Option<TradeDate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub neutralize: Option<qsuite_factor_types::eval::NeutralizeMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rolling: Option<FactorSetRollingSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_discovery_end_date: Option<TradeDate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<FactorSource>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_sources: Vec<FactorSource>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include_field_groups: Vec<FieldGroup>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_field_groups: Vec<FieldGroup>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_group_quotas: BTreeMap<FieldGroup, FieldGroupQuota>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round_trip_cost_bps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_net_top5_excess_5d: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_net_top5_excess_10d: Option<f64>,
    pub min_ir: Option<f64>,
    pub min_fitness: Option<f64>,
    pub min_abs_rank_ic: Option<f64>,
    pub max_two_sided_turnover: Option<f64>,
    pub min_two_sided_turnover: Option<f64>,
    pub min_autocorr: Option<f64>,
    pub max_autocorr: Option<f64>,
    pub min_positive_year_ratio: Option<f64>,
    pub max_abs_rank_corr: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_factors: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub exact_orthogonal: bool,
    #[serde(default)]
    pub sort_by: FactorSetPriority,
    #[serde(default)]
    pub include_ids: Vec<i64>,
    #[serde(default)]
    pub exclude_ids: Vec<i64>,
    #[serde(default)]
    pub exclude_set_ids: Vec<i64>,
}

const FACTOR_SET_SPEC_OWN_FIELDS: &[&str] = &[
    "max_r2_total",
    "max_r2_style",
    "min_pure_rank_ic_ann_ir_5d",
    "min_abs_pure_rank_ic_ann_ir_5d",
    "cne5_ret_kind",
    "accepted_only",
    "parent_set_id",
    "parent_snapshot_version",
    "secondary_set_id",
    "combine_op",
    "scope_universe",
    "eval_start",
    "eval_end",
    "neutralize",
    "rolling",
    "max_discovery_end_date",
    "sources",
    "exclude_sources",
    "include_field_groups",
    "exclude_field_groups",
    "field_group_quotas",
    "round_trip_cost_bps",
    "min_net_top5_excess_5d",
    "min_net_top5_excess_10d",
    "min_ir",
    "min_fitness",
    "min_abs_rank_ic",
    "max_two_sided_turnover",
    "min_two_sided_turnover",
    "min_autocorr",
    "max_autocorr",
    "min_positive_year_ratio",
    "max_abs_rank_corr",
    "max_factors",
    "exact_orthogonal",
    "sort_by",
    "include_ids",
    "exclude_ids",
    "exclude_set_ids",
];

// serde_json's arbitrary_precision represents some numbers as a private map
// in deserialize_any. Request each field's type before any Value or flatten
// buffering can make a user-supplied object indistinguishable from a number.
impl<'de> Deserialize<'de> for FactorSetFilterSpec {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::{Error as _, IgnoredAny, MapAccess, Visitor};

        fn next_or_default<'de, T: Deserialize<'de> + Default, A: MapAccess<'de>>(
            map: &mut A,
        ) -> Result<T, A::Error> {
            Ok(map.next_value::<Option<T>>()?.unwrap_or_default())
        }

        struct SpecVisitor;

        impl<'de> Visitor<'de> for SpecVisitor {
            type Value = FactorSetFilterSpec;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a factor set filter object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut spec = FactorSetFilterSpec::default();
                let mut sort_by = None;
                let mut seen = std::collections::BTreeSet::new();
                while let Some(key) = map.next_key::<String>()? {
                    if seen.contains(&key) {
                        return Err(A::Error::custom(format_args!("duplicate field `{key}`")));
                    }
                    match key.as_str() {
                        "max_r2_total" => spec.cne5.max_r2_total = map.next_value()?,
                        "max_r2_style" => spec.cne5.max_r2_style = map.next_value()?,
                        "min_pure_rank_ic_ann_ir_5d" => {
                            spec.cne5.min_pure_rank_ic_ann_ir_5d = map.next_value()?
                        }
                        "min_abs_pure_rank_ic_ann_ir_5d" => {
                            spec.cne5.min_abs_pure_rank_ic_ann_ir_5d = map.next_value()?
                        }
                        "cne5_ret_kind" => spec.cne5.cne5_ret_kind = map.next_value()?,
                        "accepted_only" => spec.accepted_only = next_or_default(&mut map)?,
                        "parent_set_id" => spec.parent_set_id = map.next_value()?,
                        "parent_snapshot_version" => {
                            spec.parent_snapshot_version = map.next_value()?
                        }
                        "secondary_set_id" => spec.secondary_set_id = map.next_value()?,
                        "combine_op" => spec.combine_op = map.next_value()?,
                        "scope_universe" => spec.scope_universe = map.next_value()?,
                        "eval_start" => spec.eval_start = map.next_value()?,
                        "eval_end" => spec.eval_end = map.next_value()?,
                        "neutralize" => spec.neutralize = map.next_value()?,
                        "rolling" => spec.rolling = map.next_value()?,
                        "max_discovery_end_date" => {
                            spec.max_discovery_end_date = map.next_value()?
                        }
                        "sources" => spec.sources = next_or_default(&mut map)?,
                        "exclude_sources" => spec.exclude_sources = next_or_default(&mut map)?,
                        "include_field_groups" => {
                            spec.include_field_groups = next_or_default(&mut map)?
                        }
                        "exclude_field_groups" => {
                            spec.exclude_field_groups = next_or_default(&mut map)?
                        }
                        "field_group_quotas" => {
                            spec.field_group_quotas = next_or_default::<GroupQuotas, _>(&mut map)?.0
                        }
                        "round_trip_cost_bps" => spec.round_trip_cost_bps = map.next_value()?,
                        "min_net_top5_excess_5d" => {
                            spec.min_net_top5_excess_5d = map.next_value()?
                        }
                        "min_net_top5_excess_10d" => {
                            spec.min_net_top5_excess_10d = map.next_value()?
                        }
                        "min_ir" => spec.min_ir = map.next_value()?,
                        "min_fitness" => spec.min_fitness = map.next_value()?,
                        "min_abs_rank_ic" => spec.min_abs_rank_ic = map.next_value()?,
                        "max_two_sided_turnover" => {
                            spec.max_two_sided_turnover = map.next_value()?
                        }
                        "min_two_sided_turnover" => {
                            spec.min_two_sided_turnover = map.next_value()?
                        }
                        "min_autocorr" => spec.min_autocorr = map.next_value()?,
                        "max_autocorr" => spec.max_autocorr = map.next_value()?,
                        "min_positive_year_ratio" => {
                            spec.min_positive_year_ratio = map.next_value()?
                        }
                        "max_abs_rank_corr" => spec.max_abs_rank_corr = map.next_value()?,
                        "max_factors" => spec.max_factors = map.next_value()?,
                        "exact_orthogonal" => spec.exact_orthogonal = next_or_default(&mut map)?,
                        "include_ids" => spec.include_ids = next_or_default(&mut map)?,
                        "exclude_ids" => spec.exclude_ids = next_or_default(&mut map)?,
                        "exclude_set_ids" => spec.exclude_set_ids = next_or_default(&mut map)?,
                        "sort_by" | "priority" => {
                            if let Some(value) = map.next_value::<Option<FactorSetPriority>>()?
                                && sort_by.replace(value).is_some()
                            {
                                return Err(A::Error::custom(
                                    "cannot specify both sort_by and legacy alias priority",
                                ));
                            }
                        }
                        // Legacy persisted JSON specs can still contain this retired field.
                        "include_composites" => {
                            map.next_value::<IgnoredAny>()?;
                        }
                        other => {
                            let Some(bound) = spec.research.bound_mut(other) else {
                                static EXPECTED: std::sync::LazyLock<Vec<&'static str>> =
                                    std::sync::LazyLock::new(|| {
                                        let mut fields = FACTOR_SET_SPEC_OWN_FIELDS.to_vec();
                                        fields.extend_from_slice(ResearchFilter::FIELD_NAMES);
                                        fields
                                    });
                                return Err(A::Error::unknown_field(other, &EXPECTED));
                            };
                            *bound = map.next_value()?;
                        }
                    }
                    seen.insert(key);
                }
                spec.sort_by = sort_by.unwrap_or_default();
                Ok(spec)
            }
        }

        deserializer.deserialize_map(SpecVisitor)
    }
}

#[derive(Default)]
struct GroupQuotas(BTreeMap<FieldGroup, FieldGroupQuota>);

impl<'de> Deserialize<'de> for GroupQuotas {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::{Error as _, MapAccess, Visitor};

        struct QuotaVisitor;

        impl<'de> Visitor<'de> for QuotaVisitor {
            type Value = GroupQuotas;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("quotas by field group")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<GroupQuotas, A::Error> {
                let mut quotas = BTreeMap::new();
                while let Some(group) = map.next_key::<FieldGroup>()? {
                    if quotas.contains_key(&group) {
                        return Err(A::Error::duplicate_field(group.as_str()));
                    }
                    quotas.insert(group, map.next_value()?);
                }
                Ok(GroupQuotas(quotas))
            }
        }

        deserializer.deserialize_map(QuotaVisitor)
    }
}

impl FactorSetFilterSpec {
    pub fn uses_cne5(&self) -> bool {
        !self.cne5.is_empty() || self.sort_by.requires_cne5()
    }

    pub fn cne5_sortable(&self, item: &FactorSetItemSummary) -> bool {
        !self.sort_by.requires_cne5()
            || item
                .cne5
                .and_then(|m| m.pure_rank_ic_ann_ir_5d)
                .is_some_and(f64::is_finite)
    }

    pub fn is_point_in_time(&self) -> bool {
        self.eval_start.is_some() || self.eval_end.is_some()
    }

    pub fn is_rolling(&self) -> bool {
        self.rolling.is_some()
    }

    pub fn resolved_round_trip_cost_bps(&self) -> f64 {
        effective_round_trip_cost_bps(0.0, self.round_trip_cost_bps)
    }

    pub fn effective_round_trip_cost_bps(&self, study_fee_bps: f64) -> f64 {
        effective_round_trip_cost_bps(study_fee_bps, self.round_trip_cost_bps)
    }

    pub fn allows_source(&self, source: FactorSource) -> bool {
        (self.sources.is_empty() || self.sources.contains(&source))
            && !self.exclude_sources.contains(&source)
    }

    pub fn allows_field_groups(&self, groups: &[FieldGroup]) -> bool {
        let include_ok = self.include_field_groups.is_empty()
            || groups.iter().any(|g| self.include_field_groups.contains(g));
        let exclude_ok = !groups.iter().any(|g| self.exclude_field_groups.contains(g));
        include_ok && exclude_ok
    }

    pub fn resolved_field_group_quotas(
        &self,
    ) -> std::result::Result<BTreeMap<FieldGroup, ResolvedFieldGroupQuota>, String> {
        let mut resolved = BTreeMap::new();
        for (&group, quota) in &self.field_group_quotas {
            resolved.insert(group, quota.resolve(group, self.max_factors)?);
        }
        Ok(resolved)
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FactorSetItemSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5: Option<Cne5Metrics>,
    #[serde(
        flatten,
        serialize_with = "serialize_item_metrics",
        deserialize_with = "read_flat_metrics"
    )]
    pub research: ResearchMetrics,
    pub margin_bps: Option<f64>,
    pub factor_id: i64,
    pub name: Option<String>,
    pub description: Option<String>,
    #[serde(default)]
    pub field_groups: Vec<FieldGroup>,
    pub ir: Option<f64>,
    pub fitness: Option<f64>,
    pub rank_ic_mean: Option<f64>,
    pub rank_ic_ir: Option<f64>,
    pub ann_excess_return: Option<f64>,
    pub two_sided_turnover: Option<f64>,
    pub rank_autocorr_1d: Option<f64>,
    pub positive_year_ratio: Option<f64>,
    pub folded_count: usize,
    pub has_fingerprint: bool,
    #[serde(default)]
    pub active_slices: usize,
    #[serde(default)]
    pub total_slices: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FactorSetPreview {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_coverage: Option<Cne5Coverage>,
    pub source_count: usize,
    pub metric_passed_count: usize,
    pub corr_folded_count: usize,
    pub missing_fingerprint_count: usize,
    pub selected_count: usize,
    #[serde(default)]
    pub items_truncated: bool,
    #[serde(default)]
    pub cycle_mix: Option<String>,
    pub mean_ir: Option<f64>,
    pub mean_fitness: Option<f64>,
    pub mean_turnover: Option<f64>,
    pub mean_autocorr: Option<f64>,
    #[serde(default)]
    pub field_group_counts: BTreeMap<FieldGroup, usize>,
    pub items: Vec<FactorSetItemSummary>,
}

// The detail flattens the record on the wire. Serde's flatten on input would
// buffer the entire spec via deserialize_any, losing the distinction between
// decimals and objects before FactorSetFilterSpec can read the fields.
macro_rules! factor_set_records {
    (
        record { $($(#[$attr:meta])* $field:ident: $ty:ty,)+ }
        detail { $($(#[$extra_attr:meta])* $extra:ident: $extra_ty:ty,)+ }
    ) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        pub struct StudyFactorSetRecord {
            $($(#[$attr])* pub $field: $ty,)+
        }

        #[derive(Debug, Clone, PartialEq, Serialize)]
        pub struct StudyFactorSetDetail {
            #[serde(flatten)]
            pub set: StudyFactorSetRecord,
            $($(#[$extra_attr])* pub $extra: $extra_ty,)+
        }

        impl<'de> Deserialize<'de> for StudyFactorSetDetail {
            fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
                #[derive(Deserialize)]
                struct Detail {
                    $($(#[$attr])* $field: $ty,)+
                    $($(#[$extra_attr])* $extra: $extra_ty,)+
                    // Keep the object-only shape and ignore future response fields.
                    #[serde(flatten)]
                    _unknown: BTreeMap<String, serde::de::IgnoredAny>,
                }
                let detail = Detail::deserialize(de)?;
                Ok(Self {
                    set: StudyFactorSetRecord { $($field: detail.$field,)+ },
                    $($extra: detail.$extra,)+
                })
            }
        }
    };
}

factor_set_records! {
    record {
        status: FactorSetStatus,
        build_task_id: Option<i64>,
        build_stage: Option<String>,
        progress_done: usize,
        progress_total: Option<usize>,
        error_message: Option<String>,
        id: i64,
        study_id: i64,
        name: String,
        description: Option<String>,
        #[serde(default)]
        tags: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        archived_at: Option<String>,
        source_kind: FactorSetSourceKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        snapshot_version: Option<i64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source_arena_ids: Vec<i64>,
        source_model_id: Option<i64>,
        spec: FactorSetFilterSpec,
        parent_set_id: Option<i64>,
        secondary_set_id: Option<i64>,
        parent_set_name: Option<String>,
        secondary_set_name: Option<String>,
        source_model_name: Option<String>,
        source_seed_run_id: Option<i64>,
        #[serde(default)]
        segment_seq: Option<i32>,
        #[serde(default)]
        folded_count: usize,
        factor_count: usize,
        #[serde(default)]
        slice_count: usize,
        mean_ir: Option<f64>,
        mean_fitness: Option<f64>,
        mean_turnover: Option<f64>,
        mean_autocorr: Option<f64>,
        created_at: String,
        updated_at: String,
    }
    detail {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cne5_coverage: Option<Cne5Coverage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cne5_summary: Option<Cne5Summary>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task_id: Option<i64>,
        factor_ids: Vec<i64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        unattached_ids: Vec<i64>,
        #[serde(default)]
        field_group_counts: BTreeMap<FieldGroup, usize>,
        #[serde(default)]
        quota_shortfalls: Vec<FieldGroupQuotaShortfall>,
        items: Vec<FactorSetItemSummary>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        slices: Vec<FactorSetSliceRecord>,
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StudyFactorSetPage {
    pub items: Vec<StudyFactorSetRecord>,
    pub total: usize,
    pub limit: usize,
    pub offset: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FactorSetSliceDetail {
    pub slice: FactorSetSliceRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_universe: Option<String>,
    pub items: Vec<FactorSetItemSummary>,
    #[serde(default)]
    pub prev_slice_seq: Option<usize>,
    #[serde(default)]
    pub added_ids: Vec<i64>,
    #[serde(default)]
    pub dropped_ids: Vec<i64>,
    #[serde(default)]
    pub dropped_items: Vec<FactorSetItemSummary>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateStudyFactorSetInput {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default = "default_derived_kind")]
    pub source_kind: FactorSetSourceKind,
    #[serde(default)]
    pub source_model_id: Option<i64>,
    #[serde(default)]
    pub spec: FactorSetFilterSpec,
    #[serde(default)]
    pub factor_ids: Option<Vec<i64>>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct UpdateStudyFactorSetInput {
    pub name: Option<String>,
    pub description: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UpdateAssetMetaInput {
    #[serde(default)]
    pub add_tags: Vec<String>,
    #[serde(default)]
    pub remove_tags: Vec<String>,
    #[serde(default)]
    pub note: Option<Option<String>>,
    #[serde(default)]
    pub archived: Option<bool>,
}

pub use qsuite_factor::{ExprEquivalence, FieldGroup};
pub use qsuite_factor_types::{
    ArenaRejectReason, BlobSha256, CurationAnchorConfig, CurationAnchorWindow, DuplicatePolicy,
    ExprMatch, FingerprintConfigHash, MinedFactorSource,
};

pub struct StandaloneGruSpecInput<'a> {
    pub train_universe: &'a str,
    pub train_benchmark: &'a str,
    pub train_min_list_days: i32,
    pub train_start_date: &'a str,
    pub train_end_date: &'a str,
    pub gru_config: &'a GruTrainConfig,
    pub extra_factors: &'a [GruExtraFactorSnapshot],
    pub folds: &'a [GruFoldSummary],
    pub oos_predicted_cells: usize,
}

pub enum FactorDefinition<'a> {
    Expr {
        checked: &'a qsuite_factor::CheckedFactor,
        parents: &'a [i64],
    },
    StandaloneGru {
        spec_hash: &'a str,
        spec: StandaloneGruSpecInput<'a>,
        model_blob_sha256: &'a BlobSha256,
    },
}

pub enum FactorCreateOrigin<'a> {
    Manual {
        watermark: Option<qsuite_core::TradeDate>,
    },
    Mined {
        source: MinedFactorSource,
        source_model: Option<&'a str>,
        arena_id: i64,
    },
}

pub struct CreateFactorCmd<'a> {
    pub market: qsuite_core::MarketDomain,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub definition: FactorDefinition<'a>,
    pub origin: FactorCreateOrigin<'a>,
    pub on_duplicate: DuplicatePolicy,
}

#[derive(Debug, Clone)]
pub enum CreateFactorOutcome {
    Created {
        factor: FactorRecord,
    },
    ReusedExisting {
        factor: FactorRecord,
        matched_by: ExprEquivalence,
    },
}

#[derive(Debug, Clone, Default)]
pub struct FactorMetaPatch<'a> {
    pub name: Option<Option<&'a str>>,
    pub description: Option<Option<&'a str>>,
}

pub struct SaveExprCandidateCmd<'a> {
    pub market: qsuite_core::MarketDomain,
    pub checked: &'a qsuite_factor::CheckedFactor,
    pub source: &'a str,
    pub source_model: Option<&'a str>,
    pub hypothesis: Option<&'a str>,
    pub generated_end_date: Option<qsuite_core::TradeDate>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExprCandidateRecord {
    pub id: i64,
    pub market: String,
    pub expr_toml: String,
    pub expr_hash: String,
    pub canonical_hash: String,
    pub oriented_canonical_hash: String,
    pub source: String,
    pub source_model: Option<String>,
    pub hypothesis: Option<String>,
    pub generated_end_date: Option<String>,
    pub promoted_factor_id: Option<i64>,
    pub created_at: String,
}

use qsuite_factor_types::{
    eval::{FactorEvalReport, FactorFingerprint},
    gru::{GruFoldSummary, GruTrainConfig},
};
macro_rules! mining_record {
    (@column $field:ident) => { stringify!($field) };
    (@column $field:ident => $column:literal) => { $column };
    ($name:ident, $label:ident: $enum:ty, $($(#[$attr:meta])* $field:ident: $ty:ty $(=> $column:literal)?),+ $(,)?) => {
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        pub struct $name { pub $label: $enum, $($(#[$attr])* pub $field: $ty),+ }
        impl $name {
            pub(crate) fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
                let index = row.as_ref().column_index(stringify!($label))?;
                let label = row.get::<_, String>(index)?.parse().map_err(|error: FactorServiceError|
                    rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, Box::new(error)))?;
                Ok(Self { $label: label, $($field: row.get(mining_record!(@column $field $(=> $column)?))?),+ })
            }
        }
    };
}
controlled_enum!(GruMiningRunStatus,"lowercase",Queued=>"queued",Running=>"running",Completed=>"completed",Stopped=>"stopped",Cancelled=>"cancelled",Failed=>"failed");
pub type GruExtraFactorSnapshot = LgbmInputFactorSnapshot;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorGruSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection_universe: Option<String>,
    pub train_universe: String,
    pub train_benchmark: String,
    pub train_min_list_days: i32,
    pub train_start_date: String,
    pub train_end_date: String,
    pub gru_config: GruTrainConfig,
    pub extra_factors: Vec<GruExtraFactorSnapshot>,
    pub model_blob_sha256: String,
    pub factor_set_id: Option<i64>,
    pub folds: Vec<GruFoldSummary>,
    pub oos_predicted_cells: usize,
}

pub struct CreateGruFactorInput<'a> {
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub status: FactorStatus,
    pub source: FactorSource,
    pub mining_arena_id: Option<i64>,
    pub job_id: Option<i64>,
    pub study_id: Option<i64>,
    pub segment_seq: Option<i32>,
    pub model_blob_sha256: &'a str,
    pub factor_set_id: Option<i64>,
    pub gru_config: &'a GruTrainConfig,
    pub extra_factors: &'a [GruExtraFactorSnapshot],
    pub folds: &'a [GruFoldSummary],
    pub oos_predicted_cells: usize,
    pub report: &'a FactorEvalReport,
    pub fingerprint: Option<&'a FactorFingerprint>,
}

controlled_enum!(GruMiningOutcome, "snake_case", HashDup => "hash_dup", TrainFailed => "train_failed", QualityFailed => "quality_failed", TooCorrelated => "too_correlated", Accepted => "accepted");

mining_record! {
    GruMiningRunRecord, status: GruMiningRunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    selection_universe: Option<String>,
    id: i64 => "task_id", task_id: i64 => "task_id", mining_arena_id: Option<i64>, study_id: Option<i64>, segment_seq: Option<i32>, trials_total: usize,
    error_message: Option<String>, finished_at: Option<String>, config_hash: String,
    config_toml: String, trials_completed: usize,
    total_accepted: usize, started_at: String, updated_at: String,
}
mining_record! {
    GruMiningAttemptRecord, outcome: GruMiningOutcome,
    id: i64, run_id: i64, trial_index: usize, factor_id: Option<i64>, spec_hash: String,
    candidate_json: String, diagnostic_json: String, elapsed_ms: u64, created_at: String,
}

pub struct CreateGruMiningRunInput<'a> {
    pub mining_arena_id: Option<i64>,
    pub study_id: Option<i64>,
    pub segment_seq: Option<i32>,
    pub trials_total: usize,
    pub config_hash: &'a str,
    pub config_toml: &'a str,
}

pub struct UpdateGruMiningRunInput {
    pub run_id: i64,
    pub status: GruMiningRunStatus,
    pub error_message: Option<String>,
}

#[derive(Clone, Copy)]
pub struct CreateGruMiningAttemptInput<'a> {
    pub run_id: i64,
    pub trial_index: usize,
    pub factor_id: Option<i64>,
    pub spec_hash: &'a str,
    pub candidate_json: &'a str,
    pub outcome: GruMiningOutcome,
    pub diagnostic_json: &'a str,
    pub elapsed_ms: u64,
}

controlled_enum!(MiningArenaStatus, "lowercase", Active => "active", Archived => "archived");
controlled_enum!(MiningArenaFactorStatus, "lowercase", Accepted => "accepted", Rejected => "rejected");
controlled_enum!(MiningArenaFactorOrigin, "lowercase", Llm => "llm", Gru => "gru", Gp => "gp", Import => "import");

fn default_arena_ic_horizon() -> u32 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MiningArenaRecord {
    pub id: i64,
    pub market: String,
    pub bar_interval: String,
    pub fee_bps: f64,
    pub name: String,
    pub description: String,
    pub universe: String,
    pub benchmark: String,
    pub min_list_days: i32,
    pub neutralize: String,
    pub exec_price: String,
    pub start_date: String,
    pub end_date: String,
    #[serde(default = "default_arena_ic_horizon")]
    pub ic_horizon: u32,
    #[serde(default)]
    pub max_two_sided_turnover: Option<f64>,
    #[serde(default)]
    pub min_margin_bps: Option<f64>,
    #[serde(default)]
    pub min_rank_autocorr_1d: Option<f64>,
    #[serde(default)]
    pub min_rank_ic: Option<f64>,
    #[serde(default)]
    pub min_rank_ic_ann_ir: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_override"
    )]
    pub min_ic_periods: Option<Option<usize>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_override"
    )]
    pub min_positive_year_ratio: Option<Option<f64>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_override"
    )]
    pub max_single_year_pnl_share: Option<Option<f64>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_override"
    )]
    pub min_positive_month_ratio: Option<Option<f64>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_override"
    )]
    pub max_single_month_pnl_share: Option<Option<f64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_corr_size: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_abs_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_corr_size: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_abs_corr_size: Option<f64>,
    pub status: MiningArenaStatus,
    pub created_at: String,
    pub updated_at: String,
}

impl MiningArenaRecord {
    pub fn style_gate(&self) -> qsuite_factor_types::gate::StyleGateConfig {
        qsuite_factor_types::gate::StyleGateConfig {
            min_corr_vol: self.min_corr_vol,
            min_corr_size: self.min_corr_size,
            max_corr_vol: self.max_corr_vol,
            max_abs_corr_vol: self.max_abs_corr_vol,
            max_corr_size: self.max_corr_size,
            max_abs_corr_size: self.max_abs_corr_size,
        }
    }

    /// Returns this arena's configured cross-sectional admission gates, if any are set.
    pub fn admission_gate(&self) -> Option<qsuite_factor_types::gate::ArenaAdmissionGate> {
        let gate = qsuite_factor_types::gate::ArenaAdmissionGate {
            max_two_sided_turnover: self.max_two_sided_turnover,
            min_margin_bps: self.min_margin_bps,
            min_rank_autocorr_1d: self.min_rank_autocorr_1d,
            min_rank_ic: self.min_rank_ic,
            min_rank_ic_ann_ir: self.min_rank_ic_ann_ir,
            min_ic_periods: self.min_ic_periods,
            min_positive_year_ratio: self.min_positive_year_ratio,
            max_single_year_pnl_share: self.max_single_year_pnl_share,
            min_positive_month_ratio: self.min_positive_month_ratio,
            max_single_month_pnl_share: self.max_single_month_pnl_share,
            min_corr_vol: self.min_corr_vol,
            min_corr_size: self.min_corr_size,
            max_corr_vol: self.max_corr_vol,
            max_abs_corr_vol: self.max_abs_corr_vol,
            max_corr_size: self.max_corr_size,
            max_abs_corr_size: self.max_abs_corr_size,
        };
        (!gate.is_empty()).then_some(gate)
    }

    /// Pure execution-time monotonic floor/cap enforcement.
    /// Never scales down `min_ic_periods` and never replaces an already-resolved
    /// threshold (even if it happens to equal `QualityGateConfig::default()`).
    pub fn enforce_quality_gate_floors(
        &self,
        gate: &mut qsuite_factor_types::gate::QualityGateConfig,
    ) {
        if let Some(arena_gate) = self.admission_gate() {
            arena_gate.enforce_quality_gate_floors(gate);
        }
    }

    /// Execution-time monotonic floor enforcement for GP runs (never down-scales
    /// explicit `min_ic_periods` or overwrites resolved RankIC thresholds).
    pub fn enforce_gp_floors(&self, cfg: &mut qsuite_factor_types::gp::GpMineConfig) {
        cfg.style_gate.tighten(self.style_gate());
        self.enforce_quality_gate_floors(&mut cfg.quality_gate);
        if let Some(floor) = self.min_rank_autocorr_1d {
            cfg.fitness.min_rank_autocorr = cfg.fitness.min_rank_autocorr.max(floor);
        }
    }

    /// Tightens a cross-sectional quality gate with this arena's primary IC horizon
    /// period scaling and optional admission floors/caps, assuming all fields were omitted.
    pub fn tighten_quality_gate(&self, gate: &mut qsuite_factor_types::gate::QualityGateConfig) {
        self.tighten_quality_gate_with_explicit(
            gate,
            qsuite_factor_types::gate::QualityGateExplicit::default(),
        );
    }

    /// Submit-time baseline + monotonic tighten driven strictly by caller presence flags:
    /// - Only absent (`!explicit.*`) fields receive 5d period scaling (`200 / 5 = 40`)
    ///   or arena baseline replacement (`min_rank_ic`, `min_rank_ic_ann_ir`).
    /// - Explicitly supplied fields are strictly preserved (and monotonically tightened
    ///   against arena floors) even when their numeric value equals system defaults.
    pub fn tighten_quality_gate_with_explicit(
        &self,
        gate: &mut qsuite_factor_types::gate::QualityGateConfig,
        explicit: qsuite_factor_types::gate::QualityGateExplicit,
    ) {
        if self.ic_horizon > 1
            && !explicit.min_ic_periods
            && self.min_ic_periods.is_none()
            && gate.min_ic_periods.is_some()
        {
            gate.min_ic_periods =
                qsuite_factor_types::gate::QualityGateConfig::defaults_for_horizon(
                    self.ic_horizon as usize,
                )
                .min_ic_periods;
        }
        if let Some(arena_gate) = self.admission_gate() {
            arena_gate.tighten_quality_gate_with_explicit(gate, explicit);
        }
    }

    /// Tightens a GP run's quality gate, evolution-stage `fitness.min_rank_autocorr`,
    /// and non-overlapping `fitness.min_ic_periods` scaling, assuming all fields were omitted.
    pub fn tighten_gp_config(&self, cfg: &mut qsuite_factor_types::gp::GpMineConfig) {
        self.tighten_gp_config_with_explicit(
            cfg,
            qsuite_factor_types::gate::QualityGateExplicit::default(),
            false,
        );
    }

    /// Submit-time GP baseline + monotonic tighten driven strictly by caller presence flags.
    pub fn tighten_gp_config_with_explicit(
        &self,
        cfg: &mut qsuite_factor_types::gp::GpMineConfig,
        explicit_qg: qsuite_factor_types::gate::QualityGateExplicit,
        explicit_fitness_min_ic_periods: bool,
    ) {
        self.tighten_quality_gate_with_explicit(&mut cfg.quality_gate, explicit_qg);
        cfg.style_gate.tighten(self.style_gate());
        if let Some(floor) = self.min_rank_autocorr_1d {
            cfg.fitness.min_rank_autocorr = cfg.fitness.min_rank_autocorr.max(floor);
        }
        if !explicit_fitness_min_ic_periods && cfg.quality_gate.min_ic_periods.is_none() {
            cfg.fitness.min_ic_periods = 0;
        } else if self.ic_horizon > 1 && !explicit_fitness_min_ic_periods {
            let default_gp_periods =
                qsuite_factor_types::gp::GpFitnessConfig::default().min_ic_periods;
            cfg.fitness.min_ic_periods = default_gp_periods / self.ic_horizon as usize;
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CreateMiningArenaInput<'a> {
    pub market: &'a str,
    pub bar_interval: &'a str,
    pub fee_bps: f64,
    pub name: &'a str,
    pub description: &'a str,
    pub universe: &'a str,
    pub benchmark: &'a str,
    pub min_list_days: i32,
    pub neutralize: &'a str,
    pub exec_price: &'a str,
    pub start_date: &'a str,
    pub end_date: &'a str,
    pub ic_horizon: Option<u32>,
    pub max_two_sided_turnover: Option<f64>,
    pub min_margin_bps: Option<f64>,
    pub min_rank_autocorr_1d: Option<f64>,
    pub min_rank_ic: Option<f64>,
    pub min_rank_ic_ann_ir: Option<f64>,
    pub min_ic_periods: Option<Option<usize>>,
    pub min_positive_year_ratio: Option<Option<f64>>,
    pub max_single_year_pnl_share: Option<Option<f64>>,
    pub min_positive_month_ratio: Option<Option<f64>>,
    pub max_single_month_pnl_share: Option<Option<f64>>,
    pub min_corr_vol: Option<f64>,
    pub min_corr_size: Option<f64>,
    pub max_corr_vol: Option<f64>,
    pub max_abs_corr_vol: Option<f64>,
    pub max_corr_size: Option<f64>,
    pub max_abs_corr_size: Option<f64>,
}

/// PUT distinguishes an omitted patch from explicitly restoring the arena default.
#[derive(Debug, Clone, Copy, Default)]
pub enum ArenaGatePatch<T> {
    #[default]
    Keep,
    Inherit,
    Set(Option<T>),
}

impl<'de, T: serde::de::DeserializeOwned> Deserialize<'de> for ArenaGatePatch<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = serde_json::Value::deserialize(deserializer)?;
        if raw == "inherit" {
            Ok(Self::Inherit)
        } else {
            serde_json::from_value(raw)
                .map(Self::Set)
                .map_err(serde::de::Error::custom)
        }
    }
}

impl<T> ArenaGatePatch<T> {
    pub(crate) fn apply(self, previous: Option<Option<T>>) -> Option<Option<T>> {
        match self {
            Self::Keep => previous,
            Self::Inherit => None,
            Self::Set(value) => Some(value),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct UpdateMiningArenaInput<'a> {
    pub bar_interval: Option<&'a str>,
    pub fee_bps: Option<f64>,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub universe: Option<&'a str>,
    pub benchmark: Option<&'a str>,
    pub min_list_days: Option<i32>,
    pub neutralize: Option<&'a str>,
    pub exec_price: Option<&'a str>,
    pub start_date: Option<&'a str>,
    pub end_date: Option<&'a str>,
    pub ic_horizon: Option<u32>,
    pub max_two_sided_turnover: Option<Option<f64>>,
    pub min_margin_bps: Option<Option<f64>>,
    pub min_rank_autocorr_1d: Option<Option<f64>>,
    pub min_rank_ic: Option<Option<f64>>,
    pub min_rank_ic_ann_ir: Option<Option<f64>>,
    pub min_ic_periods: ArenaGatePatch<usize>,
    pub min_positive_year_ratio: ArenaGatePatch<f64>,
    pub max_single_year_pnl_share: ArenaGatePatch<f64>,
    pub min_positive_month_ratio: ArenaGatePatch<f64>,
    pub max_single_month_pnl_share: ArenaGatePatch<f64>,
    pub min_corr_vol: Option<Option<f64>>,
    pub min_corr_size: Option<Option<f64>>,
    pub max_corr_vol: Option<Option<f64>>,
    pub max_abs_corr_vol: Option<Option<f64>>,
    pub max_corr_size: Option<Option<f64>>,
    pub max_abs_corr_size: Option<Option<f64>>,
    pub status: Option<MiningArenaStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ListMiningArenasQuery {
    pub market: Option<String>,
    pub status: Option<MiningArenaStatus>,
    pub universe: Option<String>,
    pub query: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

impl Default for ListMiningArenasQuery {
    fn default() -> Self {
        Self {
            market: None,
            status: None,
            universe: None,
            query: None,
            limit: 50,
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct MiningArenaStatusCounts {
    pub total: usize,
    pub active: usize,
    pub archived: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MiningArenaListItem {
    pub arena: MiningArenaRecord,
    pub accepted_factor_count: usize,
    pub rejected_factor_count: usize,
    pub job_count: usize,
    pub gru_run_count: usize,
    #[serde(default)]
    pub gp_run_count: usize,
    pub active_task_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct MiningArenaPage {
    pub items: Vec<MiningArenaListItem>,
    pub total: usize,
    pub universes: Vec<String>,
    pub status_counts: MiningArenaStatusCounts,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MiningArenaDetail {
    pub arena: MiningArenaRecord,
    pub is_locked: bool,
    pub active_task_count: usize,
    pub accepted_factor_count: usize,
    pub rejected_factor_count: usize,
    pub job_count: usize,
    pub gru_run_count: usize,
    #[serde(default)]
    pub gp_run_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MiningArenaFactorItem {
    pub arena_id: i64,
    pub factor_id: i64,
    pub kind: FactorKind,
    pub name: Option<String>,
    pub description: Option<String>,
    pub expr_toml: Option<String>,
    pub source: FactorSource,
    pub source_model: Option<String>,
    pub discovery_end_date: Option<String>,
    pub status: MiningArenaFactorStatus,
    pub status_note: Option<String>,
    pub origin: MiningArenaFactorOrigin,
    #[serde(default)]
    pub job_id: Option<i64>,
    #[serde(default)]
    pub proposal_id: Option<i64>,
    pub eval: FactorEvalSummary,
    pub added_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
pub struct ListMiningArenaFactorsQuery {
    pub kind: Option<FactorKind>,
    pub status: Option<MiningArenaFactorStatus>,
    pub origin: Option<MiningArenaFactorOrigin>,
    pub job_id: Option<i64>,
    pub proposal_id: Option<i64>,
    pub lineage_visibility: LineageVisibility,
    pub query: Option<String>,
    pub sort: FactorSortField,
    pub order: Option<FactorSortOrder>,
    pub limit: usize,
    pub offset: usize,
}

impl Default for ListMiningArenaFactorsQuery {
    fn default() -> Self {
        Self {
            kind: None,
            status: None,
            origin: None,
            job_id: None,
            proposal_id: None,
            lineage_visibility: LineageVisibility::All,
            query: None,
            sort: FactorSortField::Id,
            order: None,
            limit: 50,
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MiningArenaFactorPage {
    pub items: Vec<MiningArenaFactorItem>,
    pub total: usize,
    pub accepted_count: usize,
    pub rejected_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorArenaMembership {
    pub arena_id: i64,
    pub arena_name: String,
    pub market: String,
    pub start_date: String,
    pub end_date: String,
    pub status: MiningArenaFactorStatus,
    pub origin: MiningArenaFactorOrigin,
    pub eval_id: i64,
}

pub enum EvalReportPayload<'a> {
    CrossSectional(&'a qsuite_factor_types::eval::FactorEvalReport),
    TimeSeries(&'a qsuite_factor_types::eval::TimeSeriesEvalReport),
}

pub struct SaveMinedFactorCmd<'a> {
    pub arena_id: i64,
    pub job_id: Option<i64>,
    pub factor: CreateFactorCmd<'a>,
    pub eval: EvalReportPayload<'a>,
    pub fingerprint: Option<&'a crate::PreparedRawFingerprint<'a>>,
    pub status: MiningArenaFactorStatus,
    pub status_note: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct SaveMinedFactorOutcome {
    pub factor: FactorRecord,
    pub eval_id: i64,
    pub reused_existing: bool,
}

controlled_enum!(
    ArenaRejectionOrigin,
    "snake_case",
    Llm => "llm",
    Gp => "gp",
    Import => "import"
);

impl ArenaRejectionOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Llm => "llm",
            Self::Gp => "gp",
            Self::Import => "import",
        }
    }
}

pub struct SaveArenaRejectionCmd<'a> {
    pub arena_id: i64,
    pub job_id: Option<i64>,
    pub checked: &'a qsuite_factor::CheckedFactor,
    pub origin: ArenaRejectionOrigin,
    pub source_model: Option<&'a str>,
    pub hypothesis: Option<&'a str>,
    pub reason: ArenaRejectReason,
    pub summary_json: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArenaCandidateMatch {
    InArena {
        factor_id: i64,
        status: MiningArenaFactorStatus,
    },
    Rejected {
        candidate_id: i64,
        reason: ArenaRejectReason,
    },
}

#[derive(Debug, Clone, Default)]
pub struct ArenaRejectionQuery {
    pub origin: Option<ArenaRejectionOrigin>,
    pub reason: Option<ArenaRejectReason>,
    pub job_id: Option<i64>,
    pub proposal_id: Option<i64>,
    pub lineage_visibility: LineageVisibility,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArenaRejectionItem {
    pub arena_id: i64,
    pub candidate_id: i64,
    pub expr_toml: String,
    pub expr_hash: String,
    pub canonical_hash: String,
    pub oriented_canonical_hash: String,
    pub origin: ArenaRejectionOrigin,
    pub reason: ArenaRejectReason,
    #[serde(default)]
    pub job_id: Option<i64>,
    #[serde(default)]
    pub proposal_id: Option<i64>,
    pub source_model: Option<String>,
    pub hypothesis: Option<String>,
    pub promoted_factor_id: Option<i64>,
    pub summary_json: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ArenaRejectionPage {
    pub items: Vec<ArenaRejectionItem>,
    pub total: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArenaFactorHash {
    pub factor_id: i64,
    pub expr_hash: String,
    pub canonical_hash: String,
    pub oriented_canonical_hash: String,
    pub status: MiningArenaFactorStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArenaRejectionHash {
    pub candidate_id: i64,
    pub expr_hash: String,
    pub canonical_hash: String,
    pub oriented_canonical_hash: String,
    pub reason: ArenaRejectReason,
}

controlled_enum!(
    ArenaImportRunStatus,
    "lowercase",
    Queued => "queued",
    Running => "running",
    Completed => "completed",
    Cancelled => "cancelled",
    Failed => "failed"
);

controlled_enum!(
    ArenaImportRunPhase,
    "lowercase",
    Queued => "queued",
    Selecting => "selecting",
    Evaluating => "evaluating",
    Screening => "screening",
    Completed => "completed",
    Cancelled => "cancelled",
    Failed => "failed"
);

controlled_enum!(
    ArenaImportOutcome,
    "snake_case",
    Pending => "pending",
    FirewallBlocked => "firewall_blocked",
    SkippedExisting => "skipped_existing",
    EvalFailed => "eval_failed",
    QualityFailed => "quality_failed",
    TooCorrelated => "too_correlated",
    Accepted => "accepted"
);

pub const DEFAULT_ARENA_IMPORT_MAX_ABS_RANK_CORR: f64 = 0.55;

fn default_import_kinds() -> Vec<FactorKind> {
    vec![FactorKind::Expr]
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct ArenaImportOptions {
    pub source_arena_ids: Option<Vec<String>>,
    pub source_study_id: Option<String>,
    pub factor_ids: Option<Vec<i64>>,
    #[serde(default = "default_import_kinds")]
    pub kinds: Vec<FactorKind>,
    pub exclude_sources: Vec<FactorSource>,
    pub exclude_field_groups: Vec<String>,
    pub max_discovery_end_date: Option<String>,
    pub recheck_rejected: bool,
    #[serde(default = "default_true")]
    pub record_rejections: bool,
    pub max_abs_rank_corr: Option<f64>,
}

impl Default for ArenaImportOptions {
    fn default() -> Self {
        Self {
            source_arena_ids: None,
            source_study_id: None,
            factor_ids: None,
            kinds: default_import_kinds(),
            exclude_sources: Vec::new(),
            exclude_field_groups: Vec::new(),
            max_discovery_end_date: None,
            recheck_rejected: false,
            record_rejections: true,
            max_abs_rank_corr: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArenaImportDryRunPreview {
    pub dry_run: bool,
    pub arena_id: i64,
    pub arena_name: String,
    pub market: String,
    pub ic_horizon: u32,
    pub watermark_cutoff: String,
    pub total_candidates: usize,
    pub firewall_blocked_count: usize,
    pub skipped_existing_count: usize,
    pub eval_cache_hit_count: usize,
    pub to_evaluate_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArenaImportRunRecord {
    pub run_id: i64,
    pub task_id: i64,
    pub arena_id: i64,
    pub ic_horizon: u32,
    pub status: ArenaImportRunStatus,
    pub phase: ArenaImportRunPhase,
    pub options: ArenaImportOptions,
    pub total_candidates: usize,
    pub firewall_blocked_count: usize,
    pub skipped_existing_count: usize,
    pub eval_cache_hit_count: usize,
    pub evaluated_count: usize,
    pub eval_failed_count: usize,
    pub quality_failed_count: usize,
    pub corr_rejected_count: usize,
    pub accepted_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_json: Option<String>,
    pub error_message: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub updated_at: String,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ArenaImportRunPage {
    pub items: Vec<ArenaImportRunRecord>,
    pub total: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArenaImportItemRecord {
    pub run_id: i64,
    pub factor_id: i64,
    pub ordinal: usize,
    pub outcome: ArenaImportOutcome,
    pub eval_id: Option<i64>,
    pub eval_cache_hit: bool,
    pub rank_ic_mean: Option<f64>,
    pub rank_ic_ann_ir: Option<f64>,
    pub conflict_factor_id: Option<i64>,
    pub max_abs_corr: Option<f64>,
    pub detail_json: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArenaImportDetail {
    pub run: ArenaImportRunRecord,
    pub items: Vec<ArenaImportItemRecord>,
    pub items_total: usize,
    pub items_limit: usize,
    pub items_offset: usize,
}

#[derive(Debug, Clone)]
pub enum ArenaImportExecutionOutcome {
    Completed(Box<ArenaImportRunRecord>),
    Interrupted,
}

#[derive(Debug, Clone)]
pub struct ArenaImportCandidate {
    pub factor_id: i64,
    pub ordinal: usize,
    pub market: String,
    pub kind: FactorKind,
    pub source: FactorSource,
    pub expr_hash: String,
    pub canonical_hash: String,
    pub oriented_canonical_hash: String,
    pub expr_toml: String,
    pub discovery_end_date: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ArenaImportSelection {
    pub total_candidates: usize,
    pub watermark_cutoff: String,
    pub firewall_blocked: Vec<(i64, usize, String)>,
    pub skipped_existing: Vec<(i64, usize, String)>,
    pub eligible: Vec<ArenaImportCandidate>,
}

#[derive(Debug, Clone)]
pub struct ArenaImportCachedCnAEval {
    pub eval_id: i64,
    pub report: qsuite_factor_types::eval::FactorEvalReport,
    pub has_fingerprint: bool,
}

#[derive(Debug, Clone)]
pub struct ArenaImportCachedCryptoEval {
    pub eval_id: i64,
    pub report: qsuite_factor_types::eval::TimeSeriesEvalReport,
}

pub struct AdmitImportedFactorCmd<'a> {
    pub run_id: i64,
    pub arena_id: i64,
    pub factor_id: i64,
    pub eval_id: i64,
    pub eval_cache_hit: bool,
    pub watermark_cutoff: &'a str,
    pub expected_generation: Option<i64>,
    pub rank_ic_mean: Option<f64>,
    pub rank_ic_ann_ir: Option<f64>,
    pub fingerprint: Option<&'a crate::PreparedRawFingerprint<'a>>,
    pub detail_json: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmitImportedFactorResult {
    Admitted,
    GenerationDrift { current_generation: i64 },
    FirewallBlocked(String),
}
