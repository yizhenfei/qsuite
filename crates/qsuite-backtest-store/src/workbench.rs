use crate::{BacktestRunSummary, StoredBacktestTrade};
use qsuite_backtest_types::{BacktestTiming, DailyEquityRow};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Copy, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StrategyCompileStatus {
    Never,
    Building,
    Succeeded,
    Failed,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Copy, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StrategyFilterStatus {
    Ready,
    Failed,
    Never,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Copy, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BacktestTaskStatus {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}
pub use qsuite_backtest_types::{CompilerDiagnostic, StrategyFactorSlot, StrategyParamSpec};
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyBuildSummary {
    pub id: i64,
    pub strategy_id: i64,
    pub build_seq: i64,
    pub source_sha256: String,
    pub meta_name: String,
    pub meta_version: String,
    pub meta_description: String,
    pub factor_slots: Vec<StrategyFactorSlot>,
    pub param_specs: Vec<StrategyParamSpec>,
    pub compile_duration_ms: u64,
    pub created_at: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyBuildRecord {
    pub id: i64,
    pub strategy_id: i64,
    pub build_seq: i64,
    pub source_sha256: String,
    pub meta_name: String,
    pub meta_version: String,
    pub meta_description: String,
    pub factor_slots: Vec<StrategyFactorSlot>,
    pub param_specs: Vec<StrategyParamSpec>,
    pub compile_duration_ms: u64,
    pub created_at: String,
    pub source_code: String,
    pub compiler_output: String,
}
fn default_market_cn_a() -> String {
    "cn_a".to_string()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategySummary {
    pub id: i64,
    #[serde(default = "default_market_cn_a")]
    pub market: String,
    pub name: String,
    pub description: String,
    pub factor_slots: Vec<StrategyFactorSlot>,
    pub param_specs: Vec<StrategyParamSpec>,
    pub last_compile_status: StrategyCompileStatus,
    pub last_compiled_at: Option<String>,
    pub latest_build: Option<StrategyBuildSummary>,
    pub run_count: usize,
    pub created_at: String,
    pub updated_at: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyRecord {
    pub id: i64,
    #[serde(default = "default_market_cn_a")]
    pub market: String,
    pub name: String,
    pub description: String,
    pub factor_slots: Vec<StrategyFactorSlot>,
    pub param_specs: Vec<StrategyParamSpec>,
    pub last_compile_status: StrategyCompileStatus,
    pub last_compiled_at: Option<String>,
    pub latest_build: Option<StrategyBuildSummary>,
    pub run_count: usize,
    pub created_at: String,
    pub updated_at: String,
    pub source_code: String,
    pub last_compile_output: String,
    pub last_diagnostics: Vec<CompilerDiagnostic>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyDetail {
    pub strategy: StrategyRecord,
    pub latest_build: Option<StrategyBuildRecord>,
    pub builds: Vec<StrategyBuildSummary>,
    pub run_count: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct StrategyStatusCounts {
    pub total: usize,
    pub ready: usize,
    pub failed: usize,
    pub never: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyPage {
    pub items: Vec<StrategySummary>,
    pub total: usize,
    pub counts: StrategyStatusCounts,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ListStrategiesQuery {
    #[serde(default)]
    pub market: Option<String>,
    pub status: Option<StrategyFilterStatus>,
    pub query: Option<String>,
    pub limit: usize,
    pub offset: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateStrategyInput {
    #[serde(default = "default_market_cn_a")]
    pub market: String,
    pub name: String,
    pub description: String,
    pub factor_slots: Vec<StrategyFactorSlot>,
    pub param_specs: Vec<StrategyParamSpec>,
    pub source_code: String,
}
impl Default for CreateStrategyInput {
    fn default() -> Self {
        Self {
            market: default_market_cn_a(),
            name: String::new(),
            description: String::new(),
            factor_slots: Vec::new(),
            param_specs: Vec::new(),
            source_code: String::new(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct UpdateStrategyInput {
    pub name: Option<String>,
    pub description: Option<String>,
    pub factor_slots: Option<Vec<StrategyFactorSlot>>,
    pub param_specs: Option<Vec<StrategyParamSpec>>,
    pub source_code: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct RecordBuildSuccessInput {
    pub source_sha256: String,
    pub meta_name: String,
    pub meta_version: String,
    pub meta_description: String,
    pub factor_slots: Vec<StrategyFactorSlot>,
    pub param_specs: Vec<StrategyParamSpec>,
    pub compile_duration_ms: u64,
    pub source_code: String,
    pub compiler_output: String,
    pub diagnostics: Vec<CompilerDiagnostic>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct RecordBuildFailureInput {
    pub compiler_output: String,
    pub diagnostics: Vec<CompilerDiagnostic>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestFactorBinding {
    pub slot: String,
    pub factor_id: i64,
    pub factor_name: Option<String>,
    #[serde(default)]
    pub factor_kind: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestRunDetail {
    #[serde(default)]
    pub task_id: Option<i64>,
    pub summary: BacktestRunSummary,
    pub equity_curve: Vec<DailyEquityRow>,
    pub build_seq: Option<i64>,
    pub trade_count: usize,
    pub frozen_source_code: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestCompareItem {
    pub summary: BacktestRunSummary,
    pub equity_curve: Vec<DailyEquityRow>,
    pub build_seq: Option<i64>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestRunPage {
    pub items: Vec<BacktestRunSummary>,
    pub total: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestTradePage {
    pub items: Vec<StoredBacktestTrade>,
    pub total: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestPhase {
    pub group_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_name: Option<String>,
    pub manifest_id: String,
    pub offset: u8,
    pub count: u8,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubPortfolioSpec {
    pub kind: String,
    pub initial_cash: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FutureProductRuleOverrideSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub margin_rate: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub maintenance_margin_rate: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commission_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_commission: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub close_yesterday_commission: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub close_today_commission: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct BacktestTaskRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<BacktestPhase>,
    pub holdings_attribution: bool,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub initial_cash: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subportfolios: Vec<SubPortfolioSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_margin_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_maintenance_margin_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_open_commission_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_close_yesterday_commission_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_close_today_commission_rate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_slippage_ticks: Option<u32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub future_product_overrides: BTreeMap<String, FutureProductRuleOverrideSpec>,
    pub commission_rate: Option<String>,
    pub min_commission: Option<String>,
    pub etf_min_commission: Option<String>,
    pub stamp_duty: Option<String>,
    pub dividend_tax: Option<String>,
    pub transfer_fee_rate: Option<String>,
    pub slippage_bps: Option<String>,
    pub slippage_ticks: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etf_slippage_bps: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etf_slippage_ticks: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub money_market_etf_slippage_bps: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub money_market_etf_slippage_ticks: Option<u32>,
    pub risk_free_rate: Option<String>,
    pub max_volume_ratio: Option<String>,
    pub bar_interval: Option<String>,
    pub max_leverage: Option<String>,
    pub spot_maker_fee_rate: Option<String>,
    pub spot_taker_fee_rate: Option<String>,
    pub perp_maker_fee_rate: Option<String>,
    pub perp_taker_fee_rate: Option<String>,
    pub maintenance_margin_rate: Option<String>,
    pub liquidation_fee_rate: Option<String>,
    pub intrabar_1m: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub factor_bindings: Vec<BacktestFactorBinding>,
    pub params: BTreeMap<String, String>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestTaskRecord {
    pub id: i64,
    #[serde(default)]
    pub task_id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_run_id: Option<i64>,
    pub name: Option<String>,
    pub strategy_id: i64,
    pub strategy_name: String,
    pub strategy_build_id: i64,
    pub build_seq: i64,
    pub build_source_sha256: String,
    pub status: BacktestTaskStatus,
    pub request: BacktestTaskRequest,
    pub run_id: Option<i64>,
    pub error_message: Option<String>,
    #[serde(default)]
    pub stage: Option<String>,
    #[serde(default)]
    pub progress_done: Option<i64>,
    #[serde(default)]
    pub progress_total: Option<i64>,
    #[serde(default)]
    pub timing: Option<BacktestTiming>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub updated_at: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestTaskSummary {
    pub task_id: i64,
    pub run_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_run_id: Option<i64>,
    pub name: Option<String>,
    pub strategy_name: String,
    pub build_id: i64,
    pub status: String,
    pub stage: Option<String>,
    pub wait_reason: Option<String>,
    pub error_message: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestTaskSummaryList {
    pub items: Vec<BacktestTaskSummary>,
}
impl Default for ListStrategiesQuery {
    fn default() -> Self {
        Self {
            market: None,
            status: None,
            query: None,
            limit: 50,
            offset: 0,
        }
    }
}

#[derive(Debug)]
pub struct BacktestArchive {
    pub positions: Vec<String>,
    pub logs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestStrategyOption {
    pub id: i64,
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BacktestRunSort {
    Id,
    #[default]
    CreatedAt,
    #[serde(alias = "cagr")]
    AnnualizedReturn,
    AnnualizedExcessReturn,
    #[serde(alias = "sharpe")]
    SharpeRatio,
    MaxDrawdown,
    #[serde(alias = "calmar")]
    CalmarRatio,
    #[serde(alias = "turnover")]
    AnnualizedTurnover,
    TotalFills,
    TotalFundingPnl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum BacktestSortOrder {
    Asc,
    #[default]
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListHoldoutBacktestsQuery {
    pub query: Option<String>,
    pub strategy_id: Option<i64>,
    pub sort: BacktestRunSort,
    pub order: BacktestSortOrder,
    pub limit: usize,
    pub offset: usize,
}

impl Default for ListHoldoutBacktestsQuery {
    fn default() -> Self {
        Self {
            query: None,
            strategy_id: None,
            sort: BacktestRunSort::CreatedAt,
            order: BacktestSortOrder::Desc,
            limit: 50,
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HoldoutBacktestCandidateItem {
    pub upstream: BacktestRunSummary,
    pub build_seq: Option<i64>,
    pub holdout_run_id: Option<i64>,
    pub active_task_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HoldoutBacktestCandidatePage {
    pub items: Vec<HoldoutBacktestCandidateItem>,
    pub total: usize,
    pub strategies: Vec<BacktestStrategyOption>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HoldoutBacktestPairItem {
    pub holdout: BacktestRunSummary,
    pub upstream: BacktestRunSummary,
    pub build_seq: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HoldoutBacktestPairPage {
    pub items: Vec<HoldoutBacktestPairItem>,
    pub total: usize,
    pub strategies: Vec<BacktestStrategyOption>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HoldoutBacktestPairDetail {
    pub holdout: BacktestRunDetail,
    pub upstream: BacktestCompareItem,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UpstreamReplaySource {
    pub run: BacktestRunSummary,
    pub persisted_request: Option<BacktestTaskRequest>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BacktestExperimentSort {
    #[default]
    Created,
    Sharpe,
    Calmar,
    Cagr,
    Maxdd,
}

impl std::str::FromStr for BacktestExperimentSort {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "created" | "created_at" | "id" => Ok(Self::Created),
            "sharpe" | "sharpe_ratio" => Ok(Self::Sharpe),
            "calmar" | "calmar_ratio" => Ok(Self::Calmar),
            "cagr" | "annualized_return" => Ok(Self::Cagr),
            "maxdd" | "max_dd" | "max_drawdown" => Ok(Self::Maxdd),
            other => Err(format!(
                "unknown sort field '{other}' (expected created, sharpe, calmar, cagr, or maxdd)"
            )),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct BacktestListFilter {
    pub segment_seq: Option<i32>,
    pub query: Option<String>,
    pub tags: Vec<String>,
    pub strategy: Option<String>,
    pub factor: Option<String>,
    pub include_archived: bool,
    pub sort: BacktestExperimentSort,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct MetricSummary {
    pub count: usize,
    pub mean: Option<f64>,
    pub stddev: Option<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub spread: Option<f64>,
    pub min_offset: Option<u8>,
    pub max_offset: Option<u8>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestExperimentRow {
    pub kind: String,
    pub id: String,
    pub run_id: Option<i64>,
    pub group_id: Option<String>,
    pub name: Option<String>,
    pub strategy_name: String,
    pub segment_seq: Option<i32>,
    pub start_date: String,
    pub end_date: String,
    pub tags: Vec<String>,
    pub note: Option<String>,
    pub archived_at: Option<String>,
    pub phases_completed: usize,
    pub phases_expected: usize,
    pub cagr: MetricSummary,
    pub sharpe: MetricSummary,
    pub max_drawdown: MetricSummary,
    pub calmar: MetricSummary,
    pub turnover: MetricSummary,
    pub capacity_wan: Option<f64>,
    pub config: serde_json::Value,
    pub created_at: String,
    pub member_run_ids: Vec<i64>,
    pub max_run_id: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestExperimentPage {
    pub items: Vec<BacktestExperimentRow>,
    pub total: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResolvedBacktestTarget {
    Single {
        run: Box<BacktestRunSummary>,
        summary: BacktestExperimentRow,
    },
    Group {
        group_id: String,
        name: Option<String>,
        summary: BacktestExperimentRow,
        phases: Vec<BacktestRunSummary>,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateBacktestMetaInput {
    #[serde(default)]
    pub add_tags: Vec<String>,
    #[serde(default)]
    pub remove_tags: Vec<String>,
    #[serde(default)]
    pub note: Option<Option<String>>,
    #[serde(default)]
    pub archived: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::BacktestTaskRequest;

    #[test]
    fn task_request_ignores_legacy_safe_haven_fields() {
        let raw = serde_json::json!({
            "safe_haven_guard": true,
            "safe_haven_manifest": "legacy-manifest",
            "initial_cash": "500000",
            "params": { "k": "v" }
        });
        let parsed: BacktestTaskRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(parsed.initial_cash.as_deref(), Some("500000"));
        assert_eq!(parsed.params.get("k").map(String::as_str), Some("v"));
    }
}
