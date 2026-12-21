use crate::{BacktestRunSummary, StoredBacktestTrade};
use qsuite_factor_types::backtest::{BacktestTiming, DailyEquityRow};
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
pub use qsuite_factor_types::backtest::{
    CompilerDiagnostic, StrategyFactorSlot, StrategyParamSpec,
};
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestRunStrategyOption {
    pub id: i64,
    pub name: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestRunSort {
    #[default]
    Id,
    CreatedAt,
    AnnualizedReturn,
    AnnualizedExcessReturn,
    SharpeRatio,
    SortinoRatio,
    MaxDrawdown,
    CalmarRatio,
    AnnualizedTurnover,
    TotalFills,
    TotalFundingPnl,
}
impl std::str::FromStr for BacktestRunSort {
    type Err = crate::BacktestStoreError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "id" => Ok(Self::Id),
            "created_at" => Ok(Self::CreatedAt),
            "annualized_return" => Ok(Self::AnnualizedReturn),
            "annualized_excess_return" => Ok(Self::AnnualizedExcessReturn),
            "sharpe_ratio" => Ok(Self::SharpeRatio),
            "sortino_ratio" => Ok(Self::SortinoRatio),
            "max_drawdown" => Ok(Self::MaxDrawdown),
            "calmar_ratio" => Ok(Self::CalmarRatio),
            "annualized_turnover" => Ok(Self::AnnualizedTurnover),
            "total_fills" => Ok(Self::TotalFills),
            "total_funding_pnl" => Ok(Self::TotalFundingPnl),
            other => Err(crate::BacktestStoreError::InvalidInput(format!(
                "unknown backtest run sort: {other}"
            ))),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortOrder {
    Asc,
    #[default]
    Desc,
}
impl std::str::FromStr for SortOrder {
    type Err = crate::BacktestStoreError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "asc" => Ok(Self::Asc),
            "desc" => Ok(Self::Desc),
            other => Err(crate::BacktestStoreError::InvalidInput(format!(
                "unknown sort order: {other}"
            ))),
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub struct BacktestRunListQuery<'a> {
    pub segment: Option<i32>,
    pub strategy_id: Option<i64>,
    pub query: Option<&'a str>,
    pub sort: BacktestRunSort,
    pub order: SortOrder,
    pub limit: usize,
    pub offset: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestRunPage {
    pub items: Vec<BacktestRunSummary>,
    pub total: usize,
    #[serde(default)]
    pub strategies: Vec<BacktestRunStrategyOption>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestTradePage {
    pub items: Vec<StoredBacktestTrade>,
    pub total: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestPhase {
    pub group_id: String,
    pub manifest_id: String,
    pub offset: u8,
    pub count: u8,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct BacktestTaskRequest {
    // Server-assigned. Older persisted tasks retain their original market view.
    pub safe_haven_guard: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub safe_haven_manifest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<BacktestPhase>,
    pub holdings_attribution: bool,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub initial_cash: Option<String>,
    pub commission_rate: Option<String>,
    pub min_commission: Option<String>,
    pub etf_min_commission: Option<String>,
    pub stamp_duty: Option<String>,
    pub dividend_tax: Option<String>,
    pub transfer_fee_rate: Option<String>,
    pub slippage_bps: Option<String>,
    pub slippage_ticks: Option<u32>,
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
    pub factor_bindings: Vec<BacktestFactorBinding>,
    pub params: BTreeMap<String, String>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestTaskRecord {
    pub id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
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
    pub wait_reason: Option<String>,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestTaskTab {
    Running,
    Queued,
    Ended,
}
impl std::str::FromStr for BacktestTaskTab {
    type Err = crate::BacktestStoreError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "running" => Ok(Self::Running),
            "queued" => Ok(Self::Queued),
            "ended" => Ok(Self::Ended),
            other => Err(crate::BacktestStoreError::InvalidInput(format!(
                "unknown backtest task tab: {other}"
            ))),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BacktestTaskStatusCounts {
    pub total: usize,
    pub running: usize,
    pub queued: usize,
    pub ended: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestTaskPage {
    pub items: Vec<BacktestTaskRecord>,
    pub total: usize,
    pub counts: BacktestTaskStatusCounts,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestTaskSummary {
    pub task_id: i64,
    pub run_id: Option<i64>,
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
