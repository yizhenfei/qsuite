use qsuite_core::SecurityId;
use qsuite_core::TradeDate;
use qsuite_factor::ExprEvalTiming;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use std::{fmt, str::FromStr};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UniverseSpec {
    Index(SecurityId),
    AllStock,
    AllEtf,
}
impl FromStr for UniverseSpec {
    type Err = EvalTypeError;
    fn from_str(s: &str) -> Result<Self, EvalTypeError> {
        match s {
            "all-stock" => Ok(Self::AllStock),
            "all-etf" => Ok(Self::AllEtf),
            _ => s
                .parse()
                .map(Self::Index)
                .map_err(|_| EvalTypeError::InvalidConfig(format!("invalid universe {s}"))),
        }
    }
}
impl fmt::Display for UniverseSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AllStock => f.write_str("all-stock"),
            Self::AllEtf => f.write_str("all-etf"),
            Self::Index(id) => id.fmt(f),
        }
    }
}
str_enum!(
    NeutralizeMode {
        Sector => "sector",
        Industry => "industry",
        Market => "market",
        None => "none",
        #[serde(alias = "marketsize")]
        MarketSize => "market_size",
        #[serde(alias = "sectorsize")]
        SectorSize => "sector_size",
        #[serde(alias = "industrysize")]
        IndustrySize => "industry_size",
    },
    rename_all = "snake_case",
    err = EvalTypeError,
    make_err = |name, s| EvalTypeError::InvalidConfig(format!("invalid {name} {s}"))
);
str_enum!(
    ExecPriceMode {
        Open => "open",
        Vwap => "vwap",
    },
    rename_all = "lowercase",
    err = EvalTypeError,
    make_err = |name, s| EvalTypeError::InvalidConfig(format!("invalid {name} {s}"))
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NeutralizeGroupLevel {
    None,
    Sector,
    Industry,
}

impl NeutralizeMode {
    pub fn default_for(u: &UniverseSpec) -> Self {
        if matches!(u, UniverseSpec::AllEtf) {
            Self::Market
        } else {
            Self::Sector
        }
    }
    pub fn grouped(self) -> bool {
        matches!(
            self,
            Self::Sector | Self::Industry | Self::SectorSize | Self::IndustrySize
        )
    }
    pub fn uses_size(self) -> bool {
        matches!(
            self,
            Self::MarketSize | Self::SectorSize | Self::IndustrySize
        )
    }
    pub fn requires_stock_universe(self) -> bool {
        self.grouped() || self.uses_size()
    }
    pub fn group_level(self) -> NeutralizeGroupLevel {
        match self {
            Self::Sector | Self::SectorSize => NeutralizeGroupLevel::Sector,
            Self::Industry | Self::IndustrySize => NeutralizeGroupLevel::Industry,
            Self::Market | Self::MarketSize | Self::None => NeutralizeGroupLevel::None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EvalTypeError {
    #[error("{0}")]
    InvalidConfig(String),
}
/// Specification for an additional arbitrary head-quantile portfolio evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadEvalSpec {
    pub horizon: usize,
    pub head_quantile: f64,
}

/// Returns the annualization periods per year for a market domain and bar interval.
pub fn annualization_periods(
    market: qsuite_core::MarketDomain,
    bar_interval: qsuite_core::BarInterval,
) -> f64 {
    match market {
        qsuite_core::MarketDomain::CnA => 242.0,
        qsuite_core::MarketDomain::Crypto => bar_interval.crypto_bars_per_year() as f64,
    }
}

/// Normalizes `-0.0` to `+0.0` so fee comparisons and bit-level hashing are canonical.
pub fn normalize_fee_bps(fee_bps: f64) -> f64 {
    if fee_bps == 0.0 { 0.0 } else { fee_bps }
}

/// Validates a one-sided transaction fee in basis points (`0.0..=500.0`) and returns its normalized value.
pub fn validate_fee_bps(fee_bps: f64) -> Result<f64, EvalTypeError> {
    if !fee_bps.is_finite() || !(0.0..=500.0).contains(&fee_bps) {
        return Err(EvalTypeError::InvalidConfig(
            "fee_bps must be finite and within 0..=500".into(),
        ));
    }
    Ok(normalize_fee_bps(fee_bps))
}

/// Observation rows for a half-open range of evaluation days. Signals
/// precede execution and need two subsequent prices for the forward return.
pub fn observation_range(
    evaluation: std::ops::Range<usize>,
    decay: usize,
) -> std::ops::Range<usize> {
    evaluation.start.saturating_sub(decay.max(1))..evaluation.end.saturating_sub(2)
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct EvalConfig {
    pub start: TradeDate,
    #[serde(default)]
    pub end: Option<TradeDate>,
    pub universe: UniverseSpec,
    /// Keep the formula's input grid intact and restrict its evaluation sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_universe: Option<SecurityId>,
    #[serde(default)]
    pub benchmark: Option<SecurityId>,
    pub min_list_days: i32,
    pub neutralize: Option<NeutralizeMode>,
    pub exec_price: ExecPriceMode,
    #[serde(default)]
    pub fee_bps: f64,
    pub truncation: f64,
    pub decay: usize,
    pub booksize: f64,
    pub ic_horizon: usize,
    pub quantiles: bool,
    pub param_overrides: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_head: Option<HeadEvalSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub periods_per_year: Option<f64>,
}
impl EvalConfig {
    pub fn new(start: TradeDate) -> Self {
        Self {
            start,
            end: None,
            universe: "000300.SH".parse().expect("valid index"),
            scope_universe: None,
            benchmark: None,
            min_list_days: 60,
            neutralize: None,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: true,
            param_overrides: vec![],
            custom_head: None,
            periods_per_year: None,
        }
    }
    /// Stable sample identity for window reports, fingerprints and cache keys.
    /// Native index studies have different listing-day and formula semantics.
    pub fn sample_universe(&self) -> String {
        match self.scope_universe {
            Some(index) => format!("{}&{index}", self.universe),
            None => self.universe.to_string(),
        }
    }
    pub fn resolved_benchmark(&self) -> SecurityId {
        self.benchmark.unwrap_or_else(|| self.default_benchmark())
    }
    pub fn default_benchmark(&self) -> SecurityId {
        match self.universe {
            UniverseSpec::Index(id) => id,
            _ => qsuite_factor::DEFAULT_BENCHMARK_INDEX
                .parse()
                .expect("valid default benchmark"),
        }
    }
    pub fn validate_mode(&self) -> Result<NeutralizeMode, EvalTypeError> {
        let mode = self
            .neutralize
            .unwrap_or_else(|| NeutralizeMode::default_for(&self.universe));
        for (invalid, field) in [
            (
                self.scope_universe.is_some() && self.universe != UniverseSpec::AllStock,
                "scope_universe requires all-stock",
            ),
            (self.min_list_days < 0, "min_list_days"),
            (!(0.0..=0.5).contains(&self.truncation), "truncation"),
            (self.decay > 60, "decay"),
            (
                !self.booksize.is_finite() || self.booksize <= 0.0,
                "booksize",
            ),
            (!(1..=60).contains(&self.ic_horizon), "ic_horizon"),
            (
                matches!(self.universe, UniverseSpec::AllEtf) && mode.requires_stock_universe(),
                "neutralize for all-etf",
            ),
        ] {
            if invalid {
                return Err(EvalTypeError::InvalidConfig(format!("invalid {field}")));
            }
        }
        validate_fee_bps(self.fee_bps)?;
        if let Some(ch) = self.custom_head
            && (!(1..=60).contains(&ch.horizon)
                || !ch.head_quantile.is_finite()
                || ch.head_quantile <= 0.0
                || ch.head_quantile > 0.5)
        {
            return Err(EvalTypeError::InvalidConfig("invalid custom_head".into()));
        }
        if let Some(ann) = self.periods_per_year
            && (!ann.is_finite() || ann <= 0.0)
        {
            return Err(EvalTypeError::InvalidConfig(
                "invalid periods_per_year".into(),
            ));
        }
        Ok(mode)
    }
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
pub struct ContextLoadTiming {
    pub total_us: u64,
    pub load_metadata_us: u64,
    pub panel_load: PanelLoadTimingSummary,
    pub build_universe_mask_us: u64,
    pub read_industry_us: u64,
    pub build_prices_limits_us: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OpTimingSummary {
    pub op: String,
    pub calls: usize,
    pub duration_us: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExprEvalTimingSummary {
    pub total_us: u64,
    pub compile_us: u64,
    pub execute_us: u64,
    pub slice_output_us: u64,
    pub executed_nodes: usize,
    #[serde(default)]
    pub shared_hits: usize,
    #[serde(default)]
    pub shared_builds: usize,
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
    #[serde(default)]
    pub forward_rows_built: usize,
    #[serde(default)]
    pub forward_rows_reused: usize,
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

fn dur_us(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

impl From<ExprEvalTiming> for ExprEvalTimingSummary {
    fn from(timing: ExprEvalTiming) -> Self {
        Self {
            total_us: dur_us(timing.total),
            compile_us: dur_us(timing.compile),
            execute_us: dur_us(timing.execute),
            slice_output_us: dur_us(timing.slice_output),
            executed_nodes: timing.executed_nodes,
            shared_hits: timing.shared_hits,
            shared_builds: timing.shared_builds,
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcPeriodRow {
    pub obs_date: TradeDate,
    pub sample_count: usize,
    pub ic: f64,
    pub rank_ic: f64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcSummary {
    pub periods: usize,
    pub mean: Option<f64>,
    pub std: Option<f64>,
    pub ir: Option<f64>,
    pub annualized_ir: Option<f64>,
    pub t_stat: Option<f64>,
    pub win_rate: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioMetrics {
    pub excess_pnl: f64,
    pub total_excess_return: f64,
    pub ann_excess_return: f64,
    pub ann_raw_return: f64,
    pub ann_excess_vol: Option<f64>,
    pub ir: Option<f64>,
    pub max_drawdown: f64,
    pub max_dd_days: usize,
    pub calmar: Option<f64>,
    pub win_days_ratio: f64,
    pub avg_long_count: f64,
    pub avg_pool_count: f64,
    pub one_sided_turnover: Option<f64>,
    pub two_sided_turnover: Option<f64>,
    pub margin_bps: Option<f64>,
    pub fitness: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YearlyMetrics {
    pub year: i32,
    pub trading_days: usize,
    #[serde(flatten, deserialize_with = "deserialize_yearly_portfolio")]
    pub metrics: PortfolioMetrics,
}

/// Calendar-month P&L retained even when daily observations are omitted.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MonthlyMetrics {
    pub year: i32,
    pub month: u8,
    pub excess_pnl: f64,
}

fn deserialize_yearly_portfolio<'de, D>(deserializer: D) -> Result<PortfolioMetrics, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let metrics = serde_json::Value::deserialize(deserializer)?;
    serde_json::from_value(metrics).map_err(serde::de::Error::custom)
}

impl std::ops::Deref for YearlyMetrics {
    type Target = PortfolioMetrics;
    fn deref(&self) -> &Self::Target {
        &self.metrics
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuantileBucketMetrics {
    pub label: String,
    pub ann_excess_return: f64,
    pub ir: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuantileSummary {
    pub buckets: [QuantileBucketMetrics; 5],
    pub top_bottom_spread_ann: f64,
    #[serde(alias = "monotonicity_corr")]
    pub monotonicity: Option<f64>,
}
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SignalHealthSummary {
    pub valid_days: usize,
    pub coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub rank_autocorr_1d: Option<f64>,
    pub max_pos_rank_ic: f64,
    pub max_pos_rank_ic_t_stat: f64,
    pub max_abs_rank_ic: f64,
    pub max_abs_rank_ic_t_stat: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DailyEvalRow {
    pub date: TradeDate,
    pub excess_pnl: f64,
    pub cum_excess_pnl: f64,
    pub raw_pnl: f64,
    pub one_sided_turnover: f64,
    pub two_sided_turnover: f64,
    pub long_count: usize,
    pub pool_count: usize,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConstraintStats {
    pub limit_up_blocked_count: usize,
    pub limit_down_blocked_count: usize,
    pub suspended_blocked_count: usize,
    pub blocked_buy_amt: f64,
    pub intended_buy_amt: f64,
    pub limit_up_blocked_ratio: f64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FingerprintConfig {
    pub sample_days: usize,
    pub coarse_margin: f64,
    pub low_coverage_fallback: f64,
}

impl FingerprintConfig {
    /// An archived scoped window can resolve its precise fingerprint key
    /// without a second persisted hash or a scan of overlapping date ranges.
    pub fn scoped_window_hash(&self, eval_config_hash: &str) -> String {
        use sha2::{Digest, Sha256};
        let key = format!("fp_scoped_v1:{}:{eval_config_hash}", self.sample_days);
        format!("{:x}", Sha256::digest(key))
    }
}

impl Default for FingerprintConfig {
    fn default() -> Self {
        Self {
            sample_days: 60,
            coarse_margin: 0.10,
            low_coverage_fallback: 0.50,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorFingerprint {
    pub fp_config_hash: crate::FingerprintConfigHash,
    pub data_latest_date: TradeDate,
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub universe: String,
    pub neutralize: NeutralizeMode,
    pub sample_days: usize,
    pub security_count: usize,
    pub coverage_ratio: f64,
    pub data: Vec<i8>,
}

/// Wire-verified Zlib-compressed fingerprint ready for zero-recompression CAS persistence.
#[derive(Debug, Clone)]
pub struct CompressedFingerprint {
    pub fp_config_hash: crate::FingerprintConfigHash,
    pub data_latest_date: TradeDate,
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub universe: String,
    pub neutralize: NeutralizeMode,
    pub sample_days: usize,
    pub security_count: usize,
    pub coverage_ratio: f64,
    pub expanded_len: usize,
    pub blob_sha256: crate::BlobSha256,
    pub blob_bytes: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSummaryConfig {
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub data_latest_date: TradeDate,
    pub trading_days: usize,
    pub warmup_days: usize,
    pub universe: String,
    #[serde(default = "default_benchmark_string")]
    pub benchmark: String,
    pub min_list_days: i32,
    pub neutralize: NeutralizeMode,
    pub exec_price: ExecPriceMode,
    #[serde(default)]
    pub fee_bps: f64,
    pub truncation: f64,
    pub decay: usize,
    pub booksize: f64,
    pub ic_horizon: usize,
    pub quantiles: bool,
}
fn default_benchmark_string() -> String {
    qsuite_factor::DEFAULT_BENCHMARK_INDEX.to_string()
}

/// Built-in Top 5% observations for one horizon. Never a complete evaluation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Top5Screen {
    pub factor_id: i64,
    pub expr_hash: String,
    pub ann_excess: Option<f64>,
    pub ir: Option<f64>,
    pub one_sided_turnover: Option<f64>,
}

/// Signed mean of daily rank correlations. No overlapping days is a cacheable result.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CachedRankCorrelation {
    pub mean_rank_corr: Option<f64>,
    pub overlap_days: usize,
}

/// Additional, segment-local research metrics. An absent summary identifies a legacy evaluation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ResearchMetrics {
    pub rank_ic_1d: Option<f64>,
    pub rank_ic_ir_1d: Option<f64>,
    pub rank_ic_ir_ann_1d: Option<f64>,
    pub rank_ic_5d: Option<f64>,
    pub rank_ic_ir_5d: Option<f64>,
    pub rank_ic_ir_ann_5d: Option<f64>,
    pub rank_ic_10d: Option<f64>,
    pub rank_ic_ir_10d: Option<f64>,
    pub rank_ic_ir_ann_10d: Option<f64>,
    pub rank_ic_20d: Option<f64>,
    pub rank_ic_ir_20d: Option<f64>,
    pub rank_ic_ir_ann_20d: Option<f64>,
    pub ic_decay_5d: Option<f64>,
    pub top5_ann_excess: Option<f64>,
    pub top5_ir: Option<f64>,
    pub top5_one_sided_turnover: Option<f64>,
    pub top5_ann_excess_5d: Option<f64>,
    pub top5_ir_5d: Option<f64>,
    pub top5_one_sided_turnover_5d: Option<f64>,
    pub top5_ann_excess_10d: Option<f64>,
    pub top5_ir_10d: Option<f64>,
    pub top5_one_sided_turnover_10d: Option<f64>,
    pub top5_ann_excess_20d: Option<f64>,
    pub top5_ir_20d: Option<f64>,
    pub top5_one_sided_turnover_20d: Option<f64>,
    pub top10_ann_excess: Option<f64>,
    pub top10_ir: Option<f64>,
    pub top10_one_sided_turnover: Option<f64>,
    pub top10_ann_excess_5d: Option<f64>,
    pub top10_ir_5d: Option<f64>,
    pub top10_one_sided_turnover_5d: Option<f64>,
    pub top10_ann_excess_10d: Option<f64>,
    pub top10_ir_10d: Option<f64>,
    pub top10_one_sided_turnover_10d: Option<f64>,
    pub top10_ann_excess_20d: Option<f64>,
    pub top10_ir_20d: Option<f64>,
    pub top10_one_sided_turnover_20d: Option<f64>,
    pub q1_spread_share: Option<f64>,
    pub corr_size: Option<f64>,
    pub corr_liq: Option<f64>,
    pub corr_vol: Option<f64>,
    pub coverage: Option<f64>,
    pub tie_ratio: Option<f64>,
    pub rank_autocorr_1d: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_head_ann_excess: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_head_ir: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_head_one_sided_turnover: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScopeCoverageDay {
    pub date: TradeDate,
    pub universe_count: usize,
    pub prediction_count: usize,
    pub signal_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScopeCoverage {
    pub daily: Vec<ScopeCoverageDay>,
    pub prediction_ratio: Option<f64>,
    pub universe_ratio: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorEvalReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_coverage: Option<ScopeCoverage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub research: Option<ResearchMetrics>,
    pub expr_hash: String,
    pub eval_config_hash: String,
    pub param_overrides_json: String,
    pub config: EvalSummaryConfig,
    pub ic: IcSummary,
    pub rank_ic: IcSummary,
    pub portfolio: PortfolioMetrics,
    pub constraints: ConstraintStats,
    pub yearly_breakdown: Vec<YearlyMetrics>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub monthly_breakdown: Vec<MonthlyMetrics>,
    pub quantiles: Option<QuantileSummary>,
    #[serde(default)]
    pub daily: Vec<DailyEvalRow>,
    #[serde(default)]
    pub ic_series: Vec<IcPeriodRow>,
}
impl SignalHealthSummary {
    pub fn record_ic(&mut self, ic: &IcSummary, min_periods: usize) {
        if ic.periods >= min_periods
            && let (Some(mean), Some(t)) = (ic.mean, ic.t_stat)
            && mean.is_finite()
            && t.is_finite()
        {
            if mean > 0.0 {
                self.max_pos_rank_ic = self.max_pos_rank_ic.max(mean);
                self.max_pos_rank_ic_t_stat = self.max_pos_rank_ic_t_stat.max(t);
            }
            self.max_abs_rank_ic = self.max_abs_rank_ic.max(mean.abs());
            self.max_abs_rank_ic_t_stat = self.max_abs_rank_ic_t_stat.max(t.abs());
        }
    }
}

/// Position mode for crypto / CTA time-series evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeSeriesPositionMode {
    #[default]
    LongShort,
    LongOnly,
}

impl fmt::Display for TimeSeriesPositionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::LongShort => "long_short",
            Self::LongOnly => "long_only",
        })
    }
}

impl FromStr for TimeSeriesPositionMode {
    type Err = EvalTypeError;
    fn from_str(s: &str) -> Result<Self, EvalTypeError> {
        match s {
            "long_short" | "long-short" => Ok(Self::LongShort),
            "long_only" | "long-only" => Ok(Self::LongOnly),
            _ => Err(EvalTypeError::InvalidConfig(format!(
                "invalid time-series position_mode {s}"
            ))),
        }
    }
}

/// Returns the default causal normalization window (in bars) for a given bar interval.
pub const fn default_norm_window_bars(interval: qsuite_core::BarInterval) -> usize {
    use qsuite_core::BarInterval;
    match interval {
        BarInterval::M1 => 14_400,
        BarInterval::M5 => 8_640,
        BarInterval::M15 => 2_880,
        BarInterval::H1 => 720,
        BarInterval::H4 => 360,
        BarInterval::D1 => 180,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeSeriesEvalConfig {
    pub interval: qsuite_core::BarInterval,
    pub start_time_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_time_ms: Option<i64>,
    #[serde(default)]
    pub position_mode: TimeSeriesPositionMode,
    #[serde(default = "default_exec_price_open")]
    pub exec_price: ExecPriceMode,
    /// One-sided taker fee in basis points (e.g. 5.0 bps = 0.05% for Binance UM Perp, 10.0 bps for Spot).
    #[serde(default = "default_perp_fee_bps")]
    pub fee_bps: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub norm_window_bars: Option<usize>,
    #[serde(default = "default_z_max")]
    pub z_max: f64,
    #[serde(default)]
    pub param_overrides: Vec<(String, String)>,
}

fn default_exec_price_open() -> ExecPriceMode {
    ExecPriceMode::Open
}

fn default_perp_fee_bps() -> f64 {
    5.0
}

fn default_z_max() -> f64 {
    2.0
}

impl TimeSeriesEvalConfig {
    pub fn new(interval: qsuite_core::BarInterval, start_time_ms: i64) -> Self {
        Self {
            interval,
            start_time_ms,
            end_time_ms: None,
            position_mode: TimeSeriesPositionMode::LongShort,
            exec_price: ExecPriceMode::Open,
            fee_bps: 5.0,
            norm_window_bars: None,
            z_max: 2.0,
            param_overrides: Vec::new(),
        }
    }

    pub fn resolved_norm_window(&self) -> usize {
        self.norm_window_bars
            .unwrap_or_else(|| default_norm_window_bars(self.interval))
    }

    pub fn validate(&self) -> Result<(), EvalTypeError> {
        if let Some(end) = self.end_time_ms
            && end <= self.start_time_ms
        {
            return Err(EvalTypeError::InvalidConfig(
                "end_time_ms must be after start_time_ms".into(),
            ));
        }
        validate_fee_bps(self.fee_bps)?;
        if !self.z_max.is_finite() || self.z_max <= 0.0 || self.z_max > 10.0 {
            return Err(EvalTypeError::InvalidConfig(
                "z_max must be finite and within (0, 10]".into(),
            ));
        }
        let w = self.resolved_norm_window();
        if w < 10 {
            return Err(EvalTypeError::InvalidConfig(
                "norm_window_bars must be >= 10".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeSeriesSubperiodMetric {
    pub index: usize,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub bars: usize,
    pub net_return: f64,
    pub net_sharpe: Option<f64>,
    pub max_drawdown: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeSeriesEvalMetrics {
    pub bars: usize,
    pub days: f64,
    pub total_net_return: f64,
    pub total_gross_return: f64,
    pub total_funding_drag: f64,
    pub total_fee_drag: f64,
    pub ann_net_return: f64,
    pub net_sharpe: Option<f64>,
    pub gross_sharpe: Option<f64>,
    pub net_sortino: Option<f64>,
    pub net_calmar: Option<f64>,
    /// Positive fraction in `[0, 1]` matching A-share `PortfolioMetrics::max_drawdown` convention.
    pub max_drawdown: f64,
    pub max_dd_duration_days: f64,
    pub profit_factor: Option<f64>,
    pub net_bps_per_turnover: Option<f64>,
    pub daily_turnover: f64,
    pub long_net_sharpe: Option<f64>,
    pub long_net_return: f64,
    pub short_net_sharpe: Option<f64>,
    pub short_net_return: f64,
    pub benchmark_net_return: f64,
    pub excess_vs_hodl: f64,
    pub positive_subperiod_ratio: f64,
    pub worst_subperiod_sharpe: Option<f64>,
    pub active_exposure_ratio: f64,
    pub valid_coverage_ratio: f64,
    pub first_valid_time_ms: Option<i64>,
    pub signal_half_life_bars: Option<f64>,
    pub bankrupted: bool,
    pub bankruptcy_time_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeSeriesDailyRow {
    pub day_utc_ms: i64,
    pub avg_position: f64,
    pub net_return: f64,
    pub gross_return: f64,
    pub fee_drag: f64,
    pub funding_drag: f64,
    pub turnover: f64,
    pub equity: f64,
    pub benchmark_equity: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeSeriesEvalReport {
    pub expr_hash: String,
    pub eval_config_hash: String,
    pub interval: String,
    pub instruments: Vec<String>,
    pub position_mode: TimeSeriesPositionMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec_price: Option<ExecPriceMode>,
    pub fee_bps: f64,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub data_cutoff_time_ms: i64,
    pub metrics: TimeSeriesEvalMetrics,
    pub subperiods: Vec<TimeSeriesSubperiodMetric>,
    pub daily_curve: Vec<TimeSeriesDailyRow>,
}

/// Compact Gate 2 deduplication fingerprint for time-series CTA signals.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimeSeriesFingerprint {
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub bucket_count: usize,
    /// Quantized average position in `[-1.0, 1.0]` scaled to `[-32767, 32767]`.
    pub position_q16: Vec<i16>,
    /// Bucketed net return series.
    pub net_return_f32: Vec<f32>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neutralize_mode_helpers_and_all_etf_validation() {
        for (mode, grouped, uses_size, stock_only, level) in [
            (
                NeutralizeMode::None,
                false,
                false,
                false,
                NeutralizeGroupLevel::None,
            ),
            (
                NeutralizeMode::Market,
                false,
                false,
                false,
                NeutralizeGroupLevel::None,
            ),
            (
                NeutralizeMode::Sector,
                true,
                false,
                true,
                NeutralizeGroupLevel::Sector,
            ),
            (
                NeutralizeMode::Industry,
                true,
                false,
                true,
                NeutralizeGroupLevel::Industry,
            ),
            (
                NeutralizeMode::MarketSize,
                false,
                true,
                true,
                NeutralizeGroupLevel::None,
            ),
            (
                NeutralizeMode::SectorSize,
                true,
                true,
                true,
                NeutralizeGroupLevel::Sector,
            ),
            (
                NeutralizeMode::IndustrySize,
                true,
                true,
                true,
                NeutralizeGroupLevel::Industry,
            ),
        ] {
            assert_eq!(mode.grouped(), grouped, "{mode}");
            assert_eq!(mode.uses_size(), uses_size, "{mode}");
            assert_eq!(mode.requires_stock_universe(), stock_only, "{mode}");
            assert_eq!(mode.group_level(), level, "{mode}");

            let mut etf = EvalConfig::new("2024-01-02".parse().unwrap());
            etf.universe = UniverseSpec::AllEtf;
            etf.neutralize = Some(mode);
            assert_eq!(etf.validate_mode().is_err(), stock_only, "all-etf {mode}");

            let mut stock = EvalConfig::new("2024-01-02".parse().unwrap());
            stock.universe = UniverseSpec::AllStock;
            stock.neutralize = Some(mode);
            assert_eq!(stock.validate_mode().unwrap(), mode);
        }
    }

    #[test]
    fn time_series_position_mode_serde_and_config_validation() {
        assert_eq!(
            serde_json::to_string(&TimeSeriesPositionMode::LongShort).unwrap(),
            "\"long_short\""
        );
        assert_eq!(
            serde_json::to_string(&TimeSeriesPositionMode::LongOnly).unwrap(),
            "\"long_only\""
        );
        assert_eq!(
            serde_json::from_str::<TimeSeriesPositionMode>("\"long_short\"").unwrap(),
            TimeSeriesPositionMode::LongShort
        );
        assert_eq!(
            serde_json::from_str::<TimeSeriesPositionMode>("\"long_only\"").unwrap(),
            TimeSeriesPositionMode::LongOnly
        );

        let start = 1_733_011_200_000_i64; // 2024-12-01T00:00:00Z
        let mut valid = TimeSeriesEvalConfig::new(qsuite_core::BarInterval::H1, start);
        valid.end_time_ms = Some(start + 3_600_000);
        valid.position_mode = TimeSeriesPositionMode::LongOnly;
        valid.fee_bps = 0.0;
        valid.norm_window_bars = Some(10);
        valid.z_max = 10.0;
        assert!(valid.validate().is_ok());

        for bad_end in [Some(start), Some(start - 1)] {
            let mut c = valid.clone();
            c.end_time_ms = bad_end;
            assert!(c.validate().is_err(), "expected end={bad_end:?} to fail");
        }
        for bad_fee in [-0.1, 500.1, f64::NAN, f64::INFINITY] {
            let mut c = valid.clone();
            c.fee_bps = bad_fee;
            assert!(c.validate().is_err(), "expected fee_bps={bad_fee} to fail");
        }
        for bad_z in [0.0, -1.0, 10.1, f64::NAN, f64::INFINITY] {
            let mut c = valid.clone();
            c.z_max = bad_z;
            assert!(c.validate().is_err(), "expected z_max={bad_z} to fail");
        }
        for bad_w in [0, 2, 9] {
            let mut c = valid.clone();
            c.norm_window_bars = Some(bad_w);
            assert!(
                c.validate().is_err(),
                "expected norm_window_bars={bad_w} to fail"
            );
        }
    }

    #[test]
    fn neutralize_mode_serde_snake_case_and_legacy_aliases() {
        let cases = [
            (NeutralizeMode::Sector, "\"sector\"", None),
            (NeutralizeMode::Industry, "\"industry\"", None),
            (NeutralizeMode::Market, "\"market\"", None),
            (NeutralizeMode::None, "\"none\"", None),
            (
                NeutralizeMode::MarketSize,
                "\"market_size\"",
                Some("\"marketsize\""),
            ),
            (
                NeutralizeMode::SectorSize,
                "\"sector_size\"",
                Some("\"sectorsize\""),
            ),
            (
                NeutralizeMode::IndustrySize,
                "\"industry_size\"",
                Some("\"industrysize\""),
            ),
        ];
        for (mode, expected_json, legacy_alias) in cases {
            assert_eq!(serde_json::to_string(&mode).unwrap(), expected_json);
            assert_eq!(
                serde_json::from_str::<NeutralizeMode>(expected_json).unwrap(),
                mode
            );
            if let Some(alias) = legacy_alias {
                assert_eq!(serde_json::from_str::<NeutralizeMode>(alias).unwrap(), mode);
            }
        }
    }

    #[test]
    fn eval_config_fee_bps_normalization_validation_and_legacy_serde() {
        assert_eq!(normalize_fee_bps(-0.0).to_bits(), 0.0_f64.to_bits());
        assert_eq!(normalize_fee_bps(0.0).to_bits(), 0.0_f64.to_bits());
        assert_eq!(normalize_fee_bps(15.0).to_bits(), 15.0_f64.to_bits());
        assert_eq!(validate_fee_bps(-0.0).unwrap().to_bits(), 0.0_f64.to_bits());
        assert_eq!(validate_fee_bps(500.0).unwrap(), 500.0);

        let mut cfg = EvalConfig::new("2024-01-02".parse().unwrap());
        assert_eq!(cfg.fee_bps, 0.0);
        for ok_fee in [0.0, -0.0, 7.5, 15.0, 500.0] {
            cfg.fee_bps = ok_fee;
            assert!(cfg.validate_mode().is_ok(), "fee_bps={ok_fee}");
        }
        for bad_fee in [
            -1.0,
            -0.001,
            500.001,
            500.1,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            cfg.fee_bps = bad_fee;
            assert!(
                cfg.validate_mode().is_err(),
                "expected fee_bps={bad_fee} to fail"
            );
            assert!(validate_fee_bps(bad_fee).is_err());
        }

        // Legacy EvalConfig JSON without `fee_bps` defaults cleanly to 0.0.
        cfg.fee_bps = 15.0;
        let mut raw = serde_json::to_value(&cfg).unwrap();
        raw.as_object_mut().unwrap().remove("fee_bps");
        let legacy: EvalConfig = serde_json::from_value(raw).unwrap();
        assert_eq!(legacy.fee_bps, 0.0);
    }
}
