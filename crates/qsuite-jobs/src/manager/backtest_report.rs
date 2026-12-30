#![expect(
    clippy::float_arithmetic,
    reason = "Dimensionless return, risk, correlation, OLS beta, and drawdown analytics"
)]

use super::{JobManager, JobsError, LogChunk, Result, study_data::resolve_unlocked_end};
use flate2::bufread::GzDecoder;
use qsuite_backtest_store::{
    BacktestExperimentRow, BacktestExperimentSort, BacktestRunSummary, MetricSummary,
    ResolvedBacktestTarget,
};
use qsuite_backtest_types::{DailyEquityRow, IndexExposure, RejectStats};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_storage::blobs::read_blob;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};

const DAYS_PER_YEAR: f64 = 252.0;
pub const DEFAULT_TOP_DD: usize = 5;
pub const MAX_TOP_DD: usize = 20;
const MIN_COMPARE_TARGETS: usize = 2;
const MAX_COMPARE_TARGETS: usize = 64;
const MAX_COMPARE_MEMBER_RUNS: usize = 512;
const MAX_LOG_SCAN_BYTES_PER_RUN: usize = 64 * 1024 * 1024;
const MAX_RISK_SUMMARIES_PER_RUN: usize = 20;
const MAX_SAMPLE_LOG_LINES: usize = 5;
const MAX_LOG_CHUNK_READ: u64 = 256 * 1024;
const EXPOSURE_BENCHMARKS: [&str; 2] = ["000300.SH", "000852.SH"];

#[derive(Debug, Clone)]
pub struct BacktestReportOptions {
    pub cne5: bool,
    pub benchmark: Option<String>,
    pub monthly: bool,
    pub top_dd: usize,
}

impl Default for BacktestReportOptions {
    fn default() -> Self {
        Self {
            monthly: false,
            cne5: false,
            benchmark: None,
            top_dd: DEFAULT_TOP_DD,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompareTargetsRequest {
    pub targets: Vec<String>,
    pub baseline: Option<String>,
    pub sort: Option<BacktestExperimentSort>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PeriodAttribution {
    pub period: String,
    pub trading_days: usize,
    pub ret: Option<f64>,
    pub ann_vol: Option<f64>,
    pub sharpe: Option<f64>,
    pub max_dd: f64,
    pub avg_util: Option<f64>,
    pub benchmark_ret: Option<f64>,
    pub excess_ret: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DrawdownEpisode {
    pub rank: usize,
    pub depth: f64,
    pub peak_date: String,
    pub trough_date: String,
    pub recovery_date: Option<String>,
    pub drawdown_days: usize,
    pub recovery_days: Option<usize>,
    pub total_days: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RejectBucket {
    pub reason: String,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RejectReport {
    pub total_rejected: usize,
    pub partial_fill_count: usize,
    pub counts: RejectStats,
    pub non_zero: Vec<RejectBucket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RiskSummaryEntry {
    pub run_id: i64,
    pub phase_offset: Option<u8>,
    pub line: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LogDiagnostics {
    pub source: String,
    pub warn_count: usize,
    pub error_count: usize,
    pub risk_summary_total: usize,
    pub risk_summaries: Vec<RiskSummaryEntry>,
    pub sample_warnings: Vec<String>,
    pub sample_errors: Vec<String>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CompositeGroupMetrics {
    pub overlap_days: usize,
    pub cagr: Option<f64>,
    pub ann_vol: Option<f64>,
    pub sharpe: Option<f64>,
    pub max_dd: f64,
    pub calmar: Option<f64>,
    pub avg_util: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BacktestReport {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cne5: Option<qsuite_risk_cne5::portfolio::Report>,
    #[serde(flatten)]
    pub target: ResolvedBacktestTarget,
    pub notices: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub composite: Option<CompositeGroupMetrics>,
    pub index_exposures: BTreeMap<String, IndexExposure>,
    pub yearly: Vec<PeriodAttribution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub monthly: Option<Vec<PeriodAttribution>>,
    pub top_drawdowns: Vec<DrawdownEpisode>,
    pub reject_stats: RejectReport,
    pub log_diagnostics: LogDiagnostics,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ExcessVsBaseline {
    pub overlap_days: usize,
    pub cum_excess_return: Option<f64>,
    pub ann_excess_return: Option<f64>,
    pub tracking_error: Option<f64>,
    pub ir: Option<f64>,
    pub corr_to_baseline: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CorrelationMatrix {
    pub ids: Vec<String>,
    pub names: Vec<String>,
    pub matrix: Vec<Vec<Option<f64>>>,
    pub pair_overlap_days: Vec<Vec<usize>>,
}

#[derive(Clone, Debug)]
struct CompositePoint {
    trade_date: TradeDate,
    daily_return: Option<f64>,
    nav: f64,
    util: Option<f64>,
    benchmark_close: Option<f64>,
    benchmark_nav: Option<f64>,
}

struct TargetSeries {
    returns: BTreeMap<TradeDate, f64>,
    points: Vec<CompositePoint>,
    overlap_days: usize,
    daily_rf: f64,
}

#[derive(Default)]
struct WelfordOls {
    pairs: usize,
    mx: f64,
    my: f64,
    xx: f64,
    yy: f64,
    xy: f64,
}

impl WelfordOls {
    fn add(&mut self, x: f64, y: f64) {
        self.pairs += 1;
        let (dx, dy) = (x - self.mx, y - self.my);
        self.mx += dx / self.pairs as f64;
        self.my += dy / self.pairs as f64;
        self.xx += dx * (x - self.mx);
        self.yy += dy * (y - self.my);
        self.xy += dx * (y - self.my);
    }

    fn finish(self) -> IndexExposure {
        let valid = self.pairs >= 2 && self.xx > 0.0;
        IndexExposure {
            pairs: self.pairs,
            beta: valid.then_some(self.xy / self.xx),
            correlation: (valid && self.yy > 0.0)
                .then(|| (self.xy / (self.xx * self.yy).sqrt()).clamp(-1.0, 1.0)),
        }
    }
}

fn mean(values: &[f64]) -> Option<f64> {
    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
}

fn sample_std_dev(values: &[f64]) -> Option<f64> {
    if values.len() < 2 {
        return None;
    }
    let m = mean(values)?;
    let var = values.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (values.len() - 1) as f64;
    (var > 0.0).then(|| var.sqrt())
}

fn annualized_vol(returns: &[f64]) -> Option<f64> {
    sample_std_dev(returns).map(|s| s * DAYS_PER_YEAR.sqrt())
}

fn annualized_sharpe(returns: &[f64], daily_rf: f64) -> Option<f64> {
    let m = mean(returns)?;
    let s = sample_std_dev(returns)?;
    let val = (m - daily_rf) * DAYS_PER_YEAR.sqrt() / s;
    val.is_finite().then_some(val)
}

fn annualize(ret: Option<f64>, periods: usize) -> Option<f64> {
    let r = ret?;
    if periods == 0 || 1.0 + r <= 0.0 {
        return None;
    }
    let v = (1.0 + r).powf(DAYS_PER_YEAR / periods as f64) - 1.0;
    v.is_finite().then_some(v)
}

fn parse_daily_rf(config: &Value) -> f64 {
    let rf = match config.get("risk_free_rate") {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(Value::String(s)) => s.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    };
    let rf = if rf.is_finite() && rf > -1.0 { rf } else { 0.0 };
    match config.get("risk_free_daily_method").and_then(Value::as_str) {
        Some("simple_252") => rf / DAYS_PER_YEAR,
        _ => (1.0 + rf).powf(1.0 / DAYS_PER_YEAR) - 1.0,
    }
}

fn dec_to_f64(d: Decimal) -> Option<f64> {
    d.to_f64().filter(|v| v.is_finite())
}

fn row_util(row: &DailyEquityRow) -> Option<f64> {
    let equity = dec_to_f64(row.total_equity)?;
    if equity <= 0.0 {
        return None;
    }
    let deployed = dec_to_f64(row.market_value + row.margin_used)?;
    Some((deployed / equity).clamp(0.0, 1.0))
}

fn build_single_series(run: &BacktestRunSummary, curve: &[DailyEquityRow]) -> TargetSeries {
    let daily_rf = parse_daily_rf(&run.config);
    let init_cash = run
        .initial_cash
        .parse::<Decimal>()
        .ok()
        .and_then(dec_to_f64)
        .filter(|&v| v > 0.0);
    let mut returns = BTreeMap::new();
    let mut points = Vec::with_capacity(curve.len());
    let mut prev_eq = init_cash;
    for row in curve {
        let eq = dec_to_f64(row.total_equity);
        let daily_ret = row.daily_return.filter(|v| v.is_finite()).or_else(|| {
            let (Some(curr), Some(prev)) = (eq, prev_eq) else {
                return None;
            };
            (prev > 0.0).then_some((curr - prev) / prev)
        });
        prev_eq = eq;
        if let Some(r) = daily_ret {
            returns.insert(row.trade_date, r);
        }
        let nav = match (eq, init_cash) {
            (Some(curr), Some(base)) => curr / base,
            _ => 1.0,
        };
        points.push(CompositePoint {
            trade_date: row.trade_date,
            daily_return: daily_ret,
            nav,
            util: row_util(row),
            benchmark_close: row.benchmark_close.and_then(dec_to_f64),
            benchmark_nav: row.benchmark_nav.filter(|v| v.is_finite()),
        });
    }
    TargetSeries {
        overlap_days: returns.len(),
        returns,
        points,
        daily_rf,
    }
}

fn build_group_series(
    phases: &[BacktestRunSummary],
    curves: &BTreeMap<i64, Vec<DailyEquityRow>>,
) -> TargetSeries {
    let daily_rf = phases.first().map_or(0.0, |p| parse_daily_rf(&p.config));
    if phases.is_empty() {
        return TargetSeries {
            returns: BTreeMap::new(),
            points: Vec::new(),
            overlap_days: 0,
            daily_rf,
        };
    }
    let phase_maps: Vec<BTreeMap<TradeDate, &DailyEquityRow>> = phases
        .iter()
        .map(|p| {
            curves
                .get(&p.id)
                .into_iter()
                .flatten()
                .map(|r| (r.trade_date, r))
                .collect()
        })
        .collect();
    let mut common_dates: BTreeSet<TradeDate> = phase_maps[0].keys().copied().collect();
    for map in &phase_maps[1..] {
        common_dates.retain(|d| map.contains_key(d));
    }
    let mut returns = BTreeMap::new();
    let mut points = Vec::with_capacity(common_dates.len());
    let mut nav = 1.0_f64;
    for d in common_dates {
        let mut day_rets = Vec::with_capacity(phase_maps.len());
        let mut day_utils = Vec::with_capacity(phase_maps.len());
        let mut bench_close = None;
        let mut bench_nav = None;
        for map in &phase_maps {
            if let Some(row) = map.get(&d) {
                if let Some(r) = row.daily_return.filter(|v| v.is_finite()) {
                    day_rets.push(r);
                }
                if let Some(u) = row_util(row) {
                    day_utils.push(u);
                }
                if bench_close.is_none() {
                    bench_close = row.benchmark_close.and_then(dec_to_f64);
                    bench_nav = row.benchmark_nav.filter(|v| v.is_finite());
                }
            }
        }
        let daily_return = mean(&day_rets);
        if let Some(r) = daily_return {
            nav *= 1.0 + r;
            returns.insert(d, r);
        }
        points.push(CompositePoint {
            trade_date: d,
            daily_return,
            nav,
            util: mean(&day_utils),
            benchmark_close: bench_close,
            benchmark_nav: bench_nav,
        });
    }
    TargetSeries {
        overlap_days: points.len(),
        returns,
        points,
        daily_rf,
    }
}

fn recover_initial_benchmark_close(first: Option<&CompositePoint>) -> Option<f64> {
    let pt = first?;
    let close = pt.benchmark_close.filter(|&c| c > 0.0)?;
    let bnav = pt.benchmark_nav.filter(|&n| n > 0.0)?;
    let recovered = close / bnav;
    recovered.is_finite().then_some(recovered)
}

fn compute_period_attribution(
    period: String,
    rows: &[CompositePoint],
    prev_nav: f64,
    prev_bench_close: Option<f64>,
    daily_rf: f64,
) -> PeriodAttribution {
    let last_nav = rows.last().map_or(prev_nav, |p| p.nav);
    let ret = (prev_nav > 0.0 && last_nav.is_finite()).then_some((last_nav - prev_nav) / prev_nav);
    let rets: Vec<f64> = rows.iter().filter_map(|p| p.daily_return).collect();
    let ann_vol = annualized_vol(&rets);
    let sharpe = annualized_sharpe(&rets, daily_rf);
    let utils: Vec<f64> = rows.iter().filter_map(|p| p.util).collect();
    let avg_util = mean(&utils);

    // Intra-period max drawdown anchored at previous period's ending NAV.
    let mut peak = prev_nav;
    let mut max_dd = 0.0_f64;
    for pt in rows {
        if pt.nav >= peak {
            peak = pt.nav;
        } else if peak > 0.0 {
            let dd = (peak - pt.nav) / peak;
            if dd > max_dd {
                max_dd = dd;
            }
        }
    }

    // Benchmark return and aligned excess return (mirrors qsuite-backtest::metrics::benchmark_summary).
    let mut first_obs = prev_bench_close
        .filter(|&c| c > 0.0)
        .map(|c| (0usize, c, prev_nav));
    let mut last_obs = None;
    for (idx, pt) in rows.iter().enumerate() {
        if let Some(close) = pt.benchmark_close.filter(|&c| c > 0.0) {
            let obs = (idx + 1, close, pt.nav);
            first_obs.get_or_insert(obs);
            last_obs = Some(obs);
        }
    }
    let (benchmark_ret, excess_ret) = match first_obs.zip(last_obs) {
        Some(((s_idx, s_close, s_nav), (e_idx, e_close, e_nav))) if e_idx > s_idx => {
            let bret = (e_close - s_close) / s_close;
            let eret = (s_nav > 0.0).then_some((e_nav - s_nav) / s_nav - bret);
            (Some(bret), eret)
        }
        _ => (None, None),
    };

    PeriodAttribution {
        period,
        trading_days: rows.len(),
        ret,
        ann_vol,
        sharpe,
        max_dd,
        avg_util,
        benchmark_ret,
        excess_ret,
    }
}

fn period_attributions(
    points: &[CompositePoint],
    initial_nav: f64,
    initial_bench_close: Option<f64>,
    daily_rf: f64,
    monthly: bool,
) -> Vec<PeriodAttribution> {
    if points.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut start = 0usize;
    while start < points.len() {
        let key = if monthly {
            (
                points[start].trade_date.year(),
                points[start].trade_date.month(),
            )
        } else {
            (points[start].trade_date.year(), 0)
        };
        let mut end = start + 1;
        while end < points.len() {
            let next_key = if monthly {
                (
                    points[end].trade_date.year(),
                    points[end].trade_date.month(),
                )
            } else {
                (points[end].trade_date.year(), 0)
            };
            if next_key != key {
                break;
            }
            end += 1;
        }
        let label = if monthly {
            format!("{:04}-{:02}", key.0, key.1)
        } else {
            format!("{:04}", key.0)
        };
        let prev_nav = if start == 0 {
            initial_nav
        } else {
            points[start - 1].nav
        };
        let prev_bench = if start == 0 {
            initial_bench_close
        } else {
            points[..start]
                .iter()
                .rev()
                .find_map(|p| p.benchmark_close.filter(|&c| c > 0.0))
        };
        out.push(compute_period_attribution(
            label,
            &points[start..end],
            prev_nav,
            prev_bench,
            daily_rf,
        ));
        start = end;
    }
    out
}

fn project_yearly_from_metrics(run: &BacktestRunSummary) -> Vec<PeriodAttribution> {
    run.metrics
        .yearly
        .iter()
        .map(|y| PeriodAttribution {
            period: format!("{:04}", y.year),
            trading_days: y.trading_days,
            ret: y.total_return,
            ann_vol: y.volatility,
            sharpe: y.sharpe,
            max_dd: y.max_drawdown,
            avg_util: y.utilization,
            benchmark_ret: y.benchmark_total_return,
            excess_ret: y.excess_return,
        })
        .collect()
}

fn compute_top_drawdowns(
    points: &[CompositePoint],
    initial_nav: f64,
    top_n: usize,
) -> Vec<DrawdownEpisode> {
    if points.is_empty() || top_n == 0 {
        return Vec::new();
    }
    let mut episodes = Vec::new();
    let mut peak_val = initial_nav;
    let mut peak_date = points[0].trade_date;
    let mut peak_idx = 0usize;
    let mut active_depth = 0.0_f64;
    let mut trough_date = peak_date;
    let mut trough_idx = 0usize;

    for (idx, pt) in points.iter().enumerate() {
        if pt.nav >= peak_val {
            if active_depth > 0.0 {
                episodes.push(DrawdownEpisode {
                    rank: 0,
                    depth: active_depth,
                    peak_date: peak_date.to_string(),
                    trough_date: trough_date.to_string(),
                    recovery_date: Some(pt.trade_date.to_string()),
                    drawdown_days: trough_idx.saturating_sub(peak_idx),
                    recovery_days: Some(idx.saturating_sub(trough_idx)),
                    total_days: idx.saturating_sub(peak_idx),
                });
                active_depth = 0.0;
            }
            peak_val = pt.nav;
            peak_date = pt.trade_date;
            peak_idx = idx;
        } else if peak_val > 0.0 {
            let depth = (peak_val - pt.nav) / peak_val;
            if depth > active_depth {
                active_depth = depth;
                trough_date = pt.trade_date;
                trough_idx = idx;
            }
        }
    }
    if active_depth > 0.0 {
        let last_idx = points.len() - 1;
        episodes.push(DrawdownEpisode {
            rank: 0,
            depth: active_depth,
            peak_date: peak_date.to_string(),
            trough_date: trough_date.to_string(),
            recovery_date: None,
            drawdown_days: trough_idx.saturating_sub(peak_idx),
            recovery_days: None,
            total_days: last_idx.saturating_sub(peak_idx),
        });
    }
    episodes.sort_by(|a, b| {
        b.depth
            .total_cmp(&a.depth)
            .then_with(|| a.peak_date.cmp(&b.peak_date))
    });
    episodes.truncate(top_n);
    for (idx, ep) in episodes.iter_mut().enumerate() {
        ep.rank = idx + 1;
    }
    episodes
}

fn add_reject_stats(dst: &mut RejectStats, src: &RejectStats) {
    dst.not_listed_or_delisted += src.not_listed_or_delisted;
    dst.suspended += src.suspended;
    dst.invalid_lot_size += src.invalid_lot_size;
    dst.insufficient_sellable_qty += src.insufficient_sellable_qty;
    dst.insufficient_cash += src.insufficient_cash;
    dst.limit_up_blocked += src.limit_up_blocked;
    dst.limit_down_blocked += src.limit_down_blocked;
    dst.price_out_of_limit += src.price_out_of_limit;
    dst.zero_volume += src.zero_volume;
    dst.invalid_phase += src.invalid_phase;
    dst.currency_mismatch += src.currency_mismatch;
    dst.reduce_only_rejected += src.reduce_only_rejected;
    dst.post_only_rejected += src.post_only_rejected;
    dst.insufficient_margin += src.insufficient_margin;
    dst.subportfolio_mismatch += src.subportfolio_mismatch;
    dst.total_rejected += src.total_rejected;
    dst.partial_fill_count += src.partial_fill_count;
}

fn build_reject_report(runs: &[&BacktestRunSummary]) -> RejectReport {
    let mut counts = RejectStats::default();
    for r in runs {
        add_reject_stats(&mut counts, &r.metrics.reject_stats);
    }
    let pairs = [
        ("NotListedOrDelisted", counts.not_listed_or_delisted),
        ("Suspended", counts.suspended),
        ("InvalidLotSize", counts.invalid_lot_size),
        ("InsufficientSellableQty", counts.insufficient_sellable_qty),
        ("InsufficientCash", counts.insufficient_cash),
        ("LimitUpBlocked", counts.limit_up_blocked),
        ("LimitDownBlocked", counts.limit_down_blocked),
        ("PriceOutOfLimit", counts.price_out_of_limit),
        ("ZeroVolume", counts.zero_volume),
        ("InvalidPhase", counts.invalid_phase),
        ("CurrencyMismatch", counts.currency_mismatch),
        ("ReduceOnlyRejected", counts.reduce_only_rejected),
        ("PostOnlyRejected", counts.post_only_rejected),
        ("InsufficientMargin", counts.insufficient_margin),
        ("SubPortfolioMismatch", counts.subportfolio_mismatch),
    ];
    let non_zero = pairs
        .into_iter()
        .filter(|&(_, c)| c > 0)
        .map(|(reason, count)| RejectBucket {
            reason: reason.to_owned(),
            count,
        })
        .collect();
    RejectReport {
        total_rejected: counts.total_rejected,
        partial_fill_count: counts.partial_fill_count,
        counts,
        non_zero,
    }
}

fn classify_log_line(line: &str) -> (bool, bool, bool) {
    let trimmed = line.trim_start();
    let (is_warn, is_error) = if let Some(rest) = trimmed.strip_prefix('[')
        && let Some((header, _)) = rest.split_once(']')
    {
        (
            header == "WARN" || header.ends_with(" WARN"),
            header == "ERROR" || header.ends_with(" ERROR"),
        )
    } else {
        (false, false)
    };
    let is_risk = line.contains("[RISK_SUMMARY]");
    (is_warn, is_error, is_risk)
}

#[derive(Default)]
struct RunLogScan {
    warn_count: usize,
    error_count: usize,
    risk_summary_total: usize,
    risk_summaries: VecDeque<RiskSummaryEntry>,
    sample_warnings: Vec<String>,
    sample_errors: Vec<String>,
    truncated: bool,
}

fn scan_reader_lines<R: BufRead>(
    reader: R,
    run_id: i64,
    phase_offset: Option<u8>,
    scan: &mut RunLogScan,
    bytes_scanned: &mut usize,
    byte_limit: usize,
) {
    for line_res in reader.lines() {
        let Ok(line) = line_res else {
            scan.truncated = true;
            break;
        };
        *bytes_scanned = bytes_scanned.saturating_add(line.len() + 1);
        if *bytes_scanned > byte_limit {
            scan.truncated = true;
            break;
        }
        let (is_warn, is_error, is_risk) = classify_log_line(&line);
        if is_warn {
            scan.warn_count += 1;
            if scan.sample_warnings.len() < MAX_SAMPLE_LOG_LINES {
                scan.sample_warnings.push(line.clone());
            }
        }
        if is_error {
            scan.error_count += 1;
            if scan.sample_errors.len() < MAX_SAMPLE_LOG_LINES {
                scan.sample_errors.push(line.clone());
            }
        }
        if is_risk {
            scan.risk_summary_total += 1;
            if scan.risk_summaries.len() >= MAX_RISK_SUMMARIES_PER_RUN {
                scan.risk_summaries.pop_front();
            }
            scan.risk_summaries.push_back(RiskSummaryEntry {
                run_id,
                phase_offset,
                line,
            });
        }
    }
}

fn scan_logs_for_runs(
    runs: &[&BacktestRunSummary],
    blobs_dir: &Path,
    archive_hashes: &BTreeMap<i64, Vec<String>>,
    task_log_path: impl Fn(i64) -> std::path::PathBuf,
    byte_limit: usize,
) -> LogDiagnostics {
    let mut sources = BTreeSet::new();
    let mut warn_count = 0usize;
    let mut error_count = 0usize;
    let mut risk_summary_total = 0usize;
    let mut risk_summaries = Vec::new();
    let mut sample_warnings = Vec::new();
    let mut sample_errors = Vec::new();
    let mut truncated = false;

    for run in runs {
        let mut scan = RunLogScan::default();
        let mut scanned_bytes = 0usize;
        if let Some(hashes) = archive_hashes.get(&run.id)
            && !hashes.is_empty()
        {
            sources.insert("archive");
            for hash in hashes {
                if scanned_bytes > byte_limit {
                    scan.truncated = true;
                    break;
                }
                match read_blob(blobs_dir, hash) {
                    Ok(compressed) => {
                        let remaining = byte_limit.saturating_sub(scanned_bytes).saturating_add(1);
                        let reader = BufReader::new(
                            GzDecoder::new(compressed.as_slice()).take(remaining as u64),
                        );
                        scan_reader_lines(
                            reader,
                            run.id,
                            run.phase_offset,
                            &mut scan,
                            &mut scanned_bytes,
                            byte_limit,
                        );
                    }
                    Err(_) => {
                        scan.truncated = true;
                        break;
                    }
                }
            }
        } else if let Some(task_id) = run.task_id
            && let path = task_log_path(task_id)
            && let Ok(file) = File::open(&path)
        {
            sources.insert("task_log");
            let reader = BufReader::new(file.take(byte_limit.saturating_add(1) as u64));
            scan_reader_lines(
                reader,
                run.id,
                run.phase_offset,
                &mut scan,
                &mut scanned_bytes,
                byte_limit,
            );
        } else {
            sources.insert("unavailable");
        }
        warn_count += scan.warn_count;
        error_count += scan.error_count;
        risk_summary_total += scan.risk_summary_total;
        risk_summaries.extend(scan.risk_summaries);
        for w in scan.sample_warnings {
            if sample_warnings.len() < MAX_SAMPLE_LOG_LINES {
                sample_warnings.push(w);
            }
        }
        for e in scan.sample_errors {
            if sample_errors.len() < MAX_SAMPLE_LOG_LINES {
                sample_errors.push(e);
            }
        }
        truncated |= scan.truncated;
    }

    let source = match (
        sources.contains("archive"),
        sources.contains("task_log"),
        sources.contains("unavailable"),
    ) {
        (true, false, false) => "archive",
        (false, true, false) => "task_log",
        (false, false, _) => "unavailable",
        (true, _, _) => "archive",
        (false, true, true) => "task_log",
    };

    LogDiagnostics {
        source: source.to_owned(),
        warn_count,
        error_count,
        risk_summary_total,
        risk_summaries,
        sample_warnings,
        sample_errors,
        truncated,
    }
}

fn compute_benchmark_returns(
    bars: &[qsuite_core::IndexDailyBar],
    unlocked_end_date: TradeDate,
) -> BTreeMap<String, BTreeMap<TradeDate, f64>> {
    let target_ids: Vec<SecurityId> = EXPOSURE_BENCHMARKS
        .iter()
        .filter_map(|s| s.parse::<SecurityId>().ok())
        .collect();
    let mut closes: BTreeMap<String, Vec<(TradeDate, f64)>> = BTreeMap::new();
    for bar in bars {
        if bar.trade_date > unlocked_end_date || !target_ids.contains(&bar.index_id) {
            continue;
        }
        if let Some(close) = dec_to_f64(bar.close).filter(|&c| c > 0.0) {
            closes
                .entry(bar.index_id.to_string())
                .or_default()
                .push((bar.trade_date, close));
        }
    }
    let mut out = BTreeMap::new();
    for code in EXPOSURE_BENCHMARKS {
        let mut ret_map = BTreeMap::new();
        if let Some(series) = closes.get_mut(code) {
            series.sort_by_key(|&(d, _)| d);
            for pair in series.windows(2) {
                let (_, prev_c) = pair[0];
                let (curr_d, curr_c) = pair[1];
                if prev_c > 0.0 {
                    ret_map.insert(curr_d, (curr_c - prev_c) / prev_c);
                }
            }
        }
        out.insert(code.to_owned(), ret_map);
    }
    out
}

fn compute_index_exposures(
    returns: &BTreeMap<TradeDate, f64>,
    bench_returns: &BTreeMap<String, BTreeMap<TradeDate, f64>>,
    fallback: Option<&BTreeMap<String, IndexExposure>>,
) -> BTreeMap<String, IndexExposure> {
    let mut out = BTreeMap::new();
    for code in EXPOSURE_BENCHMARKS {
        let mut ols = WelfordOls::default();
        if let Some(brets) = bench_returns.get(code) {
            for (&d, &y) in returns {
                if let Some(&x) = brets.get(&d) {
                    ols.add(x, y);
                }
            }
        }
        let exp = ols.finish();
        if exp.pairs >= 2 {
            out.insert(code.to_owned(), exp);
        } else if let Some(fb) = fallback.and_then(|m| m.get(code)) {
            out.insert(code.to_owned(), fb.clone());
        } else {
            out.insert(code.to_owned(), exp);
        }
    }
    out
}

fn compute_pairwise_corr(
    a: &BTreeMap<TradeDate, f64>,
    b: &BTreeMap<TradeDate, f64>,
) -> (Option<f64>, usize) {
    let mut ols = WelfordOls::default();
    for (&d, &xa) in a {
        if let Some(&yb) = b.get(&d) {
            ols.add(xa, yb);
        }
    }
    let exp = ols.finish();
    (exp.correlation, exp.pairs)
}

fn compute_excess_vs_baseline(
    target: &BTreeMap<TradeDate, f64>,
    base: &BTreeMap<TradeDate, f64>,
) -> ExcessVsBaseline {
    let mut active = Vec::new();
    let mut target_nav = 1.0_f64;
    let mut base_nav = 1.0_f64;
    let mut ols = WelfordOls::default();
    for (&d, &rt) in target {
        if let Some(&rb) = base.get(&d) {
            active.push(rt - rb);
            target_nav *= 1.0 + rt;
            base_nav *= 1.0 + rb;
            ols.add(rb, rt);
        }
    }
    let n = active.len();
    if n == 0 {
        return ExcessVsBaseline {
            overlap_days: 0,
            cum_excess_return: None,
            ann_excess_return: None,
            tracking_error: None,
            ir: None,
            corr_to_baseline: None,
        };
    }
    let t_ret = target_nav - 1.0;
    let b_ret = base_nav - 1.0;
    let cum_excess_return = (t_ret - b_ret).is_finite().then_some(t_ret - b_ret);
    let ann_excess_return = match (annualize(Some(t_ret), n), annualize(Some(b_ret), n)) {
        (Some(ta), Some(ba)) => Some(ta - ba),
        _ => None,
    };
    let tracking_error = annualized_vol(&active);
    let ir = match (mean(&active), sample_std_dev(&active)) {
        (Some(m), Some(s)) => {
            let v = m * DAYS_PER_YEAR.sqrt() / s;
            v.is_finite().then_some(v)
        }
        _ => None,
    };
    let corr_to_baseline = ols.finish().correlation;
    ExcessVsBaseline {
        overlap_days: n,
        cum_excess_return,
        ann_excess_return,
        tracking_error,
        ir,
        corr_to_baseline,
    }
}

fn summarize_values(values: impl Iterator<Item = (u8, Option<f64>)>) -> MetricSummary {
    let valid: Vec<(u8, f64)> = values
        .filter_map(|(o, v)| v.filter(|x| x.is_finite()).map(|x| (o, x)))
        .collect();
    if valid.is_empty() {
        return MetricSummary::default();
    }
    let count = valid.len();
    let sum: f64 = valid.iter().map(|(_, v)| *v).sum();
    let mean = sum / count as f64;
    let var: f64 = valid.iter().map(|(_, v)| (v - mean).powi(2)).sum::<f64>() / count as f64;
    let stddev = var.sqrt();
    let (min_offset, min) = valid
        .iter()
        .copied()
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap();
    let (max_offset, max) = valid
        .iter()
        .copied()
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap();
    MetricSummary {
        count,
        mean: Some(mean),
        stddev: Some(stddev),
        min: Some(min),
        max: Some(max),
        spread: Some(max - min),
        min_offset: Some(min_offset),
        max_offset: Some(max_offset),
    }
}

fn opt_delta(base: Option<f64>, val: Option<f64>) -> Option<f64> {
    let diff = val? - base?;
    diff.is_finite().then_some(diff)
}

fn compute_composite_metrics(series: &TargetSeries) -> CompositeGroupMetrics {
    let n = series.points.len();
    let rets: Vec<f64> = series
        .points
        .iter()
        .filter_map(|p| p.daily_return)
        .collect();
    let utils: Vec<f64> = series.points.iter().filter_map(|p| p.util).collect();
    let last_nav = series.points.last().map_or(1.0, |p| p.nav);
    let total_ret = (n > 0 && last_nav.is_finite()).then_some(last_nav - 1.0);
    let cagr = annualize(total_ret, n);
    let ann_vol = annualized_vol(&rets);
    let sharpe = annualized_sharpe(&rets, series.daily_rf);
    let mut peak = 1.0_f64;
    let mut max_dd = 0.0_f64;
    for pt in &series.points {
        if pt.nav >= peak {
            peak = pt.nav;
        } else if peak > 0.0 {
            let dd = (peak - pt.nav) / peak;
            if dd > max_dd {
                max_dd = dd;
            }
        }
    }
    let calmar = match (cagr, max_dd > 0.0) {
        (Some(c), true) if (c / max_dd).is_finite() => Some(c / max_dd),
        _ => None,
    };
    CompositeGroupMetrics {
        overlap_days: n,
        cagr,
        ann_vol,
        sharpe,
        max_dd,
        calmar,
        avg_util: mean(&utils),
    }
}

fn slice_utf8_chunk(text: &str, offset: u64, limit: u64) -> LogChunk {
    let bytes = text.as_bytes();
    let file_size = bytes.len() as u64;
    let mut start = (offset.min(file_size)) as usize;
    while start < bytes.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    let cap = limit.min(MAX_LOG_CHUNK_READ).min(file_size - start as u64) as usize;
    let mut end = start + cap;
    while end > start && !text.is_char_boundary(end) {
        end -= 1;
    }
    LogChunk {
        content: text[start..end].to_owned(),
        offset: start as u64,
        next_offset: end as u64,
        file_size,
        eof: end == bytes.len(),
    }
}

impl JobManager {
    fn load_benchmark_returns_for_study(
        &self,
        study: &qsuite_factor_service::StudyRecord,
    ) -> BTreeMap<String, BTreeMap<TradeDate, f64>> {
        if study.market != "cn_a" {
            return BTreeMap::new();
        }
        let Ok(calendar) = self.inner.market_data.read_trading_calendar() else {
            return BTreeMap::new();
        };
        let Ok((_, unlocked_end_date)) = resolve_unlocked_end(study, calendar.last()) else {
            return BTreeMap::new();
        };
        let Ok(bars) = self.inner.market_data.read_index_daily_bar() else {
            return BTreeMap::new();
        };
        compute_benchmark_returns(&bars, unlocked_end_date)
    }

    pub(super) fn read_archived_run_logs_chunk(
        &self,
        study_id: i64,
        max_seg: i32,
        run_id: i64,
        offset: u64,
        limit: u64,
    ) -> Result<Option<LogChunk>> {
        let hashes_map = self
            .backtest_store()
            .archive_log_hashes_by_run_ids_in_study(study_id, max_seg, &[run_id])?;
        let Some(hashes) = hashes_map.get(&run_id) else {
            return Ok(None);
        };
        if hashes.is_empty() {
            return Ok(None);
        }
        let blobs_dir = self.layout().blobs_dir();
        let mut combined = String::new();
        for hash in hashes {
            let compressed = read_blob(&blobs_dir, hash)?;
            let mut dec = GzDecoder::new(compressed.as_slice());
            dec.read_to_string(&mut combined)?;
        }
        Ok(Some(slice_utf8_chunk(&combined, offset, limit)))
    }

    pub fn build_backtest_report(
        &self,
        study_target: &str,
        exp_target: &str,
        opts: BacktestReportOptions,
    ) -> Result<BacktestReport> {
        if !(1..=MAX_TOP_DD).contains(&opts.top_dd) {
            return Err(JobsError::Invalid(format!(
                "top_dd must be between 1 and {MAX_TOP_DD}"
            )));
        }
        let study = self.factor_service().resolve_study(Some(study_target))?;
        if !opts.cne5 && opts.benchmark.is_some() {
            return Err(JobsError::Invalid("benchmark requires cne5=true".into()));
        }
        if opts.cne5
            && (study.market != "cn_a" || matches!(study.universe.as_str(), "all-etf" | "all_etf"))
        {
            return Err(JobsError::Invalid("CNE5 归因仅支持 A 股股票课题".into()));
        }
        let store = self.backtest_store();
        let target =
            store.resolve_target_in_study(study.id, study.current_segment_seq, exp_target)?;
        let member_ids: Vec<i64> = match &target {
            ResolvedBacktestTarget::Single { run, .. } => vec![run.id],
            ResolvedBacktestTarget::Group { phases, .. } => phases.iter().map(|p| p.id).collect(),
        };
        if opts.cne5 && member_ids.len() > MAX_COMPARE_MEMBER_RUNS {
            return Err(JobsError::Invalid(format!(
                "CNE5 归因最多支持 {MAX_COMPARE_MEMBER_RUNS} 条回测"
            )));
        }
        let curves = store.list_equity_curves_by_run_ids_in_study(
            study.id,
            study.current_segment_seq,
            &member_ids,
        )?;
        let cne5 = if opts.cne5 {
            Some(self.portfolio_cne5(&study, &target, &curves, &opts)?)
        } else {
            None
        };
        let archive_hashes = store.archive_log_hashes_by_run_ids_in_study(
            study.id,
            study.current_segment_seq,
            &member_ids,
        )?;
        let bench_returns = self.load_benchmark_returns_for_study(&study);

        let (
            notices,
            composite,
            index_exposures,
            yearly,
            monthly,
            top_drawdowns,
            reject_stats,
            log_diagnostics,
        ) = match &target {
            ResolvedBacktestTarget::Single { run, .. } => {
                let curve = curves.get(&run.id).map(Vec::as_slice).unwrap_or(&[]);
                let series = build_single_series(run, curve);
                let init_bench = recover_initial_benchmark_close(series.points.first());
                let yearly = project_yearly_from_metrics(run);
                let monthly = opts.monthly.then(|| {
                    period_attributions(&series.points, 1.0, init_bench, series.daily_rf, true)
                });
                let top_drawdowns = compute_top_drawdowns(&series.points, 1.0, opts.top_dd);
                let index_exposures = compute_index_exposures(
                    &series.returns,
                    &bench_returns,
                    run.holdings_attribution
                        .as_ref()
                        .map(|h| &h.index_exposures),
                );
                let notices = run.metrics.notices.clone();
                let runs_slice = [run.as_ref()];
                let reject_stats = build_reject_report(&runs_slice);
                let log_diagnostics = scan_logs_for_runs(
                    &runs_slice,
                    &self.layout().blobs_dir(),
                    &archive_hashes,
                    |tid| self.backtest_task_log_path(tid),
                    MAX_LOG_SCAN_BYTES_PER_RUN,
                );
                (
                    notices,
                    None,
                    index_exposures,
                    yearly,
                    monthly,
                    top_drawdowns,
                    reject_stats,
                    log_diagnostics,
                )
            }
            ResolvedBacktestTarget::Group { phases, .. } => {
                let series = build_group_series(phases, &curves);
                let init_bench = recover_initial_benchmark_close(series.points.first());
                let composite = Some(compute_composite_metrics(&series));
                let yearly =
                    period_attributions(&series.points, 1.0, init_bench, series.daily_rf, false);
                let monthly = opts.monthly.then(|| {
                    period_attributions(&series.points, 1.0, init_bench, series.daily_rf, true)
                });
                let top_drawdowns = compute_top_drawdowns(&series.points, 1.0, opts.top_dd);
                let index_exposures = compute_index_exposures(
                    &series.returns,
                    &bench_returns,
                    phases
                        .first()
                        .and_then(|p| p.holdings_attribution.as_ref())
                        .map(|h| &h.index_exposures),
                );
                let mut seen_notices = BTreeSet::new();
                let mut notices = Vec::new();
                for p in phases {
                    for n in &p.metrics.notices {
                        if seen_notices.insert(n.clone()) {
                            notices.push(n.clone());
                        }
                    }
                }
                let run_refs: Vec<&BacktestRunSummary> = phases.iter().collect();
                let reject_stats = build_reject_report(&run_refs);
                let log_diagnostics = scan_logs_for_runs(
                    &run_refs,
                    &self.layout().blobs_dir(),
                    &archive_hashes,
                    |tid| self.backtest_task_log_path(tid),
                    MAX_LOG_SCAN_BYTES_PER_RUN,
                );
                (
                    notices,
                    composite,
                    index_exposures,
                    yearly,
                    monthly,
                    top_drawdowns,
                    reject_stats,
                    log_diagnostics,
                )
            }
        };

        Ok(BacktestReport {
            cne5,
            target,
            notices,
            composite,
            index_exposures,
            yearly,
            monthly,
            top_drawdowns,
            reject_stats,
            log_diagnostics,
        })
    }

    pub fn compare_backtest_targets(
        &self,
        study_target: &str,
        req: CompareTargetsRequest,
    ) -> Result<Value> {
        if !(MIN_COMPARE_TARGETS..=MAX_COMPARE_TARGETS).contains(&req.targets.len()) {
            return Err(JobsError::Invalid(format!(
                "compare-targets requires {MIN_COMPARE_TARGETS} to {MAX_COMPARE_TARGETS} targets"
            )));
        }
        let baseline_target = req
            .baseline
            .clone()
            .unwrap_or_else(|| req.targets[0].clone());
        let study = self.factor_service().resolve_study(Some(study_target))?;
        let store = self.backtest_store();

        struct ResolvedEntry {
            summary: BacktestExperimentRow,
            members: Vec<BacktestRunSummary>,
        }
        let mut resolved = Vec::with_capacity(req.targets.len());
        let mut seen = HashSet::new();
        let mut all_member_ids = Vec::new();
        let mut unique_member_ids = HashSet::new();

        for t in &req.targets {
            let item = store.resolve_target_in_study(study.id, study.current_segment_seq, t)?;
            let (summary, members) = match item {
                ResolvedBacktestTarget::Single { run, summary } => (summary, vec![*run]),
                ResolvedBacktestTarget::Group {
                    summary, phases, ..
                } => (summary, phases),
            };
            let canonical_key = format!("{}:{}", summary.kind, summary.id);
            if !seen.insert(canonical_key) {
                return Err(JobsError::Invalid(format!(
                    "duplicate target in compare-targets: '{t}'"
                )));
            }
            for m in &members {
                if unique_member_ids.insert(m.id) {
                    all_member_ids.push(m.id);
                }
            }
            resolved.push(ResolvedEntry { summary, members });
        }
        if unique_member_ids.len() > MAX_COMPARE_MEMBER_RUNS {
            return Err(JobsError::Invalid(format!(
                "compare-targets exceeds {MAX_COMPARE_MEMBER_RUNS} member runs ({})",
                unique_member_ids.len()
            )));
        }

        let base_item =
            store.resolve_target_in_study(study.id, study.current_segment_seq, &baseline_target)?;
        let (base_summary, base_members) = match base_item {
            ResolvedBacktestTarget::Single { run, summary } => (summary, vec![*run]),
            ResolvedBacktestTarget::Group {
                summary, phases, ..
            } => (summary, phases),
        };
        let base_key = format!("{}:{}", base_summary.kind, base_summary.id);
        for m in &base_members {
            if unique_member_ids.insert(m.id) {
                all_member_ids.push(m.id);
            }
        }
        if unique_member_ids.len() > MAX_COMPARE_MEMBER_RUNS {
            return Err(JobsError::Invalid(format!(
                "compare-targets exceeds {MAX_COMPARE_MEMBER_RUNS} member runs ({})",
                unique_member_ids.len()
            )));
        }

        let curves = store.list_equity_curves_by_run_ids_in_study(
            study.id,
            study.current_segment_seq,
            &all_member_ids,
        )?;
        let bench_returns = self.load_benchmark_returns_for_study(&study);

        let build_series = |members: &[BacktestRunSummary]| -> TargetSeries {
            if members.len() == 1 {
                let run = &members[0];
                build_single_series(run, curves.get(&run.id).map(Vec::as_slice).unwrap_or(&[]))
            } else {
                build_group_series(members, &curves)
            }
        };
        let base_series = build_series(&base_members);

        let mut warnings = Vec::<String>::new();
        struct RowItem {
            json: Value,
            returns: BTreeMap<TradeDate, f64>,
            id: String,
            name: String,
        }
        let mut items = Vec::with_capacity(resolved.len());
        for entry in resolved {
            let s = &entry.summary;
            let is_base = format!("{}:{}", s.kind, s.id) == base_key;
            let mut row_warnings = Vec::<String>::new();
            if !is_base {
                if s.segment_seq != base_summary.segment_seq {
                    row_warnings.push(format!(
                        "segment_seq differs (baseline={:?}, target={:?})",
                        base_summary.segment_seq, s.segment_seq
                    ));
                }
                if s.start_date != base_summary.start_date || s.end_date != base_summary.end_date {
                    row_warnings.push(format!(
                        "date range differs (baseline={}..{}, target={}..{})",
                        base_summary.start_date, base_summary.end_date, s.start_date, s.end_date
                    ));
                }
                for field in [
                    "slippage_bps",
                    "slippage_ticks",
                    "etf_slippage_bps",
                    "etf_slippage_ticks",
                    "money_market_etf_slippage_bps",
                    "money_market_etf_slippage_ticks",
                    "risk_free_rate",
                ] {
                    if s.config.get(field) != base_summary.config.get(field) {
                        row_warnings.push(format!(
                            "{field} differs (baseline={}, target={})",
                            base_summary.config.get(field).unwrap_or(&Value::Null),
                            s.config.get(field).unwrap_or(&Value::Null)
                        ));
                    }
                }
                for w in &row_warnings {
                    warnings.push(format!("{}: {w}", s.name.as_deref().unwrap_or(&s.id)));
                }
            }
            let series = build_series(&entry.members);
            let utilization = summarize_values(
                entry
                    .members
                    .iter()
                    .map(|m| (m.phase_offset.unwrap_or(0), m.metrics.utilization)),
            );
            let member_refs: Vec<&BacktestRunSummary> = entry.members.iter().collect();
            let reject_report = build_reject_report(&member_refs);
            let index_exposures = compute_index_exposures(
                &series.returns,
                &bench_returns,
                entry
                    .members
                    .first()
                    .and_then(|m| m.holdings_attribution.as_ref())
                    .map(|h| &h.index_exposures),
            );
            let excess_vs_baseline = (!is_base)
                .then(|| compute_excess_vs_baseline(&series.returns, &base_series.returns));
            let delta = json!({
                "cagr": opt_delta(base_summary.cagr.mean, s.cagr.mean),
                "sharpe": opt_delta(base_summary.sharpe.mean, s.sharpe.mean),
                "max_drawdown": opt_delta(base_summary.max_drawdown.mean, s.max_drawdown.mean),
                "calmar": opt_delta(base_summary.calmar.mean, s.calmar.mean),
                "turnover": opt_delta(base_summary.turnover.mean, s.turnover.mean),
            });
            let row_json = json!({
                "id": s.id,
                "kind": s.kind,
                "name": s.name,
                "tags": s.tags,
                "phases_completed": s.phases_completed,
                "phases_expected": s.phases_expected,
                "is_baseline": is_base,
                "cagr": s.cagr,
                "sharpe": s.sharpe,
                "max_drawdown": s.max_drawdown,
                "calmar": s.calmar,
                "turnover": s.turnover,
                "capacity_wan": s.capacity_wan,
                "utilization": utilization,
                "total_rejected": reject_report.total_rejected,
                "reject_stats": reject_report.counts,
                "index_exposures": index_exposures,
                "series_days": series.overlap_days,
                "excess_vs_baseline": excess_vs_baseline,
                "delta": delta,
                "warnings": row_warnings,
            });
            items.push(RowItem {
                id: s.id.clone(),
                name: s.name.clone().unwrap_or_else(|| s.id.clone()),
                returns: series.returns,
                json: row_json,
            });
        }

        if let Some(sf) = req.sort {
            let cmp_desc = |a: Option<f64>, b: Option<f64>| match (a, b) {
                (Some(x), Some(y)) => y.total_cmp(&x),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            let cmp_asc = |a: Option<f64>, b: Option<f64>| match (a, b) {
                (Some(x), Some(y)) => x.total_cmp(&y),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            items.sort_by(|a, b| match sf {
                BacktestExperimentSort::Created => std::cmp::Ordering::Equal,
                BacktestExperimentSort::Sharpe => cmp_desc(
                    a.json["sharpe"]["mean"].as_f64(),
                    b.json["sharpe"]["mean"].as_f64(),
                ),
                BacktestExperimentSort::Calmar => cmp_desc(
                    a.json["calmar"]["mean"].as_f64(),
                    b.json["calmar"]["mean"].as_f64(),
                ),
                BacktestExperimentSort::Cagr => cmp_desc(
                    a.json["cagr"]["mean"].as_f64(),
                    b.json["cagr"]["mean"].as_f64(),
                ),
                BacktestExperimentSort::Maxdd => cmp_asc(
                    a.json["max_drawdown"]["mean"].as_f64(),
                    b.json["max_drawdown"]["mean"].as_f64(),
                ),
            });
        }

        let mut common_all: BTreeSet<TradeDate> = items[0].returns.keys().copied().collect();
        for item in &items[1..] {
            common_all.retain(|d| item.returns.contains_key(d));
        }
        let overlap_days = common_all.len();

        let n = items.len();
        let mut matrix = vec![vec![None; n]; n];
        let mut pair_overlap_days = vec![vec![0usize; n]; n];
        for i in 0..n {
            for j in i..n {
                if i == j {
                    let days = items[i].returns.len();
                    pair_overlap_days[i][i] = days;
                    matrix[i][i] = (days >= 2).then_some(1.0);
                } else {
                    let (corr, pairs) = compute_pairwise_corr(&items[i].returns, &items[j].returns);
                    matrix[i][j] = corr;
                    matrix[j][i] = corr;
                    pair_overlap_days[i][j] = pairs;
                    pair_overlap_days[j][i] = pairs;
                }
            }
        }
        let correlation_matrix = CorrelationMatrix {
            ids: items.iter().map(|it| it.id.clone()).collect(),
            names: items.iter().map(|it| it.name.clone()).collect(),
            matrix,
            pair_overlap_days,
        };
        let rows: Vec<Value> = items.into_iter().map(|it| it.json).collect();

        Ok(json!({
            "baseline_id": base_summary.id,
            "baseline_kind": base_summary.kind,
            "baseline_name": base_summary.name,
            "overlap_days": overlap_days,
            "rows": rows,
            "correlation_matrix": correlation_matrix,
            "warnings": warnings,
        }))
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};
    use qsuite_backtest_types::{BacktestMetrics, YearlyMetrics};
    use qsuite_core::Decimal as CoreDecimal;
    use qsuite_storage::blobs::put_blob;
    use std::io::Write;

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    fn eq_row(
        date: &str,
        eq: &str,
        ret: Option<f64>,
        mv: &str,
        margin: &str,
        bench_close: Option<&str>,
        bench_nav: Option<f64>,
    ) -> DailyEquityRow {
        DailyEquityRow {
            trade_date: date.parse().unwrap(),
            cash: d(eq) - d(mv),
            market_value: d(mv),
            total_equity: d(eq),
            daily_return: ret,
            benchmark_close: bench_close.map(d),
            benchmark_nav: bench_nav,
            drawdown: 0.0,
            position_count: usize::from(d(mv) > Decimal::ZERO),
            turnover_amount: Decimal::ZERO,
            unrealized_pnl: Decimal::ZERO,
            margin_used: d(margin),
            cumulative_funding: Decimal::ZERO,
        }
    }

    pub(crate) fn dummy_run(
        id: i64,
        phase_offset: Option<u8>,
        task_id: Option<i64>,
    ) -> BacktestRunSummary {
        let ym = YearlyMetrics {
            year: 2024,
            trading_days: 5,
            start_date: "2024-01-02".parse().unwrap(),
            end_date: "2024-02-02".parse().unwrap(),
            initial_cash: d("100"),
            final_equity: d("110"),
            total_return: Some(0.10),
            cagr: Some(0.50),
            benchmark_total_return: Some(0.05),
            benchmark_annualized_return: Some(0.25),
            excess_return: Some(0.05),
            annualized_excess_return: Some(0.25),
            volatility: Some(0.12),
            sharpe: Some(1.5),
            sortino: Some(2.0),
            max_drawdown: 0.05,
            max_drawdown_peak_date: None,
            max_drawdown_trough_date: None,
            max_drawdown_recovery_date: None,
            max_drawdown_days: 2,
            calmar: Some(10.0),
            information_ratio: Some(1.2),
            daily_win_rate: Some(0.6),
            total_fills: 3,
            closed_trades: 1,
            trade_win_rate: Some(1.0),
            profit_loss_ratio: None,
            avg_daily_turnover: Some(0.1),
            turnover: Some(25.2),
            utilization: Some(0.8),
            min_utilization: Some(0.5),
            utilization_error: None,
            capacity_wan: Some(1000.0),
            cost_ratio: Some(0.001),
            trades_per_year: Some(100.0),
            total_commission: Decimal::ZERO,
            total_stamp_duty: Decimal::ZERO,
            total_dividend_tax: Decimal::ZERO,
            total_transfer_fee: Decimal::ZERO,
            total_slippage_cost: Decimal::ZERO,
            reject_stats: RejectStats {
                insufficient_cash: 2,
                limit_up_blocked: 1,
                total_rejected: 3,
                partial_fill_count: 1,
                ..RejectStats::default()
            },
        };
        let mut metrics: BacktestMetrics = ym.clone().with_years(vec![ym]);
        metrics.notices = vec!["511260.SH active from 2017-08-24; prior days degraded".into()];
        BacktestRunSummary {
            market: "cn_a".into(),
            bar_interval: "1d".into(),
            quote_currency: "CNY".into(),
            max_leverage: "1".into(),
            total_funding_pnl: "0".into(),
            liquidation_count: 0,
            holdings_attribution: None,
            strategy_id: Some(1),
            strategy_build_id: Some(1),
            factor_bindings: Vec::new(),
            study_id: Some(1),
            segment_seq: Some(1),
            source_run_id: None,
            phase_group_id: phase_offset.map(|_| "abcdef0123456789abcdef0123456789".into()),
            phase_offset,
            phase_count: phase_offset.map(|_| 2),
            group_name: phase_offset.map(|_| "grp".into()),
            tags: Vec::new(),
            note: None,
            archived_at: None,
            task_id,
            id,
            name: Some(format!("run_{id}")),
            strategy_name: "strat".into(),
            strategy_version: "1".into(),
            strategy_description: String::new(),
            plugin_sha256: "sha".into(),
            start_date: "2024-01-02".into(),
            end_date: "2024-02-02".into(),
            data_latest_date: "2024-02-02".into(),
            benchmark: Some("000300.SH".into()),
            initial_cash: "100".into(),
            final_equity: "110".into(),
            config: json!({
                "risk_free_rate": "0.02",
                "risk_free_daily_method": "compound_252"
            }),
            params: BTreeMap::new(),
            metrics,
            timing: None,
            created_at: "2024-02-02T00:00:00Z".into(),
        }
    }

    #[test]
    fn monthly_attribution_recovers_first_month_benchmark_and_drawdown_episodes() {
        let run = dummy_run(1, None, None);
        // Day 1: bench close=105, bench_nav=1.05 => initial bench close recovered as 100.0.
        let curve = vec![
            eq_row(
                "2024-01-02",
                "110",
                Some(0.10),
                "80",
                "0",
                Some("105"),
                Some(1.05),
            ),
            eq_row(
                "2024-01-03",
                "99",
                Some(-0.10),
                "90",
                "0",
                Some("102"),
                Some(1.02),
            ),
            eq_row(
                "2024-01-04",
                "112",
                Some(13.0 / 99.0),
                "84",
                "0",
                Some("108"),
                Some(1.08),
            ),
            eq_row(
                "2024-02-01",
                "106.4",
                Some(-0.05),
                "53.2",
                "0",
                Some("102.6"),
                Some(1.026),
            ),
            eq_row(
                "2024-02-02",
                "100.0",
                Some(-6.4 / 106.4),
                "50.0",
                "0",
                Some("97.2"),
                Some(0.972),
            ),
        ];
        let series = build_single_series(&run, &curve);
        let init_bench = recover_initial_benchmark_close(series.points.first());
        assert!((init_bench.unwrap() - 100.0).abs() < 1e-9);

        let monthly = period_attributions(&series.points, 1.0, init_bench, series.daily_rf, true);
        assert_eq!(monthly.len(), 2);
        assert_eq!(monthly[0].period, "2024-01");
        assert!((monthly[0].ret.unwrap() - 0.12).abs() < 1e-9);
        assert!((monthly[0].benchmark_ret.unwrap() - 0.08).abs() < 1e-9);
        assert!((monthly[0].excess_ret.unwrap() - 0.04).abs() < 1e-9);
        assert!((monthly[0].max_dd - 0.10).abs() < 1e-9);
        assert_eq!(monthly[1].period, "2024-02");
        assert!((monthly[1].ret.unwrap() - (100.0 - 112.0) / 112.0).abs() < 1e-9);
        assert!((monthly[1].benchmark_ret.unwrap() - (97.2 - 108.0) / 108.0).abs() < 1e-9);

        let dds = compute_top_drawdowns(&series.points, 1.0, 5);
        assert_eq!(dds.len(), 2);
        assert_eq!(dds[0].rank, 1);
        assert!((dds[0].depth - 12.0 / 112.0).abs() < 1e-9);
        assert_eq!(dds[0].peak_date, "2024-01-04");
        assert_eq!(dds[0].trough_date, "2024-02-02");
        assert!(dds[0].recovery_date.is_none());
        assert_eq!(dds[1].rank, 2);
        assert!((dds[1].depth - 0.10).abs() < 1e-9);
        assert_eq!(dds[1].recovery_date.as_deref(), Some("2024-01-04"));
        assert_eq!(dds[1].drawdown_days, 1);
        assert_eq!(dds[1].recovery_days, Some(1));
        assert_eq!(dds[1].total_days, 2);
        assert_eq!(compute_top_drawdowns(&series.points, 1.0, 1).len(), 1);
    }

    #[test]
    fn group_composite_rejects_and_excess_ir_work() {
        let p0 = dummy_run(10, Some(0), None);
        let p1 = dummy_run(11, Some(1), None);
        let mut curves = BTreeMap::new();
        curves.insert(
            10,
            vec![
                eq_row(
                    "2024-01-02",
                    "102",
                    Some(0.02),
                    "80",
                    "0",
                    Some("100"),
                    Some(1.0),
                ),
                eq_row(
                    "2024-01-03",
                    "104.04",
                    Some(0.02),
                    "80",
                    "0",
                    Some("101"),
                    Some(1.01),
                ),
                eq_row(
                    "2024-01-04",
                    "105",
                    Some(0.0092),
                    "80",
                    "0",
                    Some("102"),
                    Some(1.02),
                ),
            ],
        );
        // p1 overlaps on Jan 2 and Jan 3 only.
        curves.insert(
            11,
            vec![
                eq_row("2024-01-02", "104", Some(0.04), "60", "0", None, None),
                eq_row("2024-01-03", "104", Some(0.00), "60", "0", None, None),
            ],
        );
        let grp = build_group_series(&[p0.clone(), p1.clone()], &curves);
        assert_eq!(grp.overlap_days, 2);
        // Jan 2 mean return = 0.03; Jan 3 mean return = 0.01.
        assert!((grp.points[0].daily_return.unwrap() - 0.03).abs() < 1e-12);
        assert!((grp.points[1].daily_return.unwrap() - 0.01).abs() < 1e-12);
        let comp = compute_composite_metrics(&grp);
        assert_eq!(comp.overlap_days, 2);
        assert!((grp.points[1].nav - 1.03 * 1.01).abs() < 1e-12);

        let rej = build_reject_report(&[&p0, &p1]);
        assert_eq!(rej.total_rejected, 6);
        assert_eq!(rej.partial_fill_count, 2);
        assert_eq!(rej.non_zero.len(), 2);
        assert_eq!(rej.non_zero[0].reason, "InsufficientCash");
        assert_eq!(rej.non_zero[0].count, 4);

        let mut base = BTreeMap::new();
        base.insert("2024-01-02".parse().unwrap(), 0.01);
        base.insert("2024-01-03".parse().unwrap(), 0.02);
        base.insert("2024-01-04".parse().unwrap(), 0.00);
        let mut target = BTreeMap::new();
        target.insert("2024-01-02".parse().unwrap(), 0.03);
        target.insert("2024-01-03".parse().unwrap(), 0.02);
        target.insert("2024-01-04".parse().unwrap(), 0.01);
        let excess = compute_excess_vs_baseline(&target, &base);
        assert_eq!(excess.overlap_days, 3);
        assert!(excess.cum_excess_return.unwrap() > 0.0);
        assert!(excess.tracking_error.unwrap() > 0.0);
        assert!(excess.ir.unwrap() > 0.0);
    }

    #[test]
    fn log_diagnostics_scans_cas_archive_falls_back_to_task_log_and_truncates() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = dir.path().join("blobs");
        let mut text = String::new();
        for i in 0..7 {
            text.push_str(&format!("[2024-01-02 Open WARN] warn {i}\n"));
        }
        text.push_str("[2024-01-02 Close ERROR] fatal mismatch\n");
        for i in 0..25 {
            text.push_str(&format!("[2024-01-02 Close INFO] [RISK_SUMMARY] day={i}\n"));
        }
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(text.as_bytes()).unwrap();
        let gz = enc.finish().unwrap();
        let hash = put_blob(&blobs, &gz).unwrap();

        let r1 = dummy_run(1, Some(0), Some(100));
        let mut archive_hashes = BTreeMap::new();
        archive_hashes.insert(1, vec![hash]);
        let diag = scan_logs_for_runs(
            &[&r1],
            &blobs,
            &archive_hashes,
            |tid| dir.path().join(format!("task_{tid}.log")),
            MAX_LOG_SCAN_BYTES_PER_RUN,
        );
        assert_eq!(diag.source, "archive");
        assert_eq!(diag.warn_count, 7);
        assert_eq!(diag.error_count, 1);
        assert_eq!(diag.sample_warnings.len(), 5);
        assert_eq!(diag.sample_errors.len(), 1);
        assert_eq!(diag.risk_summary_total, 25);
        assert_eq!(diag.risk_summaries.len(), 20);
        assert!(diag.risk_summaries[0].line.contains("day=5"));
        assert!(!diag.truncated);

        // Truncation guard with small byte limit
        let trunc = scan_logs_for_runs(
            &[&r1],
            &blobs,
            &archive_hashes,
            |tid| dir.path().join(format!("task_{tid}.log")),
            60,
        );
        assert!(trunc.truncated);

        // Task log fallback when run has no archive
        let r2 = dummy_run(2, None, Some(200));
        let log_path = dir.path().join("task_200.log");
        std::fs::write(
            &log_path,
            "[WARN] legacy warning\n[2024-01-02 Open INFO] ok\n",
        )
        .unwrap();
        let empty = BTreeMap::new();
        let fb = scan_logs_for_runs(&[&r2], &blobs, &empty, |_| log_path.clone(), 4096);
        assert_eq!(fb.source, "task_log");
        assert_eq!(fb.warn_count, 1);

        // Unavailable when neither archive nor task_log exists
        let r3 = dummy_run(3, None, None);
        let unavail = scan_logs_for_runs(
            &[&r3],
            &blobs,
            &empty,
            |tid| dir.path().join(format!("missing_{tid}.log")),
            4096,
        );
        assert_eq!(unavail.source, "unavailable");

        // UTF-8 safe chunk slicing
        let chunk = slice_utf8_chunk("你好world", 1, 5);
        assert_eq!(chunk.content, "好wo");
        assert!(!chunk.eof);
    }

    #[test]
    fn benchmark_returns_respect_firewall_end_date_and_fallback() {
        let s300: SecurityId = "000300.SH".parse().unwrap();
        let s852: SecurityId = "000852.SH".parse().unwrap();
        let bar = |id: SecurityId, dt: &str, close: &str| {
            let c: CoreDecimal = close.parse().unwrap();
            qsuite_core::IndexDailyBar::new(
                id,
                dt.parse().unwrap(),
                c,
                c,
                c,
                c,
                c,
                0,
                CoreDecimal::ZERO,
            )
            .unwrap()
        };
        let bars = vec![
            bar(s300, "2024-01-02", "100"),
            bar(s300, "2024-01-03", "102"),
            bar(s300, "2024-01-04", "104.04"),
            // Post-segment bar MUST be excluded by unlocked_end_date firewall.
            bar(s300, "2024-01-05", "999"),
            bar(s852, "2024-01-02", "200"),
            bar(s852, "2024-01-03", "190"),
        ];
        let brets = compute_benchmark_returns(&bars, "2024-01-04".parse().unwrap());
        assert!(!brets["000300.SH"].contains_key(&"2024-01-05".parse().unwrap()));
        assert_eq!(brets["000300.SH"].len(), 2);

        let mut strat_rets = BTreeMap::new();
        strat_rets.insert("2024-01-03".parse().unwrap(), 0.04);
        strat_rets.insert("2024-01-04".parse().unwrap(), 0.04);
        // Constant returns -> variance 0 -> test fallback for 000852.SH (only 1 overlapping day).
        let mut fb = BTreeMap::new();
        fb.insert(
            "000852.SH".to_owned(),
            IndexExposure {
                pairs: 10,
                beta: Some(0.85),
                correlation: Some(0.75),
            },
        );
        strat_rets.insert("2024-01-03".parse().unwrap(), 0.01);
        strat_rets.insert("2024-01-04".parse().unwrap(), 0.03);
        let exp = compute_index_exposures(&strat_rets, &brets, Some(&fb));
        assert_eq!(exp["000300.SH"].pairs, 2);
        assert_eq!(exp["000852.SH"].beta, Some(0.85));
    }

    #[test]
    fn parse_daily_rf_supports_simple_and_compound_methods() {
        let simple = parse_daily_rf(&json!({
            "risk_free_rate": 0.0252,
            "risk_free_daily_method": "simple_252"
        }));
        assert!((simple - 0.0001).abs() < 1e-12);
        let compound = parse_daily_rf(&json!({
            "risk_free_rate": "0.02",
            "risk_free_daily_method": "compound_252"
        }));
        assert!((compound.powi(0) * (1.0 + compound).powf(252.0) - 1.02).abs() < 1e-12);
        assert!((parse_daily_rf(&json!({})) - 0.0).abs() < 1e-12);
        assert!((parse_daily_rf(&json!({"risk_free_rate": -2.0})) - 0.0).abs() < 1e-12);
    }
}
