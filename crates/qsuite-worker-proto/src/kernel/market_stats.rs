#![allow(
    clippy::float_arithmetic,
    reason = "cross-sectional statistical aggregation for read-only market-stats export"
)]
use super::*;
use arrow_array::{Date32Array, Float64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use qsuite_core::{CorporateAction, SecurityId, SecurityType, TradeDate, TradeStatus};
use rust_decimal::prelude::ToPrimitive;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt::Write as _,
    sync::Arc,
};

const PREWARM_TRADING_DAYS: usize = 90;
const MA20_WINDOW: usize = 20;
const MA60_WINDOW: usize = 60;
const VOL20_WINDOW: usize = 20;
const TRADING_DAYS_PER_YEAR: f64 = 252.0;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MarketStatsRow {
    pub trade_date: TradeDate,
    pub active_count: u32,
    pub ew_ret: f64,
    pub median_ret: f64,
    pub limit_up_count: u32,
    pub limit_down_count: u32,
    pub total_amount: f64,
    pub ret_std: Option<f64>,
    pub pct_above_ma20: Option<f64>,
    pub pct_above_ma60: Option<f64>,
    pub median_vol_20d: Option<f64>,
}

struct StockRollingState {
    adj_closes: VecDeque<f64>,
    rets: VecDeque<f64>,
    ca_cursor: usize,
    current_adj_factor: f64,
}

impl StockRollingState {
    fn new() -> Self {
        Self {
            adj_closes: VecDeque::with_capacity(MA60_WINDOW),
            rets: VecDeque::with_capacity(VOL20_WINDOW),
            ca_cursor: 0,
            current_adj_factor: 1.0,
        }
    }

    fn advance_adj_factor(&mut self, actions: Option<&[(TradeDate, f64)]>, date: TradeDate) {
        if let Some(list) = actions {
            while self.ca_cursor < list.len() && list[self.ca_cursor].0 <= date {
                let factor = list[self.ca_cursor].1;
                if factor.is_finite() && factor > 0.0 {
                    self.current_adj_factor = factor;
                }
                self.ca_cursor += 1;
            }
        }
    }

    fn push(&mut self, adj_close: f64, ret: f64) {
        if self.adj_closes.len() == MA60_WINDOW {
            self.adj_closes.pop_front();
        }
        self.adj_closes.push_back(adj_close);
        if self.rets.len() == VOL20_WINDOW {
            self.rets.pop_front();
        }
        self.rets.push_back(ret);
    }

    fn tail_mean(&self, n: usize) -> Option<f64> {
        if self.adj_closes.len() < n {
            return None;
        }
        let skip = self.adj_closes.len() - n;
        let sum: f64 = self.adj_closes.iter().skip(skip).copied().sum();
        Some(sum / n as f64)
    }

    fn vol_20d_ann(&self) -> Option<f64> {
        if self.rets.len() < VOL20_WINDOW {
            return None;
        }
        let n = self.rets.len() as f64;
        let mean: f64 = self.rets.iter().copied().sum::<f64>() / n;
        let var: f64 = self
            .rets
            .iter()
            .map(|&r| {
                let d = r - mean;
                d * d
            })
            .sum::<f64>()
            / (n - 1.0);
        Some(var.max(0.0).sqrt() * TRADING_DAYS_PER_YEAR.sqrt())
    }
}

fn median_in_place(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        Some(values[mid])
    } else {
        Some((values[mid - 1] + values[mid]) * 0.5)
    }
}

fn sample_std(values: &[f64], mean: f64) -> Option<f64> {
    if values.len() < 2 {
        return None;
    }
    let var: f64 = values
        .iter()
        .map(|&v| {
            let d = v - mean;
            d * d
        })
        .sum::<f64>()
        / ((values.len() - 1) as f64);
    Some(var.max(0.0).sqrt())
}

fn group_actions(
    actions: &[CorporateAction],
    stocks: &HashSet<SecurityId>,
    end_date: TradeDate,
) -> HashMap<SecurityId, Vec<(TradeDate, f64)>> {
    let mut map: HashMap<SecurityId, Vec<(TradeDate, f64)>> = HashMap::new();
    for a in actions {
        if a.ex_date > end_date || !stocks.contains(&a.security_id) {
            continue;
        }
        if let Some(factor) = a.cum_adj_factor.to_f64()
            && factor.is_finite()
            && factor > 0.0
        {
            map.entry(a.security_id)
                .or_default()
                .push((a.ex_date, factor));
        }
    }
    for list in map.values_mut() {
        list.sort_by_key(|(d, _)| *d);
    }
    map
}

fn chunk_sizes_for(len: usize) -> Vec<u32> {
    if len == 0 {
        return vec![0];
    }
    let mut sizes = Vec::with_capacity(len.div_ceil(EXPORT_CHUNK_SIZE));
    let mut offset = 0;
    while offset < len {
        let take = (len - offset).min(EXPORT_CHUNK_SIZE);
        sizes.push(take as u32);
        offset += take;
    }
    sizes
}

pub(crate) fn encode_market_stats(
    rows: &[MarketStatsRow],
    format: ExportScoreFormat,
) -> Result<Vec<u8>, ProtoError> {
    let bytes = match format {
        ExportScoreFormat::Parquet => encode_parquet(rows)?,
        ExportScoreFormat::Csv => encode_csv(rows),
    };
    if bytes.len() as u64 > MAX_SCORE_EXPORT_BYTES {
        return Err(ProtoError::ResourceLimitExceeded(format!(
            "market-stats file size {} exceeds limit {} bytes; shorten date range",
            bytes.len(),
            MAX_SCORE_EXPORT_BYTES
        )));
    }
    Ok(bytes)
}

fn encode_parquet(rows: &[MarketStatsRow]) -> Result<Vec<u8>, ProtoError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("trade_date", DataType::Date32, false),
        Field::new("active_count", DataType::UInt32, false),
        Field::new("ew_ret", DataType::Float64, false),
        Field::new("median_ret", DataType::Float64, false),
        Field::new("limit_up_count", DataType::UInt32, false),
        Field::new("limit_down_count", DataType::UInt32, false),
        Field::new("total_amount", DataType::Float64, false),
        Field::new("ret_std", DataType::Float64, true),
        Field::new("pct_above_ma20", DataType::Float64, true),
        Field::new("pct_above_ma60", DataType::Float64, true),
        Field::new("median_vol_20d", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|r| r.trade_date.days_since_epoch()),
            )),
            Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|r| r.active_count),
            )),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| r.ew_ret),
            )),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| r.median_ret),
            )),
            Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|r| r.limit_up_count),
            )),
            Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|r| r.limit_down_count),
            )),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| r.total_amount),
            )),
            Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.ret_std))),
            Arc::new(Float64Array::from_iter(
                rows.iter().map(|r| r.pct_above_ma20),
            )),
            Arc::new(Float64Array::from_iter(
                rows.iter().map(|r| r.pct_above_ma60),
            )),
            Arc::new(Float64Array::from_iter(
                rows.iter().map(|r| r.median_vol_20d),
            )),
        ],
    )
    .map_err(|e| ProtoError::Parse(format!("build market-stats parquet batch: {e}")))?;

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut out = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props))
            .map_err(|e| ProtoError::Parse(format!("create market-stats parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| ProtoError::Parse(format!("write market-stats parquet batch: {e}")))?;
        writer
            .close()
            .map_err(|e| ProtoError::Parse(format!("close market-stats parquet writer: {e}")))?;
    }
    Ok(out)
}

fn push_opt_f64(out: &mut String, v: Option<f64>) {
    if let Some(x) = v {
        let _ = write!(out, "{x}");
    }
}

fn encode_csv(rows: &[MarketStatsRow]) -> Vec<u8> {
    let mut out = String::with_capacity(rows.len().saturating_mul(112).saturating_add(140));
    out.push_str(
        "trade_date,active_count,ew_ret,median_ret,limit_up_count,limit_down_count,total_amount,ret_std,pct_above_ma20,pct_above_ma60,median_vol_20d\n",
    );
    for r in rows {
        let _ = write!(
            out,
            "{},{},{},{},{},{},{},",
            r.trade_date,
            r.active_count,
            r.ew_ret,
            r.median_ret,
            r.limit_up_count,
            r.limit_down_count,
            r.total_amount,
        );
        push_opt_f64(&mut out, r.ret_std);
        out.push(',');
        push_opt_f64(&mut out, r.pct_above_ma20);
        out.push(',');
        push_opt_f64(&mut out, r.pct_above_ma60);
        out.push(',');
        push_opt_f64(&mut out, r.median_vol_20d);
        out.push('\n');
    }
    out.into_bytes()
}

pub(crate) fn compute_market_stats_from_store(
    store: &qsuite_store::DataStore,
    req: &ComputeMarketStatsRequest,
    stop: &AtomicBool,
) -> Result<ComputeMarketStatsOutput, ProtoError> {
    check_stop(stop)?;
    if req.start_date > req.end_date {
        return Err(ProtoError::Invalid("start_date exceeds end_date"));
    }
    let calendar = store
        .read_trading_calendar()
        .map_err(|e| ProtoError::Storage(e.to_string()))?;
    let all_dates = calendar.dates();
    let start_idx = all_dates.partition_point(|&d| d < req.start_date);
    let end_idx = all_dates.partition_point(|&d| d <= req.end_date);
    if start_idx >= end_idx {
        return Err(ProtoError::Invalid("no trading days in requested range"));
    }
    let prewarm_idx = start_idx.saturating_sub(PREWARM_TRADING_DAYS);
    let prewarm_date = all_dates[prewarm_idx];

    let manifest = store
        .read_manifest()
        .map_err(|e| ProtoError::Storage(e.to_string()))?;
    let mut available_years: Vec<i32> = manifest
        .tables
        .daily_bar
        .iter()
        .flat_map(|t| &t.partitions)
        .map(|p| p.year)
        .filter(|&y| y >= prewarm_date.year() && y <= req.end_date.year())
        .collect();
    available_years.sort_unstable();
    available_years.dedup();
    if available_years.is_empty() {
        return Err(ProtoError::Invalid(
            "no daily_bar partitions overlap requested range",
        ));
    }

    let securities = store
        .read_security_info()
        .map_err(|e| ProtoError::Storage(e.to_string()))?;
    let stocks: HashSet<SecurityId> = securities
        .into_iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .map(|s| s.security_id)
        .collect();
    let actions = if manifest.tables.corporate_action.is_some() {
        store
            .read_corporate_action()
            .map_err(|e| ProtoError::Storage(e.to_string()))?
    } else {
        Vec::new()
    };
    let action_map = group_actions(&actions, &stocks, req.end_date);

    let mut states: HashMap<SecurityId, StockRollingState> = HashMap::with_capacity(stocks.len());
    let mut out_rows = Vec::with_capacity(end_idx - start_idx);
    let mut rets_buf = Vec::with_capacity(stocks.len());
    let mut vols_buf = Vec::with_capacity(stocks.len());

    for year in available_years {
        check_stop(stop)?;
        // Never read any partition beyond req.end_date.year() (firewall invariant).
        if year > req.end_date.year() {
            break;
        }
        let bars = store
            .read_daily_bar_year(year)
            .map_err(|e| ProtoError::Storage(e.to_string()))?;

        // Group bars within this year by trade_date in ascending chronological order.
        let mut by_day: BTreeMap<TradeDate, Vec<qsuite_core::DailyBar>> = BTreeMap::new();
        for bar in bars {
            if bar.trade_date < prewarm_date || bar.trade_date > req.end_date {
                continue;
            }
            if bar.trade_status != TradeStatus::Trading || !stocks.contains(&bar.security_id) {
                continue;
            }
            by_day.entry(bar.trade_date).or_default().push(bar);
        }

        for (date, day_bars) in by_day {
            check_stop(stop)?;
            let emit = date >= req.start_date;
            rets_buf.clear();
            vols_buf.clear();
            let mut active_count: u32 = 0;
            let mut limit_up_count: u32 = 0;
            let mut limit_down_count: u32 = 0;
            let mut ret_sum: f64 = 0.0;
            let mut total_amount: f64 = 0.0;
            let mut ma20_denom: u32 = 0;
            let mut ma20_above: u32 = 0;
            let mut ma60_denom: u32 = 0;
            let mut ma60_above: u32 = 0;

            for bar in day_bars {
                let (Some(close), Some(pre_close)) = (bar.close.to_f64(), bar.pre_close.to_f64())
                else {
                    continue;
                };
                if close <= 0.0 || pre_close <= 0.0 {
                    continue;
                }
                let ret = close / pre_close - 1.0;
                let state = states
                    .entry(bar.security_id)
                    .or_insert_with(StockRollingState::new);
                state.advance_adj_factor(action_map.get(&bar.security_id).map(Vec::as_slice), date);
                let adj_close = close * state.current_adj_factor;
                state.push(adj_close, ret);

                if emit {
                    active_count += 1;
                    rets_buf.push(ret);
                    ret_sum += ret;
                    if let Some(amt) = bar.amount.to_f64() {
                        total_amount += amt;
                    }
                    if bar.has_price_limit {
                        if bar.close >= bar.limit_up {
                            limit_up_count += 1;
                        }
                        if bar.close <= bar.limit_down {
                            limit_down_count += 1;
                        }
                    }
                    if let Some(ma20) = state.tail_mean(MA20_WINDOW) {
                        ma20_denom += 1;
                        if adj_close > ma20 {
                            ma20_above += 1;
                        }
                    }
                    if let Some(ma60) = state.tail_mean(MA60_WINDOW) {
                        ma60_denom += 1;
                        if adj_close > ma60 {
                            ma60_above += 1;
                        }
                    }
                    if let Some(vol20) = state.vol_20d_ann() {
                        vols_buf.push(vol20);
                    }
                }
            }

            if emit && active_count > 0 {
                let ew_ret = ret_sum / f64::from(active_count);
                let median_ret = median_in_place(&mut rets_buf).unwrap_or(f64::NAN);
                let ret_std = sample_std(&rets_buf, ew_ret);
                let pct_above_ma20 =
                    (ma20_denom > 0).then(|| f64::from(ma20_above) / f64::from(ma20_denom));
                let pct_above_ma60 =
                    (ma60_denom > 0).then(|| f64::from(ma60_above) / f64::from(ma60_denom));
                let median_vol_20d = median_in_place(&mut vols_buf);
                out_rows.push(MarketStatsRow {
                    trade_date: date,
                    active_count,
                    ew_ret,
                    median_ret,
                    limit_up_count,
                    limit_down_count,
                    total_amount,
                    ret_std,
                    pct_above_ma20,
                    pct_above_ma60,
                    median_vol_20d,
                });
            }
        }
    }

    let payload = encode_market_stats(&out_rows, req.format)?;
    let file_sha256 = format!("{:x}", Sha256::digest(&payload));
    let chunk_sizes = chunk_sizes_for(payload.len());
    let total_bytes = payload.len() as u64;
    let row_count = out_rows.len() as u64;
    let day_count = out_rows.len() as u32;
    Ok(ComputeMarketStatsOutput {
        format: req.format,
        row_count,
        day_count,
        total_bytes,
        file_sha256,
        chunk_sizes,
        payload,
    })
}

impl KernelSession<'_> {
    pub(super) fn compute_market_stats(
        &mut self,
        req: ComputeMarketStatsRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        check_stop(stop)?;
        let manifest_id_pinned = self
            .data
            .verify_pinned_manifest()
            .map_err(ProtoError::Eval)?;
        if manifest_id_pinned.as_str() != req.market_manifest {
            return Err(ProtoError::ManifestMismatch(format!(
                "expected market manifest {} but worker pinned {}",
                req.market_manifest,
                manifest_id_pinned.as_str()
            )));
        }
        let pinned_store = self
            .data
            .open_pinned_store(manifest_id_pinned.as_str())
            .map_err(ProtoError::Eval)?;
        let out = compute_market_stats_from_store(&pinned_store, &req, stop)?;
        Ok(ComputeResponse::MarketStatsComputed(Box::new(out)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use qsuite_core::{
        ActionKind, Board, CorporateAction, DailyBar, Decimal, RiskStatus, SecurityInfo,
        SettlementCycle, TradingCalendar,
    };
    use qsuite_store::DataStore;

    fn d(s: &str) -> TradeDate {
        s.parse().unwrap()
    }

    fn dec(v: i64, scale: u32) -> Decimal {
        Decimal::new(v, scale)
    }

    fn build_fixture_store(dir: &std::path::Path) -> (DataStore, Vec<TradeDate>) {
        let store = DataStore::new(dir);
        let mut dates = Vec::new();
        let mut cur = d("2024-01-02");
        while dates.len() < 75 {
            if cur.as_naive_date().to_string().as_str() != "2024-01-01" {
                dates.push(cur);
            }
            cur = cur.next_day().unwrap();
        }
        let mut cal_dates = vec![qsuite_core::CALENDAR_START_DATE];
        cal_dates.extend_from_slice(&dates);
        let cal = TradingCalendar::new(cal_dates).unwrap();
        store.publish_trading_calendar(&cal).unwrap();

        let s1: SecurityId = "600000.SH".parse().unwrap();
        let s2: SecurityId = "000001.SZ".parse().unwrap();
        let etf: SecurityId = "510300.SH".parse().unwrap();
        let secs = vec![
            SecurityInfo::stock(s2, Board::Main, "S2", dates[0], None).unwrap(),
            SecurityInfo::etf(etf, "ETF300", dates[0], None, SettlementCycle::TPlus1).unwrap(),
            SecurityInfo::stock(s1, Board::Main, "S1", dates[0], None).unwrap(),
        ];
        store.publish_security_info(&secs).unwrap();

        // Split on s1 at dates[50]: cum_adj_factor jumps from 1.0 to 2.0.
        let actions = vec![CorporateAction {
            security_id: s1,
            ex_date: dates[50],
            action_kind: ActionKind::Ordinary,
            cash_dividend_per_unit: dec(0, 8),
            share_multiplier: dec(200_000_000, 8),
            rights_ratio: dec(0, 8),
            rights_price: dec(0, 4),
            cum_adj_factor: dec(20_000_000_000, 10),
        }];
        store.publish_corporate_action(&actions).unwrap();

        let mut bars = Vec::new();
        let mut prev_s1 = 10.0_f64;
        let mut prev_s2 = 20.0_f64;
        for (i, &dt) in dates.iter().enumerate() {
            // s1 rises steadily (2% per day on odd, 0% on even); halved raw price after split on day 50.
            let pre_s1 = if i == 50 { prev_s1 / 2.0 } else { prev_s1 };
            let ret1 = if i == 0 {
                0.0
            } else if i % 2 == 1 {
                0.02
            } else {
                0.0
            };
            let close_s1 = (pre_s1 * (1.0 + ret1) * 100.0).round() / 100.0;
            let lim_up_s1 = (pre_s1 * 1.10 * 100.0).round() / 100.0;
            let lim_dn_s1 = (pre_s1 * 0.90 * 100.0).round() / 100.0;
            // Make s1 hit limit-up on day 65.
            let (c1, h1, l1) = if i == 65 {
                (lim_up_s1, lim_up_s1, pre_s1)
            } else {
                (close_s1, close_s1.max(pre_s1), close_s1.min(pre_s1))
            };
            bars.push(DailyBar {
                security_id: s1,
                trade_date: dt,
                pre_close: Decimal::from_f64_retain(pre_s1).unwrap().round_dp(4),
                open: Decimal::from_f64_retain(pre_s1).unwrap().round_dp(4),
                high: Decimal::from_f64_retain(h1).unwrap().round_dp(4),
                low: Decimal::from_f64_retain(l1).unwrap().round_dp(4),
                close: Decimal::from_f64_retain(c1).unwrap().round_dp(4),
                volume: 1000,
                amount: dec(1_000_000_000, 4),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: true,
                limit_up: Decimal::from_f64_retain(lim_up_s1).unwrap().round_dp(4),
                limit_down: Decimal::from_f64_retain(lim_dn_s1).unwrap().round_dp(4),
            });
            prev_s1 = c1;

            // s2 is suspended on day 40, hits limit-down on day 65, otherwise slightly down (-0.5%).
            let suspended = i == 40;
            let lim_up_s2 = (prev_s2 * 1.10 * 100.0).round() / 100.0;
            let lim_dn_s2 = (prev_s2 * 0.90 * 100.0).round() / 100.0;
            let (c2, h2, l2, vol2, amt2, st2) = if suspended {
                (
                    prev_s2,
                    prev_s2,
                    prev_s2,
                    0,
                    dec(0, 4),
                    TradeStatus::Suspended,
                )
            } else if i == 65 {
                (
                    lim_dn_s2,
                    prev_s2,
                    lim_dn_s2,
                    2000,
                    dec(2_000_000_000, 4),
                    TradeStatus::Trading,
                )
            } else {
                let c = if i == 0 {
                    prev_s2
                } else {
                    (prev_s2 * 0.995 * 100.0).round() / 100.0
                };
                (
                    c,
                    c.max(prev_s2),
                    c.min(prev_s2),
                    2000,
                    dec(2_000_000_000, 4),
                    TradeStatus::Trading,
                )
            };
            bars.push(DailyBar {
                security_id: s2,
                trade_date: dt,
                pre_close: Decimal::from_f64_retain(prev_s2).unwrap().round_dp(4),
                open: Decimal::from_f64_retain(prev_s2).unwrap().round_dp(4),
                high: Decimal::from_f64_retain(h2).unwrap().round_dp(4),
                low: Decimal::from_f64_retain(l2).unwrap().round_dp(4),
                close: Decimal::from_f64_retain(c2).unwrap().round_dp(4),
                volume: vol2,
                amount: amt2,
                trade_status: st2,
                risk_status: RiskStatus::Normal,
                has_price_limit: true,
                limit_up: Decimal::from_f64_retain(lim_up_s2).unwrap().round_dp(4),
                limit_down: Decimal::from_f64_retain(lim_dn_s2).unwrap().round_dp(4),
            });
            prev_s2 = c2;

            // ETF should always be ignored by market-stats.
            bars.push(DailyBar {
                security_id: etf,
                trade_date: dt,
                pre_close: dec(40000, 4),
                open: dec(40000, 4),
                high: dec(44000, 4),
                low: dec(40000, 4),
                close: dec(44000, 4),
                volume: 99999,
                amount: dec(99_999_990_000, 4),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: true,
                limit_up: dec(44000, 4),
                limit_down: dec(36000, 4),
            });
        }
        bars.sort_by_key(|b| (b.security_id, b.trade_date));
        store
            .publish_market_tables(&actions, &BTreeMap::from([(2024, bars)]), true)
            .unwrap();
        (store, dates)
    }

    #[test]
    fn compute_market_stats_parquet_csv_split_suspended_and_firewall() {
        let tmp = tempfile::tempdir().unwrap();
        let (store, dates) = build_fixture_store(tmp.path());
        let stop = AtomicBool::new(false);

        let req_pq = ComputeMarketStatsRequest {
            market_manifest: "m".into(),
            start_date: dates[65],
            end_date: dates[66],
            format: ExportScoreFormat::Parquet,
        };
        let out_pq = compute_market_stats_from_store(&store, &req_pq, &stop).unwrap();
        assert_eq!(out_pq.row_count, 2);
        assert_eq!(out_pq.day_count, 2);
        assert_eq!(out_pq.payload.len() as u64, out_pq.total_bytes);

        let mut pq_file = tempfile::tempfile().unwrap();
        std::io::Write::write_all(&mut pq_file, &out_pq.payload).unwrap();
        std::io::Seek::seek(&mut pq_file, std::io::SeekFrom::Start(0)).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(pq_file)
            .unwrap()
            .build()
            .unwrap();
        let batches: Vec<_> = reader.map(Result::unwrap).collect();
        let b = &batches[0];
        assert_eq!(b.num_rows(), 2);
        assert_eq!(b.num_columns(), 11);
        let active = b.column(1).as_any().downcast_ref::<UInt32Array>().unwrap();
        let ew_ret = b.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        let lim_up = b.column(4).as_any().downcast_ref::<UInt32Array>().unwrap();
        let lim_dn = b.column(5).as_any().downcast_ref::<UInt32Array>().unwrap();
        let amt = b.column(6).as_any().downcast_ref::<Float64Array>().unwrap();
        let pct_ma20 = b.column(8).as_any().downcast_ref::<Float64Array>().unwrap();
        let pct_ma60 = b.column(9).as_any().downcast_ref::<Float64Array>().unwrap();
        let med_vol = b
            .column(10)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        // Day 65: only s1 and s2 (ETF excluded), s1 limit-up (+10%), s2 limit-down (-10%).
        assert_eq!(active.value(0), 2);
        assert!((ew_ret.value(0) - 0.0).abs() < 1e-2);
        assert_eq!(lim_up.value(0), 1);
        assert_eq!(lim_dn.value(0), 1);
        assert!((amt.value(0) - 300_000.0).abs() < 1e-6);
        assert_eq!(
            (
                pct_ma20.is_null(0),
                pct_ma20.value(0),
                pct_ma60.is_null(0),
                pct_ma60.value(0),
                med_vol.is_null(0),
                med_vol.value(0)
            ),
            (false, 0.5, false, 0.5, false, med_vol.value(0))
        );
        assert!(med_vol.value(0) > 0.0);

        // CSV round-trip and cancellation check.
        let req_csv = ComputeMarketStatsRequest {
            market_manifest: "m".into(),
            start_date: dates[65],
            end_date: dates[65],
            format: ExportScoreFormat::Csv,
        };
        let out_csv = compute_market_stats_from_store(&store, &req_csv, &stop).unwrap();
        let csv_text = String::from_utf8(out_csv.payload).unwrap();
        let lines: Vec<_> = csv_text.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].ends_with("pct_above_ma20,pct_above_ma60,median_vol_20d"));
        assert!(lines[1].starts_with(&format!("{},2,", dates[65])));

        // Early day (day 0): MA20 / MA60 / Vol20 are null -> empty CSV trailing fields.
        let req_early = ComputeMarketStatsRequest {
            market_manifest: "m".into(),
            start_date: dates[0],
            end_date: dates[0],
            format: ExportScoreFormat::Csv,
        };
        let out_early = compute_market_stats_from_store(&store, &req_early, &stop).unwrap();
        let early_text = String::from_utf8(out_early.payload).unwrap();
        assert!(early_text.lines().nth(1).unwrap().ends_with(",,,"));

        // Invalid ranges and stop flag.
        assert!(
            compute_market_stats_from_store(
                &store,
                &ComputeMarketStatsRequest {
                    market_manifest: "m".into(),
                    start_date: dates[10],
                    end_date: dates[5],
                    format: ExportScoreFormat::Csv,
                },
                &stop
            )
            .is_err()
        );
        let cancelled = AtomicBool::new(true);
        assert!(matches!(
            compute_market_stats_from_store(&store, &req_csv, &cancelled),
            Err(ProtoError::Cancelled)
        ));

        // Verify parquet reader rejects empty file cleanly.
        let empty = tempfile::tempfile().unwrap();
        assert!(ParquetRecordBatchReaderBuilder::try_new(empty).is_err());

        // Day 40: s2 is suspended -> active_count = 1, odd median, ret_std = None.
        let out_susp = compute_market_stats_from_store(
            &store,
            &ComputeMarketStatsRequest {
                market_manifest: "m".into(),
                start_date: dates[40],
                end_date: dates[40],
                format: ExportScoreFormat::Csv,
            },
            &stop,
        )
        .unwrap();
        let susp_text = String::from_utf8(out_susp.payload).unwrap();
        let susp_fields: Vec<&str> = susp_text.lines().nth(1).unwrap().split(',').collect();
        assert_eq!(susp_fields[1], "1");
        assert_eq!(susp_fields[7], "");

        // Weekend / non-trading day and non-overlapping partition errors.
        let no_td = d("2020-01-01");
        assert!(
            compute_market_stats_from_store(
                &store,
                &ComputeMarketStatsRequest {
                    market_manifest: "m".into(),
                    start_date: no_td,
                    end_date: no_td,
                    format: ExportScoreFormat::Parquet,
                },
                &stop
            )
            .is_err()
        );
        assert!(
            compute_market_stats_from_store(
                &store,
                &ComputeMarketStatsRequest {
                    market_manifest: "m".into(),
                    start_date: qsuite_core::CALENDAR_START_DATE,
                    end_date: qsuite_core::CALENDAR_START_DATE,
                    format: ExportScoreFormat::Parquet,
                },
                &stop
            )
            .is_err()
        );

        // Chunking edge cases.
        assert_eq!(chunk_sizes_for(0), vec![0]);
        assert_eq!(
            chunk_sizes_for(EXPORT_CHUNK_SIZE + 5),
            vec![EXPORT_CHUNK_SIZE as u32, 5]
        );
    }
}
