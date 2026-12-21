use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use qsuite_core::{
    BarInterval, BarTime, CryptoExchange, CryptoFundingRate, CryptoInstrument, CryptoInstrumentId,
    CryptoKline, CryptoMarkIndexKline, CryptoOiMetrics, CryptoProductKind, CryptoTradeStatus,
    Decimal, MINUTE_MS,
};
use qsuite_store::{CryptoDataStore, CryptoManifest, CryptoSnapshotInput};
use serde::Deserialize;

use crate::audit::{AuditEvent, AuditLog};
use crate::crypto::binance::{
    RawFundingRow, RawKlineRow, RawMetricsRow, extract_single_csv_from_zip, parse_funding_csv,
    parse_funding_rest_json, parse_kline_csv, parse_kline_rest_json, parse_metrics_csv,
};
use crate::error::IngestError;
use crate::raw_cache::RawCache;

/// Default maximum unexplained gap allowed before halting build (24 hours = 1440 minutes).
const MAX_UNEXPLAINED_GAP_MINUTES: i64 = 1440;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CryptoBuildReport {
    pub cutoff_time_utc: String,
    pub instruments: usize,
    pub funding_rates: usize,
    pub halted_gaps: usize,
    pub kline_counts: BTreeMap<String, usize>,
    pub oi_counts: BTreeMap<String, usize>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MaintenancePatchFile {
    allow_gap: Vec<AllowedGap>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AllowedGap {
    instrument_id: String,
    start_utc: String,
    end_utc: String,
    reason: String,
}

fn load_allowed_gaps(
    patch_dir: Option<&Path>,
) -> Result<Vec<(CryptoInstrumentId, i64, i64, String)>, IngestError> {
    let Some(dir) = patch_dir else {
        return Ok(Vec::new());
    };
    let path = dir.join("maintenance.toml");
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let text = fs::read_to_string(&path)?;
    let parsed: MaintenancePatchFile = toml::from_str(&text)
        .map_err(|e| IngestError::Config(format!("invalid maintenance.toml: {e}")))?;
    let mut out = Vec::with_capacity(parsed.allow_gap.len());
    for item in parsed.allow_gap {
        if item.reason.trim().is_empty() {
            return Err(IngestError::Config(
                "maintenance.toml allow_gap entry requires non-empty reason".into(),
            ));
        }
        let id = CryptoInstrumentId::parse(&item.instrument_id)?;
        let start = BarTime::parse_utc_iso(&item.start_utc)?.as_millis();
        let end = BarTime::parse_utc_iso(&item.end_utc)?.as_millis();
        if end <= start {
            return Err(IngestError::Config(format!(
                "invalid allow_gap window {start}..{end} for {id}"
            )));
        }
        out.push((id, start, end, item.reason));
    }
    Ok(out)
}

fn collect_files(
    dir: &Path,
    ext: &str,
    out: &mut Vec<std::path::PathBuf>,
) -> Result<(), IngestError> {
    if !dir.is_dir() {
        return Ok(());
    }
    let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, ext, out)?;
        } else if path.extension().and_then(|s| s.to_str()) == Some(ext) {
            if ext == "json"
                && path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|n| n.ends_with(".meta.json"))
            {
                continue;
            }
            out.push(path);
        }
    }
    Ok(())
}

fn load_kline_rows(
    cache: &RawCache,
    rel_base: &str,
    cutoff_time_ms: i64,
    audit: &mut AuditLog,
    entity: &str,
) -> Result<BTreeMap<i64, RawKlineRow>, IngestError> {
    let mut map: BTreeMap<i64, RawKlineRow> = BTreeMap::new();
    let base_dir = cache.root().join(rel_base);

    // 1. Load REST JSON first so authoritative Vision ZIP archives override on overlap.
    let mut rest_files = Vec::new();
    collect_files(&base_dir.join("rest"), "json", &mut rest_files)?;
    for path in rest_files {
        let rel = path
            .strip_prefix(cache.root())
            .map_err(|_| IngestError::Config("raw path outside cache root".into()))?
            .to_string_lossy()
            .replace('\\', "/");
        let (bytes, _) = cache.read_verified(&rel)?;
        for row in parse_kline_rest_json(&bytes)? {
            if row.open_time_ms + MINUTE_MS <= cutoff_time_ms {
                map.entry(row.open_time_ms).or_insert(row);
            }
        }
    }

    // 2. Load Vision monthly + daily ZIPs (overwrite REST on overlap and log discrepancies).
    for sub in ["monthly", "daily"] {
        let mut zip_files = Vec::new();
        collect_files(&base_dir.join(sub), "zip", &mut zip_files)?;
        for path in zip_files {
            let rel = path
                .strip_prefix(cache.root())
                .map_err(|_| IngestError::Config("raw path outside cache root".into()))?
                .to_string_lossy()
                .replace('\\', "/");
            let (bytes, _) = cache.read_verified(&rel)?;
            let csv = extract_single_csv_from_zip(&bytes)?;
            for row in parse_kline_csv(&csv)? {
                if row.open_time_ms + MINUTE_MS > cutoff_time_ms {
                    continue;
                }
                if let Some(prev) = map.insert(row.open_time_ms, row.clone())
                    && (prev.close != row.close || prev.volume != row.volume)
                {
                    let _ = audit.record(AuditEvent::DiscrepancyResolved {
                        entity: entity.to_owned(),
                        key: row.open_time_ms.to_string(),
                        chosen: format!("vision:{}:{}", row.close, row.volume),
                        majority_sources: vec!["binance_vision".into()],
                        dissenting_source: "binance_rest".into(),
                        dissenting_value: format!("{}:{}", prev.close, prev.volume),
                    });
                }
            }
        }
    }
    Ok(map)
}

fn load_funding_rows(
    cache: &RawCache,
    rel_base: &str,
    cutoff_time_ms: i64,
) -> Result<BTreeMap<i64, RawFundingRow>, IngestError> {
    let mut map: BTreeMap<i64, RawFundingRow> = BTreeMap::new();
    let base_dir = cache.root().join(rel_base);

    let mut rest_files = Vec::new();
    collect_files(&base_dir.join("rest"), "json", &mut rest_files)?;
    for path in rest_files {
        let rel = path
            .strip_prefix(cache.root())
            .map_err(|_| IngestError::Config("raw path outside cache root".into()))?
            .to_string_lossy()
            .replace('\\', "/");
        let (bytes, _) = cache.read_verified(&rel)?;
        for row in parse_funding_rest_json(&bytes)? {
            if row.funding_time_ms <= cutoff_time_ms {
                map.entry(row.funding_time_ms).or_insert(row);
            }
        }
    }

    let mut zip_files = Vec::new();
    collect_files(&base_dir.join("monthly"), "zip", &mut zip_files)?;
    for path in zip_files {
        let rel = path
            .strip_prefix(cache.root())
            .map_err(|_| IngestError::Config("raw path outside cache root".into()))?
            .to_string_lossy()
            .replace('\\', "/");
        let (bytes, _) = cache.read_verified(&rel)?;
        let csv = extract_single_csv_from_zip(&bytes)?;
        for row in parse_funding_csv(&csv)? {
            if row.funding_time_ms <= cutoff_time_ms {
                map.entry(row.funding_time_ms)
                    .and_modify(|existing| {
                        existing.funding_rate = row.funding_rate;
                    })
                    .or_insert(row);
            }
        }
    }
    Ok(map)
}

fn load_metrics_rows(
    cache: &RawCache,
    rel_base: &str,
    cutoff_time_ms: i64,
) -> Result<BTreeMap<i64, RawMetricsRow>, IngestError> {
    let mut map: BTreeMap<i64, RawMetricsRow> = BTreeMap::new();
    let base_dir = cache.root().join(rel_base);
    let mut zip_files = Vec::new();
    collect_files(&base_dir.join("daily"), "zip", &mut zip_files)?;
    for path in zip_files {
        let rel = path
            .strip_prefix(cache.root())
            .map_err(|_| IngestError::Config("raw path outside cache root".into()))?
            .to_string_lossy()
            .replace('\\', "/");
        let (bytes, _) = cache.read_verified(&rel)?;
        let csv = extract_single_csv_from_zip(&bytes)?;
        for row in parse_metrics_csv(&csv)? {
            if row.sample_time_ms <= cutoff_time_ms {
                map.insert(row.sample_time_ms, row);
            }
        }
    }
    Ok(map)
}

fn is_gap_allowed(
    allow: &[(CryptoInstrumentId, i64, i64, String)],
    inst: CryptoInstrumentId,
    gap_start: i64,
    gap_end_exclusive: i64,
) -> bool {
    allow
        .iter()
        .any(|(id, s, e, _)| *id == inst && *s <= gap_start && gap_end_exclusive <= *e)
}

fn build_dense_1m_klines(
    inst: &CryptoInstrument,
    raw: &BTreeMap<i64, RawKlineRow>,
    cutoff_time_ms: i64,
    allowed_gaps: &[(CryptoInstrumentId, i64, i64, String)],
    audit: &mut AuditLog,
) -> Result<(Vec<CryptoKline>, usize), IngestError> {
    let Some((&first_ms, first_row)) = raw.iter().next() else {
        return Err(IngestError::Config(format!(
            "no cached 1m klines found for {}",
            inst.instrument_id
        )));
    };
    let total_minutes = (cutoff_time_ms - first_ms) / MINUTE_MS;
    if total_minutes <= 0 {
        return Err(IngestError::Config(format!(
            "cutoff_time_ms {cutoff_time_ms} is not after first bar {first_ms} for {}",
            inst.instrument_id
        )));
    }
    let mut out = Vec::with_capacity(total_minutes as usize);
    let mut prev_close = first_row.open;
    let mut gap_start: Option<i64> = None;
    let mut gap_count = 0_usize;

    let mut ts = first_ms;
    while ts < cutoff_time_ms {
        if let Some(row) = raw.get(&ts) {
            if let Some(gs) = gap_start.take() {
                let minutes = (ts - gs) / MINUTE_MS;
                gap_count += 1;
                if minutes > MAX_UNEXPLAINED_GAP_MINUTES
                    && !is_gap_allowed(allowed_gaps, inst.instrument_id, gs, ts)
                {
                    return Err(IngestError::Config(format!(
                        "unexplained {minutes}-minute gap for {} ({}..{}) exceeds {MAX_UNEXPLAINED_GAP_MINUTES}m guard",
                        inst.instrument_id,
                        BarTime::from_millis(gs).format_utc_iso(),
                        BarTime::from_millis(ts).format_utc_iso(),
                    )));
                }
                let _ = audit.record(AuditEvent::SpecialRuleApplied {
                    entity: "crypto_kline".into(),
                    key: format!(
                        "{}:{}",
                        inst.instrument_id,
                        BarTime::from_millis(gs).format_utc_iso()
                    ),
                    rule: "halted_gap_fill".into(),
                    detail: format!(
                        "filled {minutes} missing 1m bars as Halted through {}",
                        BarTime::from_millis(ts).format_utc_iso()
                    ),
                });
            }
            let bar = CryptoKline {
                instrument_id: inst.instrument_id,
                open_time_ms: row.open_time_ms,
                open: row.open,
                high: row.high,
                low: row.low,
                close: row.close,
                volume: row.volume,
                quote_amount: row.quote_amount,
                trade_count: row.trade_count,
                taker_buy_volume: row.taker_buy_volume,
                taker_buy_quote_amount: row.taker_buy_quote_amount,
                trade_status: CryptoTradeStatus::Trading,
            };
            bar.validate(BarInterval::M1, inst.tick_size)?;
            prev_close = bar.close;
            out.push(bar);
        } else {
            if gap_start.is_none() {
                gap_start = Some(ts);
            }
            out.push(CryptoKline {
                instrument_id: inst.instrument_id,
                open_time_ms: ts,
                open: prev_close,
                high: prev_close,
                low: prev_close,
                close: prev_close,
                volume: Decimal::ZERO,
                quote_amount: Decimal::ZERO,
                trade_count: 0,
                taker_buy_volume: Decimal::ZERO,
                taker_buy_quote_amount: Decimal::ZERO,
                trade_status: CryptoTradeStatus::Halted,
            });
        }
        ts += MINUTE_MS;
    }
    if let Some(gs) = gap_start {
        let minutes = (cutoff_time_ms - gs) / MINUTE_MS;
        gap_count += 1;
        if minutes > MAX_UNEXPLAINED_GAP_MINUTES
            && !is_gap_allowed(allowed_gaps, inst.instrument_id, gs, cutoff_time_ms)
        {
            return Err(IngestError::Config(format!(
                "unexplained trailing {minutes}-minute gap for {} ({}..{}) exceeds {MAX_UNEXPLAINED_GAP_MINUTES}m guard",
                inst.instrument_id,
                BarTime::from_millis(gs).format_utc_iso(),
                BarTime::from_millis(cutoff_time_ms).format_utc_iso(),
            )));
        }
        let _ = audit.record(AuditEvent::SpecialRuleApplied {
            entity: "crypto_kline".into(),
            key: format!(
                "{}:{}",
                inst.instrument_id,
                BarTime::from_millis(gs).format_utc_iso()
            ),
            rule: "halted_gap_fill".into(),
            detail: format!("filled trailing {minutes} missing 1m bars as Halted"),
        });
    }
    Ok((out, gap_count))
}

fn rollup_klines(
    inst_id: CryptoInstrumentId,
    m1: &[CryptoKline],
    interval: BarInterval,
    cutoff_time_ms: i64,
) -> Vec<CryptoKline> {
    if m1.is_empty() {
        return Vec::new();
    }
    let step = interval.millis();
    let expected = (step / MINUTE_MS) as usize;
    let first_aligned = interval.align_ceil(m1[0].open_time_ms).expect("aligned");
    let mut out = Vec::new();
    let mut bucket_start = first_aligned;
    let mut idx = m1.partition_point(|b| b.open_time_ms < bucket_start);
    let mut prev_close = if idx > 0 {
        m1[idx - 1].close
    } else {
        m1[0].open
    };
    while bucket_start + step <= cutoff_time_ms && idx + expected <= m1.len() {
        let slice = &m1[idx..idx + expected];
        let mut vol = Decimal::ZERO;
        let mut amt = Decimal::ZERO;
        let mut cnt = 0_i64;
        let mut tbv = Decimal::ZERO;
        let mut tbq = Decimal::ZERO;
        let mut open = None;
        let mut close = None;
        let mut high = None;
        let mut low = None;

        for sub in slice {
            vol += sub.volume;
            amt += sub.quote_amount;
            cnt += sub.trade_count;
            tbv += sub.taker_buy_volume;
            tbq += sub.taker_buy_quote_amount;
            if sub.trade_status == CryptoTradeStatus::Trading {
                if open.is_none() {
                    open = Some(sub.open);
                }
                close = Some(sub.close);
                high = Some(high.map_or(sub.high, |h: Decimal| h.max(sub.high)));
                low = Some(low.map_or(sub.low, |l: Decimal| l.min(sub.low)));
            }
        }
        let bar = match (open, high, low, close) {
            (Some(o), Some(h), Some(l), Some(c)) => CryptoKline {
                instrument_id: inst_id,
                open_time_ms: bucket_start,
                open: o,
                high: h,
                low: l,
                close: c,
                volume: vol,
                quote_amount: amt,
                trade_count: cnt,
                taker_buy_volume: tbv,
                taker_buy_quote_amount: tbq,
                trade_status: CryptoTradeStatus::Trading,
            },
            _ => CryptoKline {
                instrument_id: inst_id,
                open_time_ms: bucket_start,
                open: prev_close,
                high: prev_close,
                low: prev_close,
                close: prev_close,
                volume: Decimal::ZERO,
                quote_amount: Decimal::ZERO,
                trade_count: 0,
                taker_buy_volume: Decimal::ZERO,
                taker_buy_quote_amount: Decimal::ZERO,
                trade_status: CryptoTradeStatus::Halted,
            },
        };
        prev_close = bar.close;
        out.push(bar);
        idx += expected;
        bucket_start += step;
    }
    out
}

fn build_dense_1m_mark_index(
    perp_id: CryptoInstrumentId,
    perp_m1: &[CryptoKline],
    mark_raw: &BTreeMap<i64, RawKlineRow>,
    index_raw: &BTreeMap<i64, RawKlineRow>,
    audit: &mut AuditLog,
) -> Vec<CryptoMarkIndexKline> {
    let mut out = Vec::with_capacity(perp_m1.len());
    let mut prev_mark = perp_m1.first().map(|b| (b.open, b.high, b.low, b.close));
    let mut prev_index: Option<(Decimal, Decimal, Decimal, Decimal)> = None;
    let mut fallback_count = 0_usize;

    for bar in perp_m1 {
        let (mo, mh, ml, mc) = if let Some(m) = mark_raw.get(&bar.open_time_ms) {
            prev_mark = Some((m.close, m.close, m.close, m.close));
            (m.open, m.high, m.low, m.close)
        } else if bar.trade_status == CryptoTradeStatus::Halted
            && let Some((_, _, _, pmc)) = prev_mark
        {
            (pmc, pmc, pmc, pmc)
        } else {
            fallback_count += 1;
            prev_mark = Some((bar.open, bar.high, bar.low, bar.close));
            (bar.open, bar.high, bar.low, bar.close)
        };

        let (io, ih, il, ic) = if let Some(ix) = index_raw.get(&bar.open_time_ms) {
            prev_index = Some((ix.close, ix.close, ix.close, ix.close));
            (Some(ix.open), Some(ix.high), Some(ix.low), Some(ix.close))
        } else if bar.trade_status == CryptoTradeStatus::Halted
            && let Some((_, _, _, pic)) = prev_index
        {
            (Some(pic), Some(pic), Some(pic), Some(pic))
        } else {
            (None, None, None, None)
        };

        out.push(CryptoMarkIndexKline {
            instrument_id: perp_id,
            open_time_ms: bar.open_time_ms,
            mark_open: mo,
            mark_high: mh,
            mark_low: ml,
            mark_close: mc,
            index_open: io,
            index_high: ih,
            index_low: il,
            index_close: ic,
        });
    }

    if fallback_count > 0 {
        let _ = audit.record(AuditEvent::SingleSourceFallback {
            entity: "crypto_mark_index".into(),
            key: perp_id.to_string(),
            source: "perp_kline".into(),
            value: format!("{fallback_count} bars"),
            reason:
                "used perp kline OHLC as mark price fallback where Vision mark archive was absent"
                    .into(),
        });
    }
    out
}

fn rollup_mark_index(
    perp_id: CryptoInstrumentId,
    m1: &[CryptoMarkIndexKline],
    interval: BarInterval,
    cutoff_time_ms: i64,
) -> Vec<CryptoMarkIndexKline> {
    if m1.is_empty() {
        return Vec::new();
    }
    let step = interval.millis();
    let expected = (step / MINUTE_MS) as usize;
    let first_aligned = interval.align_ceil(m1[0].open_time_ms).expect("aligned");
    let mut out = Vec::new();
    let mut bucket_start = first_aligned;
    let mut idx = m1.partition_point(|b| b.open_time_ms < bucket_start);

    while bucket_start + step <= cutoff_time_ms && idx + expected <= m1.len() {
        let slice = &m1[idx..idx + expected];
        let mark_open = slice[0].mark_open;
        let mark_close = slice[slice.len() - 1].mark_close;
        let mark_high = slice.iter().map(|b| b.mark_high).max().unwrap();
        let mark_low = slice.iter().map(|b| b.mark_low).min().unwrap();

        let (mut io, mut ih, mut il, mut ic) = (None, None, None, None);
        for b in slice {
            if let (Some(o), Some(h), Some(l), Some(c)) =
                (b.index_open, b.index_high, b.index_low, b.index_close)
            {
                if io.is_none() {
                    io = Some(o);
                }
                ic = Some(c);
                ih = Some(ih.map_or(h, |cur: Decimal| cur.max(h)));
                il = Some(il.map_or(l, |cur: Decimal| cur.min(l)));
            }
        }
        out.push(CryptoMarkIndexKline {
            instrument_id: perp_id,
            open_time_ms: bucket_start,
            mark_open,
            mark_high,
            mark_low,
            mark_close,
            index_open: io,
            index_high: ih,
            index_low: il,
            index_close: ic,
        });
        idx += expected;
        bucket_start += step;
    }
    out
}

fn rollup_oi_metrics(
    perp_id: CryptoInstrumentId,
    raw: &BTreeMap<i64, RawMetricsRow>,
    interval: BarInterval,
    cutoff_time_ms: i64,
) -> Vec<CryptoOiMetrics> {
    if raw.is_empty() {
        return Vec::new();
    }
    let step = interval.millis();
    let mut by_bucket: BTreeMap<i64, &RawMetricsRow> = BTreeMap::new();
    for (&ts, row) in raw {
        if ts > cutoff_time_ms {
            continue;
        }
        if interval == BarInterval::M5 {
            if interval.is_aligned(ts) {
                by_bucket.insert(ts, row);
            }
            continue;
        }
        // Assign snapshot strictly to the enclosing or just-closed bar bucket without lookahead:
        // a sample observed at `ts` inside `(bucket, bucket + step]` becomes visible at `bucket + step`.
        let bucket = interval.align_floor(ts.saturating_sub(1));
        if bucket + step <= cutoff_time_ms {
            by_bucket.insert(bucket, row);
        }
    }
    by_bucket
        .into_iter()
        .map(|(bucket, row)| CryptoOiMetrics {
            instrument_id: perp_id,
            sample_time_ms: bucket,
            open_interest: row.open_interest,
            open_interest_value: row.open_interest_value,
            top_trader_ls_acc_ratio: row.top_trader_ls_acc_ratio,
            top_trader_ls_pos_ratio: row.top_trader_ls_pos_ratio,
            global_ls_acc_ratio: row.global_ls_acc_ratio,
            taker_ls_vol_ratio: row.taker_ls_vol_ratio,
        })
        .collect()
}

fn insert_partitioned<T>(
    target: &mut BTreeMap<BarInterval, BTreeMap<i32, Vec<T>>>,
    interval: BarInterval,
    rows: Vec<T>,
    ts_of: impl Fn(&T) -> i64,
) -> Result<(), IngestError> {
    let map = target.entry(interval).or_default();
    for row in rows {
        let year = BarTime::from_millis(ts_of(&row)).year_utc()?;
        map.entry(year).or_default().push(row);
    }
    Ok(())
}

/// Deterministically builds and atomically publishes a crypto snapshot strictly offline from `raw/`.
pub fn build_crypto_snapshot(
    store: &CryptoDataStore,
    cache: &RawCache,
    symbols: &[String],
    cutoff_time_ms: i64,
    patch_dir: Option<&Path>,
    audit: &mut AuditLog,
) -> Result<(CryptoManifest, CryptoBuildReport), IngestError> {
    if !BarInterval::M1.is_aligned(cutoff_time_ms) {
        return Err(IngestError::Config(format!(
            "cutoff_time_ms {cutoff_time_ms} must align to 1m boundary"
        )));
    }
    let allowed_gaps = load_allowed_gaps(patch_dir)?;
    let mut seen_symbols = BTreeSet::new();
    let mut normalized_symbols = Vec::new();
    for raw_symbol in symbols {
        let symbol = raw_symbol.trim().to_ascii_uppercase();
        if symbol.is_empty() || !seen_symbols.insert(symbol.clone()) {
            continue;
        }
        normalized_symbols.push(symbol);
    }
    let mut snapshot = CryptoSnapshotInput {
        symbols: normalized_symbols.clone(),
        cutoff_time_ms,
        ..CryptoSnapshotInput::default()
    };
    let mut halted_gaps = 0_usize;

    for symbol in &normalized_symbols {
        // --- Spot ---
        let spot_id =
            CryptoInstrumentId::new(symbol, CryptoProductKind::Spot, CryptoExchange::Binance)?;
        let spot_raw = load_kline_rows(
            cache,
            &format!("binance/spot/klines_1m/{symbol}"),
            cutoff_time_ms,
            audit,
            "crypto_kline_spot",
        )?;
        let spot_list_ms = spot_raw.keys().next().copied().ok_or_else(|| {
            IngestError::Config(format!("missing spot 1m raw cache for {symbol}"))
        })?;
        let spot_inst = CryptoInstrument::binance_spot_default(symbol, spot_list_ms)?;
        let (spot_m1, spot_gaps) =
            build_dense_1m_klines(&spot_inst, &spot_raw, cutoff_time_ms, &allowed_gaps, audit)?;
        halted_gaps += spot_gaps;
        for &iv in &BarInterval::KLINE_INTERVALS {
            let rows = if iv == BarInterval::M1 {
                spot_m1.clone()
            } else {
                rollup_klines(spot_id, &spot_m1, iv, cutoff_time_ms)
            };
            insert_partitioned(&mut snapshot.klines, iv, rows, |b| b.open_time_ms)?;
        }
        snapshot.instruments.push(spot_inst);

        // --- UM Perpetual ---
        let perp_id =
            CryptoInstrumentId::new(symbol, CryptoProductKind::UsdtPerp, CryptoExchange::Binance)?;
        let perp_raw = load_kline_rows(
            cache,
            &format!("binance/um_perp/klines_1m/{symbol}"),
            cutoff_time_ms,
            audit,
            "crypto_kline_perp",
        )?;
        let perp_list_ms = perp_raw.keys().next().copied().ok_or_else(|| {
            IngestError::Config(format!("missing um_perp 1m raw cache for {symbol}"))
        })?;
        let perp_inst = CryptoInstrument::binance_usdt_perp_default(symbol, perp_list_ms)?;
        let (perp_m1, perp_gaps) =
            build_dense_1m_klines(&perp_inst, &perp_raw, cutoff_time_ms, &allowed_gaps, audit)?;
        halted_gaps += perp_gaps;
        for &iv in &BarInterval::KLINE_INTERVALS {
            let rows = if iv == BarInterval::M1 {
                perp_m1.clone()
            } else {
                rollup_klines(perp_id, &perp_m1, iv, cutoff_time_ms)
            };
            insert_partitioned(&mut snapshot.klines, iv, rows, |b| b.open_time_ms)?;
        }

        // --- Mark & Index ---
        let mark_raw = load_kline_rows(
            cache,
            &format!("binance/um_perp/mark_klines_1m/{symbol}"),
            cutoff_time_ms,
            audit,
            "crypto_mark_kline",
        )?;
        let index_raw = load_kline_rows(
            cache,
            &format!("binance/um_perp/index_klines_1m/{symbol}"),
            cutoff_time_ms,
            audit,
            "crypto_index_kline",
        )?;
        let mi_m1 = build_dense_1m_mark_index(perp_id, &perp_m1, &mark_raw, &index_raw, audit);
        let mark_by_time: BTreeMap<i64, Decimal> = mi_m1
            .iter()
            .map(|b| (b.open_time_ms, b.mark_open))
            .collect();
        for &iv in &BarInterval::KLINE_INTERVALS {
            let rows = if iv == BarInterval::M1 {
                mi_m1.clone()
            } else {
                rollup_mark_index(perp_id, &mi_m1, iv, cutoff_time_ms)
            };
            insert_partitioned(&mut snapshot.mark_index, iv, rows, |b| b.open_time_ms)?;
        }

        // --- Funding Rate ---
        let funding_raw = load_funding_rows(
            cache,
            &format!("binance/um_perp/funding_rate/{symbol}"),
            cutoff_time_ms,
        )?;
        for row in funding_raw.into_values() {
            let mark_price = row
                .mark_price
                .or_else(|| mark_by_time.get(&row.funding_time_ms).copied());
            let fr = CryptoFundingRate {
                instrument_id: perp_id,
                funding_time_ms: row.funding_time_ms,
                funding_rate: row.funding_rate,
                mark_price,
            };
            fr.validate()?;
            snapshot.funding_rates.push(fr);
        }

        // --- OI Metrics ---
        let oi_raw = load_metrics_rows(
            cache,
            &format!("binance/um_perp/oi_metrics_5m/{symbol}"),
            cutoff_time_ms,
        )?;
        for &iv in &BarInterval::OI_INTERVALS {
            let rows = rollup_oi_metrics(perp_id, &oi_raw, iv, cutoff_time_ms);
            insert_partitioned(&mut snapshot.oi_metrics, iv, rows, |r| r.sample_time_ms)?;
        }

        snapshot.instruments.push(perp_inst);
    }

    // Sort all tables strictly ascending by canonical primary key before publishing.
    snapshot.instruments.sort_by_key(|i| i.instrument_id);
    snapshot
        .funding_rates
        .sort_by_key(|f| (f.instrument_id, f.funding_time_ms));
    for by_year in snapshot.klines.values_mut() {
        for rows in by_year.values_mut() {
            rows.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
        }
    }
    for by_year in snapshot.mark_index.values_mut() {
        for rows in by_year.values_mut() {
            rows.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
        }
    }
    for by_year in snapshot.oi_metrics.values_mut() {
        for rows in by_year.values_mut() {
            rows.sort_by_key(|r| (r.instrument_id, r.sample_time_ms));
        }
    }

    let kline_counts: BTreeMap<String, usize> = snapshot
        .klines
        .iter()
        .map(|(iv, m)| (iv.as_str().to_owned(), m.values().map(Vec::len).sum()))
        .collect();
    let oi_counts: BTreeMap<String, usize> = snapshot
        .oi_metrics
        .iter()
        .map(|(iv, m)| (iv.as_str().to_owned(), m.values().map(Vec::len).sum()))
        .collect();

    let manifest = store.publish_snapshot(&snapshot)?;
    let report = CryptoBuildReport {
        cutoff_time_utc: manifest.cutoff_time_utc.clone(),
        instruments: snapshot.instruments.len(),
        funding_rates: snapshot.funding_rates.len(),
        halted_gaps,
        kline_counts,
        oi_counts,
    };
    Ok((manifest, report))
}
