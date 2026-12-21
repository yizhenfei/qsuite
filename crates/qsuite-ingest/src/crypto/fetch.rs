use chrono::{Datelike, NaiveDate, TimeZone, Utc};
use qsuite_core::{BarInterval, DAY_MS, MINUTE_MS};

use crate::audit::{AuditEvent, AuditLog};
use crate::crypto::binance::{
    checksum_url, parse_funding_rest_json, parse_kline_rest_json, perp_daily_index_url,
    perp_daily_kline_url, perp_daily_mark_url, perp_daily_metrics_url, perp_monthly_funding_url,
    perp_monthly_index_url, perp_monthly_kline_url, perp_monthly_mark_url, perp_rest_funding_url,
    perp_rest_index_url, perp_rest_kline_url_compat, perp_rest_mark_url, spot_daily_kline_url,
    spot_monthly_kline_url, spot_rest_klines_url, verify_vision_checksum,
};
use crate::error::IngestError;
use crate::http::HttpClient;
use crate::raw_cache::RawCache;

const SPOT_DEFAULT_START: (i32, u8) = (2017, 8);
const PERP_VISION_START: (i32, u8) = (2020, 1);
const PERP_REST_PRE_VISION_START_MS: i64 = 1_567_965_420_000; // 2019-09-08T17:57:00Z
const PERP_VISION_START_MS: i64 = 1_577_836_800_000; // 2020-01-01T00:00:00Z
const METRICS_START_DATE: (i32, u32, u32) = (2021, 12, 1);
const REST_KLINE_LIMIT: usize = 1000;
const REST_FUNDING_LIMIT: usize = 1000;

#[derive(Debug, Clone)]
pub struct CryptoFetchOptions {
    pub symbols: Vec<String>,
    pub cutoff_time_ms: i64,
    pub now_utc_ms: i64,
    pub force: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CryptoFetchReport {
    pub downloaded_files: usize,
    pub skipped_cached: usize,
    pub missing_optional: usize,
}

/// Fetches Binance Vision archives (`.zip` + `.CHECKSUM`) and REST tail windows into `<crypto_root>/raw/`.
pub fn fetch_crypto_raw(
    client: &HttpClient,
    cache: &RawCache,
    options: &CryptoFetchOptions,
    audit: &mut AuditLog,
) -> Result<CryptoFetchReport, IngestError> {
    if !BarInterval::M1.is_aligned(options.cutoff_time_ms) {
        return Err(IngestError::Config(format!(
            "cutoff_time_ms {} must align to 1m boundary",
            options.cutoff_time_ms
        )));
    }
    let mut report = CryptoFetchReport::default();
    let cutoff_dt = Utc
        .timestamp_millis_opt(options.cutoff_time_ms)
        .single()
        .ok_or_else(|| IngestError::Config("invalid cutoff_time_ms".into()))?;
    let today_utc = Utc
        .timestamp_millis_opt(options.now_utc_ms)
        .single()
        .ok_or_else(|| IngestError::Config("invalid now_utc_ms".into()))?
        .date_naive();
    let cutoff_date = cutoff_dt.date_naive();

    for symbol in &options.symbols {
        let spot_start = if symbol == "BTCUSDT" {
            SPOT_DEFAULT_START
        } else {
            (2017, 8)
        };
        // 1. Spot monthly Vision klines
        let mut last_spot_ms: Option<i64> = None;
        let mut seen_spot = false;
        for (year, month) in iter_completed_months(spot_start, cutoff_date) {
            let rel_zip =
                format!("binance/spot/klines_1m/{symbol}/monthly/{year:04}-{month:02}.zip");
            let url = spot_monthly_kline_url(symbol, year, month);
            match fetch_vision_zip(client, cache, &rel_zip, &url, options.force, &mut report)? {
                true => {
                    seen_spot = true;
                    last_spot_ms = Some(next_month_start_ms(year, month));
                }
                false if !seen_spot => continue,
                false => {
                    return Err(IngestError::Http {
                        url,
                        detail: "unexpected 404 after symbol listing started".into(),
                    });
                }
            }
        }
        // 2. Spot daily Vision klines for the incomplete cutoff month
        let month_start = NaiveDate::from_ymd_opt(cutoff_date.year(), cutoff_date.month(), 1)
            .expect("valid month start");
        let last_daily_date = today_utc.pred_opt().unwrap_or(today_utc).min(cutoff_date);
        for date in iter_dates_inclusive(month_start, last_daily_date) {
            if date >= cutoff_date && options.cutoff_time_ms == date_start_ms(date) {
                break;
            }
            let rel_zip = format!("binance/spot/klines_1m/{symbol}/daily/{date}.zip");
            let url = spot_daily_kline_url(symbol, date);
            if fetch_vision_zip(client, cache, &rel_zip, &url, options.force, &mut report)? {
                last_spot_ms = Some(date_start_ms(date) + DAY_MS);
            }
        }
        // 3. Spot REST tail top-up
        let spot_rest_start =
            last_spot_ms.unwrap_or_else(|| options.cutoff_time_ms.saturating_sub(DAY_MS));
        if spot_rest_start < options.cutoff_time_ms {
            fetch_rest_klines_range(
                client,
                cache,
                &format!("binance/spot/klines_1m/{symbol}/rest"),
                |s, e| spot_rest_klines_url(symbol, s, e, REST_KLINE_LIMIT),
                spot_rest_start,
                options.cutoff_time_ms,
                options.force,
                &mut report,
            )?;
        }

        // 4. UM Perp pre-Vision REST backfill (2019-09-08 .. 2020-01-01) for BTCUSDT
        if symbol == "BTCUSDT" && options.cutoff_time_ms > PERP_REST_PRE_VISION_START_MS {
            let end_pre = options.cutoff_time_ms.min(PERP_VISION_START_MS);
            fetch_rest_klines_range(
                client,
                cache,
                &format!("binance/um_perp/klines_1m/{symbol}/rest"),
                |s, e| perp_rest_kline_url_compat(symbol, s, e, REST_KLINE_LIMIT),
                PERP_REST_PRE_VISION_START_MS,
                end_pre,
                options.force,
                &mut report,
            )?;
            fetch_rest_funding_range(
                client,
                cache,
                &format!("binance/um_perp/funding_rate/{symbol}/rest"),
                symbol,
                PERP_REST_PRE_VISION_START_MS,
                end_pre,
                options.force,
                &mut report,
            )?;
        }

        // 5. UM Perp monthly Vision klines / mark / index / funding
        let mut last_perp_ms: Option<i64> = None;
        let mut last_mark_ms: Option<i64> = None;
        let mut last_index_ms: Option<i64> = None;
        let mut last_funding_ms: Option<i64> = None;
        let mut first_perp_ym: Option<(i32, u8)> = None;
        let mut seen_perp = false;
        for (year, month) in iter_completed_months(PERP_VISION_START, cutoff_date) {
            let ym = format!("{year:04}-{month:02}");
            let ok = fetch_vision_zip(
                client,
                cache,
                &format!("binance/um_perp/klines_1m/{symbol}/monthly/{ym}.zip"),
                &perp_monthly_kline_url(symbol, year, month),
                options.force,
                &mut report,
            )?;
            if !ok && !seen_perp {
                continue;
            }
            if !ok {
                return Err(IngestError::Http {
                    url: perp_monthly_kline_url(symbol, year, month),
                    detail: "unexpected 404 after perp listing started".into(),
                });
            }
            if !seen_perp {
                first_perp_ym = Some((year, month));
            }
            seen_perp = true;
            let next_ms = next_month_start_ms(year, month);
            last_perp_ms = Some(next_ms);
            if fetch_vision_zip(
                client,
                cache,
                &format!("binance/um_perp/mark_klines_1m/{symbol}/monthly/{ym}.zip"),
                &perp_monthly_mark_url(symbol, year, month),
                options.force,
                &mut report,
            )? {
                last_mark_ms = Some(next_ms);
            }
            if fetch_vision_zip(
                client,
                cache,
                &format!("binance/um_perp/index_klines_1m/{symbol}/monthly/{ym}.zip"),
                &perp_monthly_index_url(symbol, year, month),
                options.force,
                &mut report,
            )? {
                last_index_ms = Some(next_ms);
            }
            if fetch_vision_zip(
                client,
                cache,
                &format!("binance/um_perp/funding_rate/{symbol}/monthly/{ym}.zip"),
                &perp_monthly_funding_url(symbol, year, month),
                options.force,
                &mut report,
            )? {
                last_funding_ms = Some(next_ms);
            }
        }

        // 6. UM Perp daily Vision klines / mark / index for current month
        for date in iter_dates_inclusive(month_start, last_daily_date) {
            if date >= cutoff_date && options.cutoff_time_ms == date_start_ms(date) {
                break;
            }
            let day_str = date.to_string();
            let end_ms = date_start_ms(date) + DAY_MS;
            if fetch_vision_zip(
                client,
                cache,
                &format!("binance/um_perp/klines_1m/{symbol}/daily/{day_str}.zip"),
                &perp_daily_kline_url(symbol, date),
                options.force,
                &mut report,
            )? {
                last_perp_ms = Some(end_ms);
            }
            if fetch_vision_zip(
                client,
                cache,
                &format!("binance/um_perp/mark_klines_1m/{symbol}/daily/{day_str}.zip"),
                &perp_daily_mark_url(symbol, date),
                options.force,
                &mut report,
            )? {
                last_mark_ms = Some(end_ms);
            }
            if fetch_vision_zip(
                client,
                cache,
                &format!("binance/um_perp/index_klines_1m/{symbol}/daily/{day_str}.zip"),
                &perp_daily_index_url(symbol, date),
                options.force,
                &mut report,
            )? {
                last_index_ms = Some(end_ms);
            }
        }

        // 7. UM Perp REST tail top-up
        if let Some(start) = last_perp_ms
            && start < options.cutoff_time_ms
        {
            fetch_rest_klines_range(
                client,
                cache,
                &format!("binance/um_perp/klines_1m/{symbol}/rest"),
                |s, e| perp_rest_kline_url_compat(symbol, s, e, REST_KLINE_LIMIT),
                start,
                options.cutoff_time_ms,
                options.force,
                &mut report,
            )?;
        }
        if let Some(start) = last_mark_ms
            && start < options.cutoff_time_ms
        {
            fetch_rest_klines_range(
                client,
                cache,
                &format!("binance/um_perp/mark_klines_1m/{symbol}/rest"),
                |s, e| perp_rest_mark_url(symbol, s, e, REST_KLINE_LIMIT),
                start,
                options.cutoff_time_ms,
                options.force,
                &mut report,
            )?;
        }
        if let Some(start) = last_index_ms
            && start < options.cutoff_time_ms
        {
            fetch_rest_klines_range(
                client,
                cache,
                &format!("binance/um_perp/index_klines_1m/{symbol}/rest"),
                |s, e| perp_rest_index_url(symbol, s, e, REST_KLINE_LIMIT),
                start,
                options.cutoff_time_ms,
                options.force,
                &mut report,
            )?;
        }
        let funding_start = last_funding_ms.unwrap_or(PERP_VISION_START_MS);
        if funding_start < options.cutoff_time_ms {
            fetch_rest_funding_range(
                client,
                cache,
                &format!("binance/um_perp/funding_rate/{symbol}/rest"),
                symbol,
                funding_start,
                options.cutoff_time_ms,
                options.force,
                &mut report,
            )?;
        }

        // 8. UM Perp daily 5m OI metrics (starting 2021-12-01, or symbol perp listing month if later)
        let mut metrics_start = NaiveDate::from_ymd_opt(
            METRICS_START_DATE.0,
            METRICS_START_DATE.1,
            METRICS_START_DATE.2,
        )
        .expect("valid metrics start");
        if let Some((fy, fm)) = first_perp_ym
            && let Some(first_perp_date) = NaiveDate::from_ymd_opt(fy, u32::from(fm), 1)
        {
            metrics_start = metrics_start.max(first_perp_date);
        }
        let metrics_end = last_daily_date;
        for date in iter_dates_inclusive(metrics_start, metrics_end) {
            if date >= cutoff_date && options.cutoff_time_ms == date_start_ms(date) {
                break;
            }
            let rel_zip = format!("binance/um_perp/oi_metrics_5m/{symbol}/daily/{date}.zip");
            let url = perp_daily_metrics_url(symbol, date);
            if !fetch_vision_zip(client, cache, &rel_zip, &url, options.force, &mut report)? {
                let _ = audit.record(AuditEvent::SingleSourceFallback {
                    entity: "crypto_oi_metrics".into(),
                    key: format!("{symbol}:{date}"),
                    source: "binance_vision".into(),
                    value: "missing".into(),
                    reason: "Vision daily metrics archive returned 404 (not yet published or unavailable)".into(),
                });
            }
        }
    }
    Ok(report)
}

fn fetch_vision_zip(
    client: &HttpClient,
    cache: &RawCache,
    rel_zip: &str,
    zip_url: &str,
    force: bool,
    report: &mut CryptoFetchReport,
) -> Result<bool, IngestError> {
    if !force && cache.is_valid(rel_zip) {
        report.skipped_cached += 1;
        return Ok(true);
    }
    let resp = match client.get_bytes(zip_url, &[]) {
        Ok(resp) => resp,
        Err(IngestError::HttpStatus { status: 404, .. }) => {
            report.missing_optional += 1;
            return Ok(false);
        }
        Err(e) => return Err(e),
    };
    let csum_url = checksum_url(zip_url);
    let csum_resp = client.get_bytes(&csum_url, &[])?;
    let csum_text = std::str::from_utf8(&csum_resp.body).map_err(|e| IngestError::Parse {
        source: "binance_vision".into(),
        detail: format!("invalid UTF-8 in checksum: {e}"),
    })?;
    verify_vision_checksum(&resp.body, csum_text)?;
    cache.write(rel_zip, zip_url, resp.status, &resp.body)?;
    report.downloaded_files += 1;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn fetch_rest_klines_range(
    client: &HttpClient,
    cache: &RawCache,
    rel_dir: &str,
    url_for: impl Fn(i64, i64) -> String,
    start_ms: i64,
    end_ms_exclusive: i64,
    force: bool,
    report: &mut CryptoFetchReport,
) -> Result<(), IngestError> {
    let mut cursor = start_ms;
    let end_inclusive = end_ms_exclusive - MINUTE_MS;
    while cursor <= end_inclusive {
        let chunk_end = (cursor + (REST_KLINE_LIMIT as i64 - 1) * MINUTE_MS).min(end_inclusive);
        let rel = format!("{rel_dir}/{cursor}_{chunk_end}.json");
        if !force && cache.is_valid(&rel) {
            report.skipped_cached += 1;
            cursor = chunk_end + MINUTE_MS;
            continue;
        }
        let url = url_for(cursor, chunk_end);
        let resp = client.get_bytes(&url, &[])?;
        // Validate JSON syntax before freezing in raw cache.
        let _ = parse_kline_rest_json(&resp.body)?;
        cache.write(&rel, &url, resp.status, &resp.body)?;
        report.downloaded_files += 1;
        cursor = chunk_end + MINUTE_MS;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn fetch_rest_funding_range(
    client: &HttpClient,
    cache: &RawCache,
    rel_dir: &str,
    symbol: &str,
    start_ms: i64,
    end_ms_exclusive: i64,
    force: bool,
    report: &mut CryptoFetchReport,
) -> Result<(), IngestError> {
    let rel = format!("{rel_dir}/{start_ms}_{end_ms_exclusive}.json");
    if !force && cache.is_valid(&rel) {
        report.skipped_cached += 1;
        return Ok(());
    }
    let mut all = Vec::new();
    let mut cursor = start_ms;
    let end_inclusive = end_ms_exclusive - 1;
    loop {
        let url = perp_rest_funding_url(symbol, cursor, end_inclusive, REST_FUNDING_LIMIT);
        let resp = client.get_bytes(&url, &[])?;
        let batch = parse_funding_rest_json(&resp.body)?;
        let raw_arr: Vec<serde_json::Value> =
            serde_json::from_slice(&resp.body).map_err(|e| IngestError::Parse {
                source: "binance_funding_rest".into(),
                detail: e.to_string(),
            })?;
        let count = raw_arr.len();
        all.extend(raw_arr);
        if count < REST_FUNDING_LIMIT || batch.is_empty() {
            break;
        }
        let next = batch.last().unwrap().funding_time_ms + MINUTE_MS;
        if next <= cursor || next > end_inclusive {
            break;
        }
        cursor = next;
    }
    let bytes = serde_json::to_vec(&all).map_err(|e| IngestError::Parse {
        source: "binance_funding_rest".into(),
        detail: e.to_string(),
    })?;
    let origin_url = perp_rest_funding_url(symbol, start_ms, end_inclusive, REST_FUNDING_LIMIT);
    cache.write(&rel, &origin_url, 200, &bytes)?;
    report.downloaded_files += 1;
    Ok(())
}

fn iter_completed_months(start: (i32, u8), cutoff_date: NaiveDate) -> Vec<(i32, u8)> {
    let mut out = Vec::new();
    let (mut y, mut m) = start;
    let (end_y, end_m) = (cutoff_date.year(), cutoff_date.month() as u8);
    while (y, m) < (end_y, end_m) {
        out.push((y, m));
        if m == 12 {
            y += 1;
            m = 1;
        } else {
            m += 1;
        }
    }
    out
}

fn iter_dates_inclusive(start: NaiveDate, end: NaiveDate) -> Vec<NaiveDate> {
    let mut out = Vec::new();
    let mut d = start;
    while d <= end {
        out.push(d);
        match d.succ_opt() {
            Some(next) => d = next,
            None => break,
        }
    }
    out
}

fn date_start_ms(date: NaiveDate) -> i64 {
    date.and_hms_opt(0, 0, 0)
        .expect("valid midnight")
        .and_utc()
        .timestamp_millis()
}

fn next_month_start_ms(year: i32, month: u8) -> i64 {
    let (ny, nm) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    date_start_ms(NaiveDate::from_ymd_opt(ny, u32::from(nm), 1).expect("valid next month"))
}
