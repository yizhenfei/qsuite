use std::io::{Cursor, Read};

use chrono::{Datelike, NaiveDate};
use qsuite_core::{
    BarInterval, CRYPTO_PRICE_SCALE, CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, Decimal, MINUTE_MS,
    parse_decimal_flexible, round_half_up,
};
use sha2::{Digest, Sha256};
use zip::ZipArchive;

use crate::error::IngestError;

pub const BINANCE_VISION_HOST: &str = "data.binance.vision";
pub const BINANCE_SPOT_API_HOST: &str = "api.binance.com";
pub const BINANCE_FAPI_HOST: &str = "fapi.binance.com";
pub const BINANCE_MIN_INTERVAL_MS: u64 = 100;

/// Threshold distinguishing 13-digit milliseconds (`~1.7e12`) from 16-digit microseconds (`~1.7e15`).
const MICROSECOND_THRESHOLD: i64 = 1_000_000_000_000_000;
const FUNDING_JITTER_TOLERANCE_MS: i64 = 1_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawKlineRow {
    pub open_time_ms: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub quote_amount: Decimal,
    pub trade_count: i64,
    pub taker_buy_volume: Decimal,
    pub taker_buy_quote_amount: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawFundingRow {
    pub funding_time_ms: i64,
    pub funding_rate: Decimal,
    pub mark_price: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawMetricsRow {
    pub sample_time_ms: i64,
    pub open_interest: Decimal,
    pub open_interest_value: Decimal,
    pub top_trader_ls_acc_ratio: Option<Decimal>,
    pub top_trader_ls_pos_ratio: Option<Decimal>,
    pub global_ls_acc_ratio: Option<Decimal>,
    pub taker_ls_vol_ratio: Option<Decimal>,
}

// ---------- Vision URL builders ----------

pub fn spot_monthly_kline_url(symbol: &str, year: i32, month: u8) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/spot/monthly/klines/{symbol}/1m/{symbol}-1m-{year:04}-{month:02}.zip"
    )
}

pub fn spot_daily_kline_url(symbol: &str, date: NaiveDate) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/spot/daily/klines/{symbol}/1m/{symbol}-1m-{:04}-{:02}-{:02}.zip",
        date.year(),
        date.month(),
        date.day()
    )
}

pub fn perp_monthly_kline_url(symbol: &str, year: i32, month: u8) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/futures/um/monthly/klines/{symbol}/1m/{symbol}-1m-{year:04}-{month:02}.zip"
    )
}

pub fn perp_daily_kline_url(symbol: &str, date: NaiveDate) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/futures/um/daily/klines/{symbol}/1m/{symbol}-1m-{:04}-{:02}-{:02}.zip",
        date.year(),
        date.month(),
        date.day()
    )
}

pub fn perp_monthly_mark_url(symbol: &str, year: i32, month: u8) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/futures/um/monthly/markPriceKlines/{symbol}/1m/{symbol}-1m-{year:04}-{month:02}.zip"
    )
}

pub fn perp_daily_mark_url(symbol: &str, date: NaiveDate) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/futures/um/daily/markPriceKlines/{symbol}/1m/{symbol}-1m-{:04}-{:02}-{:02}.zip",
        date.year(),
        date.month(),
        date.day()
    )
}

pub fn perp_monthly_index_url(symbol: &str, year: i32, month: u8) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/futures/um/monthly/indexPriceKlines/{symbol}/1m/{symbol}-1m-{year:04}-{month:02}.zip"
    )
}

pub fn perp_daily_index_url(symbol: &str, date: NaiveDate) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/futures/um/daily/indexPriceKlines/{symbol}/1m/{symbol}-1m-{:04}-{:02}-{:02}.zip",
        date.year(),
        date.month(),
        date.day()
    )
}

pub fn perp_monthly_funding_url(symbol: &str, year: i32, month: u8) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/futures/um/monthly/fundingRate/{symbol}/{symbol}-fundingRate-{year:04}-{month:02}.zip"
    )
}

pub fn perp_daily_metrics_url(symbol: &str, date: NaiveDate) -> String {
    format!(
        "https://{BINANCE_VISION_HOST}/data/futures/um/daily/metrics/{symbol}/{symbol}-metrics-{:04}-{:02}-{:02}.zip",
        date.year(),
        date.month(),
        date.day()
    )
}

pub fn checksum_url(zip_url: &str) -> String {
    format!("{zip_url}.CHECKSUM")
}

// ---------- REST URL builders ----------

pub fn spot_rest_klines_url(symbol: &str, start_ms: i64, end_ms: i64, limit: usize) -> String {
    format!(
        "https://{BINANCE_SPOT_API_HOST}/api/v3/klines?symbol={symbol}&interval=1m&startTime={start_ms}&endTime={end_ms}&limit={limit}"
    )
}

pub fn perp_rest_klines_url(symbol: &str, start_ms: i64, end_ms: i64, limit: usize) -> String {
    format!(
        "https://{BINANCE_FAPI_HOST}/fapi/v1/klines?symbol={symbol}&interval=1m&startTime={start_ms}&endTime={end_ms}&limit={limit}"
    )
}

pub(crate) fn perp_rest_kline_url_compat(
    symbol: &str,
    start_ms: i64,
    end_ms: i64,
    limit: usize,
) -> String {
    perp_rest_klines_url(symbol, start_ms, end_ms, limit)
}

pub fn perp_rest_mark_url(symbol: &str, start_ms: i64, end_ms: i64, limit: usize) -> String {
    format!(
        "https://{BINANCE_FAPI_HOST}/fapi/v1/markPriceKlines?symbol={symbol}&interval=1m&startTime={start_ms}&endTime={end_ms}&limit={limit}"
    )
}

pub fn perp_rest_index_url(symbol: &str, start_ms: i64, end_ms: i64, limit: usize) -> String {
    format!(
        "https://{BINANCE_FAPI_HOST}/fapi/v1/indexPriceKlines?symbol={symbol}&interval=1m&startTime={start_ms}&endTime={end_ms}&limit={limit}"
    )
}

pub fn perp_rest_funding_url(symbol: &str, start_ms: i64, end_ms: i64, limit: usize) -> String {
    format!(
        "https://{BINANCE_FAPI_HOST}/fapi/v1/fundingRate?symbol={symbol}&startTime={start_ms}&endTime={end_ms}&limit={limit}"
    )
}

// ---------- Checksum & ZIP helpers ----------

pub fn verify_vision_checksum(zip_bytes: &[u8], checksum_text: &str) -> Result<(), IngestError> {
    let expected = checksum_text
        .split_whitespace()
        .next()
        .ok_or_else(|| IngestError::Parse {
            source: "binance_vision".into(),
            detail: "empty .CHECKSUM file".into(),
        })?
        .to_ascii_lowercase();
    if expected.len() != 64 || !expected.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(IngestError::Parse {
            source: "binance_vision".into(),
            detail: format!("invalid SHA-256 digest in .CHECKSUM: {expected:?}"),
        });
    }
    let actual = format!("{:x}", Sha256::digest(zip_bytes));
    if actual != expected {
        return Err(IngestError::Parse {
            source: "binance_vision".into(),
            detail: format!("Vision ZIP SHA-256 mismatch: expected {expected}, got {actual}"),
        });
    }
    Ok(())
}

pub fn extract_single_csv_from_zip(zip_bytes: &[u8]) -> Result<String, IngestError> {
    let mut archive = ZipArchive::new(Cursor::new(zip_bytes)).map_err(|e| IngestError::Parse {
        source: "binance_vision".into(),
        detail: format!("invalid zip archive: {e}"),
    })?;
    if archive.is_empty() {
        return Err(IngestError::Parse {
            source: "binance_vision".into(),
            detail: "empty zip archive".into(),
        });
    }
    let mut file = archive.by_index(0).map_err(|e| IngestError::Parse {
        source: "binance_vision".into(),
        detail: format!("zip entry read failed: {e}"),
    })?;
    let mut text = String::new();
    file.read_to_string(&mut text)
        .map_err(|e| IngestError::Parse {
            source: "binance_vision".into(),
            detail: format!("zip entry utf-8 decode failed: {e}"),
        })?;
    Ok(text)
}

// ---------- Timestamp normalization ----------

/// Normalizes Binance Vision/REST timestamps to UTC milliseconds.
/// Spot Vision switched from 13-digit ms to 16-digit µs starting 2025-01-01.
pub fn normalize_binance_ts_ms(raw: i64) -> Result<i64, IngestError> {
    if raw < 0 {
        return Err(IngestError::Parse {
            source: "binance".into(),
            detail: format!("negative timestamp: {raw}"),
        });
    }
    if raw >= MICROSECOND_THRESHOLD {
        if raw % 1_000 != 0 {
            return Err(IngestError::Parse {
                source: "binance".into(),
                detail: format!("microsecond timestamp not divisible by 1000: {raw}"),
            });
        }
        Ok(raw / 1_000)
    } else {
        Ok(raw)
    }
}

/// Snaps sub-second Binance funding rate timestamp jitter (e.g. `:00.003`) to the exact minute boundary.
pub fn normalize_funding_time_ms(raw_ms: i64) -> Result<i64, IngestError> {
    let rem = raw_ms.rem_euclid(MINUTE_MS);
    let snapped = if rem <= FUNDING_JITTER_TOLERANCE_MS {
        raw_ms - rem
    } else if MINUTE_MS - rem <= FUNDING_JITTER_TOLERANCE_MS {
        raw_ms + (MINUTE_MS - rem)
    } else {
        return Err(IngestError::Parse {
            source: "binance_funding".into(),
            detail: format!(
                "funding timestamp {raw_ms} deviates > {FUNDING_JITTER_TOLERANCE_MS}ms from minute boundary"
            ),
        });
    };
    Ok(snapped)
}

fn parse_dec_rounded(raw: &str, scale: u32, field: &str) -> Result<Decimal, IngestError> {
    let val = parse_decimal_flexible(raw.trim()).map_err(|e| IngestError::Parse {
        source: "binance".into(),
        detail: format!("invalid decimal in {field}: {raw:?} ({e})"),
    })?;
    round_half_up(val, scale).map_err(|e| IngestError::Parse {
        source: "binance".into(),
        detail: format!("decimal round failed in {field}: {raw:?} ({e})"),
    })
}

fn parse_opt_dec_rounded(
    raw: &str,
    scale: u32,
    field: &str,
) -> Result<Option<Decimal>, IngestError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("null")
        || trimmed.eq_ignore_ascii_case("nan")
    {
        return Ok(None);
    }
    parse_dec_rounded(trimmed, scale, field).map(Some)
}

fn parse_i64(raw: &str, field: &str) -> Result<i64, IngestError> {
    raw.trim().parse::<i64>().map_err(|e| IngestError::Parse {
        source: "binance".into(),
        detail: format!("invalid integer in {field}: {raw:?} ({e})"),
    })
}

// ---------- CSV Parsers ----------

pub fn parse_kline_csv(csv_text: &str) -> Result<Vec<RawKlineRow>, IngestError> {
    let mut rows = Vec::new();
    for line in csv_text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() < 11 {
            return Err(IngestError::Parse {
                source: "binance_kline_csv".into(),
                detail: format!("expected >= 11 columns, got {}", cols.len()),
            });
        }
        if !cols[0].trim().bytes().all(|b| b.is_ascii_digit()) {
            // Skip CSV header row (e.g. `open_time,open,high,...`).
            continue;
        }
        let open_time_ms = normalize_binance_ts_ms(parse_i64(cols[0], "open_time")?)?;
        if !BarInterval::M1.is_aligned(open_time_ms) {
            return Err(IngestError::Parse {
                source: "binance_kline_csv".into(),
                detail: format!("unaligned 1m open_time_ms: {open_time_ms}"),
            });
        }
        rows.push(RawKlineRow {
            open_time_ms,
            open: parse_dec_rounded(cols[1], CRYPTO_PRICE_SCALE, "open")?,
            high: parse_dec_rounded(cols[2], CRYPTO_PRICE_SCALE, "high")?,
            low: parse_dec_rounded(cols[3], CRYPTO_PRICE_SCALE, "low")?,
            close: parse_dec_rounded(cols[4], CRYPTO_PRICE_SCALE, "close")?,
            volume: parse_dec_rounded(cols[5], CRYPTO_QTY_SCALE, "volume")?,
            quote_amount: parse_dec_rounded(cols[7], CRYPTO_PRICE_SCALE, "quote_volume")?,
            trade_count: parse_i64(cols[8], "count")?,
            taker_buy_volume: parse_dec_rounded(cols[9], CRYPTO_QTY_SCALE, "taker_buy_volume")?,
            taker_buy_quote_amount: parse_dec_rounded(
                cols[10],
                CRYPTO_PRICE_SCALE,
                "taker_buy_quote_volume",
            )?,
        });
    }
    Ok(rows)
}

pub fn parse_funding_csv(csv_text: &str) -> Result<Vec<RawFundingRow>, IngestError> {
    let mut rows = Vec::new();
    for line in csv_text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() < 3 {
            return Err(IngestError::Parse {
                source: "binance_funding_csv".into(),
                detail: format!("expected >= 3 columns, got {}", cols.len()),
            });
        }
        if !cols[0].trim().bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let funding_time_ms =
            normalize_funding_time_ms(normalize_binance_ts_ms(parse_i64(cols[0], "calc_time")?)?)?;
        let funding_rate = parse_dec_rounded(cols[2], CRYPTO_RATE_SCALE, "last_funding_rate")?;
        rows.push(RawFundingRow {
            funding_time_ms,
            funding_rate,
            mark_price: None,
        });
    }
    Ok(rows)
}

/// Parses Binance Vision daily `5m` metrics CSV:
/// `create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio`
pub fn parse_metrics_csv(csv_text: &str) -> Result<Vec<RawMetricsRow>, IngestError> {
    let mut rows = Vec::new();
    for line in csv_text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let cols: Vec<&str> = line.split(',').collect();
        if cols.len() < 8 {
            return Err(IngestError::Parse {
                source: "binance_metrics_csv".into(),
                detail: format!("expected >= 8 columns, got {}", cols.len()),
            });
        }
        let ts_raw = cols[0].trim();
        if ts_raw.eq_ignore_ascii_case("create_time") {
            continue;
        }
        let sample_time_ms = parse_metrics_timestamp(ts_raw)?;
        rows.push(RawMetricsRow {
            sample_time_ms,
            open_interest: parse_dec_rounded(cols[2], CRYPTO_QTY_SCALE, "sum_open_interest")?,
            open_interest_value: parse_dec_rounded(
                cols[3],
                CRYPTO_PRICE_SCALE,
                "sum_open_interest_value",
            )?,
            top_trader_ls_acc_ratio: parse_opt_dec_rounded(
                cols[4],
                CRYPTO_RATE_SCALE,
                "count_toptrader_long_short_ratio",
            )?,
            top_trader_ls_pos_ratio: parse_opt_dec_rounded(
                cols[5],
                CRYPTO_RATE_SCALE,
                "sum_toptrader_long_short_ratio",
            )?,
            global_ls_acc_ratio: parse_opt_dec_rounded(
                cols[6],
                CRYPTO_RATE_SCALE,
                "count_long_short_ratio",
            )?,
            taker_ls_vol_ratio: parse_opt_dec_rounded(
                cols[7],
                CRYPTO_RATE_SCALE,
                "sum_taker_long_short_vol_ratio",
            )?,
        });
    }
    Ok(rows)
}

fn parse_metrics_timestamp(s: &str) -> Result<i64, IngestError> {
    if s.bytes().all(|b| b.is_ascii_digit()) {
        return normalize_binance_ts_ms(parse_i64(s, "create_time")?);
    }
    chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
        .map(|dt| dt.and_utc().timestamp_millis())
        .map_err(|e| IngestError::Parse {
            source: "binance_metrics_csv".into(),
            detail: format!("invalid metrics create_time {s:?}: {e}"),
        })
}

// ---------- REST JSON Parsers (zero floating-point) ----------

fn json_val_to_str(v: &serde_json::Value) -> Result<String, IngestError> {
    match v {
        serde_json::Value::String(s) => Ok(s.clone()),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        other => Err(IngestError::Parse {
            source: "binance_rest".into(),
            detail: format!("expected string/number JSON value, got {other}"),
        }),
    }
}

pub fn parse_kline_rest_json(body: &[u8]) -> Result<Vec<RawKlineRow>, IngestError> {
    let arr: Vec<Vec<serde_json::Value>> =
        serde_json::from_slice(body).map_err(|e| IngestError::Parse {
            source: "binance_kline_rest".into(),
            detail: e.to_string(),
        })?;
    let mut rows = Vec::with_capacity(arr.len());
    for item in arr {
        if item.len() < 11 {
            return Err(IngestError::Parse {
                source: "binance_kline_rest".into(),
                detail: format!("expected >= 11 elements in kline row, got {}", item.len()),
            });
        }
        let open_time_ms =
            normalize_binance_ts_ms(parse_i64(&json_val_to_str(&item[0])?, "open_time")?)?;
        rows.push(RawKlineRow {
            open_time_ms,
            open: parse_dec_rounded(&json_val_to_str(&item[1])?, CRYPTO_PRICE_SCALE, "open")?,
            high: parse_dec_rounded(&json_val_to_str(&item[2])?, CRYPTO_PRICE_SCALE, "high")?,
            low: parse_dec_rounded(&json_val_to_str(&item[3])?, CRYPTO_PRICE_SCALE, "low")?,
            close: parse_dec_rounded(&json_val_to_str(&item[4])?, CRYPTO_PRICE_SCALE, "close")?,
            volume: parse_dec_rounded(&json_val_to_str(&item[5])?, CRYPTO_QTY_SCALE, "volume")?,
            quote_amount: parse_dec_rounded(
                &json_val_to_str(&item[7])?,
                CRYPTO_PRICE_SCALE,
                "quote_volume",
            )?,
            trade_count: parse_i64(&json_val_to_str(&item[8])?, "count")?,
            taker_buy_volume: parse_dec_rounded(
                &json_val_to_str(&item[9])?,
                CRYPTO_QTY_SCALE,
                "taker_buy_volume",
            )?,
            taker_buy_quote_amount: parse_dec_rounded(
                &json_val_to_str(&item[10])?,
                CRYPTO_PRICE_SCALE,
                "taker_buy_quote_volume",
            )?,
        });
    }
    Ok(rows)
}

pub fn parse_funding_rest_json(body: &[u8]) -> Result<Vec<RawFundingRow>, IngestError> {
    let arr: Vec<serde_json::Value> =
        serde_json::from_slice(body).map_err(|e| IngestError::Parse {
            source: "binance_funding_rest".into(),
            detail: e.to_string(),
        })?;
    let mut rows = Vec::with_capacity(arr.len());
    for obj in arr {
        let raw_ts = parse_i64(&json_val_to_str(&obj["fundingTime"])?, "fundingTime")?;
        let funding_time_ms = normalize_funding_time_ms(normalize_binance_ts_ms(raw_ts)?)?;
        let funding_rate = parse_dec_rounded(
            &json_val_to_str(&obj["fundingRate"])?,
            CRYPTO_RATE_SCALE,
            "fundingRate",
        )?;
        let mark_price = match obj.get("markPrice") {
            Some(v) if !v.is_null() => {
                parse_opt_dec_rounded(&json_val_to_str(v)?, CRYPTO_PRICE_SCALE, "markPrice")?
            }
            _ => None,
        };
        rows.push(RawFundingRow {
            funding_time_ms,
            funding_rate,
            mark_price,
        });
    }
    Ok(rows)
}
