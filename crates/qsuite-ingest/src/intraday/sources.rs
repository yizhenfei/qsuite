use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use arrow_array::{
    Array, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use chrono::{Datelike, NaiveDateTime, Timelike, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use qsuite_core::{
    Decimal, Exchange, MinuteBar, PRICE_SCALE, SecurityId, SecurityInfo, SecurityType, TradeDate,
    TradingCalendar, is_regular_minute_bar_time, parse_decimal_exact, round_half_up, to_scaled_i64,
};
use qsuite_store::{
    MinuteBarParquetWriter, hash_and_size_file, read_minute_bar_parquet, sync_dir_for_path,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{BaoStockTransport, HttpClient, IngestError};

pub const DEFAULT_HF_ENDPOINT: &str = "https://huggingface.co";
pub const NEIGEZHU_REPO_ID: &str = "neigezhu/china-a-share-1min-ohlcv";
pub const CRYUSHIO_REPO_ID: &str = "CryUshio/ashare-market-base";
pub const EASTMONEY_TRENDS_HOST: &str = "push2his.eastmoney.com";
/// Last complete trading day in `neigezhu/china-a-share-1min-ohlcv`.
/// `2026-08-07` in `neigezhu` is truncated at `10:21` (52 bars) and is explicitly excluded.
pub const NEIGEZHU_MAX_DATE: (i32, u8, u8) = (2026, 8, 6);
/// First trading day handed off to `CryUshio/ashare-market-base`.
pub const CRYUSHIO_MIN_DATE: (i32, u8, u8) = (2026, 8, 7);

pub const INTRADAY_RAW_SUBDIR: &str = "intraday";
pub const NEIGEZHU_RAW_SUBDIR: &str = "intraday/neigezhu_1m";
pub const CRYUSHIO_RAW_SUBDIR: &str = "intraday/cryushio_1m";
pub const EASTMONEY_RAW_SUBDIR: &str = "intraday/eastmoney_1m";
pub const BAOSTOCK_5M_RAW_SUBDIR: &str = "intraday/baostock_5m";
/// Maximum per-file download size for intraday raw archives (4 GiB).
pub const INTRADAY_MAX_FILE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Priority-ordered intraday data sources (smaller discriminant = higher priority).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IntradaySource {
    Local1m = 0,
    Neigezhu1m = 1,
    Cryushio1m = 2,
    Eastmoney1m = 3,
    Local5m = 4,
    Baostock5m = 5,
}

impl IntradaySource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local1m => "local_1m",
            Self::Neigezhu1m => "neigezhu_1m",
            Self::Cryushio1m => "cryushio_1m",
            Self::Eastmoney1m => "eastmoney_1m",
            Self::Local5m => "local_5m",
            Self::Baostock5m => "baostock_5m",
        }
    }

    pub const fn bar_mins(self) -> i32 {
        match self {
            Self::Local1m | Self::Neigezhu1m | Self::Cryushio1m | Self::Eastmoney1m => 1,
            Self::Local5m | Self::Baostock5m => 5,
        }
    }
}

#[derive(Debug, Clone)]
pub struct IntradayFetchOptions {
    pub hf_endpoint: String,
    pub neigezhu_revision: String,
    pub hf_concurrency: usize,
    pub eastmoney_min_interval_ms: u64,
    pub local_1m_dir: Option<PathBuf>,
    pub local_5m_dir: Option<PathBuf>,
    pub force: bool,
}

impl Default for IntradayFetchOptions {
    fn default() -> Self {
        Self {
            hf_endpoint: DEFAULT_HF_ENDPOINT.to_owned(),
            neigezhu_revision: "main".to_owned(),
            hf_concurrency: 4,
            eastmoney_min_interval_ms: 250,
            local_1m_dir: None,
            local_5m_dir: None,
            force: false,
        }
    }
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct IntradayFetchReport {
    pub neigezhu_fetched: usize,
    pub neigezhu_skipped: usize,
    pub cryushio_fetched: usize,
    pub cryushio_skipped: usize,
    pub cryushio_watermark: Option<TradeDate>,
    pub eastmoney_days_fetched: usize,
    pub baostock_days_fetched: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SidecarMeta {
    url: String,
    fetched_at: String,
    byte_size: u64,
    sha256: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CryushioState {
    bars_1m: Option<CryushioTableState>,
}

#[derive(Debug, Clone, Deserialize)]
struct CryushioTableState {
    watermark: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct CryushioManifest {
    files: Vec<CryushioManifestFile>,
}

#[derive(Debug, Clone, Deserialize)]
struct CryushioManifestFile {
    path: String,
    bytes: u64,
    sha256: String,
}

fn parse_err(source: &'static str, detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: source.to_owned(),
        detail: detail.into(),
    }
}

pub fn neigezhu_max_date() -> TradeDate {
    TradeDate::from_ymd(
        NEIGEZHU_MAX_DATE.0,
        NEIGEZHU_MAX_DATE.1,
        NEIGEZHU_MAX_DATE.2,
    )
    .expect("valid NEIGEZHU_MAX_DATE")
}

pub fn cryushio_min_date() -> TradeDate {
    TradeDate::from_ymd(
        CRYUSHIO_MIN_DATE.0,
        CRYUSHIO_MIN_DATE.1,
        CRYUSHIO_MIN_DATE.2,
    )
    .expect("valid CRYUSHIO_MIN_DATE")
}

fn meta_path(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(".meta.json");
    PathBuf::from(s)
}

fn read_sidecar(path: &Path) -> Option<SidecarMeta> {
    let bytes = fs::read(meta_path(path)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub(crate) fn verify_local_file(path: &Path, expected_sha256: Option<&str>) -> bool {
    if !path.is_file() {
        return false;
    }
    let Some(meta) = read_sidecar(path) else {
        return false;
    };
    if let Some(expected) = expected_sha256
        && !meta.sha256.eq_ignore_ascii_case(expected)
    {
        return false;
    }
    matches!(hash_and_size_file(path), Ok((size, sha)) if size == meta.byte_size && sha == meta.sha256)
}

pub(crate) fn write_atomic_with_meta(
    path: &Path,
    url: &str,
    bytes: &[u8],
    expected_sha256: Option<&str>,
) -> Result<(), IngestError> {
    let parent = path
        .parent()
        .ok_or_else(|| parse_err("intraday", "missing parent dir"))?;
    fs::create_dir_all(parent)?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(
        ".{}.tmp.{}.{seq}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        std::process::id()
    ));
    fs::write(&tmp, bytes)?;
    let (byte_size, sha256) = hash_and_size_file(&tmp)?;
    if let Some(expected) = expected_sha256
        && !sha256.eq_ignore_ascii_case(expected)
    {
        let _ = fs::remove_file(&tmp);
        return Err(parse_err(
            "intraday",
            format!("SHA-256 mismatch for {url}: got {sha256}, expected {expected}"),
        ));
    }
    fs::rename(&tmp, path)?;
    sync_dir_for_path(parent)?;
    write_sidecar_meta(path, url, byte_size, sha256, seq)?;
    Ok(())
}

fn write_sidecar_meta(
    path: &Path,
    url: &str,
    byte_size: u64,
    sha256: String,
    seq: u64,
) -> Result<(), IngestError> {
    let parent = path
        .parent()
        .ok_or_else(|| parse_err("intraday", "missing parent dir"))?;
    let meta = SidecarMeta {
        url: url.to_owned(),
        fetched_at: Utc::now().to_rfc3339(),
        byte_size,
        sha256,
    };
    let meta_bytes = serde_json::to_vec_pretty(&meta)?;
    let meta_target = meta_path(path);
    let meta_tmp = parent.join(format!(
        ".{}.meta.tmp.{}.{seq}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        std::process::id()
    ));
    fs::write(&meta_tmp, meta_bytes)?;
    fs::rename(&meta_tmp, &meta_target)?;
    sync_dir_for_path(parent)?;
    Ok(())
}

/// Streams `url` directly into a unique temp file next to `path`, verifies optional byte size
/// and SHA-256, atomically replaces `path`, and writes `.meta.json`.
///
/// Returns `Ok(false)` when `optional` is `true` and the server responds with `404`/`410`.
pub(crate) fn download_atomic_with_meta(
    http: &HttpClient,
    url: &str,
    path: &Path,
    expected_bytes: Option<u64>,
    expected_sha256: Option<&str>,
    optional: bool,
    source_label: &'static str,
) -> Result<bool, IngestError> {
    let parent = path
        .parent()
        .ok_or_else(|| parse_err(source_label, "missing parent dir"))?;
    fs::create_dir_all(parent)?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(
        ".{}.tmp.{}.{seq}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        std::process::id()
    ));
    let Some((byte_size, sha256)) = http.download_to_file(
        url,
        &[("Referer", url)],
        &tmp,
        INTRADAY_MAX_FILE_BYTES,
        optional,
    )?
    else {
        return Ok(false);
    };
    if let Some(expected) = expected_bytes
        && expected > 0
        && byte_size != expected
    {
        let _ = fs::remove_file(&tmp);
        return Err(parse_err(
            source_label,
            format!("size mismatch for {url}: got {byte_size}, expected {expected}"),
        ));
    }
    if let Some(expected) = expected_sha256
        && !sha256.eq_ignore_ascii_case(expected)
    {
        let _ = fs::remove_file(&tmp);
        return Err(parse_err(
            source_label,
            format!("SHA-256 mismatch for {url}: got {sha256}, expected {expected}"),
        ));
    }
    fs::rename(&tmp, path)?;
    sync_dir_for_path(parent)?;
    write_sidecar_meta(path, url, byte_size, sha256, seq)?;
    Ok(true)
}

pub(crate) fn decimal_from_f64_price(
    value: f64,
    source: &'static str,
) -> Result<Decimal, IngestError> {
    if !value.is_finite() {
        return Err(parse_err(source, format!("non-finite price {value}")));
    }
    let dec = Decimal::try_from(value)
        .map_err(|e| parse_err(source, format!("invalid decimal {value}: {e}")))?;
    Ok(round_half_up(dec, PRICE_SCALE)?)
}

pub(crate) fn i64_from_f64_vol(value: f64, source: &'static str) -> Result<i64, IngestError> {
    if !value.is_finite() {
        return Err(parse_err(source, format!("non-finite volume {value}")));
    }
    let dec = Decimal::try_from(value)
        .map_err(|e| parse_err(source, format!("invalid volume decimal {value}: {e}")))?;
    Ok(to_scaled_i64(round_half_up(dec, 0)?, 0)?)
}

pub(crate) fn extract_timestamp_parts(
    col: &dyn Array,
    row: usize,
    source: &'static str,
) -> Result<(TradeDate, i32), IngestError> {
    let dt: NaiveDateTime =
        if let Some(arr) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
            arr.value_as_datetime(row)
        } else if let Some(arr) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
            arr.value_as_datetime(row)
        } else if let Some(arr) = col.as_any().downcast_ref::<TimestampNanosecondArray>() {
            arr.value_as_datetime(row)
        } else if let Some(arr) = col.as_any().downcast_ref::<TimestampSecondArray>() {
            arr.value_as_datetime(row)
        } else {
            return Err(parse_err(
                source,
                format!("unsupported timestamp array type: {}", col.data_type()),
            ));
        }
        .ok_or_else(|| parse_err(source, "invalid timestamp value"))?;
    let date = TradeDate::from_ymd(dt.year(), dt.month() as u8, dt.day() as u8)?;
    let hhmm = (dt.hour() * 100 + dt.minute()) as i32;
    Ok((date, hhmm))
}

fn required_col<'a>(
    batch: &'a RecordBatch,
    name: &str,
    source: &'static str,
) -> Result<&'a dyn Array, IngestError> {
    batch
        .column_by_name(name)
        .map(std::convert::AsRef::as_ref)
        .ok_or_else(|| parse_err(source, format!("missing column '{name}'")))
}

fn normalize_valid_bar(mut bar: MinuteBar) -> Option<MinuteBar> {
    if !is_regular_minute_bar_time(bar.bar_time) {
        return None;
    }
    if bar.open <= Decimal::ZERO
        || bar.high <= Decimal::ZERO
        || bar.low <= Decimal::ZERO
        || bar.close <= Decimal::ZERO
    {
        return None;
    }
    let hi = bar.open.max(bar.close);
    let lo = bar.open.min(bar.close);
    if bar.high < hi {
        bar.high = hi;
    }
    if bar.low > lo {
        bar.low = lo;
    }
    if bar.volume < 0 || bar.amount < Decimal::ZERO {
        return None;
    }
    Some(bar)
}

/// Parses a `neigezhu/china-a-share-1min-ohlcv` per-stock Parquet file into normalized `MinuteBar`s,
/// truncating to `date <= NEIGEZHU_MAX_DATE` (`2026-08-06`).
pub fn parse_neigezhu_parquet(
    path: &Path,
    expected_id: SecurityId,
    max_date: TradeDate,
) -> Result<Vec<MinuteBar>, IngestError> {
    const SRC: &str = "neigezhu_1m";
    let cap_date = max_date.min(neigezhu_max_date());
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| parse_err(SRC, e.to_string()))?
        .with_batch_size(65_536)
        .build()
        .map_err(|e| parse_err(SRC, e.to_string()))?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| parse_err(SRC, e.to_string()))?;
        let ts = required_col(&batch, "timestamp", SRC)?;
        let open = required_col(&batch, "open", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "open must be Float64"))?;
        let high = required_col(&batch, "high", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "high must be Float64"))?;
        let low = required_col(&batch, "low", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "low must be Float64"))?;
        let close = required_col(&batch, "close", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "close must be Float64"))?;
        let volume = required_col(&batch, "volume", SRC)?;
        let turnover = required_col(&batch, "turnover", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "turnover must be Float64"))?;
        for i in 0..batch.num_rows() {
            if ts.is_null(i)
                || open.is_null(i)
                || high.is_null(i)
                || low.is_null(i)
                || close.is_null(i)
                || volume.is_null(i)
                || turnover.is_null(i)
            {
                continue;
            }
            let (date, bar_time) = extract_timestamp_parts(ts, i, SRC)?;
            if date > cap_date {
                continue;
            }
            let vol = if let Some(arr) = volume.as_any().downcast_ref::<Int64Array>() {
                arr.value(i)
            } else if let Some(arr) = volume.as_any().downcast_ref::<Float64Array>() {
                i64_from_f64_vol(arr.value(i), SRC)?
            } else {
                return Err(parse_err(SRC, "volume must be Int64 or Float64"));
            };
            let bar = MinuteBar {
                security_id: expected_id,
                trade_date: date,
                bar_time,
                bar_mins: 1,
                open: decimal_from_f64_price(open.value(i), SRC)?,
                high: decimal_from_f64_price(high.value(i), SRC)?,
                low: decimal_from_f64_price(low.value(i), SRC)?,
                close: decimal_from_f64_price(close.value(i), SRC)?,
                volume: vol,
                amount: decimal_from_f64_price(turnover.value(i), SRC)?,
            };
            if let Some(clean) = normalize_valid_bar(bar) {
                out.push(clean);
            }
        }
    }
    out.sort_by_key(|b| (b.trade_date, b.bar_time));
    out.dedup_by_key(|b| (b.trade_date, b.bar_time));
    Ok(out)
}

/// Parses a `CryUshio/ashare-market-base` monthly 1m Parquet file, retaining only eligible
/// SSE/SZSE `Stock` records with `date >= CRYUSHIO_MIN_DATE` (`2026-08-07`) and `<= max_date`.
pub fn parse_cryushio_parquet(
    path: &Path,
    eligible: &BTreeSet<SecurityId>,
    min_date: TradeDate,
    max_date: TradeDate,
) -> Result<Vec<MinuteBar>, IngestError> {
    const SRC: &str = "cryushio_1m";
    let floor_date = min_date.max(cryushio_min_date());
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| parse_err(SRC, e.to_string()))?
        .with_batch_size(65_536)
        .build()
        .map_err(|e| parse_err(SRC, e.to_string()))?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| parse_err(SRC, e.to_string()))?;
        let code = required_col(&batch, "stock_code", SRC)?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| parse_err(SRC, "stock_code must be Utf8"))?;
        let exchange = required_col(&batch, "exchange", SRC)?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| parse_err(SRC, "exchange must be Utf8"))?;
        let dt_col = required_col(&batch, "datetime", SRC)?;
        let date_col = batch
            .column_by_name("date")
            .and_then(|c| c.as_any().downcast_ref::<Date32Array>());
        let open = required_col(&batch, "open", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "open must be Float64"))?;
        let high = required_col(&batch, "high", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "high must be Float64"))?;
        let low = required_col(&batch, "low", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "low must be Float64"))?;
        let close = required_col(&batch, "close", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "close must be Float64"))?;
        let volume = required_col(&batch, "volume", SRC)?;
        let amount = required_col(&batch, "amount", SRC)?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| parse_err(SRC, "amount must be Float64"))?;
        for i in 0..batch.num_rows() {
            if code.is_null(i)
                || exchange.is_null(i)
                || dt_col.is_null(i)
                || open.is_null(i)
                || high.is_null(i)
                || low.is_null(i)
                || close.is_null(i)
                || volume.is_null(i)
                || amount.is_null(i)
            {
                continue;
            }
            let ex = match exchange.value(i) {
                "SH" => "SH",
                "SZ" => "SZ",
                _ => continue,
            };
            let Ok(id) = format!("{}.{ex}", code.value(i)).parse::<SecurityId>() else {
                continue;
            };
            if !eligible.contains(&id) {
                continue;
            }
            let (dt_date, bar_time) = extract_timestamp_parts(dt_col, i, SRC)?;
            let trade_date = match date_col {
                Some(dc) if !dc.is_null(i) => TradeDate::from_days_since_epoch(dc.value(i))?,
                _ => dt_date,
            };
            if trade_date < floor_date || trade_date > max_date {
                continue;
            }
            let vol = if let Some(arr) = volume.as_any().downcast_ref::<Float64Array>() {
                i64_from_f64_vol(arr.value(i), SRC)?
            } else if let Some(arr) = volume.as_any().downcast_ref::<Int64Array>() {
                arr.value(i)
            } else {
                return Err(parse_err(SRC, "volume must be Float64 or Int64"));
            };
            let bar = MinuteBar {
                security_id: id,
                trade_date,
                bar_time,
                bar_mins: 1,
                open: decimal_from_f64_price(open.value(i), SRC)?,
                high: decimal_from_f64_price(high.value(i), SRC)?,
                low: decimal_from_f64_price(low.value(i), SRC)?,
                close: decimal_from_f64_price(close.value(i), SRC)?,
                volume: vol,
                amount: decimal_from_f64_price(amount.value(i), SRC)?,
            };
            if let Some(clean) = normalize_valid_bar(bar) {
                out.push(clean);
            }
        }
    }
    Ok(out)
}

/// Parses an Eastmoney `trends2/get` JSON payload into normalized 1-minute `MinuteBar`s.
///
/// Eastmoney reports `volume` in lots (100 shares); this converts to shares via `* 100`.
/// At `09:30` opening call auction Eastmoney may report `open == 0.00`, which is filled from `close`.
pub fn parse_eastmoney_trends(id: SecurityId, bytes: &[u8]) -> Result<Vec<MinuteBar>, IngestError> {
    const SRC: &str = "eastmoney_1m";
    let root: Value = serde_json::from_slice(bytes)?;
    let Some(trends) = root
        .get("data")
        .and_then(|d| d.get("trends"))
        .and_then(Value::as_array)
    else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(trends.len());
    for entry in trends {
        let Some(line) = entry.as_str() else {
            continue;
        };
        let parts: Vec<&str> = line.split(',').collect();
        if parts.len() < 7 {
            continue;
        }
        let Some((date_s, time_s)) = parts[0].split_once(' ') else {
            continue;
        };
        let trade_date: TradeDate = date_s.parse()?;
        let hm: Vec<&str> = time_s.split(':').collect();
        if hm.len() < 2 {
            continue;
        }
        let hh: i32 = hm[0]
            .parse()
            .map_err(|_| parse_err(SRC, format!("invalid hour in {}", parts[0])))?;
        let mm: i32 = hm[1]
            .parse()
            .map_err(|_| parse_err(SRC, format!("invalid minute in {}", parts[0])))?;
        let bar_time = hh * 100 + mm;
        if !is_regular_minute_bar_time(bar_time) {
            continue;
        }
        let dec = |s: &str| -> Result<Decimal, IngestError> {
            Ok(round_half_up(parse_decimal_exact(s)?, PRICE_SCALE)?)
        };
        let close = dec(parts[2])?;
        if close <= Decimal::ZERO {
            continue;
        }
        let raw_open = dec(parts[1])?;
        let open = if raw_open > Decimal::ZERO {
            raw_open
        } else {
            close
        };
        let raw_high = dec(parts[3])?;
        let raw_low = dec(parts[4])?;
        let high = raw_high.max(open).max(close);
        let low = if raw_low > Decimal::ZERO {
            raw_low.min(open).min(close)
        } else {
            open.min(close)
        };
        let lots = parts[5]
            .parse::<i64>()
            .map_err(|_| parse_err(SRC, format!("invalid lots {}", parts[5])))?;
        let volume = lots
            .checked_mul(100)
            .ok_or_else(|| parse_err(SRC, "volume overflow converting lots to shares"))?;
        let amount = dec(parts[6])?;
        if let Some(clean) = normalize_valid_bar(MinuteBar {
            security_id: id,
            trade_date,
            bar_time,
            bar_mins: 1,
            open,
            high,
            low,
            close,
            volume,
            amount,
        }) {
            out.push(clean);
        }
    }
    out.sort_by_key(|b| (b.trade_date, b.bar_time));
    out.dedup_by_key(|b| (b.trade_date, b.bar_time));
    Ok(out)
}

fn eastmoney_secid(id: SecurityId) -> Option<String> {
    let prefix = match id.exchange() {
        Exchange::Sse => "1",
        Exchange::Szse => "0",
        Exchange::Cffex | Exchange::Csi => return None,
    };
    Some(format!("{prefix}.{}", id.code()))
}

fn eastmoney_trends_url(id: SecurityId) -> Option<String> {
    Some(format!(
        "https://{EASTMONEY_TRENDS_HOST}/api/qt/stock/trends2/get?secid={}&fields1=f1,f2,f3,f4,f5,f6&fields2=f51,f52,f53,f54,f55,f56,f57,f58&ndays=5&iscr=0",
        eastmoney_secid(id)?
    ))
}

fn write_day_parquet(path: &Path, mut rows: Vec<MinuteBar>) -> Result<(), IngestError> {
    let parent = path
        .parent()
        .ok_or_else(|| parse_err("intraday", "missing parent dir"))?;
    fs::create_dir_all(parent)?;
    rows.sort_by_key(|b| (b.security_id, b.trade_date, b.bar_time));
    rows.dedup_by_key(|b| (b.security_id, b.trade_date, b.bar_time));
    let tmp = parent.join(format!(
        ".{}.tmp.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("day"),
        std::process::id()
    ));
    let mut writer = MinuteBarParquetWriter::create(&tmp)?;
    writer.write_chunk(&rows)?;
    let _ = writer.finish()?;
    let (byte_size, sha256) = hash_and_size_file(&tmp)?;
    fs::rename(&tmp, path)?;
    sync_dir_for_path(parent)?;
    let meta = SidecarMeta {
        url: path.display().to_string(),
        fetched_at: Utc::now().to_rfc3339(),
        byte_size,
        sha256,
    };
    let meta_target = meta_path(path);
    fs::write(&meta_target, serde_json::to_vec_pretty(&meta)?)?;
    sync_dir_for_path(parent)?;
    Ok(())
}

pub(crate) fn read_cryushio_watermark(raw_root: &Path) -> Option<TradeDate> {
    let path = raw_root.join(CRYUSHIO_RAW_SUBDIR).join("_meta/state.json");
    let bytes = fs::read(path).ok()?;
    let state: CryushioState = serde_json::from_slice(&bytes).ok()?;
    state.bars_1m?.watermark?.parse().ok()
}

pub(crate) fn eligible_stocks(
    securities: &[SecurityInfo],
    cutoff_date: TradeDate,
) -> Vec<SecurityInfo> {
    let start = TradeDate::from_ymd(
        qsuite_core::MINUTE_BAR_START_DATE.0,
        qsuite_core::MINUTE_BAR_START_DATE.1,
        qsuite_core::MINUTE_BAR_START_DATE.2,
    )
    .expect("valid start date");
    securities
        .iter()
        .filter(|s| {
            s.security_type == SecurityType::Stock
                && s.list_date <= cutoff_date
                && s.delist_date.is_none_or(|d| d > start)
        })
        .cloned()
        .collect()
}

/// Fetches raw intraday minute files into `<raw_root>/intraday/`.
///
/// 1. `neigezhu_1m`: permanent historical 1m archive (`2010-01-04..=2026-08-06`).
/// 2. `cryushio_1m`: monthly 1m continuation (`2026-08-07..=watermark`), SHA-256 verified.
/// 3. `eastmoney_1m`: rolling 1–5 trading days past `cryushio_watermark`.
/// 4. `baostock_5m`: fallback only for gap days past `cryushio_watermark` missing `eastmoney_1m`.
#[expect(
    clippy::too_many_arguments,
    reason = "Explicit dependency injection for offline testing of HTTP, BaoStock, calendar, securities, and progress"
)]
pub fn fetch_intraday_raw(
    http: &HttpClient,
    baostock_factory: &mut impl FnMut() -> Result<Box<dyn BaoStockTransport>, IngestError>,
    raw_root: &Path,
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
    cutoff_date: TradeDate,
    options: &IntradayFetchOptions,
    mut progress: impl FnMut(&str),
) -> Result<IntradayFetchReport, IngestError> {
    let mut report = IntradayFetchReport::default();
    let endpoint = options.hf_endpoint.trim_end_matches('/');
    let stocks = eligible_stocks(securities, cutoff_date);
    let nz_max = neigezhu_max_date();
    let cy_min = cryushio_min_date();

    // 1. neigezhu_1m (per-stock, frozen once verified; concurrent streaming downloads)
    let nz_root = raw_root.join(NEIGEZHU_RAW_SUBDIR);
    let mut pending_nz = VecDeque::new();
    for s in &stocks {
        if s.list_date > nz_max {
            continue;
        }
        let ex = match s.exchange {
            Exchange::Sse => "SH",
            Exchange::Szse => "SZ",
            Exchange::Cffex | Exchange::Csi => continue,
        };
        let target = nz_root
            .join(ex)
            .join(format!("{}.parquet", s.security_id.code()));
        if !options.force && verify_local_file(&target, None) {
            report.neigezhu_skipped += 1;
            continue;
        }
        let url = format!(
            "{endpoint}/datasets/{NEIGEZHU_REPO_ID}/resolve/{}/data/stock_1m/{ex}/{}.parquet",
            options.neigezhu_revision,
            s.security_id.code()
        );
        pending_nz.push_back((s.security_id, target, url));
    }
    if !pending_nz.is_empty() {
        let total = pending_nz.len();
        let workers = options.hf_concurrency.clamp(1, 16).min(total);
        progress(&format!(
            "[fetch] neigezhu_1m start pending={total} skipped={} workers={workers}",
            report.neigezhu_skipped
        ));
        let queue = Mutex::new(pending_nz);
        let first_err: Mutex<Option<IngestError>> = Mutex::new(None);
        let abort = AtomicBool::new(false);
        let done = AtomicUsize::new(0);
        let fetched = AtomicUsize::new(0);
        let missing = AtomicUsize::new(0);
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let tx = tx.clone();
                let queue = &queue;
                let first_err = &first_err;
                let abort = &abort;
                let done = &done;
                let fetched = &fetched;
                let missing = &missing;
                scope.spawn(move || {
                    loop {
                        if abort.load(Ordering::Acquire) {
                            break;
                        }
                        let Some((sec_id, target, url)) = queue.lock().unwrap().pop_front() else {
                            break;
                        };
                        match download_atomic_with_meta(
                            http,
                            &url,
                            &target,
                            None,
                            None,
                            true,
                            "neigezhu_1m",
                        ) {
                            Ok(true) => {
                                let f = fetched.fetch_add(1, Ordering::Relaxed) + 1;
                                let d = done.fetch_add(1, Ordering::Relaxed) + 1;
                                if d.is_multiple_of(50) || d == total {
                                    let m = missing.load(Ordering::Relaxed);
                                    let _ = tx.send(format!(
                                        "[fetch] neigezhu_1m [{d}/{total}] fetched={f} missing={m} last={sec_id}"
                                    ));
                                }
                            }
                            Ok(false) => {
                                let m = missing.fetch_add(1, Ordering::Relaxed) + 1;
                                let d = done.fetch_add(1, Ordering::Relaxed) + 1;
                                let _ = tx.send(format!(
                                    "neigezhu_1m missing {sec_id} (404), skipped"
                                ));
                                if d.is_multiple_of(50) || d == total {
                                    let f = fetched.load(Ordering::Relaxed);
                                    let _ = tx.send(format!(
                                        "[fetch] neigezhu_1m [{d}/{total}] fetched={f} missing={m} last={sec_id}"
                                    ));
                                }
                            }
                            Err(e) => {
                                let mut slot = first_err.lock().unwrap();
                                if slot.is_none() {
                                    *slot = Some(e);
                                }
                                abort.store(true, Ordering::Release);
                                break;
                            }
                        }
                    }
                });
            }
            drop(tx);
            for msg in rx {
                progress(&msg);
            }
        });
        if let Some(err) = first_err.into_inner().unwrap() {
            return Err(err);
        }
        report.neigezhu_fetched += fetched.load(Ordering::Relaxed);
    }

    // 2. cryushio_1m (monthly continuation, streamed to disk & SHA-256 verified via manifest.json)
    let cy_root = raw_root.join(CRYUSHIO_RAW_SUBDIR);
    let state_url = format!("{endpoint}/datasets/{CRYUSHIO_REPO_ID}/raw/main/state.json");
    let manifest_url = format!("{endpoint}/datasets/{CRYUSHIO_REPO_ID}/raw/main/manifest.json");
    if cutoff_date >= cy_min {
        if let Some(state_resp) = http.get_optional(&state_url, true)? {
            let state_path = cy_root.join("_meta/state.json");
            write_atomic_with_meta(&state_path, &state_url, &state_resp.body, None)?;
            if let Ok(state) = serde_json::from_slice::<CryushioState>(&state_resp.body) {
                report.cryushio_watermark = state
                    .bars_1m
                    .and_then(|t| t.watermark)
                    .and_then(|w| w.parse().ok());
            }
        }
        if let Some(mf_resp) = http.get_optional(&manifest_url, true)? {
            let mf_path = cy_root.join("_meta/manifest.json");
            write_atomic_with_meta(&mf_path, &manifest_url, &mf_resp.body, None)?;
            let mf: CryushioManifest = serde_json::from_slice(&mf_resp.body)?;
            let start_ym = (cy_min.year(), cy_min.month());
            let end_ym = (cutoff_date.year(), cutoff_date.month());
            for entry in mf.files {
                let Some((year, month)) = parse_cryushio_month_path(&entry.path) else {
                    continue;
                };
                if !(start_ym..=end_ym).contains(&(year, month)) {
                    continue;
                }
                let target =
                    cy_root.join(format!("year={year:04}/month={month:02}/part-0.parquet"));
                if !options.force && verify_local_file(&target, Some(&entry.sha256)) {
                    report.cryushio_skipped += 1;
                    continue;
                }
                let url = format!(
                    "{endpoint}/datasets/{CRYUSHIO_REPO_ID}/resolve/main/base/{}",
                    entry.path
                );
                progress(&format!(
                    "[fetch] cryushio_1m downloading {year:04}-{month:02} ({} bytes)",
                    entry.bytes
                ));
                download_atomic_with_meta(
                    http,
                    &url,
                    &target,
                    Some(entry.bytes),
                    Some(&entry.sha256),
                    false,
                    "cryushio_1m",
                )?;
                progress(&format!(
                    "[fetch] cryushio_1m saved {year:04}-{month:02} ({} bytes)",
                    entry.bytes
                ));
                report.cryushio_fetched += 1;
            }
        }
    }

    // 3. Gap days past cryushio_watermark (at most cutoff_date)
    let watermark = report
        .cryushio_watermark
        .or_else(|| read_cryushio_watermark(raw_root));
    let gap_dates: Vec<TradeDate> = calendar
        .dates()
        .iter()
        .copied()
        .filter(|&d| d >= cy_min && d <= cutoff_date && watermark.is_none_or(|w| d > w))
        .collect();
    if gap_dates.is_empty() {
        return Ok(report);
    }

    let em_root = raw_root.join(EASTMONEY_RAW_SUBDIR);
    let missing_em_dates: Vec<TradeDate> = gap_dates
        .iter()
        .copied()
        .filter(|d| {
            let p = em_root
                .join(format!("{:04}", d.year()))
                .join(format!("{d}.parquet"));
            options.force || !verify_local_file(&p, None)
        })
        .collect();

    if !missing_em_dates.is_empty() {
        let missing_set: BTreeSet<TradeDate> = missing_em_dates.iter().copied().collect();
        let active_tail: Vec<&SecurityInfo> = stocks
            .iter()
            .filter(|s| s.delist_date.is_none_or(|d| d > missing_em_dates[0]))
            .collect();
        let mut by_date: BTreeMap<TradeDate, Vec<MinuteBar>> = BTreeMap::new();
        for s in active_tail {
            let Some(url) = eastmoney_trends_url(s.security_id) else {
                continue;
            };
            let Ok(Some(resp)) = http.get_optional(&url, true) else {
                continue;
            };
            let bars = parse_eastmoney_trends(s.security_id, &resp.body)?;
            for bar in bars {
                if missing_set.contains(&bar.trade_date) {
                    by_date.entry(bar.trade_date).or_default().push(bar);
                }
            }
        }
        for (date, rows) in by_date {
            if !rows.is_empty() {
                let target = em_root
                    .join(format!("{:04}", date.year()))
                    .join(format!("{date}.parquet"));
                write_day_parquet(&target, rows)?;
                report.eastmoney_days_fetched += 1;
            }
        }
    }

    // 4. BaoStock 5m fallback for any gap date still lacking eastmoney_1m
    let bs_root = raw_root.join(BAOSTOCK_5M_RAW_SUBDIR);
    let fallback_dates: Vec<TradeDate> = gap_dates
        .into_iter()
        .filter(|d| {
            let em = em_root
                .join(format!("{:04}", d.year()))
                .join(format!("{d}.parquet"));
            let bs = bs_root
                .join(format!("{:04}", d.year()))
                .join(format!("{d}.parquet"));
            !verify_local_file(&em, None) && (options.force || !verify_local_file(&bs, None))
        })
        .collect();
    if !fallback_dates.is_empty() {
        let mut client = baostock_factory()?;
        let start = fallback_dates[0];
        let end = *fallback_dates.last().unwrap();
        let fb_set: BTreeSet<TradeDate> = fallback_dates.iter().copied().collect();
        let active_fb: Vec<&SecurityInfo> = stocks
            .iter()
            .filter(|s| s.delist_date.is_none_or(|d| d > start))
            .collect();
        let mut by_date: BTreeMap<TradeDate, Vec<MinuteBar>> = BTreeMap::new();
        for s in active_fb {
            let rows = client.query_5m_k(s.security_id, start, end)?;
            for r in rows {
                if !fb_set.contains(&r.trade_date) {
                    continue;
                }
                if let Some(clean) = normalize_valid_bar(MinuteBar {
                    security_id: r.security_id,
                    trade_date: r.trade_date,
                    bar_time: r.bar_time,
                    bar_mins: 5,
                    open: r.open,
                    high: r.high,
                    low: r.low,
                    close: r.close,
                    volume: r.volume,
                    amount: r.amount,
                }) {
                    by_date.entry(clean.trade_date).or_default().push(clean);
                }
            }
        }
        for (date, rows) in by_date {
            if !rows.is_empty() {
                let target = bs_root
                    .join(format!("{:04}", date.year()))
                    .join(format!("{date}.parquet"));
                write_day_parquet(&target, rows)?;
                report.baostock_days_fetched += 1;
            }
        }
    }

    Ok(report)
}

fn parse_cryushio_month_path(rel: &str) -> Option<(i32, u8)> {
    // Expected: "bars_1m/year=2026/month=08/part-0.parquet"
    let rest = rel.strip_prefix("bars_1m/year=")?;
    let (year_s, rest) = rest.split_once("/month=")?;
    let (month_s, file) = rest.split_once('/')?;
    if file != "part-0.parquet" {
        return None;
    }
    let year: i32 = year_s.parse().ok()?;
    let month: u8 = month_s.parse().ok()?;
    (1..=12).contains(&month).then_some((year, month))
}

/// Reads normalized `MinuteBar`s from an optional local override directory (`local_1m_dir` or
/// `local_5m_dir`). Supports both `{SH,SZ}/{code}.parquet` and `{YYYY}/{YYYY-MM-DD}.parquet`.
pub(crate) fn read_local_override_for_month(
    dir: &Path,
    bar_mins: i32,
    year: i32,
    month: u8,
    eligible: &BTreeSet<SecurityId>,
) -> Result<Vec<MinuteBar>, IngestError> {
    let mut out = Vec::new();
    let year_dir = dir.join(format!("{year:04}"));
    if year_dir.is_dir() {
        let prefix = format!("{year:04}-{month:02}-");
        for entry in fs::read_dir(&year_dir)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(&prefix) && name.ends_with(".parquet") {
                for bar in read_minute_bar_parquet(&path)? {
                    if bar.bar_mins == bar_mins
                        && bar.trade_date.year() == year
                        && bar.trade_date.month() == month
                        && eligible.contains(&bar.security_id)
                    {
                        out.push(bar);
                    }
                }
            }
        }
    }
    for ex in ["SH", "SZ"] {
        let ex_dir = dir.join(ex);
        if !ex_dir.is_dir() {
            continue;
        }
        for entry in fs::read_dir(&ex_dir)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some(code) = name.strip_suffix(".parquet") else {
                continue;
            };
            let Ok(id) = format!("{code}.{ex}").parse::<SecurityId>() else {
                continue;
            };
            if !eligible.contains(&id) {
                continue;
            }
            for bar in read_minute_bar_parquet(&path)? {
                if bar.bar_mins == bar_mins
                    && bar.security_id == id
                    && bar.trade_date.year() == year
                    && bar.trade_date.month() == month
                {
                    out.push(bar);
                }
            }
        }
    }
    Ok(out)
}
