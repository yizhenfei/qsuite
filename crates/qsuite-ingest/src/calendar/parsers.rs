use std::collections::{BTreeMap, BTreeSet};

use qsuite_core::TradeDate;
use serde_json::Value;

use crate::error::IngestError;

fn parse_err(source: &str, detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: source.to_owned(),
        detail: detail.into(),
    }
}

fn parse_date_rows(source: &str, rows: &[Value]) -> Result<BTreeSet<TradeDate>, IngestError> {
    let mut dates = BTreeSet::new();
    for row in rows {
        let ds = row
            .get(0)
            .and_then(Value::as_str)
            .ok_or_else(|| parse_err(source, "kline row missing date string"))?;
        dates.insert(ds.parse::<TradeDate>()?);
    }
    Ok(dates)
}

/// Parses Sohu `hisHq` JSON response into a set of trading dates.
pub fn parse_sohu_dates(raw_bytes: &[u8]) -> Result<BTreeSet<TradeDate>, IngestError> {
    let text = String::from_utf8_lossy(raw_bytes);
    let root: Value = serde_json::from_str(&text).map_err(|e| parse_err("sohu", e.to_string()))?;
    let entry = root
        .as_array()
        .and_then(|arr| arr.first())
        .ok_or_else(|| parse_err("sohu", "expected non-empty array"))?;
    if entry.get("status").and_then(Value::as_i64) != Some(0) {
        return Err(parse_err("sohu", "non-zero status"));
    }
    let rows = entry
        .get("hq")
        .and_then(Value::as_array)
        .ok_or_else(|| parse_err("sohu", "missing hq array"))?;
    parse_date_rows("sohu", rows)
}

/// Parses Tencent `fqkline/get` response (JSON or JS variable wrapper) into trading dates.
pub fn parse_tencent_dates(raw_bytes: &[u8]) -> Result<BTreeSet<TradeDate>, IngestError> {
    let text = std::str::from_utf8(raw_bytes).map_err(|e| parse_err("tencent", e.to_string()))?;
    let trimmed = text.trim();
    let json_str = match trimmed.find('{') {
        Some(idx) => &trimmed[idx..],
        None => return Err(parse_err("tencent", "missing JSON object")),
    };
    let root: Value =
        serde_json::from_str(json_str).map_err(|e| parse_err("tencent", e.to_string()))?;
    if root.get("code").and_then(Value::as_i64) != Some(0) {
        return Err(parse_err("tencent", "non-zero code"));
    }
    let sh = root
        .get("data")
        .and_then(|d| d.get("sh000001"))
        .ok_or_else(|| parse_err("tencent", "missing data.sh000001"))?;
    let rows = sh
        .get("day")
        .or_else(|| sh.get("qfqday"))
        .and_then(Value::as_array)
        .ok_or_else(|| parse_err("tencent", "missing day/qfqday array"))?;
    parse_date_rows("tencent", rows)
}

/// Parses SZSE official `monthList` JSON response into `date -> is_open` flags.
pub fn parse_szse_month(raw_bytes: &[u8]) -> Result<BTreeMap<TradeDate, bool>, IngestError> {
    let root: Value =
        serde_json::from_slice(raw_bytes).map_err(|e| parse_err("szse", e.to_string()))?;
    let rows = root
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| parse_err("szse", "missing data array"))?;
    let mut out = BTreeMap::new();
    for item in rows {
        let ds = item
            .get("jyrq")
            .and_then(Value::as_str)
            .ok_or_else(|| parse_err("szse", "missing jyrq"))?;
        let flag = match item.get("jybz").and_then(Value::as_str) {
            Some("1") => true,
            Some("0") => false,
            other => return Err(parse_err("szse", format!("invalid jybz: {other:?}"))),
        };
        out.insert(ds.parse::<TradeDate>()?, flag);
    }
    Ok(out)
}
