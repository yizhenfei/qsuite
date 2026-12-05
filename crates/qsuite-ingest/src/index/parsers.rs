use super::{invalid, tencent_symbol};
use crate::{IngestError, parse_date_opt};
use qsuite_core::{
    Decimal, SecurityId, TradeDate, parse_decimal_exact, round_half_up, to_scaled_i64,
};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawIndexBar {
    pub trade_date: TradeDate,
    pub pre_close: Option<Decimal>,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: i64,
    pub amount: Option<Decimal>,
}

pub(crate) fn decimal(value: &Value) -> Result<Decimal, IngestError> {
    let s = match value {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.trim().to_owned(),
        _ => return Err(invalid(format!("expected decimal, got {value}"))),
    };
    if s.contains(['e', 'E']) {
        Decimal::from_scientific(&s.to_ascii_lowercase()).map_err(|e| invalid(e.to_string()))
    } else {
        Ok(parse_decimal_exact(&s)?)
    }
}
fn scaled(value: &Value, factor: i64) -> Result<Decimal, IngestError> {
    decimal(value)?
        .checked_mul(factor.into())
        .ok_or_else(|| invalid("unit conversion overflow"))
}
fn volume(value: &Value, factor: i64) -> Result<i64, IngestError> {
    Ok(to_scaled_i64(round_half_up(scaled(value, factor)?, 0)?, 0)?)
}
fn previous(close: Decimal, change: Decimal) -> Option<Decimal> {
    close.checked_sub(change).filter(|v| *v > Decimal::ZERO)
}
fn date(v: &Value) -> Result<TradeDate, IngestError> {
    parse_date_opt(v.as_str().unwrap_or_default())?.ok_or_else(|| invalid("missing trade date"))
}
fn parse_rows(
    rows: &[Value],
    parse: impl Fn(&Value) -> Result<RawIndexBar, IngestError>,
) -> Result<Vec<RawIndexBar>, IngestError> {
    let mut bars = rows.iter().map(parse).collect::<Result<Vec<_>, _>>()?;
    bars.sort_by_key(|b| b.trade_date);
    bars.dedup();
    if let Some(pair) = bars.windows(2).find(|p| p[0].trade_date == p[1].trade_date) {
        return Err(invalid(format!(
            "conflicting rows for {}",
            pair[0].trade_date
        )));
    }
    Ok(bars)
}
pub fn parse_csindex_daily_bars(bytes: &[u8]) -> Result<Vec<RawIndexBar>, IngestError> {
    let root: Value = serde_json::from_slice(bytes)?;
    if root["code"] != "200" && root["code"] != 200 {
        return Err(invalid("CSIndex response code"));
    }
    let rows = root["data"]
        .as_array()
        .ok_or_else(|| invalid("missing CSIndex data"))?;
    parse_rows(rows, |r| {
        let close = decimal(&r["close"])?;
        let change = &r["change"];
        let amount = &r["tradingValue"];
        Ok(RawIndexBar {
            trade_date: date(&r["tradeDate"])?,
            open: decimal(&r["open"])?,
            close,
            high: decimal(&r["high"])?,
            low: decimal(&r["low"])?,
            pre_close: if change.is_null() {
                None
            } else {
                previous(close, decimal(change)?)
            },
            volume: volume(&r["tradingVol"], 1)?,
            amount: (!amount.is_null())
                .then(|| scaled(amount, 100_000_000))
                .transpose()?,
        })
    })
}
pub fn parse_sohu_index_daily_bars(bytes: &[u8]) -> Result<Vec<RawIndexBar>, IngestError> {
    let root: Value = serde_json::from_slice(bytes)?;
    let entry = &root[0];
    if entry["status"] != 0 {
        return Ok(Vec::new());
    }
    let rows = entry["hq"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    parse_rows(rows, |r| {
        let close = decimal(&r[2])?;
        Ok(RawIndexBar {
            trade_date: date(&r[0])?,
            open: decimal(&r[1])?,
            close,
            high: decimal(&r[6])?,
            low: decimal(&r[5])?,
            pre_close: decimal(&r[3]).ok().and_then(|v| previous(close, v)),
            volume: volume(&r[7], 100)?,
            amount: Some(scaled(&r[8], 10_000)?),
        })
    })
}
pub fn parse_tencent_index_daily_bars(
    index_id: SecurityId,
    bytes: &[u8],
) -> Result<Vec<RawIndexBar>, IngestError> {
    let text = std::str::from_utf8(bytes).map_err(|e| invalid(e.to_string()))?;
    let start = text
        .find('{')
        .ok_or_else(|| invalid("missing Tencent object"))?;
    let root: Value = serde_json::from_str(text[start..].trim_end().trim_end_matches(';'))?;
    if root["code"] != 0 {
        return Err(invalid("Tencent response code"));
    }
    let data = &root["data"][tencent_symbol(index_id)];
    let rows = data["day"]
        .as_array()
        .or_else(|| data["qfqday"].as_array())
        .ok_or_else(|| invalid("missing Tencent day array"))?;
    parse_rows(rows, |r| {
        Ok(RawIndexBar {
            trade_date: date(&r[0])?,
            open: decimal(&r[1])?,
            close: decimal(&r[2])?,
            high: decimal(&r[3])?,
            low: decimal(&r[4])?,
            pre_close: None,
            volume: volume(&r[5], 100)?,
            amount: None,
        })
    })
}
