use super::{invalid, tencent_symbol};
use crate::{IngestError, parse_date_opt};
use qsuite_core::{
    Decimal, PRICE_SCALE, SecurityId, TradeDate, etf_tick_size, parse_decimal_exact, round_half_up,
    to_scaled_i64,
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
        Value::String(s) => return decimal_text(s),
        _ => return Err(invalid(format!("expected decimal, got {value}"))),
    };
    decimal_text(&s)
}
fn decimal_text(s: &str) -> Result<Decimal, IngestError> {
    let s = s.trim();
    if s.contains(['e', 'E']) {
        Decimal::from_scientific(&s.to_ascii_lowercase()).map_err(|e| invalid(e.to_string()))
    } else {
        Ok(parse_decimal_exact(s)?)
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
    date_text(v.as_str().unwrap_or_default())
}
fn date_text(s: &str) -> Result<TradeDate, IngestError> {
    parse_date_opt(s)?.ok_or_else(|| invalid("missing trade date"))
}
fn parse_rows<'a>(
    rows: impl IntoIterator<Item = &'a Value>,
    parse: impl Fn(&Value) -> Result<RawIndexBar, IngestError>,
) -> Result<Vec<RawIndexBar>, IngestError> {
    let mut bars = rows.into_iter().map(parse).collect::<Result<Vec<_>, _>>()?;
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
    parse_csindex_daily_bars_impl(bytes, false)
}

/// Parses CSIndex `index-perf` JSON while tolerating close-only total-return series
/// whose intraday `open`/`high`/`low` fields are `null` (or non-positive).
pub fn parse_csindex_daily_bars_allow_close_only(
    bytes: &[u8],
) -> Result<Vec<RawIndexBar>, IngestError> {
    parse_csindex_daily_bars_impl(bytes, true)
}

fn parse_csindex_daily_bars_impl(
    bytes: &[u8],
    allow_close_only: bool,
) -> Result<Vec<RawIndexBar>, IngestError> {
    let root: Value = serde_json::from_slice(bytes)?;
    if root["code"] != "200" && root["code"] != 200 {
        return Err(invalid("CSIndex response code"));
    }
    let rows = root["data"]
        .as_array()
        .ok_or_else(|| invalid("missing CSIndex data"))?;
    let rows = rows.iter().filter(|row| {
        if allow_close_only {
            row.get("close").is_some_and(|v| !v.is_null())
        } else {
            !["open", "high", "low", "close", "tradingVol"]
                .iter()
                .any(|field| row.get(*field).is_some_and(Value::is_null))
        }
    });
    let mut parsed = parse_rows(rows, |r| {
        let close = decimal(&r["close"])?;
        if allow_close_only && close <= Decimal::ZERO {
            return Ok(RawIndexBar {
                trade_date: date(&r["tradeDate"])?,
                open: Decimal::ZERO,
                close,
                high: Decimal::ZERO,
                low: Decimal::ZERO,
                pre_close: None,
                volume: 0,
                amount: Some(Decimal::ZERO),
            });
        }
        let change = &r["change"];
        let amount = &r["tradingValue"];
        let opt_price = |v: &Value| -> Result<Decimal, IngestError> {
            if v.is_null() {
                Ok(if allow_close_only {
                    close
                } else {
                    Decimal::ZERO
                })
            } else {
                let p = decimal(v)?;
                Ok(if allow_close_only && p <= Decimal::ZERO {
                    close
                } else {
                    p
                })
            }
        };
        let open = opt_price(&r["open"])?;
        let mut high = opt_price(&r["high"])?;
        let mut low = opt_price(&r["low"])?;
        if allow_close_only {
            high = high.max(open).max(close);
            low = low.min(open).min(close);
        }
        let vol = if r["tradingVol"].is_null() {
            if allow_close_only { 0 } else { -1 }
        } else {
            volume(&r["tradingVol"], 1)?
        };
        let amt = if amount.is_null() {
            allow_close_only.then_some(Decimal::ZERO)
        } else {
            Some(scaled(amount, 100_000_000)?)
        };
        Ok(RawIndexBar {
            trade_date: date(&r["tradeDate"])?,
            open,
            close,
            high,
            low,
            pre_close: if change.is_null() {
                None
            } else {
                previous(close, decimal(change)?)
            },
            volume: vol,
            amount: amt,
        })
    })?;
    if allow_close_only {
        parsed.retain(|bar| bar.close > Decimal::ZERO);
    }
    Ok(parsed)
}
pub fn parse_eastmoney_index_daily_bars(bytes: &[u8]) -> Result<Vec<RawIndexBar>, IngestError> {
    let root: Value = serde_json::from_slice(bytes)?;
    let rows = root["data"]["klines"]
        .as_array()
        .ok_or_else(|| invalid("missing EastMoney klines"))?;
    parse_rows(rows, |row| {
        let line = row
            .as_str()
            .ok_or_else(|| invalid("expected EastMoney kline string"))?;
        let fields: Vec<_> = line.split(',').collect();
        let [date, open, close, high, low, lots, amount] = fields.as_slice() else {
            return Err(invalid("expected seven EastMoney kline fields"));
        };
        let shares = decimal_text(lots)?
            .checked_mul(100.into())
            .ok_or_else(|| invalid("unit conversion overflow"))?;
        Ok(RawIndexBar {
            trade_date: date_text(date)?,
            pre_close: None,
            open: decimal_text(open)?,
            high: decimal_text(high)?,
            low: decimal_text(low)?,
            close: decimal_text(close)?,
            volume: to_scaled_i64(shares, 0)?,
            amount: Some(decimal_text(amount)?),
        })
    })
}
pub fn parse_sohu_index_daily_bars(bytes: &[u8]) -> Result<Vec<RawIndexBar>, IngestError> {
    parse_sohu_daily_bars(bytes, false)
}

pub(crate) fn parse_sohu_etf_archive_bars(bytes: &[u8]) -> Result<Vec<RawIndexBar>, IngestError> {
    parse_sohu_daily_bars(bytes, true)
}

fn parse_sohu_daily_bars(
    bytes: &[u8],
    reconcile_etf_rounding: bool,
) -> Result<Vec<RawIndexBar>, IngestError> {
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
        let mut bar = RawIndexBar {
            trade_date: date(&r[0])?,
            open: decimal(&r[1])?,
            close,
            high: decimal(&r[6])?,
            low: decimal(&r[5])?,
            pre_close: decimal(&r[3]).ok().and_then(|v| previous(close, v)),
            volume: volume(&r[7], 100)?,
            amount: Some(scaled(&r[8], 10_000)?),
        };
        if reconcile_etf_rounding {
            reconcile_sohu_etf_rounding(
                &mut bar,
                decimal(&r[7])?.scale(),
                decimal(&r[8])?.scale(),
            )?;
        }
        Ok(bar)
    })
}

fn reconcile_sohu_etf_rounding(
    bar: &mut RawIndexBar,
    lot_scale: u32,
    amount_scale: u32,
) -> Result<(), IngestError> {
    let amount = bar.amount.unwrap_or_default();
    let shares = Decimal::from(bar.volume);
    let tick = etf_tick_size();
    let low = bar.low * Decimal::new(995, 3) - tick;
    let high = bar.high * Decimal::new(1005, 3) + tick;
    if shares < Decimal::ZERO || amount < Decimal::ZERO || low <= Decimal::ZERO || high < low {
        return Ok(());
    }
    if (low * shares..=high * shares).contains(&amount) {
        return Ok(());
    }

    let half_volume_step = Decimal::new(50, lot_scale);
    let half_amount_step = Decimal::new(5_000, amount_scale);
    let min_reported_shares = (shares - half_volume_step).ceil().max(Decimal::ONE);
    let max_reported_shares = (shares + half_volume_step).floor();
    for (low, high) in [(bar.low, bar.high), (low, high)] {
        let min_shares = ((amount - half_amount_step) / high)
            .ceil()
            .max(min_reported_shares);
        let max_shares = ((amount + half_amount_step) / low)
            .floor()
            .min(max_reported_shares);
        if min_shares <= max_shares {
            let shares = shares.clamp(min_shares, max_shares);
            bar.volume = to_scaled_i64(shares, 0)?;
            bar.amount = Some(round_half_up(
                amount.clamp(low * shares, high * shares),
                PRICE_SCALE,
            )?);
            break;
        }
    }
    Ok(())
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

#[cfg(test)]
mod csindex_tests {
    use super::*;

    #[test]
    fn skips_null_ohlc_and_volume_but_keeps_optional_fields() {
        let raw = br#"{"code":200,"data":[
            {"tradeDate":"20260105","open":null,"high":null,"low":null,"close":100,
             "change":null,"tradingVol":1000,"tradingValue":1},
            {"tradeDate":"20260106","open":100,"high":101,"low":99,"close":100,
             "change":0,"tradingVol":null,"tradingValue":1},
            {"tradeDate":"20260107","open":100,"high":101,"low":99,"close":100,
             "change":null,"tradingVol":1000,"tradingValue":null}
        ]}"#;
        let [bar]: [RawIndexBar; 1] = parse_csindex_daily_bars(raw).unwrap().try_into().unwrap();
        assert_eq!(bar.trade_date, "2026-01-07".parse().unwrap());
        assert_eq!(bar.close, Decimal::from(100));
        assert_eq!(bar.volume, 1000);
        assert_eq!(bar.pre_close, None);
        assert_eq!(bar.amount, None);
    }
}

#[cfg(test)]
mod sohu_archive_tests {
    use super::*;

    #[test]
    fn etf_archive_reconciles_within_reported_rounding_steps() {
        let raw = br#"[{"status":0,"hq":[
            ["2025-01-17","1.072","1.072","0.008","","1.072","1.072","1","0.011"],
            ["2025-01-20","4.129","4.129","0.004","","4.129","4.129","0","0.019"],
            ["2025-01-21","1.072","1.072","0","","1.072","1.072","1","0.123"]
        ]}]"#;
        let rows = parse_sohu_etf_archive_bars(raw).unwrap();
        assert_eq!(
            (rows[0].volume, rows[0].amount),
            (100, Some(Decimal::new(1072, 1)))
        );
        assert_eq!(rows[1].volume, 45);
        assert_eq!(rows[1].amount, Some(Decimal::new(185805, 3)));
        assert_eq!(
            (rows[2].volume, rows[2].amount),
            (100, Some(Decimal::from(1230)))
        );
    }
}
