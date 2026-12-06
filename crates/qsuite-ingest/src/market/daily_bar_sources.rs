pub use super::fetch::fetch_market_daily_bar_raw;
pub use super::klc::decode_sina_klc_bars;
use super::{Result, invalid};
use crate::{
    BaoStockDailyBar, RawIndexBar, parse_date_opt, parse_sohu_index_daily_bars,
    parse_tencent_index_daily_bars,
};
use qsuite_core::{
    Decimal, SecurityId, TradeDate, TradeStatus, from_scaled_i64, round_half_up, to_scaled_i64,
};
use serde_json::Value;
pub const YUNHQ_HOST: &str = "yunhq.sse.com.cn";
pub const YUNHQ_MIN_INTERVAL_MS: u64 = 500;
pub const SINA_KLC_HOST: &str = "finance.sina.com.cn";
pub const SINA_KLC_MIN_INTERVAL_MS: u64 = 300;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawMarketBar {
    pub trade_date: TradeDate,
    pub pre_close: Option<Decimal>,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: i64,
    pub amount: Option<Decimal>,
    pub trade_status: Option<TradeStatus>,
    pub is_st: Option<bool>,
}
impl RawMarketBar {
    pub(super) fn is_suspended(&self) -> bool {
        self.trade_status == Some(TradeStatus::Suspended)
            && !(self.volume > 0 && self.amount.is_some_and(|a| a > Decimal::ZERO))
    }
}
pub(super) fn fixed(v: Decimal, scale: u32) -> Result<Decimal> {
    Ok(from_scaled_i64(
        to_scaled_i64(round_half_up(v, scale)?, scale)?,
        scale,
    )?)
}
fn convert(b: RawIndexBar) -> Result<RawMarketBar> {
    Ok(RawMarketBar {
        trade_date: b.trade_date,
        pre_close: b.pre_close.map(|v| fixed(v, 4)).transpose()?,
        open: fixed(b.open, 4)?,
        high: fixed(b.high, 4)?,
        low: fixed(b.low, 4)?,
        close: fixed(b.close, 4)?,
        amount: b.amount.map(|v| fixed(v, 4)).transpose()?,
        volume: b.volume,
        trade_status: None,
        is_st: None,
    })
}
pub fn parse_baostock_market_bars(bytes: &[u8]) -> Result<Vec<RawMarketBar>> {
    serde_json::from_slice::<Vec<BaoStockDailyBar>>(bytes)?
        .into_iter()
        .map(|b| {
            Ok(RawMarketBar {
                trade_date: b.trade_date,
                pre_close: Some(fixed(b.pre_close, 4)?),
                open: fixed(b.open, 4)?,
                high: fixed(b.high, 4)?,
                low: fixed(b.low, 4)?,
                close: fixed(b.close, 4)?,
                volume: b.volume,
                amount: Some(fixed(b.amount, 4)?),
                trade_status: Some(b.trade_status),
                is_st: Some(b.is_st),
            })
        })
        .collect()
}
pub fn parse_sohu_market_bars(bytes: &[u8]) -> Result<Vec<RawMarketBar>> {
    parse_sohu_index_daily_bars(bytes)?
        .into_iter()
        .map(convert)
        .collect()
}
pub fn parse_tencent_market_bars(id: SecurityId, bytes: &[u8]) -> Result<Vec<RawMarketBar>> {
    parse_tencent_index_daily_bars(id, bytes)?
        .into_iter()
        .map(convert)
        .collect()
}
pub fn parse_tencent_qfq_hints(id: SecurityId, bytes: &[u8]) -> Result<Vec<(TradeDate, Value)>> {
    let text = std::str::from_utf8(bytes).map_err(|e| invalid(e.to_string()))?;
    let (_, json) = text.split_at(
        text.find('{')
            .ok_or_else(|| invalid("missing Tencent object"))?,
    );
    let root: Value = serde_json::from_str(json.trim_end().trim_end_matches(';'))?;
    let data = &root["data"][crate::index::tencent_symbol(id)];
    let mut hints = vec![];
    for key in ["day", "qfqday"] {
        for r in data[key].as_array().into_iter().flatten() {
            if let Some(tail) = r.as_array().and_then(|v| v.get(6..)) {
                for v in tail
                    .iter()
                    .filter(|v| v.is_object() || v.as_str().is_some_and(|s| !s.is_empty()))
                {
                    hints.push((r[0].as_str().unwrap_or("").parse()?, v.clone()))
                }
            }
        }
    }
    Ok(hints)
}
pub fn parse_sse_yunhq_bars(bytes: &[u8]) -> Result<Vec<RawMarketBar>> {
    let root: Value = serde_json::from_slice(bytes)?;
    root["kline"]
        .as_array()
        .ok_or_else(|| invalid("missing kline"))?
        .iter()
        .map(|r| {
            let number = |i: usize| crate::index::parsers::decimal(&r[i]);
            let d = r[0].to_string();
            convert(RawIndexBar {
                trade_date: parse_date_opt(r[0].as_str().unwrap_or(&d))?
                    .ok_or_else(|| invalid("missing date"))?,
                open: number(1)?,
                high: number(2)?,
                low: number(3)?,
                close: number(4)?,
                volume: to_scaled_i64(number(5)?, 0)?,
                amount: Some(number(6)?),
                pre_close: None,
            })
        })
        .collect()
}

pub(crate) fn sse_yunhq_url(code: &str) -> String {
    format!("https://{YUNHQ_HOST}:32042/v1/sh1/dayk/{code}?begin=0&end=-1")
}

pub(crate) fn etf_archive(
    cache: &crate::RawCache,
    id: SecurityId,
    fetch: Option<(&crate::HttpClient, TradeDate, bool)>,
) -> Result<Option<(&'static str, Vec<RawMarketBar>)>> {
    let exchange = if id.exchange() == qsuite_core::Exchange::Szse {
        let path = format!("market/daily_bar/szse_archive/{id}.json");
        super::read_optional(cache, &path)?
            .as_deref()
            .map(parse_baostock_market_bars)
            .transpose()?
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    for source in ["sse_yunhq", "sohu", "sohu_hishq", "sina_klc"] {
        if source == "sse_yunhq" && id.exchange() != qsuite_core::Exchange::Sse {
            continue;
        }
        let path = if source == "sohu_hishq" {
            crate::sohu_delisted_etf_rel(id)
        } else {
            format!("market/daily_bar/{source}/{id}.json")
        };
        let bytes = if let Some((http, end, _)) =
            fetch.filter(|&(_, _, force)| source != "sohu" && (force || !cache.is_valid(&path)))
        {
            let symbol = crate::index::tencent_symbol(id);
            let url = match source {
                "sse_yunhq" => sse_yunhq_url(id.code()),
                "sohu_hishq" => crate::sohu_delisted_etf_url(id.code(), end),
                _ => {
                    format!("https://{SINA_KLC_HOST}/realstock/company/{symbol}/hisdata/klc_kl.js")
                }
            };
            let Some(r) = http.get_optional(&url, true)? else {
                continue;
            };
            cache.write(&path, &url, r.status, &r.body)?;
            r.body
        } else if let Some(bytes) = super::read_optional(cache, &path)? {
            bytes
        } else {
            continue;
        };
        let rows = match source {
            "sse_yunhq" => parse_sse_yunhq_bars(&bytes),
            "sina_klc" => decode_sina_klc_bars(&bytes),
            _ => crate::index::parse_sohu_etf_archive_bars(&bytes)?
                .into_iter()
                .map(convert)
                .collect(),
        }?;
        if !rows.is_empty() && !exchange.is_empty() {
            let merged: std::collections::BTreeMap<_, _> = rows
                .into_iter()
                .chain(exchange)
                .map(|row| (row.trade_date, row))
                .collect();
            return Ok(Some(("szse_archive", merged.into_values().collect())));
        }
        if !rows.is_empty() {
            return Ok(Some((source, rows)));
        }
    }
    Ok((!exchange.is_empty()).then_some(("szse_archive", exchange)))
}
