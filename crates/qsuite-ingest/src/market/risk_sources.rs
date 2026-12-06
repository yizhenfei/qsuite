pub use super::fetch::fetch_market_risk_history_raw;
use super::{
    DelistingPatch, RawMarketBar, Result, SecurityRegimePatch, SecuritySeed,
    corporate_action_sources::{cells, html},
    invalid, special,
};
use crate::AuditLog;
use qsuite_core::{RiskStatus, SecurityId, SecurityType, TradeDate, TradingCalendar};
use std::collections::{BTreeMap, BTreeSet};
pub fn parse_former_names_eastmoney(bytes: &[u8]) -> Result<Vec<String>> {
    let v: serde_json::Value = serde_json::from_slice(bytes)?;
    let row = v["jbzl"]
        .get(0)
        .ok_or_else(|| invalid("missing company profile"))?;
    Ok(names(row["FORMERNAME"].as_str().unwrap_or_default()))
}
pub fn parse_former_names_eastmoney_bulk(
    bytes: &[u8],
) -> Result<BTreeMap<SecurityId, Vec<String>>> {
    let root: serde_json::Value = serde_json::from_slice(bytes)?;
    let rows = root["result"]["data"]
        .as_array()
        .ok_or_else(|| invalid("missing Eastmoney orginfo rows"))?;
    let mut out = BTreeMap::new();
    for row in rows {
        let Some(id) = row["SECUCODE"]
            .as_str()
            .and_then(|s| s.parse::<SecurityId>().ok())
        else {
            continue;
        };
        if qsuite_core::infer_stock_board(id).is_err() {
            continue;
        }
        out.insert(id, names(row["FORMERNAME"].as_str().unwrap_or_default()));
    }
    Ok(out)
}
fn names(s: &str) -> Vec<String> {
    s.split([',', '，', ';', '；', '、', '→', '>', '|'])
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "--")
        .map(str::to_owned)
        .collect()
}
pub fn parse_former_names_sina(bytes: &[u8]) -> Result<Vec<String>> {
    for row in html(bytes)
        .replace("<br>", "|")
        .replace("<br/>", "|")
        .replace("<br />", "|")
        .split("<tr")
    {
        let fields = cells(row, "td");
        for p in fields.windows(2) {
            if p[0].contains("曾用") || p[0].contains("历史简称") || p[0].contains("简称更名历史")
            {
                return Ok(names(&p[1]));
            }
        }
    }
    Ok(vec![])
}
pub fn has_historical_risk_name(names: &[String]) -> bool {
    names.iter().any(|name| {
        let n = name.to_uppercase();
        n.contains("ST") || n.starts_with("PT") || n.contains('退')
    })
}
pub fn extract_st_dates_from_baostock(bars: &[RawMarketBar]) -> BTreeSet<TradeDate> {
    bars.iter()
        .filter(|b| b.is_st == Some(true))
        .map(|b| b.trade_date)
        .collect()
}
pub fn compute_delisting_arrangement_dates(
    sec: &SecuritySeed,
    calendar: &TradingCalendar,
    notice_start: Option<TradeDate>,
) -> BTreeSet<TradeDate> {
    let Some(end) = sec
        .delist_date
        .filter(|_| sec.security_type == SecurityType::Stock)
    else {
        return BTreeSet::new();
    };
    let count = if notice_start.is_some() {
        usize::MAX
    } else if end.year() < 2022 {
        30
    } else {
        15
    };
    calendar
        .dates()
        .iter()
        .rev()
        .copied()
        .filter(|d| *d < end && *d >= sec.list_date && notice_start.is_none_or(|s| *d >= s))
        .take(count)
        .collect()
}

pub fn resolve_delisting_arrangement_dates(
    sec: &SecuritySeed,
    calendar: &TradingCalendar,
    cutoff: TradeDate,
    bars: &BTreeMap<TradeDate, RawMarketBar>,
    regime_patch: Option<&SecurityRegimePatch>,
    notice_start: Option<TradeDate>,
    mut audit: Option<&mut AuditLog>,
) -> Result<BTreeSet<TradeDate>> {
    let Some(end) = sec
        .delist_date
        .filter(|_| sec.security_type == SecurityType::Stock)
    else {
        return Ok(BTreeSet::new());
    };
    let id = sec.security_id.to_string();
    if let Some(patch) = regime_patch.and_then(|p| p.delisting.as_ref()) {
        return match patch {
            DelistingPatch::NoArrangement { reason } => {
                if sec.list_date <= cutoff {
                    special(
                        audit.as_deref_mut(),
                        "risk_status",
                        &id,
                        "patch_delisting_none",
                        reason,
                    )?;
                }
                Ok(BTreeSet::new())
            }
            DelistingPatch::StartDate { start_date, reason } => {
                if *start_date <= cutoff {
                    special(
                        audit.as_deref_mut(),
                        "risk_status",
                        &id,
                        "patch_delisting_start",
                        format!("{start_date}: {reason}"),
                    )?;
                }
                Ok(calendar
                    .dates()
                    .iter()
                    .copied()
                    .filter(|d| *d >= (*start_date).max(sec.list_date) && *d < end)
                    .collect())
            }
        };
    }
    if let Some(start) = notice_start {
        return Ok(calendar
            .dates()
            .iter()
            .copied()
            .filter(|d| *d >= start.max(sec.list_date) && *d < end)
            .collect());
    }
    if end.to_ymd() < (2012, 7, 1) {
        return Ok(BTreeSet::new());
    }
    let limit = if end.year() < 2022 { 30 } else { 15 };
    let mut traded = 0usize;
    let mut start_date = None;
    let mut trailing = 0;
    let mut last_close = None;
    let mut pre_start_suspension = 0;
    for &d in calendar
        .dates()
        .iter()
        .rev()
        .filter(|d| **d < end && **d >= sec.list_date)
    {
        if let Some(r) = bars.get(&d).filter(|r| !r.is_suspended() && r.volume > 0) {
            if traded == limit {
                break;
            }
            last_close.get_or_insert(r.close);
            traded += 1;
            start_date = Some(d);
        } else if traded == 0 {
            trailing += 1;
        } else if traded == limit {
            pre_start_suspension += 1;
        }
    }
    let Some(start) = start_date else {
        return Ok(BTreeSet::new());
    };
    if pre_start_suspension == 0
        && bars.range(sec.list_date..start).rev().any(|(day, bar)| {
            !bar.is_suspended() && bar.volume > 0 && calendar.dates().binary_search(day).is_ok()
        })
    {
        return Ok(BTreeSet::new());
    }
    if end <= cutoff {
        if trailing > 10
            || (end.to_ymd() >= (2020, 1, 1)
                && pre_start_suspension == 0
                && last_close.is_some_and(|close| close < qsuite_core::Decimal::ONE))
        {
            return Ok(BTreeSet::new());
        }
        special(
            audit,
            "risk_status",
            &id,
            "delisting_arrangement_countback",
            end,
        )?;
    }
    Ok(calendar
        .dates()
        .iter()
        .copied()
        .filter(|d| *d >= start && *d < end)
        .collect())
}
pub fn resolve_daily_risk_status_map(
    sec: &SecuritySeed,
    calendar: &TradingCalendar,
    st_dates: &BTreeSet<TradeDate>,
    delisting_dates: &BTreeSet<TradeDate>,
) -> BTreeMap<TradeDate, RiskStatus> {
    calendar
        .dates()
        .iter()
        .copied()
        .filter(|d| *d >= sec.list_date && sec.delist_date.is_none_or(|e| *d < e))
        .map(|d| {
            (
                d,
                if sec.security_type == SecurityType::Etf {
                    RiskStatus::Normal
                } else if delisting_dates.contains(&d) {
                    RiskStatus::Delisting
                } else if st_dates.contains(&d) {
                    RiskStatus::St
                } else {
                    RiskStatus::Normal
                },
            )
        })
        .collect()
}
pub fn parse_delisting_notice_start(bytes: &[u8]) -> Result<Option<TradeDate>> {
    let s = crate::strip_html_tags(&html(bytes)).replace(char::is_whitespace, "");
    for (prefix, suffix) in [
        ("进入退市整理期交易起始日为", ""),
        ("退市整理期的起始日为", ""),
        ("自", "起进入退市整理期"),
    ] {
        for (_, tail) in s.match_indices(prefix).map(|(i, p)| (i, &s[i + p.len()..])) {
            if let Some((y, t)) = tail.split_once('年')
                && y.len() == 4
                && let Some((m, t)) = t.split_once('月')
                && let Some((d, t)) = t.split_once('日')
                && t.starts_with(suffix)
                && let (Ok(y), Ok(m), Ok(d)) = (y.parse(), m.parse(), d.parse())
            {
                return Ok(Some(TradeDate::from_ymd(y, m, d)?));
            }
        }
    }
    Ok(None)
}
