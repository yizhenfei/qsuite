pub use super::fetch::fetch_market_corporate_action_raw;
use super::{Result, daily_bar_sources::fixed, invalid};
use crate::{BaoStockDividendRow, parse_date_opt, strip_html_tags};
use qsuite_core::{Decimal, SecurityId, TradeDate, parse_decimal_exact};
use serde_json::Value;
pub const JQKA_HOST: &str = "basic.10jqka.com.cn";
pub const JQKA_MIN_INTERVAL_MS: u64 = 250;
pub const EM_WEB_MIN_INTERVAL_MS: u64 = 250;
pub const EM_FUND_F10_MIN_INTERVAL_MS: u64 = 200;
pub const EM_WEB_HOST: &str = "emweb.securities.eastmoney.com";
pub const EM_FUND_F10_HOST: &str = "fundf10.eastmoney.com";
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawCorporateActionEvent {
    pub source: String,
    pub security_id: SecurityId,
    pub ex_date: TradeDate,
    pub cash_dividend_per_unit: Decimal,
    pub bonus_ratio: Decimal,
    pub rights_ratio: Decimal,
    pub rights_price: Option<Decimal>,
    pub split_multiplier: Option<Decimal>,
}
impl RawCorporateActionEvent {
    fn new(source: &str, security_id: SecurityId, ex_date: TradeDate) -> Self {
        Self {
            source: source.into(),
            security_id,
            ex_date,
            cash_dividend_per_unit: Decimal::ZERO,
            bonus_ratio: Decimal::ZERO,
            rights_ratio: Decimal::ZERO,
            rights_price: None,
            split_multiplier: None,
        }
    }
    fn active(&self) -> bool {
        self.cash_dividend_per_unit > Decimal::ZERO
            || self.bonus_ratio > Decimal::ZERO
            || self.rights_ratio > Decimal::ZERO
            || self.split_multiplier.is_some()
    }
    fn plan(&mut self, text: &str) -> Result<()> {
        let s = text.replace(char::is_whitespace, "");
        let unit = if s.contains("每股") || s.contains("每份") {
            1
        } else {
            10
        };
        let part = |labels: &[&str]| -> Result<Decimal> {
            for label in labels {
                if let Some((_, tail)) = s.split_once(label)
                    && let Some(n) = leading_number(tail)?
                {
                    return fixed(n / Decimal::from(unit), 8);
                }
            }
            Ok(Decimal::ZERO)
        };
        self.cash_dividend_per_unit = part(&[
            "派发现金红利",
            "派现金",
            "派发",
            "派现",
            "派息",
            "派",
            "分红",
        ])?;
        self.bonus_ratio = part(&["送红股", "送股", "送"])? + part(&["转增股本", "转增", "转"])?;
        Ok(())
    }
}
fn leading_number(s: &str) -> Result<Option<Decimal>> {
    let end = s
        .bytes()
        .take_while(|b| b.is_ascii_digit() || *b == b'.')
        .count();
    if end == 0 {
        Ok(None)
    } else {
        Ok(Some(parse_decimal_exact(&s[..end])?))
    }
}
pub(super) fn html(bytes: &[u8]) -> std::borrow::Cow<'_, str> {
    std::str::from_utf8(bytes)
        .map(std::borrow::Cow::Borrowed)
        .unwrap_or_else(|_| encoding_rs::GB18030.decode(bytes).0)
}
fn table<'a>(s: &'a str, id: &str) -> Option<&'a str> {
    let pos = s
        .find(&format!("id=\"{id}\""))
        .or_else(|| s.find(&format!("id='{id}'")))?;
    s[pos..].split_once("</table>").map(|x| x.0)
}
pub(super) fn cells(row: &str, tag: &str) -> Vec<String> {
    row.split(&format!("<{tag}"))
        .skip(1)
        .filter_map(|s| {
            let (_, s) = s.split_once('>')?;
            Some(
                strip_html_tags(s.split_once(&format!("</{tag}>"))?.0)
                    .replace("&nbsp;", "")
                    .trim()
                    .to_owned(),
            )
        })
        .collect()
}
fn amount(s: &str) -> Result<Decimal> {
    match s.trim() {
        "" | "--" | "-" => Ok(Decimal::ZERO),
        v => Ok(parse_decimal_exact(v)?),
    }
}
pub fn parse_sina_corporate_actions(
    id: SecurityId,
    bytes: &[u8],
) -> Result<Vec<RawCorporateActionEvent>> {
    let html = html(bytes);
    let mut events = vec![];
    for (key, rights) in [("sharebonus_1", false), ("sharebonus_2", true)] {
        let section = table(&html, key).ok_or_else(|| invalid(format!("missing {key}")))?;
        for row in section.split("<tr") {
            let r = cells(row, "td");
            let ix = if rights { 4 } else { 5 };
            if r.len() <= ix || !rights && r[4] != "实施" {
                continue;
            }
            let Some(date) = parse_date_opt(&r[ix])? else {
                continue;
            };
            let mut e = RawCorporateActionEvent::new("sina", id, date);
            if rights {
                e.rights_ratio = fixed(amount(&r[1])? / Decimal::TEN, 8)?;
                e.rights_price = Some(amount(&r[2])?)
            } else {
                e.bonus_ratio = fixed((amount(&r[1])? + amount(&r[2])?) / Decimal::TEN, 8)?;
                e.cash_dividend_per_unit = fixed(amount(&r[3])? / Decimal::TEN, 8)?
            }
            if e.active() {
                events.push(e)
            }
        }
    }
    Ok(events)
}
pub fn parse_jqka_corporate_actions(
    id: SecurityId,
    bytes: &[u8],
) -> Result<Vec<RawCorporateActionEvent>> {
    let html = html(bytes);
    let section = table(&html, "bonus_table").ok_or_else(|| invalid("missing bonus_table"))?;
    let mut date_col = None;
    let mut events = vec![];
    for row in section.split("<tr") {
        let headers = cells(row, "th");
        if let Some(i) = headers.iter().position(|s| s.contains("除权除息日")) {
            date_col = Some(i);
            continue;
        }
        let r = cells(row, "td");
        if r.iter().any(|s| s.contains("预案") || s.contains("不分配")) {
            continue;
        }
        if let Some(date) = date_col.and_then(|i| r.get(i)).and_then(|s| s.parse().ok()) {
            let mut e = RawCorporateActionEvent::new("jqka", id, date);
            if let Some(plan) = r.iter().find(|s| s.contains(['派', '送', '转'])) {
                e.plan(plan)?;
                if e.active() {
                    events.push(e)
                }
            }
        }
    }
    Ok(events)
}
pub fn parse_sohu_corporate_actions(
    id: SecurityId,
    bytes: &[u8],
) -> Result<Vec<RawCorporateActionEvent>> {
    let doc = html(bytes);
    let mut recognized = false;
    let mut events = Vec::new();
    for tbl in doc
        .split("<table")
        .skip(1)
        .filter_map(|s| s.split_once("</table>").map(|p| p.0))
    {
        if tbl.contains("分红记录") {
            recognized = true;
            for row in tbl.split("<tr") {
                let r = cells(row, "td");
                if r.len() < 3 || r[0] != "除权除息日" {
                    continue;
                }
                let Some(date) = parse_date_opt(&r[1])? else {
                    continue;
                };
                if r[2].contains("不分配") || r[2].contains("预案") {
                    continue;
                }
                let mut e = RawCorporateActionEvent::new("sohu_div", id, date);
                e.plan(&r[2])?;
                if e.active() {
                    events.push(e);
                }
            }
        } else if tbl.contains("配股记录") {
            recognized = true;
            for row in tbl.split("<tr") {
                let r = cells(row, "td");
                if r.len() < 3 || r[0] != "除权日" {
                    continue;
                }
                let Some(date) = parse_date_opt(&r[1])? else {
                    continue;
                };
                let s = r[2].replace(char::is_whitespace, "");
                let unit = if s.contains("每股") { 1 } else { 10 };
                let Some(ratio) = s
                    .split_once("股配")
                    .or_else(|| s.split_once('配'))
                    .map(|p| p.1)
                    .map(leading_number)
                    .transpose()?
                    .flatten()
                else {
                    continue;
                };
                let mut e = RawCorporateActionEvent::new("sohu_div", id, date);
                e.rights_ratio = fixed(ratio / Decimal::from(unit), 8)?;
                e.rights_price = s
                    .split_once("配股价")
                    .map(|(_, tail)| leading_number(tail))
                    .transpose()?
                    .flatten();
                if e.active() {
                    events.push(e);
                }
            }
        } else if tbl.contains("分配预案") {
            recognized = true;
        }
    }
    if !recognized && !doc.contains("biz_Code") && !doc.contains("暂无") {
        return Err(invalid("missing Sohu dividend table"));
    }
    Ok(events)
}
pub(super) fn empty_fundf10(err: &crate::IngestError) -> bool {
    matches!(err, crate::IngestError::Parse { detail, .. } if detail == "missing fund dividend and split tables")
}
pub fn parse_fundf10_corporate_actions(
    id: SecurityId,
    bytes: &[u8],
) -> Result<Vec<RawCorporateActionEvent>> {
    let html = html(bytes);
    let mut events = vec![];
    let mut recognized = false;
    for tbl in html
        .split("<table")
        .skip(1)
        .filter_map(|s| s.split_once("</table>").map(|p| p.0))
    {
        let Some((tag, contents)) = tbl.split_once('>') else {
            continue;
        };
        let split = contents.contains("拆分折算日");
        if !(tag.trim().is_empty()
            || split && tag.contains("fhxq")
            || !split && tag.contains("cfxq"))
            || !split && !contents.contains("除息日")
        {
            continue;
        }
        recognized = true;
        for row in tbl.split("<tr") {
            let r = cells(row, "td");
            if r.len() < 4 {
                continue;
            }
            let date = r[if split { 1 } else { 2 }].parse()?;
            let mut e = RawCorporateActionEvent::new("fundf10", id, date);
            if split {
                e.split_multiplier = Some(split_ratio(&r[3])?)
            } else {
                e.plan(&r[3])?
            }
            if e.active() {
                events.push(e)
            }
        }
    }
    if !recognized {
        return Err(invalid("missing fund dividend and split tables"));
    }
    Ok(events)
}
fn split_ratio(text: &str) -> Result<Decimal> {
    let tail = text
        .split_once([':', '：'])
        .ok_or_else(|| invalid("missing split ratio"))?
        .1;
    let n = leading_number(tail.trim())?
        .filter(|n| *n > Decimal::ZERO)
        .ok_or_else(|| invalid("invalid split multiplier"))?;
    fixed(n, 8)
}
pub fn parse_pingzhongdata_corporate_actions(
    id: SecurityId,
    bytes: &[u8],
) -> Result<Vec<RawCorporateActionEvent>> {
    let s = std::str::from_utf8(bytes).map_err(|e| invalid(e.to_string()))?;
    let series = s
        .split_once("Data_netWorthTrend")
        .and_then(|p| p.1.split_once('='))
        .and_then(|p| p.1.split_once(';'))
        .ok_or_else(|| invalid("missing net worth trend"))?
        .0;
    let mut events = vec![];
    for r in serde_json::from_str::<Vec<Value>>(series)? {
        let msg = r["unitMoney"].as_str().unwrap_or_default();
        if !msg.contains("分红") && !msg.contains("拆分") {
            continue;
        }
        let ms = r["x"]
            .as_i64()
            .ok_or_else(|| invalid("missing timestamp"))?;
        let days = (i128::from(ms) + 28_800_000).div_euclid(86_400_000);
        let date = TradeDate::from_days_since_epoch(
            days.try_into()
                .map_err(|_| invalid("timestamp out of range"))?,
        )?;
        let mut e = RawCorporateActionEvent::new("pingzhongdata", id, date);
        if msg.contains("拆分") {
            let tail = msg.split_once("折算").map(|p| p.1).unwrap_or(msg);
            // The feed also emits labels without a numerical multiplier.
            let mut numbers = tail
                .split(|c: char| !c.is_ascii_digit() && c != '.')
                .filter(|s| !s.is_empty());
            if let Some(last) = numbers.next_back() {
                let multiplier = parse_decimal_exact(last)?;
                if multiplier > Decimal::ZERO {
                    e.split_multiplier = Some(fixed(multiplier, 8)?);
                }
            }
        } else {
            e.plan(msg)?
        }
        if e.active() {
            events.push(e)
        }
    }
    Ok(events)
}
pub fn parse_baostock_corporate_actions(bytes: &[u8]) -> Result<Vec<RawCorporateActionEvent>> {
    let mut events = vec![];
    for r in serde_json::from_slice::<Vec<BaoStockDividendRow>>(bytes)? {
        if let Some(d) = r.operate_date {
            let mut e = RawCorporateActionEvent::new("baostock_div", r.security_id, d);
            e.bonus_ratio = amount(&r.bonus_note)?;
            e.cash_dividend_per_unit = fixed(r.cash_div_per_share_pre_tax, 8)?;
            e.bonus_ratio = fixed(e.bonus_ratio + r.reserve_to_stock_per_share, 8)?;
            if e.active() {
                events.push(e)
            }
        }
    }
    Ok(events)
}
fn json_amount(r: &Value, key: &str) -> Result<Decimal> {
    if r[key].is_null() {
        Ok(Decimal::ZERO)
    } else {
        crate::index::parsers::decimal(&r[key])
    }
}
fn parse_eastmoney_action_row(
    id: SecurityId,
    source: &str,
    rights: bool,
    r: &Value,
) -> Result<Option<RawCorporateActionEvent>> {
    let key = if rights && source == "eastmoney_bf" {
        "EX_DIVIDEND_DATEE"
    } else {
        "EX_DIVIDEND_DATE"
    };
    let Some(d) = parse_date_opt(r[key].as_str().unwrap_or_default())? else {
        return Ok(None);
    };
    let mut e = RawCorporateActionEvent::new(source, id, d);
    if rights {
        e.rights_ratio = fixed(
            (if source == "eastmoney_bf" {
                let tail = r["EVENT_EXPLAIN"]
                    .as_str()
                    .and_then(|s| s.split_once('配'))
                    .ok_or_else(|| invalid("missing rights plan"))?
                    .1;
                leading_number(tail)?.ok_or_else(|| invalid("missing rights ratio"))?
            } else {
                json_amount(r, "PLACING_RATIO")?
            }) / Decimal::TEN,
            8,
        )?;
        e.rights_price = Some(json_amount(r, "ISSUE_PRICE")?);
    } else if source == "eastmoney_bf" {
        e.plan(r["IMPL_PLAN_PROFILE"].as_str().unwrap_or_default())?;
    } else {
        let bonus = if r["BONUS_IT_RATIO"].is_null() {
            json_amount(r, "BONUS_RATIO")? + json_amount(r, "IT_RATIO")?
        } else {
            json_amount(r, "BONUS_IT_RATIO")?
        };
        e.bonus_ratio = fixed(bonus / Decimal::TEN, 8)?;
        e.cash_dividend_per_unit = fixed(json_amount(r, "PRETAX_BONUS_RMB")? / Decimal::TEN, 8)?;
    }
    Ok(e.active().then_some(e))
}

pub fn parse_eastmoney_corporate_actions(
    id: SecurityId,
    source: &str,
    bytes: &[u8],
) -> Result<Vec<RawCorporateActionEvent>> {
    let root: Value = serde_json::from_slice(bytes)?;
    let groups = match source {
        "eastmoney_bf" => vec![(&root["fhyx"], false), (&root["pgmx"], true)],
        "eastmoney_allot" | "eastmoney_det" => {
            vec![(&root["result"]["data"], source == "eastmoney_allot")]
        }
        _ => return Err(invalid("unknown Eastmoney dataset")),
    };
    let mut events = vec![];
    if root["result"]["pages"].as_u64().is_some_and(|n| n > 1) {
        return Err(invalid("incomplete Eastmoney result pages"));
    }
    for (rows, rights) in groups {
        if !rows.is_array() && !(root["result"].is_null() && root["code"] == 9201) {
            return Err(invalid("missing Eastmoney action rows"));
        }
        for r in rows.as_array().into_iter().flatten() {
            if let Some(event) = parse_eastmoney_action_row(id, source, rights, r)? {
                events.push(event);
            }
        }
    }
    Ok(events)
}

pub fn parse_eastmoney_bulk_corporate_actions(
    source: &str,
    bytes: &[u8],
) -> Result<std::collections::BTreeMap<SecurityId, Vec<RawCorporateActionEvent>>> {
    if !matches!(source, "eastmoney_det" | "eastmoney_allot") {
        return Err(invalid("unknown Eastmoney bulk dataset"));
    }
    let rights = source == "eastmoney_allot";
    let root: Value = serde_json::from_slice(bytes)?;
    let mut out: std::collections::BTreeMap<SecurityId, Vec<RawCorporateActionEvent>> =
        std::collections::BTreeMap::new();
    if root["result"].is_null() && root["code"] == 9201 {
        return Ok(out);
    }
    let rows = root["result"]["data"]
        .as_array()
        .ok_or_else(|| invalid("missing Eastmoney action rows"))?;
    for r in rows {
        let Some(id) = r["SECUCODE"]
            .as_str()
            .and_then(|s| s.parse::<SecurityId>().ok())
        else {
            continue;
        };
        if qsuite_core::infer_stock_board(id).is_err() {
            continue;
        }
        if let Some(event) = parse_eastmoney_action_row(id, source, rights, r)? {
            out.entry(id).or_default().push(event);
        }
    }
    Ok(out)
}
