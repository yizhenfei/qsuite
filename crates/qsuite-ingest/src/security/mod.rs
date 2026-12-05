use std::collections::{BTreeMap, btree_map::Entry};

use chrono::{Datelike, NaiveDate};
use qsuite_core::{Board, Exchange, SecurityId, SecurityType, TradeDate};
use serde_json::Value;

use crate::{HttpClient, IngestError, RawCache};

mod build;
pub use build::*;
pub mod eastmoney;
pub mod etf_classify;
pub mod sina;
pub mod sse;
pub mod szse;
pub use eastmoney::*;
pub use etf_classify::*;
pub use sina::*;
pub use sse::*;
pub use szse::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSecurityRecord {
    pub security_id: SecurityId,
    pub security_type: SecurityType,
    pub exchange: Exchange,
    pub board: Board,
    pub display_name: String,
    pub list_date: Option<TradeDate>,
    pub delist_date: Option<TradeDate>,
    pub category_hint: Option<String>,
    pub index_hint: Option<String>,
    pub is_limit_20_etf: bool,
}

impl RawSecurityRecord {
    fn new(id: SecurityId, board: Board, name: String, listed: &str) -> Result<Self, IngestError> {
        Ok(Self {
            security_id: id,
            security_type: if board == Board::Etf {
                SecurityType::Etf
            } else {
                SecurityType::Stock
            },
            exchange: id.exchange(),
            board,
            display_name: name,
            list_date: parse_date_opt(listed)?,
            delist_date: None,
            category_hint: None,
            index_hint: None,
            is_limit_20_etf: false,
        })
    }

    fn fill_missing(&mut self, other: Self) {
        self.list_date = self.list_date.or(other.list_date);
        self.delist_date = self.delist_date.or(other.delist_date);
        self.category_hint = self.category_hint.take().or(other.category_hint);
        self.index_hint = self.index_hint.take().or(other.index_hint);
        if self.display_name.is_empty() {
            self.display_name = other.display_name;
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExchangeSecurityFetchReport {
    pub datasets_fetched: usize,
    pub pages_fetched: usize,
}

pub fn parse_date_opt(raw: &str) -> Result<Option<TradeDate>, IngestError> {
    let raw = raw.split_whitespace().next().unwrap_or("");
    if raw.is_empty() || raw.bytes().all(|b| b == b'-') {
        return Ok(None);
    }
    const COMPACT_DATE_LEN: usize = 8;
    if raw.len() == COMPACT_DATE_LEN && raw.bytes().all(|b| b.is_ascii_digit()) {
        let d = NaiveDate::parse_from_str(raw, "%Y%m%d")
            .map_err(|e| parse_error("listing date", format!("{raw}: {e}")))?;
        return Ok(Some(TradeDate::from_ymd(
            d.year(),
            d.month() as u8,
            d.day() as u8,
        )?));
    }
    Ok(Some(raw.parse()?))
}

pub fn strip_html_tags(raw: &str) -> String {
    let mut in_tag = false;
    let text: String = raw
        .chars()
        .filter(|&c| match c {
            '<' => {
                in_tag = true;
                false
            }
            '>' if in_tag => {
                in_tag = false;
                false
            }
            _ => !in_tag,
        })
        .collect();
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn parse_error(source: &str, detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: source.into(),
        detail: detail.into(),
    }
}

fn field<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or_default().trim()
}

fn optional(raw: &str) -> Option<String> {
    (!raw.is_empty()).then(|| raw.to_owned())
}

fn count(value: &Value, key: &str) -> Result<usize, IngestError> {
    value
        .as_u64()
        .and_then(|n| n.try_into().ok())
        .or_else(|| value.as_str()?.trim().parse().ok())
        .ok_or_else(|| parse_error(key, format!("invalid count {value}")))
}

fn fetch_list(
    client: &HttpClient,
    cache: &RawCache,
    rel: &str,
    url: &str,
    referer: &str,
) -> Result<usize, IngestError> {
    let response = client.get_bytes(url, &[("Referer", referer)])?;
    cache.write(rel, url, response.status, &response.body)?;
    Ok(1)
}

fn fetch_pages(
    client: &HttpClient,
    cache: &RawCache,
    rel: &str,
    referer: &str,
    max: usize,
    page_url: impl Fn(usize) -> String,
    page_count: impl FnOnce(&Value) -> Result<usize, IngestError>,
) -> Result<usize, IngestError> {
    fetch_pages_with_progress(
        client,
        cache,
        (rel, referer),
        max,
        page_url,
        page_count,
        |_, _| {},
    )
}

pub(super) fn fetch_pages_with_progress(
    client: &HttpClient,
    cache: &RawCache,
    (rel, referer): (&str, &str),
    max: usize,
    page_url: impl Fn(usize) -> String,
    page_count: impl FnOnce(&Value) -> Result<usize, IngestError>,
    mut on_page: impl FnMut(usize, usize),
) -> Result<usize, IngestError> {
    let get = |url: &str| -> Result<(Value, u16), IngestError> {
        let response = client.get_bytes(url, &[("Referer", referer)])?;
        Ok((serde_json::from_slice(&response.body)?, response.status))
    };
    let url = page_url(1);
    let (first, mut status) = get(&url)?;
    let n = page_count(&first)?.max(1);
    if n > max {
        return Err(parse_error(rel, format!("page count {n} exceeds {max}")));
    }
    on_page(1, n);
    let mut pages = vec![first];
    for page in 2..=n {
        let (value, next_status) = get(&page_url(page))?;
        pages.push(value);
        status = next_status;
        on_page(page, n);
    }
    cache.write(rel, &url, status, &serde_json::to_vec(&pages)?)?;
    Ok(n)
}

pub fn fetch_exchange_security_raw(
    client: &HttpClient,
    cache: &RawCache,
) -> Result<ExchangeSecurityFetchReport, IngestError> {
    let sse = fetch_sse_security_raw(client, cache)?;
    let szse = fetch_szse_security_raw(client, cache)?;
    Ok(ExchangeSecurityFetchReport {
        datasets_fetched: sse.datasets_fetched + szse.datasets_fetched,
        pages_fetched: sse.pages_fetched + szse.pages_fetched,
    })
}

pub fn parse_exchange_security_raw(
    cache: &RawCache,
) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let read = |rel| cache.read_verified(rel).map(|(bytes, _)| bytes);
    let limit20 = parse_szse_limit20_etf_ids(&read(SZSE_ETF_LIMIT20_REL)?)?;
    let mut records = BTreeMap::new();
    for row in [
        parse_sse_stocks(&read(SSE_STOCK_MAIN_REL)?, Board::Main)?,
        parse_sse_stocks(&read(SSE_STOCK_STAR_REL)?, Board::Star)?,
        parse_sse_etfs(&read(SSE_ETF_ACTIVE_REL)?)?,
        parse_szse_active_stocks(&read(SZSE_STOCK_ACTIVE_REL)?)?,
        parse_szse_delisted_stocks(&read(SZSE_STOCK_DELISTED_REL)?)?,
        parse_szse_etfs(&read(SZSE_ETF_ACTIVE_REL)?)?,
    ]
    .into_iter()
    .flatten()
    {
        match records.entry(row.security_id) {
            Entry::Vacant(entry) => {
                entry.insert(row);
            }
            Entry::Occupied(mut entry) => entry.get_mut().fill_missing(row),
        }
    }
    for id in limit20 {
        if let Some(row) = records.get_mut(&id) {
            row.is_limit_20_etf = row.security_type == SecurityType::Etf;
        }
    }
    Ok(records.into_values().collect())
}
