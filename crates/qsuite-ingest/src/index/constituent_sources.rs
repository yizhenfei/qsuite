use super::{CSINDEX_REFERER, baostock::*, has_index_constituent_sources};
use crate::{HttpClient, IngestError, RawCache, parse_date_opt, strip_html_tags};
use calamine::{Data, DataType, Reader, open_workbook_auto_from_rs};
use qsuite_core::{Exchange, SecurityId, TradeDate};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, io::Cursor};

pub const CSINDEX_OSS_HOST: &str = "oss-ch.csindex.com.cn";
pub const CSINDEX_NOTICE_2005_07_ID: u64 = 87;
pub const CSINDEX_NOTICE_2006_01_ID: u64 = 1593;
pub(super) const NOTICES: [u64; 2] = [CSINDEX_NOTICE_2005_07_ID, CSINDEX_NOTICE_2006_01_ID];
pub(super) fn invalid(detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: "IndexConstituent".into(),
        detail: detail.into(),
    }
}
pub fn index_cons_xls_rel(id: SecurityId) -> String {
    format!("index/{id}/constituent/csindex/{}cons.xls", id.code())
}
pub fn index_notice_rel(id: SecurityId, notice: u64) -> String {
    format!("index/{id}/constituent/csindex/notice_{notice}.json")
}
pub fn index_sina_history_page_rel(id: SecurityId, page: usize) -> String {
    format!("index/{id}/constituent/sina/history_p{page}.html")
}
pub fn index_sina_history_manifest_rel(id: SecurityId) -> String {
    format!("index/{id}/constituent/sina/history_pages.json")
}
pub fn index_baostock_year_rel(id: SecurityId, year: i32) -> String {
    format!("index/{id}/constituent/baostock/{year:04}.json")
}
pub fn csindex_cons_xls_url(code: &str) -> String {
    format!(
        "https://{CSINDEX_OSS_HOST}/static/html/csindex/public/uploads/file/autofile/cons/{code}cons.xls"
    )
}
pub fn csindex_notice_url(id: u64) -> String {
    format!("https://www.csindex.com.cn/csindex-home/announcement/queryAnnouncementById?id={id}")
}
pub fn sina_history_component_url(code: &str, page: usize) -> String {
    format!(
        "https://vip.stock.finance.sina.com.cn/corp/view/vII_HistoryComponent.php?page={page}&indexid={code}"
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsIndexCurrentSnapshot {
    pub effective_date: TradeDate,
    pub codes: BTreeSet<SecurityId>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsIndexNoticeAdjustment {
    pub effective_date: TradeDate,
    pub added: BTreeSet<String>,
    pub removed: BTreeSet<String>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinaHistoryRecord {
    pub code: String,
    pub in_date: TradeDate,
    pub out_date: TradeDate,
}
pub fn parse_csindex_cons_xls(bytes: &[u8]) -> Result<CsIndexCurrentSnapshot, IngestError> {
    let mut book =
        open_workbook_auto_from_rs(Cursor::new(bytes)).map_err(|e| invalid(e.to_string()))?;
    let range = book
        .worksheet_range_at(0)
        .ok_or_else(|| invalid("missing worksheet"))?
        .map_err(|e| invalid(e.to_string()))?;
    let mut rows = range.rows();
    let (date_column, code_column, exchange_column) = rows
        .find_map(|row| {
            let col = |labels: &[&str]| {
                row.iter().position(|cell| {
                    let s = cell.to_string().to_lowercase();
                    labels.iter().any(|v| s.contains(v))
                })
            };
            Some((
                col(&["日期", "date"])?,
                col(&["成份券代码", "成分券代码", "constituent code", "证券代码"])?,
                col(&["交易所", "exchange"]),
            ))
        })
        .ok_or_else(|| invalid("missing constituent worksheet headers"))?;
    let mut codes = BTreeSet::new();
    let mut effective_date = None;
    for row in rows.filter(|r| r.iter().any(|v| !v.is_empty())) {
        let raw = row
            .get(code_column)
            .ok_or_else(|| invalid("missing constituent code"))?
            .to_string();
        let raw = raw.trim();
        let code = raw.strip_suffix(".0").unwrap_or(raw);
        if code.is_empty() || code.len() > 6 || !code.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid(format!("invalid constituent code {raw}")));
        }
        let code = format!("{code:0>6}");
        let exchange = exchange_column
            .and_then(|i| row.get(i))
            .map(|c| c.to_string().trim().to_lowercase())
            .unwrap_or_default();
        let exchange = match exchange.as_str() {
            "sh" | "shh" => Exchange::Sse,
            "sz" | "shz" => Exchange::Szse,
            s if s.contains("shanghai") || s.contains("上交") || s.contains("上海") => {
                Exchange::Sse
            }
            s if s.contains("shenzhen") || s.contains("深交") || s.contains("深圳") => {
                Exchange::Szse
            }
            "" if code.starts_with('6') => Exchange::Sse,
            "" if code.starts_with(['0', '3']) => Exchange::Szse,
            _ => return Err(invalid(format!("unknown exchange {exchange} for {code}"))),
        };
        codes.insert(SecurityId::new(&code, exchange)?);
        let cell = row
            .get(date_column)
            .ok_or_else(|| invalid("missing constituent date"))?;
        let date = match cell {
            Data::DateTime(_) => cell.as_date().and_then(|v| v.to_string().parse().ok()),
            _ => parse_date_opt(&cell.to_string())?,
        }
        .ok_or_else(|| invalid("empty constituent date"))?;
        effective_date = effective_date.max(Some(date));
    }
    Ok(CsIndexCurrentSnapshot {
        effective_date: effective_date.ok_or_else(|| invalid("empty constituent worksheet"))?,
        codes,
    })
}

fn html_rows(html: &str) -> impl Iterator<Item = Vec<String>> + '_ {
    html.split("<tr").skip(1).map(|row| {
        row.split("</tr")
            .next()
            .unwrap_or("")
            .replace("<th", "<td")
            .split("<td")
            .skip(1)
            .filter_map(|td| {
                let (_, inner) = td.split_once('>')?;
                Some(strip_html_tags(
                    inner.split("</t").next()?.replace("&nbsp;", " ").as_str(),
                ))
            })
            .collect()
    })
}
fn code6(s: &str) -> bool {
    s.len() == 6 && s.bytes().all(|b| b.is_ascii_digit())
}
fn notice_date(s: &str) -> Option<TradeDate> {
    for (idx, _) in s.match_indices('年') {
        let Some(y) = s
            .get(idx.saturating_sub(4)..idx)
            .and_then(|s| s.parse().ok())
        else {
            continue;
        };
        let tail = &s[idx + '年'.len_utf8()..];
        if let Some((m, tail)) = tail.split_once('月')
            && let Some((d, _)) = tail.split_once('日')
            && let (Ok(m), Ok(d)) = (m.parse(), d.parse())
            && let Ok(date) = TradeDate::from_ymd(y, m, d)
        {
            return Some(date);
        }
    }
    None
}
pub fn parse_csindex_adjustment_notice(
    bytes: &[u8],
) -> Result<CsIndexNoticeAdjustment, IngestError> {
    let v: serde_json::Value = serde_json::from_slice(bytes)?;
    let html = v["data"]["content"]
        .as_str()
        .ok_or_else(|| invalid("missing announcement content"))?
        .to_ascii_lowercase();
    let text = strip_html_tags(&html).replace(char::is_whitespace, "");
    let effective_date = text
        .split_once("将于")
        .and_then(|(_, s)| notice_date(s))
        .or_else(|| notice_date(&text))
        .ok_or_else(|| invalid("missing announcement date"))?;
    let mut added = BTreeSet::new();
    let mut removed = BTreeSet::new();
    let mut left_added = None;
    for row in html_rows(&html) {
        if let (Some(a), Some(r)) = (
            row.iter().position(|s| s.contains("调入")),
            row.iter().position(|s| s.contains("调出")),
        ) {
            if a != r {
                left_added = Some(a < r);
            }
            continue;
        }
        if let Some(left) = left_added {
            for (i, cell) in row.iter().enumerate().filter(|(_, s)| code6(s)) {
                if (i < row.len() / 2) == left {
                    added.insert(cell.clone());
                } else {
                    removed.insert(cell.clone());
                }
            }
        }
    }
    if added.is_empty() || added.len() != removed.len() {
        return Err(invalid("incomplete adjustment table"));
    }
    Ok(CsIndexNoticeAdjustment {
        effective_date,
        added,
        removed,
    })
}
pub fn parse_sina_history_component_page(
    bytes: &[u8],
) -> Result<Vec<SinaHistoryRecord>, IngestError> {
    let html = encoding_rs::GB18030.decode(bytes).0.to_ascii_lowercase();
    Ok(html_rows(&html)
        .filter_map(|row| {
            let code = row.iter().find(|s| code6(s))?.clone();
            let mut dates = row.iter().filter_map(|v| v.parse().ok());
            Some(SinaHistoryRecord {
                code,
                in_date: dates.next()?,
                out_date: dates.next()?,
            })
        })
        .collect())
}

pub type IndexConstituentFetchProgress<'a> = super::IndexDailyBarFetchProgress<'a>;
pub type IndexConstituentFetchReport = super::IndexDailyBarFetchReport;
#[derive(Serialize, Deserialize)]
pub(super) struct HistoryPages {
    pub pages: usize,
}
impl HistoryPages {
    pub(super) fn read(cache: &RawCache, id: SecurityId) -> Result<Self, IngestError> {
        let pages: Self =
            serde_json::from_slice(&cache.read_verified(&index_sina_history_manifest_rel(id))?.0)?;
        if pages.pages > 20 {
            return Err(invalid("invalid Sina page count"));
        }
        Ok(pages)
    }
}
pub type BaoStockFactory<'a> = dyn FnMut() -> Result<Box<dyn BaoStockTransport>, IngestError> + 'a;
pub fn default_baostock_transport() -> Result<Box<dyn BaoStockTransport>, IngestError> {
    Ok(Box::new(TcpBaoStockClient::connect_default()?))
}
pub fn fetch_index_constituent_raw(
    http: &HttpClient,
    cache: &RawCache,
    id: SecurityId,
    list: TradeDate,
    cutoff: TradeDate,
    force: bool,
) -> Result<IndexConstituentFetchReport, IngestError> {
    fetch_index_constituent_raw_with_progress(
        http,
        &mut default_baostock_transport,
        cache,
        id,
        list,
        cutoff,
        force,
        |_| {},
    )
}
#[allow(clippy::too_many_arguments)]
pub fn fetch_index_constituent_raw_with_progress(
    http: &HttpClient,
    bs_factory: &mut BaoStockFactory<'_>,
    cache: &RawCache,
    id: SecurityId,
    list: TradeDate,
    cutoff: TradeDate,
    force: bool,
    on_progress: impl FnMut(IndexConstituentFetchProgress<'_>),
) -> Result<IndexConstituentFetchReport, IngestError> {
    let mut client = None;
    fetch_raw(
        http,
        cache,
        id,
        list,
        cutoff,
        force,
        on_progress,
        |year, start, end| {
            if client.is_none() {
                client = Some(bs_factory()?);
            }
            fetch_baostock_year_snapshots(client.as_deref_mut().unwrap(), id, year, start, end)
        },
    )
}
pub fn fetch_index_constituent_raw_with_transport(
    http: &HttpClient,
    bs: &mut dyn BaoStockTransport,
    cache: &RawCache,
    id: SecurityId,
    list: TradeDate,
    cutoff: TradeDate,
    force: bool,
) -> Result<IndexConstituentFetchReport, IngestError> {
    fetch_raw(
        http,
        cache,
        id,
        list,
        cutoff,
        force,
        |_| {},
        |year, start, end| fetch_baostock_year_snapshots(bs, id, year, start, end),
    )
}
#[allow(clippy::too_many_arguments)]
fn fetch_raw(
    http: &HttpClient,
    cache: &RawCache,
    id: SecurityId,
    list: TradeDate,
    cutoff: TradeDate,
    force: bool,
    mut progress: impl FnMut(IndexConstituentFetchProgress<'_>),
    mut year_fetch: impl FnMut(i32, TradeDate, TradeDate) -> Result<Vec<BaoStockSnapshot>, IngestError>,
) -> Result<IndexConstituentFetchReport, IngestError> {
    let Some(kind) = BaoStockIndexKind::from_index_id(id)
        .filter(|_| cutoff >= list && has_index_constituent_sources(id))
    else {
        return Err(invalid(format!(
            "unsupported constituent range for {id} through {cutoff}"
        )));
    };
    let mut report = IndexConstituentFetchReport::default();
    let mut tick = |stage, index, total, rel: &str, skipped| {
        progress(IndexConstituentFetchProgress {
            stage,
            index,
            total,
            rel_path: rel,
            skipped,
        });
        if skipped {
            report.skipped_cached += 1
        } else {
            report.fetched += 1
        }
    };
    let rel = index_cons_xls_rel(id);
    let mut sources = vec![(
        csindex_cons_xls_url(id.code()),
        cache.is_fresh_on(&rel, cutoff, force),
        rel,
    )];
    for notice in notices_for(kind) {
        let rel = index_notice_rel(id, notice);
        sources.push((
            csindex_notice_url(notice),
            !force && cache.is_valid(&rel),
            rel,
        ));
    }
    let total = sources.len();
    for (i, (url, skip, rel)) in sources.into_iter().enumerate() {
        tick("csindex", i + 1, total, &rel, skip);
        if !skip {
            let r = http.get_bytes(&url, &[("Referer", CSINDEX_REFERER)])?;
            cache.write(&rel, &url, r.status, &r.body)?;
        }
    }
    let rel = index_sina_history_manifest_rel(id);
    let cached = (!force)
        .then(|| HistoryPages::read(cache, id).ok())
        .flatten()
        .filter(|m| (1..=m.pages).all(|p| cache.is_valid(&index_sina_history_page_rel(id, p))));
    if let Some(m) = cached {
        for p in 1..=m.pages {
            tick(
                "sina",
                p,
                m.pages + 1,
                &index_sina_history_page_rel(id, p),
                true,
            );
        }
        tick("sina", m.pages + 1, m.pages + 1, &rel, true);
    } else {
        let mut pages = 0;
        for p in 1..=20 {
            let url = sina_history_component_url(id.code(), p);
            let r = http.get_bytes(
                &url,
                &[("Referer", "https://vip.stock.finance.sina.com.cn/")],
            )?;
            if parse_sina_history_component_page(&r.body)?.is_empty() {
                break;
            }
            let page = index_sina_history_page_rel(id, p);
            tick("sina", p, 21, &page, false);
            cache.write(&page, &url, r.status, &r.body)?;
            pages = p;
        }
        cache.write(
            &rel,
            &sina_history_component_url(id.code(), 1),
            200,
            &serde_json::to_vec(&HistoryPages { pages })?,
        )?;
        tick("sina", pages + 1, pages + 1, &rel, false);
    }
    let floor = baostock_floor(list)?;
    if cutoff >= floor {
        for year in floor.year()..=cutoff.year() {
            let rel = index_baostock_year_rel(id, year);
            let end = TradeDate::from_ymd(year, 12, 31)?;
            let start = TradeDate::from_ymd(year, 1, 1)?.max(floor);
            let until = end.min(cutoff);
            let url = format!(
                "tcp://{BAOSTOCK_HOST}:{BAOSTOCK_PORT}/{}?start={start}&end={until}",
                kind.api_name()
            );
            let cached = if year == cutoff.year() {
                cache.is_fresh_on(&rel, cutoff, force)
            } else {
                cache.should_skip_frozen(&rel, end, cutoff, force)
            };
            let skipped = cached && cache.read_meta(&rel)?.url == url;
            tick(
                "baostock",
                (year - floor.year() + 1) as usize,
                (cutoff.year() - floor.year() + 1) as usize,
                &rel,
                skipped,
            );
            if !skipped {
                let snapshots = year_fetch(year, start, until)?;
                if kind == BaoStockIndexKind::Hs300
                    && !snapshots.iter().any(|s| !s.codes.is_empty())
                {
                    return Err(invalid(format!("empty BaoStock year {year}")));
                }
                cache.write(
                    &rel,
                    &url,
                    200,
                    &serde_json::to_vec(&BaoStockYearFile { year, snapshots })?,
                )?;
            }
        }
    }
    Ok(report)
}

pub(super) fn notices_for(kind: BaoStockIndexKind) -> impl Iterator<Item = u64> {
    NOTICES
        .into_iter()
        .filter(move |_| kind == BaoStockIndexKind::Hs300)
}
