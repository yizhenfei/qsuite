use super::*;
use qsuite_core::infer_stock_board;
use std::collections::BTreeSet;

pub const SZSE_HOST: &str = "www.szse.cn";
pub const SZSE_REFERER: &str = "https://www.szse.cn/";
pub const SZSE_MIN_INTERVAL_MS: u64 = 300;
pub const SZSE_MAX_PAGES: usize = 500;
pub const SZSE_STOCK_ACTIVE_REL: &str = "security_info/szse/stock_active.json";
pub const SZSE_STOCK_DELISTED_REL: &str = "security_info/szse/stock_delisted.json";
pub const SZSE_ETF_ACTIVE_REL: &str = "security_info/szse/etf_active.json";
pub const SZSE_ETF_LIMIT20_REL: &str = "security_info/szse/etf_limit20.json";

pub fn szse_page_url(catalog_id: &str, tab_key: &str, extra_query: &str, page_no: usize) -> String {
    format!(
        "https://www.szse.cn/api/report/ShowReport/data?SHOWTYPE=JSON&CATALOGID={catalog_id}&TABKEY={tab_key}{extra_query}&PAGENO={page_no}"
    )
}

fn tab<'a>(page: &'a Value, key: &str) -> Result<&'a Value, IngestError> {
    match page.as_array().map(Vec::as_slice) {
        Some([only]) => Ok(only),
        Some(tabs) => tabs
            .iter()
            .find(|t| field(&t["metadata"], "tabkey") == key)
            .ok_or_else(|| parse_error(SZSE_HOST, format!("missing {key}"))),
        None => Err(parse_error(SZSE_HOST, "expected report tabs")),
    }
}

pub fn fetch_szse_security_raw(
    client: &HttpClient,
    cache: &RawCache,
) -> Result<ExchangeSecurityFetchReport, IngestError> {
    let mut report = ExchangeSecurityFetchReport::default();
    for (catalog, key, query, rel) in [
        ("1110", "tab1", "", SZSE_STOCK_ACTIVE_REL),
        ("1793_ssgs", "tab2", "", SZSE_STOCK_DELISTED_REL),
        ("1105", "tab1", "&selectJjlb=ETF", SZSE_ETF_ACTIVE_REL),
        ("1105", "tab2", "", SZSE_ETF_LIMIT20_REL),
    ] {
        report.pages_fetched += fetch_pages(
            client,
            cache,
            rel,
            SZSE_REFERER,
            SZSE_MAX_PAGES,
            |n| szse_page_url(catalog, key, query, n),
            |page| count(&tab(page, key)?["metadata"]["pagecount"], "pagecount"),
        )?;
        report.datasets_fetched += 1;
    }
    Ok(report)
}

fn tab_rows<'a>(root: &'a Value, key: &str) -> Result<Vec<&'a Value>, IngestError> {
    let pages = match root.as_array() {
        Some(values) if values.first().is_some_and(Value::is_array) => values.as_slice(),
        _ => std::slice::from_ref(root),
    };
    let mut rows = Vec::new();
    for page in pages {
        rows.extend(
            tab(page, key)?["data"]
                .as_array()
                .ok_or_else(|| parse_error(SZSE_HOST, format!("missing {key} data")))?,
        );
    }
    Ok(rows)
}

fn stocks(
    bytes: &[u8],
    key: &str,
    code: &str,
    name: &str,
    listed: &str,
    delisted: Option<&str>,
) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let root = serde_json::from_slice(bytes)?;
    let mut records = Vec::new();
    for row in tab_rows(&root, key)? {
        let Ok(id) = SecurityId::new(field(row, code), Exchange::Szse) else {
            continue;
        };
        let Ok(board) = infer_stock_board(id) else {
            continue;
        };
        if delisted.is_none() {
            let declared = match field(row, "bk") {
                "主板" => Board::Main,
                "创业板" => Board::ChiNext,
                _ => board,
            };
            if declared != board {
                return Err(parse_error(
                    SZSE_HOST,
                    format!("inconsistent board for {id}: {declared}"),
                ));
            }
        }
        let mut record = RawSecurityRecord::new(
            id,
            board,
            strip_html_tags(field(row, name)),
            field(row, listed),
        )?;
        if let Some(key) = delisted {
            record.delist_date = parse_date_opt(field(row, key))?;
        }
        records.push(record);
    }
    Ok(records)
}

pub fn parse_szse_active_stocks(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    stocks(bytes, "tab1", "agdm", "agjc", "agssrq", None)
}
pub fn parse_szse_delisted_stocks(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    stocks(bytes, "tab2", "zqdm", "zqjc", "ssrq", Some("zzrq"))
}

fn etf_id(row: &Value) -> Option<SecurityId> {
    if field(row, "jjlb") != "ETF" {
        return None;
    }
    SecurityId::new(&strip_html_tags(field(row, "sys_key")), Exchange::Szse).ok()
}

pub fn parse_szse_etfs(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let root = serde_json::from_slice(bytes)?;
    let mut records = Vec::new();
    for row in tab_rows(&root, "tab1")? {
        let Some(id) = etf_id(row) else { continue };
        let mut record = RawSecurityRecord::new(
            id,
            Board::Etf,
            strip_html_tags(field(row, "jjjcurl")),
            field(row, "ssrq"),
        )?;
        record.category_hint = optional(field(row, "tzlb"));
        records.push(record);
    }
    Ok(records)
}

pub fn parse_szse_limit20_etf_ids(bytes: &[u8]) -> Result<BTreeSet<SecurityId>, IngestError> {
    let root = serde_json::from_slice(bytes)?;
    Ok(tab_rows(&root, "tab2")?
        .into_iter()
        .filter_map(etf_id)
        .collect())
}
