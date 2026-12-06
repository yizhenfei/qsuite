use super::*;
use qsuite_core::infer_stock_board;

pub const EM_DC_HOST: &str = "datacenter-web.eastmoney.com";
pub const EM_DC_REFERER: &str = "https://data.eastmoney.com/";
pub const EM_DC_MIN_INTERVAL_MS: u64 = 200;
pub const EM_DC_PAGE_SIZE: usize = 500;
pub const EM_DC_MAX_PAGES: usize = 100;
pub const EM_FUND_HOST: &str = "fund.eastmoney.com";
pub const EM_FUND_REFERER: &str = "https://fund.eastmoney.com/";
pub const EM_STOCK_ORGINFO_REL: &str = "security_info/eastmoney/stock_orginfo.json";
pub const EM_FUND_SEARCH_REL: &str = "security_info/eastmoney/fundcode_search.js";
pub const EM_FUND_SEARCH_URL: &str = "https://fund.eastmoney.com/js/fundcode_search.js";
const DATASET_COUNT: usize = 2;

pub fn em_orginfo_page_url(page_no: usize) -> String {
    format!(
        "https://{EM_DC_HOST}/api/data/v1/get?reportName=RPT_F10_BASIC_ORGINFO&columns=SECUCODE,SECURITY_NAME_ABBR,SECURITY_TYPE,TRADE_MARKET,LISTING_DATE&filter=(SECURITY_TYPE_CODE=%22058001001%22)&pageSize={EM_DC_PAGE_SIZE}&pageNumber={page_no}"
    )
}

pub(crate) fn fetch_eastmoney_stocks_with_progress(
    client: &HttpClient,
    cache: &RawCache,
    on_page: impl FnMut(usize, usize),
) -> Result<usize, IngestError> {
    fetch_pages_with_progress(
        client,
        cache,
        (EM_STOCK_ORGINFO_REL, EM_DC_REFERER),
        EM_DC_MAX_PAGES,
        em_orginfo_page_url,
        |page| count(&page["result"]["pages"], "result.pages"),
        on_page,
    )
}

pub fn fetch_eastmoney_security_raw(
    client: &HttpClient,
    cache: &RawCache,
) -> Result<ExchangeSecurityFetchReport, IngestError> {
    let org_pages = fetch_eastmoney_stocks_with_progress(client, cache, |_, _| {})?;
    fetch_list(
        client,
        cache,
        EM_FUND_SEARCH_REL,
        EM_FUND_SEARCH_URL,
        EM_FUND_REFERER,
    )?;
    Ok(ExchangeSecurityFetchReport {
        datasets_fetched: DATASET_COUNT,
        pages_fetched: org_pages + 1,
    })
}

pub fn parse_eastmoney_stocks(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let root: Value = serde_json::from_slice(bytes)?;
    let pages = root
        .as_array()
        .map_or(std::slice::from_ref(&root), Vec::as_slice);
    let mut records = Vec::new();
    for page in pages {
        let rows = page["result"]["data"]
            .as_array()
            .ok_or_else(|| parse_error(EM_DC_HOST, "missing result.data rows"))?;
        for row in rows {
            let Ok(id) = SecurityId::parse(field(row, "SECUCODE")) else {
                continue;
            };
            let Ok(board) = infer_stock_board(id) else {
                continue;
            };
            records.push(RawSecurityRecord::new(
                id,
                board,
                field(row, "SECURITY_NAME_ABBR").into(),
                field(row, "LISTING_DATE"),
            )?);
        }
    }
    Ok(records)
}

pub fn parse_eastmoney_etf_catalog(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let script = std::str::from_utf8(bytes)
        .map_err(|e| parse_error(EM_FUND_HOST, e.to_string()))?
        .trim_start_matches('\u{feff}');
    let array = script
        .find('[')
        .zip(script.rfind(']'))
        .and_then(|(start, end)| script.get(start..=end))
        .ok_or_else(|| parse_error(EM_FUND_HOST, "missing fund catalog array"))?;
    let rows: Vec<Vec<String>> = serde_json::from_str(array)?;
    let mut records = Vec::new();
    for row in rows {
        let [code, _, name, fund_type, ..] = row.as_slice() else {
            continue;
        };
        let exchange = if ["51", "52", "56", "58"].iter().any(|p| code.starts_with(p)) {
            Exchange::Sse
        } else if code.starts_with("15") {
            Exchange::Szse
        } else {
            continue;
        };
        let Ok(id) = SecurityId::new(code, exchange) else {
            continue;
        };
        let labels = [name, fund_type];
        if labels.iter().any(|v| v.contains("联接"))
            || !labels
                .iter()
                .any(|v| v.to_ascii_uppercase().contains("ETF"))
        {
            continue;
        }
        let mut record = RawSecurityRecord::new(id, Board::Etf, name.clone(), "")?;
        record.category_hint = optional(fund_type.trim());
        records.push(record);
    }
    Ok(records)
}
