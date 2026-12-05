use super::*;
use qsuite_core::infer_stock_board;

pub const SSE_HOST: &str = "query.sse.com.cn";
pub const SSE_REFERER: &str = "https://www.sse.com.cn/";
pub const SSE_MIN_INTERVAL_MS: u64 = 500;
pub const SSE_ETF_PAGE_SIZE: usize = 200;
pub const SSE_MAX_PAGES: usize = 200;
pub const SSE_STOCK_MAIN_REL: &str = "security_info/sse/stock_main.json";
pub const SSE_STOCK_STAR_REL: &str = "security_info/sse/stock_star.json";
pub const SSE_ETF_ACTIVE_REL: &str = "security_info/sse/etf_active.json";
pub const SSE_STOCK_MAIN_URL: &str = "https://query.sse.com.cn/sseQuery/commonQuery.do?sqlId=COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L&STOCK_TYPE=1&isPagination=false";
pub const SSE_STOCK_STAR_URL: &str = "https://query.sse.com.cn/sseQuery/commonQuery.do?sqlId=COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L&STOCK_TYPE=8&isPagination=false";

pub fn sse_etf_page_url(page_no: usize) -> String {
    format!(
        "https://query.sse.com.cn/commonSoaQuery.do?sqlId=FUND_LIST&fundType=00&isPagination=true&pageHelp.pageSize={SSE_ETF_PAGE_SIZE}&pageHelp.pageNo={page_no}"
    )
}

pub(crate) fn fetch_sse_etfs_with_progress(
    client: &HttpClient,
    cache: &RawCache,
    on_page: impl FnMut(usize, usize),
) -> Result<usize, IngestError> {
    fetch_pages_with_progress(
        client,
        cache,
        (SSE_ETF_ACTIVE_REL, SSE_REFERER),
        SSE_MAX_PAGES,
        sse_etf_page_url,
        |page| {
            let help = &page["pageHelp"];
            if let Some(value) = help.get("pageCount")
                && !value.is_null()
            {
                let n = count(value, "pageCount")?;
                if n > 0 {
                    return Ok(n);
                }
            }
            Ok(count(&help["total"], "total")?.div_ceil(SSE_ETF_PAGE_SIZE))
        },
        on_page,
    )
}

pub fn fetch_sse_security_raw(
    client: &HttpClient,
    cache: &RawCache,
) -> Result<ExchangeSecurityFetchReport, IngestError> {
    let stocks = [
        (SSE_STOCK_MAIN_URL, SSE_STOCK_MAIN_REL),
        (SSE_STOCK_STAR_URL, SSE_STOCK_STAR_REL),
    ];
    for (url, rel) in stocks {
        fetch_list(client, cache, rel, url, SSE_REFERER)?;
    }
    let pages = fetch_sse_etfs_with_progress(client, cache, |_, _| {})?;
    Ok(ExchangeSecurityFetchReport {
        datasets_fetched: stocks.len() + 1,
        pages_fetched: stocks.len() + pages,
    })
}

fn rows<'a>(primary: &'a Value, fallback: &'a Value) -> Result<&'a Vec<Value>, IngestError> {
    primary
        .as_array()
        .or_else(|| fallback.as_array())
        .ok_or_else(|| parse_error(SSE_HOST, "missing result or pageHelp.data rows"))
}

pub fn parse_sse_stocks(
    bytes: &[u8],
    expected_board: Board,
) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let root: Value = serde_json::from_slice(bytes)?;
    let mut records = Vec::new();
    for row in rows(&root["result"], &root["pageHelp"]["data"])? {
        let Ok(id) = SecurityId::new(field(row, "A_STOCK_CODE"), Exchange::Sse) else {
            continue;
        };
        if infer_stock_board(id).ok() != Some(expected_board) {
            continue;
        }
        let Some(name) = [field(row, "SEC_NAME_CN"), field(row, "COMPANY_ABBR")]
            .into_iter()
            .find(|s| !matches!(*s, "" | "-"))
        else {
            continue;
        };
        let mut record =
            RawSecurityRecord::new(id, expected_board, name.into(), field(row, "LIST_DATE"))?;
        record.delist_date = parse_date_opt(field(row, "DELIST_DATE"))?;
        records.push(record);
    }
    Ok(records)
}

pub fn parse_sse_etfs(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let root: Value = serde_json::from_slice(bytes)?;
    let pages = root
        .as_array()
        .map_or(std::slice::from_ref(&root), Vec::as_slice);
    let mut records = Vec::new();
    for page in pages {
        for row in rows(&page["pageHelp"]["data"], &page["result"])? {
            if !matches!(field(row, "fundType"), "" | "00") {
                continue;
            }
            let Ok(id) = SecurityId::new(field(row, "fundCode"), Exchange::Sse) else {
                continue;
            };
            let name = optional(field(row, "secNameFull"))
                .unwrap_or_else(|| field(row, "fundAbbr").into());
            let mut record =
                RawSecurityRecord::new(id, Board::Etf, name, field(row, "listingDate"))?;
            record.category_hint = optional(field(row, "subClass"));
            record.index_hint =
                optional(field(row, "INDEX_NAME")).or_else(|| optional(field(row, "INDEX_CODE")));
            records.push(record);
        }
    }
    Ok(records)
}
