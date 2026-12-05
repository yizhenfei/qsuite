use super::*;
use encoding_rs::GB18030;
use qsuite_core::infer_stock_board;

pub const SINA_VIP_HOST: &str = "vip.stock.finance.sina.com.cn";
pub const SINA_FUND_HOST: &str = "stock.finance.sina.com.cn";
pub const SINA_REFERER: &str = "https://finance.sina.com.cn/";
pub const SINA_MIN_INTERVAL_MS: u64 = 1000;
pub const SINA_HQ_PAGE_SIZE: usize = 80;
pub const SINA_MAX_PAGES: usize = 200;
pub const SINA_STOCK_SH_REL: &str = "security_info/sina/stock_sh.json";
pub const SINA_STOCK_SZ_REL: &str = "security_info/sina/stock_sz.json";
pub const SINA_ETF_LIST_REL: &str = "security_info/sina/etf_list.json";

pub(super) const SINA_CORP_DIR: &str = "security_info/sina/corp_info";
pub(super) const SINA_FUND_DIR: &str = "security_info/sina/fund_profile";

pub fn sina_corp_info_rel(id: SecurityId) -> String {
    format!("{SINA_CORP_DIR}/{id}.html")
}
pub fn sina_fund_profile_rel(id: SecurityId) -> String {
    format!("{SINA_FUND_DIR}/{id}.json")
}
pub fn sina_hq_count_url(node: &str) -> String {
    format!(
        "https://{SINA_VIP_HOST}/quotes_service/api/json_v2.php/Market_Center.getHQNodeStockCount?node={node}"
    )
}
pub fn sina_hq_page_url(node: &str, page_no: usize) -> String {
    format!(
        "https://{SINA_VIP_HOST}/quotes_service/api/json_v2.php/Market_Center.getHQNodeData?page={page_no}&num={SINA_HQ_PAGE_SIZE}&sort=symbol&asc=1&node={node}"
    )
}
pub fn sina_corp_info_url(code: &str) -> String {
    format!("https://{SINA_VIP_HOST}/corp/go.php/vCI_CorpInfo/stockid/{code}.phtml")
}
pub fn sina_fund_profile_url(code: &str) -> String {
    format!(
        "https://{SINA_FUND_HOST}/fundInfo/api/openapi.php/CaihuiFundInfoService.getFundInfo?symbol={code}"
    )
}

pub fn fetch_sina_market_lists(
    client: &HttpClient,
    cache: &RawCache,
) -> Result<ExchangeSecurityFetchReport, IngestError> {
    let nodes = [
        ("sh_a", SINA_STOCK_SH_REL),
        ("sz_a", SINA_STOCK_SZ_REL),
        ("etf_hq_fund", SINA_ETF_LIST_REL),
    ];
    let mut pages_fetched = 0;
    for (node, rel) in nodes {
        let response = client.get_bytes(&sina_hq_count_url(node), &[("Referer", SINA_REFERER)])?;
        let total = count(&serde_json::from_slice(&response.body)?, node)?;
        let pages = total.div_ceil(SINA_HQ_PAGE_SIZE).max(1);
        if pages > SINA_MAX_PAGES {
            return Err(parse_error(
                node,
                format!("page count {pages} exceeds {SINA_MAX_PAGES}"),
            ));
        }
        pages_fetched += fetch_pages(
            client,
            cache,
            rel,
            SINA_REFERER,
            SINA_MAX_PAGES,
            |n| sina_hq_page_url(node, n),
            |_| Ok(pages),
        )?;
    }
    Ok(ExchangeSecurityFetchReport {
        datasets_fetched: nodes.len(),
        pages_fetched,
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProfileFetchReport {
    pub fetched: usize,
    pub skipped_cached: usize,
}

fn fetch_profiles(
    client: &HttpClient,
    cache: &RawCache,
    ids: &[SecurityId],
    force: bool,
    path: fn(SecurityId) -> String,
    url: fn(&str) -> String,
) -> Result<ProfileFetchReport, IngestError> {
    let mut report = ProfileFetchReport::default();
    for &id in ids {
        let rel = path(id);
        if !force && cache.is_valid(&rel) {
            report.skipped_cached += 1;
            continue;
        }
        let url = url(id.code());
        let response = client.get_bytes(&url, &[("Referer", SINA_REFERER)])?;
        cache.write(&rel, &url, response.status, &response.body)?;
        report.fetched += 1;
    }
    Ok(report)
}

pub fn fetch_sina_stock_profiles(
    client: &HttpClient,
    cache: &RawCache,
    ids: &[SecurityId],
    force: bool,
) -> Result<ProfileFetchReport, IngestError> {
    fetch_profiles(
        client,
        cache,
        ids,
        force,
        sina_corp_info_rel,
        sina_corp_info_url,
    )
}
pub fn fetch_sina_etf_profiles(
    client: &HttpClient,
    cache: &RawCache,
    ids: &[SecurityId],
    force: bool,
) -> Result<ProfileFetchReport, IngestError> {
    fetch_profiles(
        client,
        cache,
        ids,
        force,
        sina_fund_profile_rel,
        sina_fund_profile_url,
    )
}

fn parse_hq(bytes: &[u8], etfs: bool) -> Result<Vec<RawSecurityRecord>, IngestError> {
    let entries: Vec<Value> = serde_json::from_slice(bytes)?;
    let mut records = Vec::new();
    for entry in &entries {
        let rows = entry
            .as_array()
            .map_or(std::slice::from_ref(entry), Vec::as_slice);
        for row in rows {
            let symbol = field(row, "symbol");
            let (exchange, code) = if let Some(code) = symbol.strip_prefix("sh") {
                (Exchange::Sse, code)
            } else if let Some(code) = symbol.strip_prefix("sz") {
                (Exchange::Szse, code)
            } else {
                continue;
            };
            if !field(row, "code").is_empty() && field(row, "code") != code {
                continue;
            }
            let Ok(id) = SecurityId::new(code, exchange) else {
                continue;
            };
            let board = if etfs {
                Board::Etf
            } else if let Ok(board) = infer_stock_board(id) {
                board
            } else {
                continue;
            };
            records.push(RawSecurityRecord::new(
                id,
                board,
                field(row, "name").into(),
                "",
            )?);
        }
    }
    Ok(records)
}
pub fn parse_sina_hq_stocks(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    parse_hq(bytes, false)
}
pub fn parse_sina_hq_etfs(bytes: &[u8]) -> Result<Vec<RawSecurityRecord>, IngestError> {
    parse_hq(bytes, true)
}

pub fn parse_sina_corp_info(
    id: SecurityId,
    bytes: &[u8],
) -> Result<RawSecurityRecord, IngestError> {
    let board = infer_stock_board(id)?;
    let html = GB18030.decode(bytes).0;
    let cells: Vec<_> = html
        .split("<td")
        .skip(1)
        .filter_map(|cell| {
            let (_, content) = cell.split_once('>')?;
            let end = ["</td>", "</TD>", "</tr>", "</TR>"]
                .into_iter()
                .filter_map(|tag| content.find(tag))
                .min()
                .unwrap_or(content.len());
            Some(strip_html_tags(&content[..end].replace("&nbsp;", " ")))
        })
        .collect();
    let lookup = |label| {
        cells
            .iter()
            .zip(cells.iter().skip(1))
            .find(|(key, _)| key.trim_end_matches([':', '：']).trim() == label)
            .map_or("", |(_, value)| value.as_str())
    };
    let name = optional(lookup("证券简称")).unwrap_or_else(|| lookup("公司名称").into());
    let mut record = RawSecurityRecord::new(id, board, name, lookup("上市日期"))?;
    for label in ["退市日期", "终止上市日期"] {
        record.delist_date = parse_date_opt(lookup(label))?;
        if record.delist_date.is_some() {
            break;
        }
    }
    Ok(record)
}

pub fn parse_sina_fund_profile(
    id: SecurityId,
    bytes: &[u8],
) -> Result<RawSecurityRecord, IngestError> {
    let root: Value = serde_json::from_slice(bytes)?;
    let data = &root["result"]["data"];
    if !data.is_object() {
        return Err(parse_error(SINA_FUND_HOST, "missing result.data object"));
    }
    let name = optional(field(data, "jjjc")).unwrap_or_else(|| field(data, "jjqc").into());
    let mut record = RawSecurityRecord::new(id, Board::Etf, name, field(data, "clrq"))?;
    const SCOPE_T0_HINTS: &[&str] = &["境外", "港股通", "黄金", "商品", "原油", "白银", "豆粕"];
    let head = field(data, "fxsytz")
        .split(['。', '，', ',', ';', '；'])
        .next()
        .unwrap_or_default()
        .trim();
    let scope = field(data, "tzfw");
    let mut hints = vec![head];
    let in_scope = |hint: &&str| scope.contains(*hint);
    hints.extend(SCOPE_T0_HINTS.iter().copied().filter(in_scope));
    let category = hints.join(" ");
    record.category_hint = optional(category.trim());
    record.index_hint = optional(field(data, "tzmb"));
    Ok(record)
}
