use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qsuite_core::{Board, Exchange, SecurityId, SecurityType};
use qsuite_ingest::*;
use serde_json::{Value, json};

fn bytes(v: Value) -> Vec<u8> {
    serde_json::to_vec(&v).unwrap()
}

fn main_stocks() -> Value {
    json!({"result":[
        {"A_STOCK_CODE":" 600000 ","SEC_NAME_CN":"浦发银行","LIST_DATE":"1999-11-10","DELIST_DATE":"-"},
        {"A_STOCK_CODE":"600001","SEC_NAME_CN":" - ","COMPANY_ABBR":"邯郸钢铁","DELIST_DATE":"20091229"},
        {"A_STOCK_CODE":"900901","SEC_NAME_CN":"云赛B股"},
        {"A_STOCK_CODE":"688086","SEC_NAME_CN":"紫晶存储"},
        {"A_STOCK_CODE":"-","COMPANY_ABBR":"B股"},
        {"A_STOCK_CODE":"600002","SEC_NAME_CN":"-","COMPANY_ABBR":" "}
    ]})
}

fn star_stocks() -> Value {
    json!({"pageHelp":{"data":[{"A_STOCK_CODE":"688086","SEC_NAME_CN":"紫晶存储","LIST_DATE":"20200226","DELIST_DATE":"20230707"}]}})
}

fn sse_etf_pages() -> [Value; 2] {
    [
        json!({"pageHelp":{"pageCount":2,"data":[
            {"fundCode":"510010","secNameFull":" 治理ETF ","fundType":"00","subClass":"股票型","INDEX_NAME":" 上证治理 ","INDEX_CODE":"000019","listingDate":"20091106"},
            {"fundCode":"500001","fundType":"01"},{"fundCode":"invalid","fundType":"00"}
        ]}}),
        json!({"result":[{"fundCode":" 510050 ","secNameFull":" ","fundAbbr":"50ETF","INDEX_CODE":"000016"}]}),
    ]
}

#[test]
fn sse_parsers_cover_active_delisted_b_share_exclusion_and_paginated_etfs() {
    let stocks = parse_sse_stocks(&bytes(main_stocks()), Board::Main).unwrap();
    assert_eq!(stocks.len(), 2);
    assert_eq!(stocks[0].security_id.to_string(), "600000.SH");
    assert_eq!(stocks[0].list_date.unwrap().to_string(), "1999-11-10");
    assert_eq!(stocks[0].delist_date, None);
    assert_eq!(stocks[1].security_id.code(), "600001");
    assert_eq!(stocks[1].display_name, "邯郸钢铁");
    assert_eq!(stocks[1].delist_date.unwrap().to_string(), "2009-12-29");
    let star = parse_sse_stocks(&bytes(star_stocks()), Board::Star).unwrap();
    assert_eq!(star[0].board, Board::Star);
    assert_eq!(star[0].security_id.code(), "688086");
    assert_eq!(star[0].delist_date.unwrap().to_string(), "2023-07-07");

    let etfs = parse_sse_etfs(&bytes(json!(sse_etf_pages()))).unwrap();
    assert_eq!(etfs.len(), 2);
    assert_eq!(etfs[0].security_id.code(), "510010");
    assert_eq!(etfs[0].display_name, "治理ETF");
    assert_eq!(etfs[0].security_type, SecurityType::Etf);
    assert_eq!(etfs[0].exchange, Exchange::Sse);
    assert_eq!(etfs[0].list_date.unwrap().to_string(), "2009-11-06");
    assert_eq!(etfs[0].category_hint.as_deref(), Some("股票型"));
    assert_eq!(etfs[0].index_hint.as_deref(), Some("上证治理"));
    assert_eq!(etfs[1].index_hint.as_deref(), Some("000016"));
    assert_eq!(etfs[1].display_name, "50ETF");
    assert_eq!(
        parse_sse_etfs(&bytes(sse_etf_pages()[0].clone())).unwrap(),
        etfs[..1]
    );
    assert!(parse_date_opt("20230229").is_err());
    assert_eq!(parse_date_opt("  ").unwrap(), None);
}

fn report(key: &str, rows: Value) -> Value {
    json!([
        {"metadata":{"tabkey":"unused","pagecount":999},"data":[{"jjlb":"ETF","sys_key":"159999"}]},
        {"metadata":{"tabkey":key,"pagecount":2},"data":rows}
    ])
}

fn szse_active() -> Value {
    report(
        "tab1",
        json!([
            {"agdm":"000001","agjc":"<a><u>平安银行</u></a>","bk":"主板","agssrq":"1991-04-03"},
            {"agdm":"300001","agjc":"特锐德","bk":"创业板"},
            {"agdm":"200002","bk":"主板"},{"agdm":"830799","bk":"主板"}
        ]),
    )
}

fn szse_delisted() -> Value {
    report(
        "tab2",
        json!([
            {"zqdm":"000003","zqjc":"<u>PT金田Ａ</u>","ssrq":"1991-01-14","zzrq":"2002-06-14"},
            {"zqdm":"200003","zqjc":"PT金田Ｂ"}
        ]),
    )
}

fn szse_funds(key: &str, code: &str) -> Value {
    report(
        key,
        json!([
            {"sys_key":format!("<a><u>{code}</u></a>"),"jjjcurl":"<a> 科创  ETF </a>","jjlb":" ETF ","ssrq":"20250102","tzlb":" 股票型 "},
            {"sys_key":"160001","jjlb":"LOF"}
        ]),
    )
}

#[test]
fn szse_parsers_cover_html_stripping_active_delisted_and_limit20_etfs() {
    let active = parse_szse_active_stocks(&bytes(szse_active())).unwrap();
    assert_eq!(active.len(), 2);
    assert_eq!(active[0].security_id.to_string(), "000001.SZ");
    assert_eq!(active[0].display_name, "平安银行");
    assert_eq!(active[0].board, Board::Main);
    assert_eq!(active[1].security_id.code(), "300001");
    assert_eq!(active[1].board, Board::ChiNext);
    let delisted = parse_szse_delisted_stocks(&bytes(szse_delisted())).unwrap();
    assert_eq!(delisted.len(), 1);
    assert_eq!(delisted[0].security_id.code(), "000003");
    assert_eq!(delisted[0].display_name, "PT金田Ａ");
    assert_eq!(delisted[0].delist_date.unwrap().to_string(), "2002-06-14");
    let funds = parse_szse_etfs(&bytes(szse_funds("tab1", "158000"))).unwrap();
    assert_eq!(funds.len(), 1);
    assert_eq!(funds[0].security_id.code(), "158000");
    assert_eq!(funds[0].display_name, "科创 ETF");
    assert_eq!(funds[0].board, Board::Etf);
    assert_eq!(funds[0].category_hint.as_deref(), Some("股票型"));
    assert_eq!(funds[0].list_date.unwrap().to_string(), "2025-01-02");
    let ids = parse_szse_limit20_etf_ids(&bytes(szse_funds("tab2", "158011"))).unwrap();
    assert_eq!(
        ids,
        BTreeSet::from([SecurityId::parse("158011.SZ").unwrap()])
    );
}

struct Mock(Mutex<BTreeMap<String, Value>>);

impl HttpTransport for Mock {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let referer = if url.starts_with("https://query.sse.com.cn/") {
            "https://www.sse.com.cn/"
        } else {
            "https://www.szse.cn/"
        };
        assert!(headers.contains(&("Referer", referer)));
        let body = self
            .0
            .lock()
            .unwrap()
            .remove(url)
            .unwrap_or_else(|| panic!("unexpected request {url}"));
        Ok(HttpResponse {
            url: url.into(),
            status: if url.ends_with("=2") { 201 } else { 200 },
            body: bytes(body),
        })
    }
}

fn client(routes: BTreeMap<String, Value>) -> (HttpClient, Arc<Mock>) {
    let mock = Arc::new(Mock(Mutex::new(routes)));
    (
        HttpClient::with_transport(
            HttpConfig {
                min_domain_interval: Duration::ZERO,
                ..Default::default()
            },
            mock.clone(),
        ),
        mock,
    )
}

#[test]
fn fetch_and_parse_exchange_round_trip_with_mock_transport() {
    let [first, second] = sse_etf_pages();
    let mut routes = BTreeMap::from([
        (SSE_STOCK_MAIN_URL.into(), main_stocks()),
        (SSE_STOCK_STAR_URL.into(), star_stocks()),
        (sse_etf_page_url(1), first),
        (sse_etf_page_url(2), second),
    ]);
    for (query, pages) in [
        (
            "1110&TABKEY=tab1",
            [
                szse_active(),
                report("tab1", json!([{"agdm":"000003","agjc":"","agssrq":"-"}])),
            ],
        ),
        (
            "1793_ssgs&TABKEY=tab2",
            [report("tab2", json!([])), szse_delisted()],
        ),
        (
            "1105&TABKEY=tab1&selectJjlb=ETF",
            [szse_funds("tab1", "158000"), szse_funds("tab1", "158011")],
        ),
        (
            "1105&TABKEY=tab2",
            [
                json!([{"metadata":{"pagecount":"2"},"data":[]}]),
                szse_funds("tab2", "158011"),
            ],
        ),
    ] {
        for (i, page) in pages.into_iter().enumerate() {
            let url = format!(
                "https://www.szse.cn/api/report/ShowReport/data?SHOWTYPE=JSON&CATALOGID={query}&PAGENO={}",
                i + 1
            );
            routes.insert(url, page);
        }
    }
    let (client, mock) = client(routes);
    let path =
        std::env::temp_dir().join(format!("qsuite-security-round-trip-{}", std::process::id()));
    let cache = RawCache::new(&path);
    assert_eq!(
        fetch_exchange_security_raw(&client, &cache).unwrap(),
        ExchangeSecurityFetchReport {
            datasets_fetched: 7,
            pages_fetched: 12
        }
    );
    assert!(mock.0.lock().unwrap().is_empty());
    let meta = cache.read_meta(SSE_ETF_ACTIVE_REL).unwrap();
    assert_eq!((meta.url, meta.status), (sse_etf_page_url(1), 201));
    let rows = parse_exchange_security_raw(&cache).unwrap();
    assert_eq!(rows.len(), 10);
    assert!(rows.windows(2).all(|r| r[0].security_id < r[1].security_id));
    let stock = rows
        .iter()
        .find(|r| r.security_id.code() == "000003")
        .unwrap();
    assert_eq!(stock.display_name, "PT金田Ａ");
    assert_eq!(stock.list_date.unwrap().to_string(), "1991-01-14");
    assert_eq!(stock.delist_date.unwrap().to_string(), "2002-06-14");
    let tagged: Vec<_> = rows
        .iter()
        .filter(|r| r.is_limit_20_etf)
        .map(|r| r.security_id.to_string())
        .collect();
    assert_eq!(tagged, ["158011.SZ"]);
    fs::write(cache.data_path(SZSE_ETF_LIMIT20_REL), b"[]").unwrap();
    assert!(matches!(
        parse_exchange_security_raw(&cache),
        Err(IngestError::RawIntegrityMismatch { .. })
    ));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn pagination_rejects_excessive_counts_before_fetching_another_page() {
    let path = std::env::temp_dir().join(format!("qsuite-security-cap-{}", std::process::id()));
    let cache = RawCache::new(&path);
    let (sse, _) = client(BTreeMap::from([
        (SSE_STOCK_MAIN_URL.into(), main_stocks()),
        (SSE_STOCK_STAR_URL.into(), star_stocks()),
        (
            sse_etf_page_url(1),
            json!({"pageHelp":{"pageCount":0,"total":SSE_MAX_PAGES*SSE_ETF_PAGE_SIZE+1}}),
        ),
    ]));
    assert!(matches!(
        fetch_sse_security_raw(&sse, &cache),
        Err(IngestError::Parse { .. })
    ));
    let (szse, _) = client(BTreeMap::from([(
        szse_page_url("1110", "tab1", "", 1),
        json!([{"metadata":{"pagecount":SZSE_MAX_PAGES+1}}]),
    )]));
    assert!(matches!(
        fetch_szse_security_raw(&szse, &cache),
        Err(IngestError::Parse { .. })
    ));
    fs::remove_dir_all(path).unwrap();
}
