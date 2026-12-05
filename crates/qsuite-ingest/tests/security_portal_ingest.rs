use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qsuite_core::{Board, SecurityId, SecurityType, SettlementCycle::*};
use qsuite_ingest::*;
use serde_json::{Value, json};

fn id(raw: &str) -> SecurityId {
    SecurityId::parse(raw).unwrap()
}
fn bytes(v: Value) -> Vec<u8> {
    serde_json::to_vec(&v).unwrap()
}

#[test]
fn eastmoney_stock_and_etf_catalog_parsing() {
    let active = json!({"result":{"data":[
        {"SECUCODE":"000001.SZ","SECURITY_NAME_ABBR":"平安银行","LISTING_DATE":"1991-04-03 00:00:00"},
        {"SECUCODE":"920000.BJ"},{"SECUCODE":"900901.SH"},{"SECUCODE":"invalid"}]}});
    let delisted = json!({"result":{"data":[{"SECUCODE":"600001.SH","SECURITY_NAME_ABBR":"邯郸钢铁","TRADE_MARKET":"退市","LISTING_DATE":"19980122"}]}});
    let single = parse_eastmoney_stocks(&bytes(active.clone())).unwrap();
    let records = parse_eastmoney_stocks(&bytes(json!([active, delisted]))).unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(single, records[..1]);
    assert_eq!(single[0].security_id, id("000001.SZ"));
    assert_eq!(single[0].list_date.unwrap().to_string(), "1991-04-03");
    assert_eq!(records[1].display_name, "邯郸钢铁");
    assert_eq!(records[1].list_date.unwrap().to_string(), "1998-01-22");

    let catalog = r#"var r = [["510300","","沪深300etf","指数型-股票",""],["159915","","创业板","ETF-场内",""],["510001","","ETF联接","ETF",""],["159002","","ETF","联接",""],["51000X","","ETF","",""],["000001","","ETF","",""],["510002","","普通基金","股票型",""]];"#;
    let funds = parse_eastmoney_etf_catalog(format!("\u{feff}{catalog}").as_bytes()).unwrap();
    assert_eq!(funds.len(), 2);
    assert_eq!(funds[0].security_id, id("510300.SH"));
    assert_eq!(funds[0].security_type, SecurityType::Etf);
    assert_eq!(funds[0].category_hint.as_deref(), Some("指数型-股票"));
    assert_eq!(funds[1].security_id, id("159915.SZ"));
    assert_eq!(funds[1].board, Board::Etf);
    assert_eq!(funds[1].display_name, "创业板");
}

#[test]
fn sina_market_lists_corp_info_gb18030_and_fund_profile_parsing() {
    let sh = json!([{"symbol":"sh600000","code":"600000","name":"浦发银行"},{"symbol":"bj920000","code":"920000"},{"symbol":"sh900901","code":"900901"}]);
    let sz = json!([{"symbol":"sz000001","code":"000001","name":"平安银行"}]);
    let stocks = parse_sina_hq_stocks(&bytes(json!([sh, sz]))).unwrap();
    assert_eq!(stocks.len(), 2);
    assert_eq!(stocks[0].security_id, id("600000.SH"));
    assert_eq!(stocks[1].security_id, id("000001.SZ"));
    assert_eq!(stocks[1].board, Board::Main);
    assert_eq!(stocks[1].display_name, "平安银行");
    let funds = parse_sina_hq_etfs(&bytes(json!([{"symbol":"sz159915","code":"159915","name":"创业板ETF"},{"symbol":"bj920000","code":"920000"}]))).unwrap();
    assert_eq!(funds.len(), 1);
    assert_eq!(funds[0].security_id, id("159915.SZ"));
    assert_eq!(funds[0].board, Board::Etf);

    for (date, labels, name, delisted) in [
        (
            "<a href='#'>1999-11-10</a>",
            "<td>证券简称：</td><td>浦发银行</td>",
            "浦发银行",
            None,
        ),
        (
            "1999-11-10",
            "<td>退市日期</td><td>2020-03-02</td>",
            "公司全称",
            Some("2020-03-02"),
        ),
        (
            "1999-11-10",
            "<td>终止上市日期</td><td>20200302</td>",
            "公司全称",
            Some("2020-03-02"),
        ),
    ] {
        let html = format!(
            "<table><tr><td>公司名称</td><td>公司全称</td></tr><tr><td class='title'>上市日期：</td><td>{date}</td></tr><tr>{labels}</tr></table>"
        );
        let encoded = encoding_rs::GB18030.encode(&html).0;
        let record = parse_sina_corp_info(id("600000.SH"), &encoded).unwrap();
        assert_eq!(record.display_name, name);
        assert_eq!(record.list_date.unwrap().to_string(), "1999-11-10");
        assert_eq!(
            record.delist_date.map(|d| d.to_string()).as_deref(),
            delisted
        );
    }
    let html = r#"<tr><td class="ct">上市日期：</td><td class="cc">--<br></tr><tr><td class="ct">发行价格：</td><td class="cc">16.88</td></tr>"#;
    let encoded = encoding_rs::GB18030.encode(html).0;
    let record = parse_sina_corp_info(id("000991.SZ"), &encoded).unwrap();
    assert_eq!(record.list_date, None);

    for (short, expected) in [("商品ETF", "商品ETF"), ("", "基金全称")] {
        let profile = json!({"result":{"data":{"jjjc":short,"jjqc":"基金全称","clrq":"20200102","fxsytz":"高风险","tzfw":"商品","tzmb":"跟踪豆粕指数"}}});
        let record = parse_sina_fund_profile(id("159985.SZ"), &bytes(profile)).unwrap();
        assert_eq!(record.display_name, expected);
        assert_eq!(record.list_date.unwrap().to_string(), "2020-01-02");
        assert_eq!(record.category_hint.as_deref(), Some("高风险 商品"));
        assert_eq!(record.index_hint.as_deref(), Some("跟踪豆粕指数"));
    }
}

#[test]
fn sina_fund_profile_category_and_settlement_cycle() {
    for (code, risk, scope, hint, cycle) in [
        (
            "510300.SH",
            "本基金属于股票型基金，预期风险与收益高于混合型基金、债券基金与货币市场基金。",
            "主要投资于标的指数成份股，可少量投资于债券、货币市场工具。",
            "本基金属于股票型基金",
            TPlus1,
        ),
        (
            "511010.SH",
            "本基金属于债券基金，其预期收益低于股票基金。",
            "",
            "本基金属于债券基金",
            TPlus0,
        ),
        ("513100.SH", "", "投资于境外市场", "境外", TPlus0),
        ("518880.SH", "", "投资于黄金现货合约", "黄金", TPlus0),
        ("511880.SH", "货币市场基金", "", "货币市场基金", TPlus0),
    ] {
        let profile = json!({"result":{"data":{"fxsytz":risk,"tzfw":scope}}});
        let record = parse_sina_fund_profile(id(code), &bytes(profile)).unwrap();
        assert_eq!(record.category_hint.as_deref(), Some(hint), "{code}");
        let class = classify_etf(
            record.security_id,
            &record.display_name,
            record.category_hint.as_deref(),
            record.index_hint.as_deref(),
            record.is_limit_20_etf,
        );
        assert_eq!(class.settlement_cycle, cycle, "{code}");
    }
}

#[derive(Default)]
struct Mock(Mutex<BTreeMap<String, (&'static str, Vec<u8>)>>);
impl Mock {
    fn expect(&self, url: String, referer: &'static str, body: Vec<u8>) {
        assert!(
            self.0
                .lock()
                .unwrap()
                .insert(url, (referer, body))
                .is_none()
        );
    }
}
impl HttpTransport for Mock {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let (referer, body) = self
            .0
            .lock()
            .unwrap()
            .remove(url)
            .unwrap_or_else(|| panic!("unexpected GET {url}"));
        assert!(headers.contains(&("Referer", referer)));
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body,
        })
    }
}

#[test]
fn mock_transport_portal_fetch_and_cached_profile_skip() {
    let mock = Arc::new(Mock::default());
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        mock.clone(),
    );
    let path = std::env::temp_dir().join(format!("qsuite-portal-{}", std::process::id()));
    let cache = RawCache::new(&path);
    let read = |rel: &str| cache.read_verified(rel).unwrap().0;
    let pages = [
        json!({"result":{"pages":2,"data":[]}}),
        json!({"result":{"data":[]}}),
    ];
    for (i, page) in pages.iter().enumerate() {
        mock.expect(
            em_orginfo_page_url(i + 1),
            EM_DC_REFERER,
            bytes(page.clone()),
        );
    }
    mock.expect(
        EM_FUND_SEARCH_URL.into(),
        EM_FUND_REFERER,
        b"var r=[];".to_vec(),
    );
    assert_eq!(
        fetch_eastmoney_security_raw(&client, &cache).unwrap(),
        ExchangeSecurityFetchReport {
            datasets_fetched: 2,
            pages_fetched: 3
        }
    );
    assert_eq!(read(EM_STOCK_ORGINFO_REL), bytes(json!(pages)));
    assert_eq!(read(EM_FUND_SEARCH_REL), b"var r=[];");

    mock.expect(
        sina_hq_count_url("sh_a"),
        SINA_REFERER,
        bytes(json!(SINA_MAX_PAGES * SINA_HQ_PAGE_SIZE + 1)),
    );
    assert!(matches!(
        fetch_sina_market_lists(&client, &cache),
        Err(IngestError::Parse { .. })
    ));
    for (node, total) in [
        ("sh_a", json!("81")),
        ("sz_a", json!(80)),
        ("etf_hq_fund", json!(0)),
    ] {
        mock.expect(sina_hq_count_url(node), SINA_REFERER, bytes(total));
        mock.expect(
            sina_hq_page_url(node, 1),
            SINA_REFERER,
            bytes(json!([{"node":node}])),
        );
    }
    mock.expect(sina_hq_page_url("sh_a", 2), SINA_REFERER, bytes(json!([])));
    assert_eq!(
        fetch_sina_market_lists(&client, &cache).unwrap(),
        ExchangeSecurityFetchReport {
            datasets_fetched: 3,
            pages_fetched: 4
        }
    );
    assert_eq!(
        read(SINA_STOCK_SH_REL),
        bytes(json!([[{"node":"sh_a"}],[]]))
    );
    assert_eq!(read(SINA_STOCK_SZ_REL), bytes(json!([[{"node":"sz_a"}]])));
    assert_eq!(
        read(SINA_ETF_LIST_REL),
        bytes(json!([[{"node":"etf_hq_fund"}]]))
    );

    let stock = id("600000.SH");
    let etf = id("159985.SZ");
    for (force, fetched, version) in [
        (false, 1, "original"),
        (false, 0, "original"),
        (true, 1, "refresh"),
    ] {
        if fetched == 1 {
            mock.expect(
                sina_corp_info_url(stock.code()),
                SINA_REFERER,
                version.as_bytes().into(),
            );
            mock.expect(
                sina_fund_profile_url(etf.code()),
                SINA_REFERER,
                version.as_bytes().into(),
            );
        }
        let report = ProfileFetchReport {
            fetched,
            skipped_cached: 1 - fetched,
        };
        assert_eq!(
            fetch_sina_stock_profiles(&client, &cache, &[stock], force).unwrap(),
            report
        );
        assert_eq!(
            fetch_sina_etf_profiles(&client, &cache, &[etf], force).unwrap(),
            report
        );
        assert_eq!(read(&sina_corp_info_rel(stock)), version.as_bytes());
        assert_eq!(read(&sina_fund_profile_rel(etf)), version.as_bytes());
    }
    assert!(mock.0.lock().unwrap().is_empty());
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn etf_classification_and_step2_profile_trigger() {
    for (code, name, cycle, limit) in [
        ("510300.SH", "沪深300ETF", TPlus1, false),
        ("513100.SH", "纳指ETF", TPlus0, false),
        ("513050.SH", "ETF", TPlus0, false),
        ("520001.SH", "ETF", TPlus0, false),
        ("511010.SH", "国债ETF", TPlus0, false),
        ("518880.SH", "黄金ETF", TPlus0, false),
        ("159985.SZ", "豆粕ETF", TPlus0, false),
        ("511880.SH", "银华日利", TPlus0, false),
        ("159915.SZ", "创业板ETF", TPlus1, true),
        ("588000.SH", "ETF", TPlus1, true),
        ("589001.SH", "ETF", TPlus1, true),
    ] {
        assert_eq!(
            classify_etf(id(code), name, None, None, false),
            EtfClassification {
                settlement_cycle: cycle,
                is_limit_20: limit,
                needs_profile_fetch: false
            },
            "{code}"
        );
    }
    let classify = |category, index, official| {
        classify_etf(id("159999.SZ"), "主题ETF", category, index, official)
    };
    assert!(classify(None, None, true).is_limit_20);
    assert!(!classify(None, None, true).needs_profile_fetch);
    for category in [
        None,
        Some("  "),
        Some("ETF-场内"),
        Some("其他"),
        Some("ETF"),
    ] {
        assert!(classify(category, None, false).needs_profile_fetch);
        assert!(!classify(category, Some("中证A500"), false).needs_profile_fetch);
    }
    assert_eq!(classify(None, Some("QDII"), false).settlement_cycle, TPlus0);
    assert!(!classify(Some("股票型"), None, false).needs_profile_fetch);
    assert!(!classify(Some("混合型"), None, false).needs_profile_fetch);
}
