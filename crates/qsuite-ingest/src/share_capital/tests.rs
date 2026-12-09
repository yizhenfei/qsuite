use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use qsuite_core::{Board, SecurityId, SecurityInfo, ShareCapital, TradeDate, TradingCalendar};
use qsuite_store::DataStore;

use super::{build_share_capital, fetch_share_capital_raw, sources::*};
use crate::{
    AuditEvent, AuditLog, AuditRecord, HttpClient, HttpConfig, HttpResponse, HttpTransport,
    IngestError, RawCache,
};

fn date(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn stock(id: &str, listed: &str, delisted: Option<&str>) -> SecurityInfo {
    SecurityInfo::stock(
        id.parse().unwrap(),
        Board::Main,
        id,
        date(listed),
        delisted.map(date),
    )
    .unwrap()
}

fn sina_fixture() -> Vec<u8> {
    let html = r#"
        <table id="StockStructureNewTable0">
          <tr><td>·变动日期</td><td>20240104</td><td>2024-01-03</td></tr>
          <tr><td>·总股本<a>(历史记录)</a></td><td>1,234.56789 万股</td><td>10.05 万股</td></tr>
          <tr><td>&nbsp;&nbsp;流通A股</td><td>0.12345 万股</td><td>--</td></tr>
        </table>"#;
    let (bytes, _, errors) = encoding_rs::GBK.encode(html);
    assert!(!errors);
    bytes.into_owned()
}

#[test]
fn eastmoney_pages_and_exact_shares() {
    assert_eq!(
        parse_eastmoney(br#"{"result":null}"#, "test").unwrap(),
        (1, vec![])
    );
    let (pages, rows) = parse_eastmoney(br#"{"result":{"pages":2,"data":[
        {"SECUCODE":"600000.SH","END_DATE":"2024-01-04 00:00:00","TOTAL_SHARES":9007199254740992.5,"LISTED_A_SHARES":null},
        {"SECUCODE":"000001.SZ","END_DATE":"2024-01-03","TOTAL_SHARES":"9223372036854775807","LISTED_A_SHARES":"20.5"},
        {"SECUCODE":"000001.SZ","END_DATE":"2024-01-04","TOTAL_SHARES":1.23e7,"LISTED_A_SHARES":0},
        {"SECUCODE":"830001.BJ","TOTAL_SHARES":100},
        {"SECUCODE":"400001.NQ","TOTAL_SHARES":100},
        {"SECUCODE":"000001.HK","TOTAL_SHARES":100}
    ]}}"#, "test").unwrap();
    assert_eq!(pages, 2);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].change_date, date("2024-01-04"));
    assert_eq!(
        (rows[0].total_shares, rows[0].circulating_shares),
        (9_007_199_254_740_993, 0)
    );
    assert_eq!(
        (rows[1].total_shares, rows[1].circulating_shares),
        (i64::MAX, 21)
    );
    assert_eq!(rows[2].total_shares, 12_300_000);
    assert_eq!(
        parse_eastmoney(br#"{"result":{"data":[]}}"#, "test")
            .unwrap()
            .0,
        1
    );
}

#[test]
fn eastmoney_skips_invalid_codes_and_absent_total_shares() {
    let (_, rows) = parse_eastmoney(
        br#"{"result":{"data":[
            {"SECUCODE":"A20634.SZ","END_DATE":"2024-01-04","TOTAL_SHARES":100,"LISTED_A_SHARES":1},
            {"SECUCODE":"600000.SH","END_DATE":"2024-01-04","TOTAL_SHARES":null,"LISTED_A_SHARES":1},
            {"SECUCODE":"600000.SH","END_DATE":"2024-01-04","LISTED_A_SHARES":1},
            {"SECUCODE":"000001.SZ","END_DATE":"2024-01-04","TOTAL_SHARES":100,"LISTED_A_SHARES":1}
        ]}}"#,
        "test",
    )
    .unwrap();

    assert_eq!(
        rows,
        [ShareCapital {
            security_id: "000001.SZ".parse().unwrap(),
            change_date: date("2024-01-04"),
            total_shares: 100,
            circulating_shares: 1,
        }]
    );
}

#[test]
fn sina_decodes_dates_and_converts_ten_thousand_shares() {
    let id = "600000.SH".parse().unwrap();
    assert_eq!(
        parse_sina(id, &sina_fixture()).unwrap(),
        [
            ShareCapital {
                security_id: id,
                change_date: date("2024-01-04"),
                total_shares: 12_345_679,
                circulating_shares: 1235
            },
            ShareCapital {
                security_id: id,
                change_date: date("2024-01-03"),
                total_shares: 100_500,
                circulating_shares: 0
            },
        ]
    );
}

#[test]
fn clips_lifecycles_and_keeps_last_valid_entry_per_date() {
    let old = stock("600000.SH", "2024-01-03", Some("2024-01-08"));
    let recode = stock("600001.SH", "2024-01-08", None);
    let stocks = [(old.security_id, &old), (recode.security_id, &recode)].into();
    let row = |security_id, day, total_shares, circulating_shares| ShareCapital {
        security_id,
        change_date: date(day),
        total_shares,
        circulating_shares,
    };
    let a = old.security_id;
    let b = recode.security_id;
    let rows = vec![
        row(b, "2024-01-08", 31, 0),
        row(a, "2024-01-04", 20, 1),
        row(a, "2024-01-02", 15, 0),
        row(a, "2024-01-01", 10, 0),
        row(b, "2024-01-10", 40, 0),
        row(a, "2024-01-04", 25, 5),
        row(a, "2024-01-04", 25, -1),
        row(a, "2024-01-06", 0, 0),
        row(a, "2024-01-07", 3, 4),
        row(a, "2024-01-08", 30, 0),
        row(b, "2024-01-07", 30, 0),
        row(b, "2024-01-09", 32, 0),
        row("600005.SH".parse().unwrap(), "2024-01-04", 10, 0),
    ];
    assert_eq!(
        super::build::clean_rows(rows, &stocks, date("2024-01-09")),
        [
            row(a, "2024-01-02", 15, 0),
            row(a, "2024-01-04", 25, 5),
            row(b, "2024-01-07", 30, 0),
            row(b, "2024-01-08", 31, 0),
            row(b, "2024-01-09", 32, 0),
        ]
    );
}

#[derive(Default)]
struct Sources(Mutex<Vec<String>>);

impl HttpTransport for Sources {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        self.0.lock().unwrap().push(url.to_owned());
        let body = if url.contains("1990-01-01") {
            if url.contains("pageNumber=1") {
                br#"{"result":{"pages":2,"data":[]}}"#.to_vec()
            } else {
                br#"{"result":{"pages":2,"data":[{"SECUCODE":"600000.SH","END_DATE":"1990-12-19","TOTAL_SHARES":100,"LISTED_A_SHARES":1}]}}"#.to_vec()
            }
        } else if url.ends_with("/600001.phtml") {
            sina_fixture()
        } else {
            assert!(url.contains("RPT_F10_EH_EQUITY"), "{url}");
            br#"{"result":null}"#.to_vec()
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body,
        })
    }
}

#[test]
fn fetch_reuses_complete_years_repairs_pages_and_build_audits_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let calendar = TradingCalendar::new(vec![date("1990-12-19"), date("2024-01-03")]).unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    store
        .publish_security_info(&[
            stock("600000.SH", "1990-12-19", None),
            stock("600001.SH", "2024-01-03", Some("2024-01-04")),
        ])
        .unwrap();
    let sources = Arc::new(Sources::default());
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        sources.clone(),
    );
    let cache = RawCache::new(store.raw_dir());
    let cutoff = date("2024-01-04");
    let fetch = |force| {
        fetch_share_capital_raw(&client, &store, cutoff, force, None).unwrap();
        std::mem::take(&mut *sources.0.lock().unwrap())
    };
    assert_eq!(fetch(false).len(), 37);
    assert!(fetch(false).is_empty());

    std::fs::write(cache.data_path(&eastmoney_path(1990, 2)), "broken").unwrap();
    let refresh = fetch(false);
    assert_eq!(refresh.len(), 2);
    assert!(refresh.iter().all(|url| url.contains("1990-01-01")));

    let path = eastmoney_path(2024, 1);
    let mut meta = cache.read_meta(&path).unwrap();
    meta.fetched_at = "2024-01-02T00:00:00Z".into();
    std::fs::write(cache.meta_path(&path), serde_json::to_vec(&meta).unwrap()).unwrap();
    let refresh = fetch(false);
    assert_eq!(refresh.len(), 1);
    assert!(refresh[0].contains("2024-01-01"));
    assert_eq!(fetch(true).len(), 37);

    let mut audit = AuditLog::create(&store.logs_dir(), "build").unwrap();
    let rows = build_share_capital(&store, cutoff, Some(&mut audit)).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[1].security_id,
        "600001.SH".parse::<SecurityId>().unwrap()
    );
    assert_eq!(rows[1].change_date, calendar.last());
    assert_eq!(rows, store.verify_share_capital().unwrap());
    let records = std::fs::read_to_string(audit.path()).unwrap();
    let rec: AuditRecord = serde_json::from_str(records.trim()).unwrap();
    assert!(
        matches!(rec.event, AuditEvent::SingleSourceFallback { source, key, .. }
        if source == "sina" && key == "600001.SH")
    );
}
