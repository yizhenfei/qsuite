use qsuite_core::*;
use qsuite_ingest::*;
use qsuite_store::DataStore;
use std::{collections::BTreeMap, fs, path::PathBuf, sync::Arc, time::Duration};
#[path = "support/security.rs"]
mod support;

struct Temp(PathBuf);
impl Temp {
    fn new(label: &str) -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "qsuite-security-{label}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn date(value: &str) -> TradeDate {
    value.parse().unwrap()
}
fn id(value: &str) -> SecurityId {
    value.parse().unwrap()
}
fn record(code: &str, name: &str, listed: &str) -> RawSecurityRecord {
    let security_id = id(code);
    let board = infer_stock_board(security_id).unwrap_or(Board::Etf);
    RawSecurityRecord {
        security_id,
        board,
        display_name: name.into(),
        exchange: security_id.exchange(),
        security_type: if board == Board::Etf {
            SecurityType::Etf
        } else {
            SecurityType::Stock
        },
        list_date: parse_date_opt(listed).unwrap(),
        delist_date: None,
        category_hint: None,
        index_hint: None,
        is_limit_20_etf: false,
    }
}
fn calendar(store: &DataStore, cutoff: TradeDate) {
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, cutoff]).unwrap())
        .unwrap();
}
#[test]
fn reconcile_stocks_etfs_index_quorum_and_cutoff_truncation() {
    let root = Temp::new("rules");
    let mut log = AuditLog::create(&root.0, "rules").unwrap();
    let listed = "2000-01-01";
    let cutoff = date("2020-01-01");
    let mut exchange = vec![
        record("600000.SH", "Main", listed),
        record("000003.SZ", "Delisted", listed),
        record("300001.SZ", "ChiNext", listed),
        record("688001.SH", "Star", listed),
        record("600010.SH", "Future", "2021-01-01"),
        record("600011.SH", "Missing", ""),
        record("510300.SH", "沪深300ETF", listed),
        record("510010.SH", "", ""),
        record("588000.SH", "科创ETF", listed),
    ];
    exchange[0].delist_date = Some(date("2021-01-01"));
    exchange[1].delist_date = Some(date("2015-01-01"));
    let mut eastmoney = exchange[..3].to_vec();
    eastmoney[1].list_date = Some(date("2002-01-01"));
    eastmoney[2].list_date = Some(date("2003-01-01"));
    let mut profiles: BTreeMap<_, _> = exchange[..2]
        .iter()
        .map(|r| (r.security_id, r.clone()))
        .collect();
    profiles.get_mut(&id("000003.SZ")).unwrap().delist_date = Some(date("2016-01-01"));
    profiles.get_mut(&id("600000.SH")).unwrap().delist_date = None;
    let fund_profile = record("510010.SH", "黄金ETF", listed);
    let archived = [
        record("510110.SH", "清盘ETF", ""),
        record("510120.SH", "未交易ETF", ""),
    ];
    let bounds = parse_sohu_etf_bounds(br#"[{"status":0,"hq":[["2015-01-02"],["2006-01-04"]]}]"#)
        .unwrap()
        .unwrap();
    for bytes in [
        "{}",
        "[]",
        r#"[{"status":1}]"#,
        r#"[{"status":0}]"#,
        r#"[{"status":0,"hq":[]}]"#,
    ] {
        assert_eq!(parse_sohu_etf_bounds(bytes.as_bytes()).unwrap(), None);
    }
    let inputs = SecurityReconcileInputs {
        exchange: &exchange,
        eastmoney_stocks: &eastmoney,
        eastmoney_etfs: &archived,
        sina_stocks: &[],
        sina_etfs: &[],
        sina_stock_profiles: &profiles,
        sina_etf_profiles: &BTreeMap::from([(fund_profile.security_id, fund_profile)]),
        sohu_delisted_etf_bounds: &BTreeMap::from([(archived[0].security_id, bounds)]),
    };
    let rows = reconcile_security_info(&inputs, cutoff, Some(&mut log)).unwrap();
    let find = |code: &str| rows.iter().find(|r| r.security_id == id(code)).unwrap();
    assert_eq!(rows.len(), 9);
    for (code, board) in [
        ("600000.SH", Board::Main),
        ("000003.SZ", Board::Main),
        ("300001.SZ", Board::ChiNext),
        ("688001.SH", Board::Star),
    ] {
        assert_eq!(
            (find(code).board, find(code).list_date),
            (board, date(listed))
        );
    }
    assert_eq!(find("600000.SH").delist_date, None);
    assert_eq!(find("000003.SZ").delist_date, Some(date("2015-01-01")));
    assert_eq!(find("510110.SH").list_date, date("2006-01-04"));
    assert_eq!(find("510110.SH").delist_date, Some(date("2015-01-03")));
    for (code, cycle) in [
        ("510300.SH", SettlementCycle::TPlus1),
        ("510010.SH", SettlementCycle::TPlus0),
        ("588000.SH", SettlementCycle::TPlus1),
    ] {
        assert_eq!(find(code).settlement_cycle, Some(cycle));
    }
    assert_eq!(find("510010.SH").display_name, "黄金ETF");
    assert_eq!(find(CSI300_INDEX_ID).list_date, date(CSI300_LIST_DATE_STR));
    let events = fs::read_to_string(log.path())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<AuditRecord>(line).unwrap().event)
        .collect::<Vec<_>>();
    for (code, source, chosen) in [
        ("000003.SZ", "eastmoney", listed),
        ("300001.SZ", "eastmoney", listed),
        ("000003.SZ", "sina", "2015-01-01"),
    ] {
        assert!(events.iter().any(|e|matches!(e,AuditEvent::DiscrepancyResolved{key,dissenting_source,chosen:value,..} if key==code && dissenting_source==source && value==chosen)));
    }
    for (code, source) in [
        ("600000.SH", "exchange"),
        ("688001.SH", "exchange"),
        ("510010.SH", "sina"),
        ("510110.SH", "sohu_hishq"),
    ] {
        assert!(events.iter().any(|e|matches!(e,AuditEvent::SingleSourceFallback{key,source:s,..} if key==code && s==source)));
    }
    for rule in ["skip_stock_missing_list_date", "skip_untraded_delisted_etf"] {
        assert!(
            events
                .iter()
                .any(|e| matches!(e,AuditEvent::SpecialRuleApplied{rule:r,..} if r==rule))
        );
    }
    let earlier = reconcile_security_info(&inputs, date("2010-01-01"), None).unwrap();
    assert_eq!(
        earlier
            .iter()
            .find(|r| r.security_id == id("510110.SH"))
            .unwrap()
            .delist_date,
        None
    );
    let before_index = reconcile_security_info(&inputs, date("2005-04-07"), None).unwrap();
    assert!(
        before_index
            .iter()
            .all(|r| r.security_type != SecurityType::Index)
    );
    assert!(
        reconcile_security_info(&inputs, csi300_list_date(), None)
            .unwrap()
            .iter()
            .any(|r| r.security_id == id(CSI300_INDEX_ID))
    );
    let mut dissent = profiles.clone();
    dissent.get_mut(&id("000003.SZ")).unwrap().list_date = Some(date("2004-01-01"));
    let split = SecurityReconcileInputs {
        sina_stock_profiles: &dissent,
        ..inputs
    };
    assert!(
        matches!(reconcile_security_info(&split,cutoff,Some(&mut log)),Err(IngestError::QuorumFailed{key,..}) if key=="000003.SZ")
    );
    let last = fs::read_to_string(log.path()).unwrap();
    assert!(
        matches!(serde_json::from_str::<AuditRecord>(last.lines().last().unwrap()).unwrap().event,AuditEvent::QuorumError{key,..} if key=="000003.SZ")
    );
    let conflict = SecurityReconcileInputs {
        exchange: &[],
        ..inputs
    };
    assert!(matches!(
        reconcile_security_info(&conflict, cutoff, None),
        Err(IngestError::QuorumFailed { .. })
    ));
}

#[test]
fn offline_fetch_and_build_security_info_into_store() {
    let root = Temp::new("offline");
    let store = DataStore::new(&root.0);
    let cache = RawCache::new(store.raw_dir());
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(support::SecuritySources),
    );
    let cutoff = date("2020-01-01");
    for (force, cached) in [(false, false), (false, true), (true, false)] {
        let mut events = Vec::new();
        let report = fetch_security_raw_with_progress(&client, &cache, cutoff, force, |p| {
            events.push((p.stage.to_owned(), p.detail.to_owned(), p.skipped))
        })
        .unwrap();
        assert_eq!(
            (
                report.datasets_fetched,
                report.pages_fetched,
                report.datasets_skipped
            ),
            if cached { (0, 0, 9) } else { (9, 9, 0) }
        );
        let lists: Vec<_> = events
            .iter()
            .filter(|(stage, _, _)| stage == "list")
            .collect();
        assert_eq!(lists.len(), 9);
        assert!(lists.iter().all(|event| event.2 == cached));
        let pages: Vec<_> = events
            .iter()
            .filter(|(stage, _, _)| stage == "list_page")
            .map(|(_, rel, _)| rel.as_str())
            .collect();
        if cached {
            assert!(pages.is_empty());
        } else {
            assert_eq!(pages, [SSE_ETF_ACTIVE_REL, EM_STOCK_ORGINFO_REL]);
        }
        for (stage, code) in [
            ("sina_fund_profile", "510010.SH"),
            ("sohu_delisted_etf", "510110.SH"),
        ] {
            assert!(events.contains(&(stage.into(), code.into(), cached)));
        }
        assert_eq!(
            (report.profiles_fetched, report.delisted_etfs_fetched),
            if cached { (0, 0) } else { (1, 1) }
        );
        assert_eq!(
            (report.profiles_skipped, report.delisted_etfs_skipped),
            if cached { (1, 1) } else { (0, 0) }
        );
    }
    calendar(&store, cutoff);
    let (rows, manifest) = build_security_info(&store, cutoff, None).unwrap();
    assert_eq!(manifest.tables.security_info.unwrap().row_count, 4);
    assert_eq!(rows, store.verify_security_info().unwrap());
    assert_eq!(
        rows.iter()
            .find(|r| r.security_id == id("510010.SH"))
            .unwrap()
            .settlement_cycle,
        Some(SettlementCycle::TPlus0)
    );
    let archived = id("600001.SH");
    let html = "<td>证券简称</td><td>历史股票</td><td>上市日期</td><td>2001-01-01</td>";
    let bytes = encoding_rs::GB18030.encode(html).0;
    cache
        .write(
            &sina_corp_info_rel(archived),
            &sina_corp_info_url(archived.code()),
            200,
            &bytes,
        )
        .unwrap();
    let (rows, _) = build_security_info(&store, cutoff, None).unwrap();
    assert_eq!(
        rows.iter()
            .find(|r| r.security_id == archived)
            .unwrap()
            .list_date,
        date("2001-01-01")
    );
    fs::write(cache.data_path(&sina_corp_info_rel(archived)), b"corrupt").unwrap();
    let (rows, _) = build_security_info(&store, cutoff, None).unwrap();
    assert!(rows.iter().all(|r| r.security_id != archived));
}

#[test]
fn stock_profiles_requested_for_missing_listing_vote_and_delisted_stock() {
    struct StockSources;
    impl HttpTransport for StockSources {
        fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            let body = if url == SSE_STOCK_MAIN_URL {
                r#"{"result":[
                    {"A_STOCK_CODE":"600000","SEC_NAME_CN":"Agreed","LIST_DATE":"19901219"},
                    {"A_STOCK_CODE":"600001","SEC_NAME_CN":"Missing EM","LIST_DATE":"19901219"},
                    {"A_STOCK_CODE":"600002","SEC_NAME_CN":"Delisted","LIST_DATE":"19901219","DELIST_DATE":"20100101"}
                ]}"#
            } else if url == em_orginfo_page_url(1) {
                r#"{"result":{"pages":2,"data":[{"SECUCODE":"600000.SH","LISTING_DATE":"1990-12-19"}]}}"#
            } else if url == em_orginfo_page_url(2) {
                r#"{"result":{"pages":2,"data":[{"SECUCODE":"600002.SH","LISTING_DATE":"1990-12-19"}]}}"#
            } else if url == sina_corp_info_url("600001") || url == sina_corp_info_url("600002") {
                "<table></table>"
            } else {
                return support::SecuritySources.get(url, headers);
            };
            Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: body.as_bytes().into(),
            })
        }
    }

    let root = Temp::new("on-demand");
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(StockSources),
    );
    let mut stocks = Vec::new();
    let mut pages = Vec::new();
    fetch_security_raw_with_progress(
        &client,
        &RawCache::new(&root.0),
        date("2020-01-01"),
        false,
        |p| {
            if p.stage == "sina_stock_profile" {
                stocks.push(p.detail.to_owned());
            }
            if p.stage == "list_page" && p.detail == EM_STOCK_ORGINFO_REL {
                pages.push((p.index, p.total));
            }
        },
    )
    .unwrap();
    assert_eq!(stocks, ["600001.SH", "600002.SH"]);
    assert_eq!(pages, [(1, 2), (2, 2)]);
}

#[test]
#[ignore]
fn live_security_sample_reconcile_and_publish() {
    let root = Temp::new("live");
    let store = DataStore::new(&root.0);
    let cache = RawCache::new(store.raw_dir());
    let client = HttpClient::new(HttpConfig::default())
        .with_domain_interval(SOHU_HOST, Duration::from_millis(SOHU_MIN_INTERVAL_MS))
        .with_domain_interval(SSE_HOST, Duration::from_millis(SSE_MIN_INTERVAL_MS))
        .with_domain_interval(SZSE_HOST, Duration::from_millis(SZSE_MIN_INTERVAL_MS))
        .with_domain_interval(EM_DC_HOST, Duration::from_millis(EM_DC_MIN_INTERVAL_MS))
        .with_domain_interval(SINA_VIP_HOST, Duration::from_millis(SINA_MIN_INTERVAL_MS))
        .with_domain_interval(SINA_FUND_HOST, Duration::from_millis(SINA_MIN_INTERVAL_MS));
    let cutoff = date(&chrono::Utc::now().date_naive().to_string());
    fetch_exchange_security_raw(&client, &cache).unwrap();
    fetch_eastmoney_security_raw(&client, &cache).unwrap();
    fetch_sina_market_lists(&client, &cache).unwrap();
    let read = |path: &str| cache.read_verified(path).unwrap().0;
    let exchange = parse_exchange_security_raw(&cache).unwrap();
    let em_stocks = parse_eastmoney_stocks(&read(EM_STOCK_ORGINFO_REL)).unwrap();
    let em_etfs = parse_eastmoney_etf_catalog(&read(EM_FUND_SEARCH_REL)).unwrap();
    let mut sina_stocks = parse_sina_hq_stocks(&read(SINA_STOCK_SH_REL)).unwrap();
    sina_stocks.extend(parse_sina_hq_stocks(&read(SINA_STOCK_SZ_REL)).unwrap());
    let sina_etfs = parse_sina_hq_etfs(&read(SINA_ETF_LIST_REL)).unwrap();
    let stocks = SAMPLE_STOCKS.map(id);
    let delisted = SAMPLE_DELISTED_ETFS.map(id);
    let profile_etf = exchange
        .iter()
        .filter(|r| r.security_type == SecurityType::Etf)
        .find(|r| {
            std::iter::once(*r)
                .chain(
                    em_etfs
                        .iter()
                        .chain(&sina_etfs)
                        .filter(|s| s.security_id == r.security_id),
                )
                .all(|s| {
                    classify_etf(
                        s.security_id,
                        &s.display_name,
                        s.category_hint.as_deref(),
                        s.index_hint.as_deref(),
                        s.is_limit_20_etf,
                    )
                    .needs_profile_fetch
                })
        })
        .map(|r| r.security_id)
        .unwrap_or_else(|| id("510300.SH"));
    let (profiles, etf_profiles, bounds) =
        fetch_sample_profiles(&client, &cache, &[profile_etf], cutoff);
    let sample = |mut rows: Vec<RawSecurityRecord>| {
        rows.retain(|r| {
            stocks.contains(&r.security_id)
                || delisted.contains(&r.security_id)
                || r.security_id == profile_etf
        });
        rows
    };
    let inputs = SecurityReconcileInputs {
        exchange: &sample(exchange),
        eastmoney_stocks: &sample(em_stocks),
        eastmoney_etfs: &sample(em_etfs),
        sina_stocks: &sample(sina_stocks),
        sina_etfs: &sample(sina_etfs),
        sina_stock_profiles: &profiles,
        sina_etf_profiles: &etf_profiles,
        sohu_delisted_etf_bounds: &bounds,
    };
    calendar(&store, cutoff);
    let rows = reconcile_security_info(&inputs, cutoff, None).unwrap();
    for stock in stocks {
        assert!(rows.iter().any(|r| r.security_id == stock), "{stock}");
    }
    assert!(rows.iter().any(|r| r.security_id == id(CSI300_INDEX_ID)));
    for etf in delisted {
        assert!(
            rows.iter()
                .any(|r| r.security_id == etf && r.delist_date.is_some()),
            "{etf}"
        );
    }
    store.publish_security_info(&rows).unwrap();
    assert_eq!(rows, store.verify_security_info().unwrap());
}

const SAMPLE_STOCKS: [&str; 7] = [
    "600000.SH",
    "600001.SH",
    "688001.SH",
    "688086.SH",
    "000001.SZ",
    "000003.SZ",
    "300001.SZ",
];
const SAMPLE_DELISTED_ETFS: [&str; 2] = ["510110.SH", "510120.SH"];

type ProfileRecords = BTreeMap<SecurityId, RawSecurityRecord>;
type SampleBounds = BTreeMap<SecurityId, (TradeDate, TradeDate)>;

fn fetch_sample_profiles(
    client: &HttpClient,
    cache: &RawCache,
    etfs: &[SecurityId],
    cutoff: TradeDate,
) -> (ProfileRecords, ProfileRecords, SampleBounds) {
    let stocks = SAMPLE_STOCKS.map(id);
    let delisted = SAMPLE_DELISTED_ETFS.map(id);
    fetch_sina_stock_profiles(client, cache, &stocks, false).unwrap();
    fetch_sina_etf_profiles(client, cache, etfs, false).unwrap();
    fetch_sohu_delisted_etfs(client, cache, &delisted, cutoff, false, |_| {}).unwrap();
    let read = |path: &str| cache.read_verified(path).unwrap().0;
    let stock_profiles = stocks
        .into_iter()
        .map(|id| {
            (
                id,
                parse_sina_corp_info(id, &read(&sina_corp_info_rel(id))).unwrap(),
            )
        })
        .collect();
    let etf_profiles = etfs
        .iter()
        .map(|&id| {
            (
                id,
                parse_sina_fund_profile(id, &read(&sina_fund_profile_rel(id))).unwrap(),
            )
        })
        .collect();
    let bounds = delisted
        .into_iter()
        .map(|id| {
            let bounds = parse_sohu_etf_bounds(&read(&sohu_delisted_etf_rel(id)))
                .unwrap()
                .unwrap_or_else(|| panic!("missing trade bounds for {id}"));
            (id, bounds)
        })
        .collect();
    (stock_profiles, etf_profiles, bounds)
}

#[test]
#[ignore]
fn live_security_profiles_and_delisted_etfs_sample() {
    let root = Temp::new("live-profiles");
    let store = DataStore::new(&root.0);
    let cache = RawCache::new(store.raw_dir());
    let client = HttpClient::new(HttpConfig::default())
        .with_domain_interval(SOHU_HOST, Duration::from_millis(SOHU_MIN_INTERVAL_MS))
        .with_domain_interval(SINA_VIP_HOST, Duration::from_millis(SINA_MIN_INTERVAL_MS))
        .with_domain_interval(SINA_FUND_HOST, Duration::from_millis(SINA_MIN_INTERVAL_MS));
    let cutoff = date(&chrono::Utc::now().date_naive().to_string());
    let active = ["510300.SH", "513100.SH"];
    let (stocks, etfs, bounds) = fetch_sample_profiles(&client, &cache, &active.map(id), cutoff);
    let inputs = SecurityReconcileInputs {
        exchange: &active.map(|code| record(code, "", "")),
        eastmoney_stocks: &[],
        eastmoney_etfs: &SAMPLE_DELISTED_ETFS.map(|code| record(code, "清盘ETF", "")),
        sina_stocks: &[],
        sina_etfs: &[],
        sina_stock_profiles: &stocks,
        sina_etf_profiles: &etfs,
        sohu_delisted_etf_bounds: &bounds,
    };
    calendar(&store, cutoff);
    let rows = reconcile_security_info(&inputs, cutoff, None).unwrap();
    store.publish_security_info(&rows).unwrap();
    let verified = store.verify_security_info().unwrap();
    assert_eq!(rows, verified);
    let find = |code: &str| {
        verified
            .iter()
            .find(|r| r.security_id == id(code))
            .unwrap_or_else(|| panic!("missing {code}"))
    };
    for code in SAMPLE_STOCKS {
        assert_eq!(find(code).security_type, SecurityType::Stock);
    }
    for (code, cycle) in active
        .into_iter()
        .zip([SettlementCycle::TPlus1, SettlementCycle::TPlus0])
    {
        let row = find(code);
        assert_eq!(row.delist_date, None);
        assert_eq!(Some(row.list_date), etfs[&id(code)].list_date);
        assert_eq!(row.settlement_cycle, Some(cycle));
    }
    for code in SAMPLE_DELISTED_ETFS {
        assert!(find(code).delist_date.is_some(), "{code}");
    }
    assert_eq!(find(CSI300_INDEX_ID).list_date, date("2005-04-08"));
}
