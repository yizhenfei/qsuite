use qsuite_core::*;
use qsuite_ingest::*;

fn live(url: &str, referer: &str) -> Vec<u8> {
    HttpClient::new(HttpConfig {
        max_retries: 1,
        ..Default::default()
    })
    .get_bytes(url, &[("Referer", referer)])
    .unwrap()
    .body
}
#[test]
#[ignore]
fn live_sw() {
    for level in [IndustryLevel::Sector, IndustryLevel::Industry] {
        let (count, nodes) = parse_sw_list(
            &live(&sw_list_url(level, 1), "https://www.swsresearch.com/"),
            level,
        )
        .unwrap();
        assert_eq!(count, nodes.len());
        assert!(
            count
                >= if level == IndustryLevel::Sector {
                    31
                } else {
                    120
                }
        );
        let node = nodes.iter().find(|n| n.name.contains("银行")).unwrap();
        let (total, rows) = parse_sw_components(
            &live(
                &sw_components_url(&node.code, 1),
                "https://www.swsresearch.com/",
            ),
            node,
        )
        .unwrap();
        assert!(!rows.is_empty());
        println!("SW {level:?} {count} nodes, {} {total} members", node.name);
    }
}
#[test]
#[ignore]
fn live_sina() {
    let nodes = parse_sina_nodes(&live(&format!("{SINA_BASE}.getHQNodes"), SINA_REFERER)).unwrap();
    let sectors = nodes
        .iter()
        .filter(|n| n.level == IndustryLevel::Sector)
        .count();
    assert_eq!(sectors, 31);
    assert!(nodes.len() - sectors >= 120);
    for node in nodes
        .iter()
        .filter(|n| n.name == "银行" || n.name == "股份制银行")
    {
        let (_, rows) = parse_sina_components(
            &live(&sina_components_url(&node.code, 1), SINA_REFERER),
            node,
        )
        .unwrap();
        assert!(!rows.is_empty());
        println!(
            "Sina {sectors}/{} nodes, {} {} members",
            nodes.len() - sectors,
            node.name,
            rows.len()
        );
    }
}
#[test]
#[ignore]
fn live_f10() {
    let (pages, rows) = parse_industry_f10_page(&live(
        &f10_orginfo_page_url(1),
        "https://data.eastmoney.com/",
    ))
    .unwrap();
    assert!(pages >= 10);
    assert!(!rows.is_empty());
}

#[path = "support/industry.rs"]
mod fixtures;
#[path = "support/industry_stream.rs"]
mod industry_stream;
use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
struct Temp(std::path::PathBuf);
impl Temp {
    fn new() -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        Self(std::env::temp_dir().join(format!(
            "qs-industry-ingest-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        )))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn d(s: &str) -> TradeDate {
    s.parse().unwrap()
}
fn stock(id: &str) -> SecurityInfo {
    SecurityInfo::stock(
        id.parse().unwrap(),
        Board::Main,
        "stock",
        d("1990-12-19"),
        None,
    )
    .unwrap()
}

#[test]
fn vote_history_fallback_and_gaps() {
    let tmp = Temp::new();
    let mut audit = AuditLog::create(&tmp.0, "build").unwrap();
    let mut refs = vec![
        stock("600000.SH"),
        stock("600001.SH"),
        stock("000003.SZ"),
        stock("000004.SZ"),
        stock("000005.SZ"),
    ];
    refs[1].delist_date = Some(d("2001-01-01"));
    refs.push(
        SecurityInfo::index(
            "000300.SH".parse().unwrap(),
            "index",
            CALENDAR_START_DATE,
            None,
        )
        .unwrap(),
    );
    refs.push(
        SecurityInfo::etf(
            "510300.SH".parse().unwrap(),
            "ETF",
            CALENDAR_START_DATE,
            None,
            SettlementCycle::TPlus0,
        )
        .unwrap(),
    );
    let id = refs[0].security_id;
    let mut inputs = IndustryInputs::default();
    use IndustryLevel::*;
    use IndustrySource::*;
    for (date, level, source, name) in [
        (Some("1991-01-01"), Sector, Sw, "钢铁"),
        (Some("1991-01-01"), Industry, Sw, "普钢"),
        (Some("1992-01-01"), Sector, Sw, "钢铁"),
        (Some("1993-01-01"), Sector, Sw, "银行"),
        (Some("1993-01-01"), Industry, Sw, "股份制银行Ⅱ"),
        (None, Sector, Sina, " 银行Ⅰ "),
        (None, Sector, Eastmoney, "房地产"),
        (None, Industry, Sina, "城商行Ⅱ"),
    ] {
        inputs.observations.push(Observation {
            security_id: id,
            level,
            source,
            name: name.into(),
            effective_date: date.map(d),
        });
    }
    inputs.f10.insert(
        refs[1].security_id,
        ("钢铁-钢铁-普钢".into(), "房地产业".into()),
    );
    inputs
        .f10
        .insert(refs[4].security_id, ("".into(), "K70房地产业".into()));
    inputs.baostock = industry_stream::industry_stream()
        .query_stock_industry(None)
        .unwrap();
    let rows =
        reconcile_security_industry(&refs, &inputs, d("2024-01-01"), Some(&mut audit)).unwrap();
    assert_eq!(rows.len(), 6);
    // Before the first SW observation the two static sector votes conflict,
    // but the static city-bank industry still identifies its parent sector.
    let segments: Vec<_> = rows
        .iter()
        .filter(|r| r.security_id == id)
        .map(|r| {
            (
                r.in_date,
                r.out_date,
                r.sector.as_str(),
                r.industry.as_str(),
                r.subindustry.as_str(),
            )
        })
        .collect();
    assert_eq!(
        segments,
        [
            (
                refs[0].list_date,
                Some(d("1991-01-01")),
                "银行",
                "城商行",
                "城商行"
            ),
            (
                d("1991-01-01"),
                Some(d("1993-01-01")),
                "钢铁",
                "普钢",
                "普钢"
            ),
            (d("1993-01-01"), None, "银行", "股份制银行", "股份制银行"),
        ]
    );
    for (s, sector, industry) in [
        (1, "钢铁", "普钢"),
        (2, "银行", "银行"),
        (4, "房地产", "房地产"),
    ] {
        let r = rows
            .iter()
            .find(|r| r.security_id == refs[s].security_id)
            .unwrap();
        assert_eq!(
            (
                r.sector.as_str(),
                r.industry.as_str(),
                r.in_date,
                r.out_date
            ),
            (sector, industry, refs[s].list_date, refs[s].delist_date)
        );
    }
    let log = fs::read_to_string(audit.path()).unwrap();
    assert_eq!(log.matches("discrepancy_resolved").count(), 8);
    assert_eq!(log.matches("quorum_error").count(), 1);
    assert_eq!(log.matches("industry_unassigned").count(), 1);
    assert!(log.contains("000004.SZ") && log.contains("single_source_fallback"));
}
#[test]
fn raw_fetch_build_cache_and_force() {
    struct Counter(Arc<AtomicUsize>);
    impl HttpTransport for Counter {
        fn get(&self, url: &str, h: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            fixtures::IndustrySources.get(url, h)
        }
    }
    let refs = vec![stock("600000.SH"), stock("600001.SH")];
    let tmp = Temp::new();
    let cache = RawCache::new(&tmp.0);
    let calls = Arc::new(AtomicUsize::new(0));
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..Default::default()
        },
        Arc::new(Counter(calls.clone())),
    );
    let day = d("2024-01-01");
    let bao = AtomicUsize::new(0);
    let mut factory = || {
        bao.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(industry_stream::industry_stream()) as Box<dyn BaoStockTransport>)
    };
    fetch_industry_raw(&http, &mut factory, &cache, &refs, day, false).unwrap();
    let n = calls.load(Ordering::Relaxed);
    fetch_industry_raw(&http, &mut factory, &cache, &refs, day, false).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), n);
    let rows = prepare_security_industry(&cache, &refs, day, None).unwrap();
    assert_eq!(rows[0].in_date, refs[0].list_date);
    assert_eq!(rows[0].industry, "股份制银行");
    let change = d("2021-12-13");
    assert_eq!(rows[0].subindustry, "股份制银行");
    assert_eq!(rows[0].out_date, Some(change));
    assert_eq!(rows[1].in_date, change);
    assert_eq!(rows[1].subindustry, "全国性股份制银行");
    assert_eq!(rows[2].industry, "普钢");
    assert_eq!(rows[2].subindustry, "普钢");
    fetch_industry_raw(&http, &mut factory, &cache, &refs, day, true).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 2 * n);
    assert_eq!(bao.load(Ordering::Relaxed), 2);
}

#[test]
fn optional_baostock_session_error_preserves_strict_cache_validation() {
    let path = "industry/baostock_industry.json";
    let tmp = Temp::new();
    let cache = RawCache::new(&tmp.0);
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(fixtures::IndustrySources),
    );
    let refs = [stock("600000.SH"), stock("600001.SH")];
    let day = d("2024-01-01");
    let mut skipped = None;
    fetch_industry_raw_with_progress(
        &http,
        &mut || {
            Err(IngestError::Parse {
                source: "baostock".into(),
                detail: "10001011".into(),
            })
        },
        &cache,
        &refs,
        day,
        false,
        |progress| {
            if progress.rel_path == path {
                skipped = Some(progress.skipped);
            }
        },
    )
    .unwrap();
    assert_eq!(skipped, Some(true));
    assert!(!cache.data_path(path).exists() && !cache.meta_path(path).exists());
    let mut audit = AuditLog::create(&tmp.0, "build").unwrap();
    let rows = prepare_security_industry(&cache, &refs, day, Some(&mut audit)).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1].subindustry, "全国性股份制银行");
    assert_eq!(rows[2].subindustry, rows[2].industry);
    let log = fs::read_to_string(audit.path()).unwrap();
    assert!(log.contains(r#""rule":"optional_baostock_csrc_absent""#));

    cache.write(path, "baostock://fixture", 200, b"[]").unwrap();
    fs::write(cache.data_path(path), b"corrupt").unwrap();
    let assert_integrity_error = || {
        assert!(matches!(
            prepare_security_industry(&cache, &refs, day, None),
            Err(IngestError::RawIntegrityMismatch { path: actual, .. }) if actual == path
        ));
    };
    assert_integrity_error();
    fs::remove_file(cache.data_path(path)).unwrap();
    assert_integrity_error();
    fs::write(cache.data_path(path), b"[]").unwrap();
    fs::remove_file(cache.meta_path(path)).unwrap();
    assert_integrity_error();
}

#[test]
fn catalog_sizes_and_paged_memberships() {
    use serde_json::json;
    assert_eq!(
        sw_list_url(IndustryLevel::Subindustry, 2),
        format!(
            "{SW_BASE}/current/?page=2&page_size=500&indextype=%E4%B8%89%E7%BA%A7%E8%A1%8C%E4%B8%9A"
        )
    );
    for (count, level) in [
        (31, IndustryLevel::Sector),
        (124, IndustryLevel::Industry),
        (134, IndustryLevel::Industry),
    ] {
        let list=(0..count).map(|i|json!({"swindexcode":format!("{:06}",801000+i),"swindexname":format!("分类{i}")})).collect::<Vec<_>>();
        let (total, nodes) = parse_sw_list(
            &serde_json::to_vec(&json!({"data":{"count":count,"results":list}})).unwrap(),
            level,
        )
        .unwrap();
        assert_eq!((total, nodes.len()), (count, count));
    }
    struct Paged;
    impl HttpTransport for Paged {
        fn get(&self, url: &str, h: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            let data = if url == sw_components_url("801780", 1) {
                let rows=(0..100).map(|i|json!({"stockcode":format!("92{i:04}"),"stockname":"BJ","beginningdate":null})).collect::<Vec<_>>();
                json!({"data":{"count":101,"results":rows,"next":"http://www.swsresearch.com/api/invalid"}})
            } else if url == sw_components_url("801780", 2) {
                json!({"data":{"count":101,"results":[{"stockcode":"600000","stockname":"A","beginningdate":"2001-01-01"}]}})
            } else if url == sina_components_url("sw_yx", 1) {
                json!(
                    (0..100)
                        .map(|i| json!({"symbol":format!("bj92{i:04}")}))
                        .collect::<Vec<_>>()
                )
            } else if url == sina_components_url("sw_yx", 2) {
                json!([{"symbol":"sh600000"}])
            } else if url == f10_orginfo_page_url(1) {
                json!({"result":{"pages":2,"data":[{"SECUCODE":"600000.SH","EM2016":"钢铁-钢铁-普钢"}]}})
            } else if url == f10_orginfo_page_url(2) {
                json!({"result":{"pages":2,"data":[{"SECUCODE":"600001.SH","EM2016":"钢铁-钢铁-普钢"}]}})
            } else {
                return fixtures::IndustrySources.get(url, h);
            };
            Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: serde_json::to_vec(&data)?,
            })
        }
    }
    let tmp = Temp::new();
    let cache = RawCache::new(&tmp.0);
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..Default::default()
        },
        Arc::new(Paged),
    );
    let refs = [stock("600000.SH"), stock("600001.SH")];
    let date = d("2024-01-01");
    fetch_industry_raw(
        &http,
        &mut || Ok(Box::new(industry_stream::industry_stream())),
        &cache,
        &refs,
        date,
        false,
    )
    .unwrap();
    assert!(
        cache.is_valid("industry/sina/sw_yx_2.json") && cache.is_valid("industry/sw/801780_2.json")
    );
    assert!(cache.is_valid("industry/f10/orginfo_2.json"));
    let mut audit = AuditLog::create(&tmp.0, "build").unwrap();
    let rows = prepare_security_industry(&cache, &refs, date, Some(&mut audit)).unwrap();
    assert_eq!(rows[0].industry, "股份制银行");
    assert!(cache.is_valid("industry/sw/subindustry_1.json"));
    assert_eq!(rows[1].subindustry, "全国性股份制银行");
    assert_eq!(rows[2].industry, "普钢");
    let log = fs::read_to_string(audit.path()).unwrap();
    assert!(log.contains(r#""dissenting_source":"eastmoney""#));
    assert!(log.contains(r#""source":"eastmoney.EM2016""#));
}

#[test]
fn subindustry_history_splits_intervals_only_when_the_assignment_changes() {
    use IndustryLevel::*;
    let refs = [stock("600000.SH")];
    let security_id = refs[0].security_id;
    let mut inputs = IndustryInputs::default();
    for (level, effective_date, name) in [
        (Sector, None, "银行"),
        (Industry, None, "股份制银行"),
        (Subindustry, Some(d("2020-01-01")), "全国性股份制银行Ⅲ"),
        (Subindustry, Some(d("2021-01-01")), "全国性股份制银行"),
        (Subindustry, Some(d("2022-01-01")), "地方性股份制银行"),
        (Subindustry, Some(d("2025-01-01")), "未来分类"),
    ] {
        inputs.observations.push(Observation {
            security_id,
            source: IndustrySource::Sw,
            level,
            name: name.into(),
            effective_date,
        });
    }
    let rows = reconcile_security_industry(&refs, &inputs, d("2024-01-01"), None).unwrap();
    let assignments = rows
        .iter()
        .map(|row| {
            assert_eq!(row.sector, "银行");
            assert_eq!(row.industry, "股份制银行");
            (row.in_date, row.out_date, row.subindustry.as_str())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        assignments,
        [
            (refs[0].list_date, Some(d("2020-01-01")), "股份制银行"),
            (d("2020-01-01"), Some(d("2022-01-01")), "全国性股份制银行"),
            (d("2022-01-01"), None, "地方性股份制银行"),
        ]
    );
}
