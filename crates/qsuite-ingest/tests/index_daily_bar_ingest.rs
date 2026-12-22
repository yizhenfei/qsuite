use qsuite_core::*;
use qsuite_ingest::*;
use qsuite_store::DataStore;
use std::{fs, sync::Arc, time::Duration};

const CS: &[u8] = br#"{"code":"200","data":[
{"tradeDate":"20050408","open":100,"high":102,"low":98,"close":" 101 ","change":1,"tradingVol":2.10477345E10,"tradingValue":100.123456789012},
{"tradeDate":"20050407","open":99,"high":100,"low":98,"close":99,"change":null,"tradingVol":"1.5","tradingValue":null}]}"#;
const SOHU: &[u8] = br#"[{"status":0,"code":"zs_000300","hq":[
["2005-04-08","100","101","+1","1%","98","102","210477345","1001234.5679"],
["2005-04-07","99","99","--","-","98","100","1","2"]]}]"#;
const TX: &[u8] = br#"var k={"code":0,"data":{"sh000300":{"qfqday":[["2005-04-08","100","101","102","98","210477345"]]}}};"#;
fn id() -> SecurityId {
    "000300.SH".parse().unwrap()
}
fn launch() -> TradeDate {
    "2005-04-08".parse().unwrap()
}

struct Temp(DataStore);
impl Temp {
    fn new(tag: &str) -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "qsuite-index-ingest-{}-{tag}-{seq}",
            std::process::id()
        ));
        fs::create_dir(&root).unwrap();
        Self(DataStore::new(root))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.0.root());
    }
}
fn publish_refs(store: &DataStore, dates: impl Iterator<Item = TradeDate>) {
    let calendar =
        TradingCalendar::new(std::iter::once(CALENDAR_START_DATE).chain(dates).collect()).unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    store
        .publish_security_info(&[SecurityInfo::index(id(), "沪深300", launch(), None).unwrap()])
        .unwrap();
}

#[test]
fn provider_units_dates_and_precision() {
    let cs = parse_csindex_daily_bars(CS).unwrap();
    let sohu = parse_sohu_index_daily_bars(SOHU).unwrap();
    let tx = parse_tencent_index_daily_bars(id(), TX).unwrap();
    assert_eq!(cs[0].trade_date, launch().prev_day().unwrap());
    assert_eq!(
        (cs[0].pre_close, cs[0].volume, cs[0].amount),
        (None, 2, None)
    );
    assert_eq!(cs[1].amount, Some("10012345678.9012".parse().unwrap()));
    for b in [cs[1], sohu[1], tx[0]] {
        assert_eq!(
            (b.trade_date, b.open, b.high, b.low, b.close, b.volume),
            (
                launch(),
                100.into(),
                102.into(),
                98.into(),
                101.into(),
                21_047_734_500
            )
        );
    }
    assert_eq!(sohu[0].pre_close, None);
    assert_eq!(cs[1].pre_close, Some(100.into()));
    assert_eq!(sohu[1].pre_close, cs[1].pre_close);
    assert_eq!(sohu[1].amount, Some(Decimal::from(10_012_345_679_i64)));
    assert_eq!((tx[0].amount, tx[0].pre_close), (None, None));
    assert!(
        parse_sohu_index_daily_bars(br#"[{"status":1}]"#)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        parse_csindex_daily_bars_allow_close_only(
            br#"{"code":"200","data":[
                {"tradeDate":"20241230","open":null,"high":null,"low":null,"close":1000.0,"change":null,"tradingVol":null,"tradingValue":null},
                {"tradeDate":"20241231","open":null,"high":null,"low":null,"close":1010.5,"change":10.5,"tradingVol":1234,"tradingValue":2.5},
                {"tradeDate":"20250102","open":null,"high":null,"low":null,"close":0.0,"change":null,"tradingVol":0,"tradingValue":0}
            ]}"#
        )
        .unwrap()
        .len(),
        2
    );
    let close_only = parse_csindex_daily_bars_allow_close_only(
        br#"{"code":"200","data":[
            {"tradeDate":"20241230","open":null,"high":null,"low":null,"close":1000.0,"change":null,"tradingVol":null,"tradingValue":null},
            {"tradeDate":"20241231","open":1005.0,"high":1008.0,"low":1006.0,"close":1010.5,"change":10.5,"tradingVol":1234,"tradingValue":2.5},
            {"tradeDate":"20250102","open":null,"high":null,"low":null,"close":null,"change":null,"tradingVol":0,"tradingValue":0}
        ]}"#,
    )
    .unwrap();
    assert_eq!(close_only[0].open, close_only[0].close);
    assert_eq!(close_only[0].high, close_only[0].close);
    assert_eq!(close_only[0].low, close_only[0].close);
    assert_eq!(close_only[0].volume, 0);
    assert_eq!(close_only[0].amount, Some(Decimal::ZERO));
    assert_eq!(close_only[1].high, Decimal::new(10105, 1));
    assert_eq!(close_only[1].low, Decimal::from(1005));
    assert_eq!(close_only[1].pre_close, Some(Decimal::from(1000)));
}

#[test]
fn csindex_only_fetch_and_build_skips_sohu_and_tencent() {
    struct CsiOnlyTransport;
    impl HttpTransport for CsiOnlyTransport {
        fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            assert!(url.contains("www.csindex.com.cn/csindex-home/perf/index-perf"));
            assert!(headers.contains(&("Referer", CSINDEX_REFERER)));
            assert!(url.contains("indexCode=H00300"));
            Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: br#"{"code":"200","data":[
                    {"tradeDate":"20041231","open":null,"high":null,"low":null,"close":1000.0,"change":null,"tradingVol":0,"tradingValue":0},
                    {"tradeDate":"20050104","open":null,"high":null,"low":null,"close":982.79,"change":-17.21,"tradingVol":100,"tradingValue":1.5},
                    {"tradeDate":"20050105","open":null,"high":null,"low":null,"close":992.56,"change":9.77,"tradingVol":200,"tradingValue":2.5}
                ]}"#.to_vec(),
            })
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path());
    let cache = RawCache::new(store.raw_dir());
    let client = HttpClient::with_transport(HttpConfig::default(), Arc::new(CsiOnlyTransport));
    let id: SecurityId = "H00300.CSI".parse().unwrap();
    let list: TradeDate = "2005-01-04".parse().unwrap();
    let cutoff: TradeDate = "2005-01-05".parse().unwrap();

    let mut seen_stages = Vec::new();
    let report =
        fetch_index_daily_bar_raw_with_progress(&client, &cache, id, list, cutoff, false, |p| {
            seen_stages.push((p.stage, p.total))
        })
        .unwrap();
    assert_eq!(report.fetched, 1);
    assert_eq!(seen_stages, vec![("csindex", 1)]);

    let cal = TradingCalendar::new(vec![list, cutoff]).unwrap();
    let sec = SecurityInfo::index(id, "沪深300（全收益）", list, None).unwrap();
    let bars =
        prepare_index_daily_bars_with_refs(&store, cutoff, &cal, std::slice::from_ref(&sec), None)
            .unwrap();
    assert_eq!(bars.len(), 2);
    assert_eq!(bars[0].pre_close, Decimal::from(1000));
    assert_eq!(bars[0].open, Decimal::new(98279, 2));
    assert_eq!(bars[0].close, Decimal::new(98279, 2));
    assert_eq!(bars[1].pre_close, Decimal::new(98279, 2));
    assert_eq!(bars[1].volume, 200);

    // Also cover audit fallback when no prior close/change exists, and missing trading day error.
    let mut audit = AuditLog::create(tmp.path(), "test").unwrap();
    let d_missing: TradeDate = "2005-01-06".parse().unwrap();
    let cal3 = TradingCalendar::new(vec![list, cutoff, d_missing]).unwrap();
    let err = prepare_index_daily_bars_with_refs(
        &store,
        d_missing,
        &cal3,
        std::slice::from_ref(&sec),
        Some(&mut audit),
    )
    .unwrap_err();
    assert!(err.to_string().contains("missing csindex bar"), "{err}");

    let pre_only_id: SecurityId = "H00905.CSI".parse().unwrap();
    let pre_cache = RawCache::new(store.raw_dir());
    let pre_rel = index_csindex_chunk_rel(pre_only_id, 2005, 2005);
    pre_cache
        .write(
            &pre_rel,
            "https://www.csindex.com.cn/test",
            200,
            br#"{"code":"200","data":[{"tradeDate":"20050104","open":null,"high":null,"low":null,"close":1234.5,"change":null,"tradingVol":0,"tradingValue":0}]}"#,
        )
        .unwrap();
    let pre_sec = SecurityInfo::index(pre_only_id, "中证500（全收益）", list, None).unwrap();
    let pre_cal = TradingCalendar::new(vec![list]).unwrap();
    let pre_bars =
        prepare_index_daily_bars_with_refs(&store, list, &pre_cal, &[pre_sec], Some(&mut audit))
            .unwrap();
    assert_eq!(pre_bars[0].pre_close, pre_bars[0].open);
}

#[test]
fn broad_index_registry_matches_listings_and_sources() {
    use IndexConstituentSource::BaoStockCsIndexSina;
    use IndexDailySource::CsIndex;
    let expected = [
        (
            "000016.SH",
            "上证50",
            "2004-01-02",
            CsIndex,
            BaoStockCsIndexSina,
        ),
        (
            "000300.SH",
            "沪深300",
            "2005-04-08",
            CsIndex,
            BaoStockCsIndexSina,
        ),
        (
            "000905.SH",
            "中证500",
            "2007-01-15",
            CsIndex,
            BaoStockCsIndexSina,
        ),
        (
            "000906.SH",
            "中证800",
            "2007-01-15",
            CsIndex,
            IndexConstituentSource::Union,
        ),
        (
            "000852.SH",
            "中证1000",
            "2014-10-17",
            CsIndex,
            IndexConstituentSource::MonthlyWeight,
        ),
        (
            "399006.SZ",
            "创业板指",
            "2010-06-01",
            IndexDailySource::Tushare,
            IndexConstituentSource::MonthlyWeight,
        ),
        (
            "000688.SH",
            "科创50",
            "2020-07-23",
            IndexDailySource::Tushare,
            IndexConstituentSource::MonthlyWeight,
        ),
        (
            "H00300.CSI",
            "沪深300（全收益）",
            "2005-01-04",
            IndexDailySource::CsIndexOnly,
            IndexConstituentSource::None,
        ),
        (
            "H00905.CSI",
            "中证500（全收益）",
            "2005-01-04",
            IndexDailySource::CsIndexOnly,
            IndexConstituentSource::None,
        ),
        (
            "H00852.CSI",
            "中证1000（全收益）",
            "2005-01-04",
            IndexDailySource::CsIndexOnly,
            IndexConstituentSource::None,
        ),
        (
            "H00922.CSI",
            "中证红利（全收益）",
            "2005-01-04",
            IndexDailySource::CsIndexOnly,
            IndexConstituentSource::None,
        ),
        (
            "000922.CSI",
            "中证红利（价格）",
            "2005-01-04",
            IndexDailySource::CsIndexOnly,
            IndexConstituentSource::None,
        ),
        (
            "H20269.CSI",
            "中证红利低波（全收益）",
            "2006-01-04",
            IndexDailySource::CsIndexOnly,
            IndexConstituentSource::None,
        ),
        (
            "H30269.CSI",
            "中证红利低波（价格）",
            "2006-01-04",
            IndexDailySource::CsIndexOnly,
            IndexConstituentSource::None,
        ),
    ];
    assert_eq!(BROAD_INDICES.len(), expected.len());
    for (spec, (id, name, date, daily_source, constituent_source)) in
        BROAD_INDICES.iter().zip(expected)
    {
        assert_eq!(spec.security_id(), id.parse().unwrap());
        assert_eq!(spec.list_trade_date(), date.parse().unwrap());
        assert_eq!(spec.name, name);
        assert_eq!(spec.daily_source, daily_source);
        assert_eq!(spec.constituent_source, constituent_source);
        assert_eq!(broad_index_spec(spec.security_id()), Some(spec));
        assert_eq!(
            spec.constituent_enabled(),
            constituent_source == BaoStockCsIndexSina
        );
        assert_eq!(
            has_index_constituent_sources(spec.security_id()),
            spec.constituent_enabled()
        );
    }
    assert!(broad_index_spec("000001.SH".parse().unwrap()).is_none());
}

const EASTMONEY: &[u8] = br#"{"rc":0,"data":{"code":"399006","market":0,"klines":["2010-06-01,913.69,914.85,922.58,910.31,123456,211339045.37"]}}"#;
const SECOND_CHUNK: &[u8] = br#"{"code":"200","data":[
{"tradeDate":"20100601","open":105,"high":106,"low":104,"close":105,"change":1,"tradingVol":120,"tradingValue":"0.0002"},
{"tradeDate":"20050408","open":90,"high":92,"low":88,"close":91,"change":1,"tradingVol":10,"tradingValue":"0.0001"}]}"#;

struct BroadSources;
impl HttpTransport for BroadSources {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body: &[u8] = if url.contains("index-perf?") {
            assert!(headers.contains(&("Referer", CSINDEX_REFERER)));
            match url.split_once('?').unwrap().1 {
                "indexCode=000016&startDate=20031223&endDate=20081231"
                | "indexCode=000300&startDate=20050329&endDate=20091231" => CS,
                "indexCode=000016&startDate=20090101&endDate=20100601"
                | "indexCode=000300&startDate=20100101&endDate=20100601"
                | "indexCode=000905&startDate=20070105&endDate=20100601"
                | "indexCode=000906&startDate=20070105&endDate=20100601" => SECOND_CHUNK,
                _ => panic!("unexpected CSIndex URL {url}"),
            }
        } else if ["000016", "000300", "000905", "000906"]
            .iter()
            .any(|code| url.contains(&format!("code=zs_{code}&")))
        {
            br#"[{"status":0,"hq":[]}]"#
        } else if let Some(symbol) = ["sh000016", "sh000300", "sh000905", "sh000906"]
            .into_iter()
            .find(|symbol| url.contains(&format!("param={symbol},")))
        {
            return Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: format!(r#"{{"code":0,"data":{{"{symbol}":{{"day":[]}}}}}}"#).into_bytes(),
            });
        } else {
            panic!("unexpected request {url}");
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.into(),
        })
    }
}

#[test]
fn fetch_csindex_chunks_then_merge_publish_and_verify() {
    let tmp = Temp::new("broad");
    let store = &tmp.0;
    let cache = RawCache::new(store.raw_dir());
    let cutoff = "2010-06-01".parse().unwrap();
    assert_eq!(
        csindex_chunk_ranges(launch(), "2026-12-31".parse().unwrap()),
        [
            (2005, 2009),
            (2010, 2014),
            (2015, 2019),
            (2020, 2024),
            (2025, 2026)
        ]
    );
    assert!(csindex_chunk_ranges(cutoff, launch()).is_empty());

    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(BroadSources),
    );
    for (spec, (expected, chunks)) in BROAD_INDICES
        .iter()
        .filter(|spec| {
            spec.list_trade_date() <= cutoff && spec.daily_source == IndexDailySource::CsIndex
        })
        .zip([
            (16, &[(2004, 2008), (2009, 2010)][..]),
            (14, &[(2005, 2009), (2010, 2010)][..]),
            (9, &[(2007, 2010)][..]),
            (9, &[(2007, 2010)][..]),
        ])
    {
        let index_id = spec.security_id();
        let report = fetch_index_daily_bar_raw(
            &client,
            &cache,
            index_id,
            spec.list_trade_date(),
            cutoff,
            false,
        )
        .unwrap();
        assert_eq!(report.fetched, expected, "{}", spec.id);
        for &(start, end) in chunks {
            assert!(cache.is_valid(&index_csindex_chunk_rel(index_id, start, end)));
        }
    }

    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, launch(), cutoff]).unwrap();
    let mut securities: Vec<_> = BROAD_INDICES
        .iter()
        .filter(|spec| {
            spec.list_trade_date() <= cutoff && spec.daily_source == IndexDailySource::CsIndex
        })
        .map(|spec| {
            SecurityInfo::index(spec.security_id(), spec.name, spec.list_trade_date(), None)
                .unwrap()
        })
        .collect();
    securities.sort_by_key(|s| s.security_id);
    store.publish_trading_calendar(&calendar).unwrap();
    store.publish_security_info(&securities).unwrap();
    securities.reverse();
    let bars =
        prepare_index_daily_bars_with_refs(store, cutoff, &calendar, &securities, None).unwrap();
    assert_eq!(
        bars.iter()
            .map(|bar| (bar.index_id, bar.trade_date))
            .collect::<Vec<_>>(),
        [
            ("000016.SH".parse().unwrap(), launch()),
            ("000016.SH".parse().unwrap(), cutoff),
            (id(), launch()),
            (id(), cutoff),
            ("000905.SH".parse().unwrap(), cutoff),
            ("000906.SH".parse().unwrap(), cutoff),
        ],
    );
    assert_eq!((bars[2].pre_close, bars[2].close), (99.into(), 101.into()));
    assert_eq!((bars[3].pre_close, bars[3].close), (101.into(), 105.into()));
    store.publish_index_daily_bar(&bars).unwrap();
    assert_eq!(store.verify_index_daily_bar().unwrap(), bars);

    cache
        .write(&index_csindex_rel(id()), "legacy", 200, SECOND_CHUNK)
        .unwrap();
    fs::remove_file(cache.data_path(&index_csindex_chunk_rel(id(), 2010, 2010))).unwrap();
    assert_eq!(
        prepare_index_daily_bars_with_refs(store, cutoff, &calendar, &securities, None).unwrap(),
        bars
    );
}

#[test]
fn eastmoney_parser_preserves_daily_bar_units_and_precision() {
    let n = |s: &str| s.parse::<Decimal>().unwrap();
    let [raw]: [RawIndexBar; 1] = parse_eastmoney_index_daily_bars(EASTMONEY)
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(
        raw,
        RawIndexBar {
            trade_date: "2010-06-01".parse().unwrap(),
            pre_close: None,
            open: n("913.69"),
            high: n("922.58"),
            low: n("910.31"),
            close: n("914.85"),
            volume: 12_345_600,
            amount: Some(n("211339045.37")),
        }
    );
}

struct Sources;
impl HttpTransport for Sources {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body: &[u8] = match url {
            "https://www.csindex.com.cn/csindex-home/perf/index-perf?indexCode=000300&startDate=20050329&endDate=20060105" =>
            {
                assert!(headers.contains(&("Referer", CSINDEX_REFERER)));
                CS
            }
            "https://q.stock.sohu.com/hisHq?code=zs_000300&start=20050101&end=20051231" => SOHU,
            "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/fqkline/get?param=sh000300,day,2005-01-01,2005-12-31,320," => {
                TX
            }
            "https://q.stock.sohu.com/hisHq?code=zs_000300&start=20060101&end=20060105" => {
                br#"[{"status":0,"hq":[]}]"#
            }
            "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/fqkline/get?param=sh000300,day,2006-01-01,2006-01-05,320," => {
                br#"{"code":0,"data":{"sh000300":{"day":[]}}}"#
            }
            _ => panic!("unexpected request {url}"),
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.into(),
        })
    }
}
#[test]
fn fetch_cache_force_and_publish() {
    let tmp = Temp::new("publish");
    let store = &tmp.0;
    let cache = RawCache::new(store.raw_dir());
    let cutoff = "2006-01-05".parse().unwrap();
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(Sources),
    );
    for (force, expected) in [
        (false, [false; 5]),
        (false, [true, true, true, false, false]),
        (true, [false; 5]),
    ] {
        let mut progress = Vec::new();
        let report = fetch_index_daily_bar_raw_with_progress(
            &client,
            &cache,
            id(),
            launch(),
            cutoff,
            force,
            |p| {
                assert_eq!(p.total, 5);
                assert_eq!(p.index, progress.len() + 1);
                assert!(p.rel_path.contains(p.stage));
                progress.push(p.skipped);
            },
        )
        .unwrap();
        assert_eq!(progress, expected);
        assert_eq!(
            report.skipped_cached,
            expected.iter().filter(|s| **s).count()
        );
        assert_eq!(report.fetched, 5 - report.skipped_cached);
    }
    publish_refs(store, std::iter::once(launch()));
    let (bars, _) = build_index_daily_bars(store, cutoff, None).unwrap();
    assert_eq!(bars.len(), 1);
    assert_eq!(bars[0].pre_close, 99.into());
    assert_eq!(bars[0].amount, Decimal::from(10_012_345_679_i64));
    assert_eq!(store.verify_index_daily_bar().unwrap(), bars);
}

#[test]
#[ignore = "fetches live CSIndex, Sohu and Tencent history"]
fn live_csi300_daily_bar_fetch_build_and_verify() {
    let tmp = Temp::new("live");
    let store = &tmp.0;
    let cache = RawCache::new(store.raw_dir());
    let today = chrono::Utc::now()
        .with_timezone(&chrono::FixedOffset::east_opt(8 * 3600).unwrap())
        .date_naive();
    let cutoff = today.pred_opt().unwrap().to_string().parse().unwrap();
    let mut client = HttpClient::new(HttpConfig::default());
    for (host, ms) in [
        (CSINDEX_HOST, CSINDEX_MIN_INTERVAL_MS),
        (SOHU_HOST, SOHU_MIN_INTERVAL_MS),
        (TENCENT_HOST, TENCENT_MIN_INTERVAL_MS),
    ] {
        client = client.with_domain_interval(host, Duration::from_millis(ms));
    }
    fetch_index_daily_bar_raw(&client, &cache, id(), launch(), cutoff, false).unwrap();
    let cs = csindex_chunk_ranges(launch(), cutoff)
        .into_iter()
        .flat_map(|(start, end)| {
            let rel = index_csindex_chunk_rel(id(), start, end);
            parse_csindex_daily_bars(&cache.read_verified(&rel).unwrap().0).unwrap()
        })
        .collect::<Vec<_>>();
    publish_refs(
        store,
        cs.iter().map(|b| b.trade_date).filter(|d| *d <= cutoff),
    );
    let (bars, _) = build_index_daily_bars(store, cutoff, None).unwrap();
    let verified = store.verify_index_daily_bar().unwrap();
    assert_eq!(bars, verified);
    assert_eq!(verified[0].trade_date, launch());
    assert!(verified.len() > 5000);
    println!(
        "verified {} rows through {}",
        verified.len(),
        verified.last().unwrap().trade_date
    );
}
fn reconcile(
    cs: &[RawIndexBar],
    sohu: &[RawIndexBar],
    tx: &[RawIndexBar],
    audit: &mut AuditLog,
) -> Result<IndexDailyBar, IngestError> {
    let calendar = TradingCalendar::new(vec![launch()]).unwrap();
    Ok(reconcile_index_daily_bars(
        id(),
        launch(),
        None,
        &calendar,
        cs,
        sohu,
        tx,
        launch(),
        Some(audit),
    )?[0])
}
fn events(log: &AuditLog) -> Vec<AuditEvent> {
    fs::read_to_string(log.path())
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str::<AuditRecord>(s).unwrap().event)
        .collect()
}
#[test]
fn exact_and_rounding_votes_preserve_audit_semantics() {
    let tmp = Temp::new("votes");
    let mut audit = AuditLog::create(&tmp.0.logs_dir(), "build").unwrap();
    let cs = parse_csindex_daily_bars(CS).unwrap();
    let mut sohu = cs[1];
    let mut tx = RawIndexBar {
        amount: None,
        ..sohu
    };
    let result = reconcile(&cs, &[sohu], &[tx], &mut audit).unwrap();
    assert_eq!(result.pre_close, cs[0].close);
    assert!(events(&audit).is_empty());

    // An exact majority wins even when both dissenting differences fit the tolerance.
    sohu.close += Decimal::new(1, 2);
    tx.close = sohu.close;
    let result = reconcile(&cs, &[sohu], &[tx], &mut audit).unwrap();
    assert_eq!(result.close, sohu.close);
    assert!(
        matches!(events(&audit).as_slice(),[AuditEvent::DiscrepancyResolved{majority_sources,dissenting_source,..}] if majority_sources == &["sohu","tencent"] && dissenting_source == "csindex")
    );

    tx.close -= Decimal::new(3, 2);
    sohu.volume += cs[1].volume / 1000;
    tx.volume -= 1;
    let result = reconcile(&cs, &[sohu], &[tx], &mut audit).unwrap();
    assert_eq!((result.close, result.volume), (cs[1].close, cs[1].volume));
    let recorded = events(&audit);
    assert_eq!(recorded.len(), 5);
    assert!(recorded[1..].iter().all(|e| matches!(e,AuditEvent::DiscrepancyResolved{majority_sources,..} if majority_sources == &["csindex", "sohu", "tencent"])));

    sohu.volume = cs[1].volume + 200;
    tx.volume = cs[1].volume / 2;
    sohu.open -= Decimal::new(192, 2);
    tx.open += Decimal::new(1, 2);
    let result = reconcile(&cs, &[sohu], &[tx], &mut audit).unwrap();
    assert_eq!((result.open, result.volume), (cs[1].open, cs[1].volume));
    let recorded = events(&audit);
    for (field, chosen, majority, dissenters) in [
        (
            "open",
            result.open.to_string(),
            ["csindex", "tencent"],
            [sohu.open.to_string(), tx.open.to_string()],
        ),
        (
            "volume",
            result.volume.to_string(),
            ["csindex", "sohu"],
            [sohu.volume.to_string(), tx.volume.to_string()],
        ),
    ] {
        let differences: Vec<_> = recorded[5..]
            .iter()
            .filter_map(|event| match event {
                AuditEvent::DiscrepancyResolved {
                    key,
                    chosen: value,
                    majority_sources,
                    dissenting_source,
                    dissenting_value,
                    ..
                } if key.ends_with(field) => {
                    assert_eq!(value, &chosen);
                    assert_eq!(majority_sources, &majority);
                    Some((dissenting_source.as_str(), dissenting_value.as_str()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            differences,
            [
                ("sohu", dissenters[0].as_str()),
                ("tencent", dissenters[1].as_str())
            ]
        );
    }
    sohu.volume = cs[1].volume + cs[1].volume / 1000 + 1;
    assert!(
        matches!(reconcile(&cs,&[sohu],&[tx],&mut audit),Err(IngestError::QuorumFailed{key,..}) if key.ends_with("/volume"))
    );
    tx.open += Decimal::ONE;
    assert!(
        matches!(reconcile(&cs,&[sohu],&[tx],&mut audit),Err(IngestError::QuorumFailed{key,..}) if key.ends_with("/open"))
    );
    assert!(matches!(
        events(&audit).last(),
        Some(AuditEvent::QuorumError { .. })
    ));
}
#[test]
fn invalid_values_are_removed_before_voting() {
    let tmp = Temp::new("validity");
    let mut audit = AuditLog::create(&tmp.0.logs_dir(), "build").unwrap();
    let mut cs = parse_csindex_daily_bars(CS).unwrap()[1];
    cs.volume = -2_131_869_600;
    cs.open = Decimal::ZERO;
    let sohu = RawIndexBar {
        open: -Decimal::ONE,
        amount: Some(-Decimal::ONE),
        ..cs
    };
    let tx = RawIndexBar {
        volume: 2_145_140_000,
        open: 100.into(),
        ..cs
    };
    let result = reconcile(&[cs], &[sohu], &[tx], &mut audit).unwrap();
    assert_eq!(
        (result.open, result.volume, Some(result.amount)),
        (tx.open, tx.volume, cs.amount)
    );
    let recorded = events(&audit);
    assert_eq!(recorded.len(), 3);
    for (event, (field, provider)) in recorded.iter().zip([
        ("open", "tencent"),
        ("volume", "tencent"),
        ("amount", "csindex"),
    ]) {
        assert!(
            matches!(event, AuditEvent::SingleSourceFallback { key, source, reason, .. } if key.ends_with(field) && source == provider && reason == "single valid source")
        );
    }
}

#[test]
fn stale_sohu_amount_uses_official_value() {
    let tmp = Temp::new("stale");
    let mut audit = AuditLog::create(&tmp.0.logs_dir(), "build").unwrap();
    let cs = parse_csindex_daily_bars(CS).unwrap()[1];
    let a = cs.amount.unwrap();
    let b = a / Decimal::from(2);
    let sohu = RawIndexBar {
        close: cs.close - Decimal::ONE,
        volume: cs.volume / 2,
        amount: Some(b),
        ..cs
    };
    let result = reconcile(&[cs], &[sohu], &[cs], &mut audit).unwrap();
    assert_eq!(result.amount, a);
    assert!(
        matches!(events(&audit).last(), Some(AuditEvent::DiscrepancyResolved {
        key, chosen, majority_sources, dissenting_source, dissenting_value, ..
    }) if key.ends_with("/amount") && chosen == &a.to_string() && majority_sources == &["csindex"] && dissenting_source == "sohu" && dissenting_value == &b.to_string())
    );
}

#[test]
fn amount_thresholds_and_missing_previous_close() {
    let tmp = Temp::new("amount");
    let mut audit = AuditLog::create(&tmp.0.logs_dir(), "build").unwrap();
    let mut cs = parse_csindex_daily_bars(CS).unwrap()[1];
    cs.pre_close = None;
    let base = Decimal::from(20_000_000_000_i64);
    cs.amount = Some(base);
    let mut sohu = cs;
    sohu.amount = Some(base + Decimal::from(100_000_000));
    let result = reconcile(&[cs], &[sohu], &[], &mut audit).unwrap();
    assert_eq!(Some(result.amount), sohu.amount);
    assert_eq!(result.pre_close, cs.open);
    assert!(matches!(
        events(&audit).as_slice(),
        [AuditEvent::SpecialRuleApplied { .. }]
    ));
    cs.pre_close = Some(99.into());
    sohu.amount = Some(base + Decimal::from(200_000_000));
    assert_eq!(
        reconcile(&[cs], &[sohu], &[], &mut audit).unwrap().amount,
        base
    );
    assert!(
        matches!(events(&audit).last(),Some(AuditEvent::DiscrepancyResolved{key,..}) if key.ends_with("/amount"))
    );
    sohu.amount = sohu.amount.map(|v| v + Decimal::ONE);
    assert!(matches!(
        reconcile(&[cs], &[sohu], &[], &mut audit),
        Err(IngestError::QuorumFailed { .. })
    ));
    sohu.amount = None;
    assert_eq!(
        reconcile(&[cs], &[sohu], &[], &mut audit).unwrap().amount,
        base
    );
    assert!(
        matches!(events(&audit).last(),Some(AuditEvent::SingleSourceFallback{source,..}) if source=="csindex")
    );
    cs.amount = None;
    assert!(matches!(
        reconcile(&[cs], &[sohu], &[], &mut audit),
        Err(IngestError::QuorumFailed { .. })
    ));
    sohu.amount = Some(Decimal::from(1_000_000_000_000_i64));
    for amount in [1_000_001_000_000_i64, 1_266_000_000_000_i64] {
        cs.amount = Some(Decimal::from(amount));
        assert_eq!(
            Some(reconcile(&[cs], &[sohu], &[], &mut audit).unwrap().amount),
            cs.amount
        );
    }
}

#[test]
fn calendar_bounds_and_previous_resolved_close() {
    let first = launch();
    let second: TradeDate = "2005-04-11".parse().unwrap();
    let end: TradeDate = "2005-04-12".parse().unwrap();
    let calendar =
        TradingCalendar::new(vec![first.prev_day().unwrap(), first, second, end]).unwrap();
    let cs = parse_csindex_daily_bars(CS).unwrap();
    let mut first_vote = cs[1];
    first_vote.close = 102.into();
    let next = RawIndexBar {
        trade_date: second,
        pre_close: Some(97.into()),
        ..cs[1]
    };
    let rows = [first_vote, next];
    for (delist, cutoff) in [(Some(end), end), (None, second)] {
        let result = reconcile_index_daily_bars(
            id(),
            first,
            delist,
            &calendar,
            &[cs[0], cs[1], next],
            &rows,
            &rows,
            cutoff,
            None,
        )
        .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].pre_close, cs[0].close);
        assert_eq!(result[1].pre_close, first_vote.close);
    }
}

#[test]
fn csi_800_and_1000_build_with_daily_sources_only() {
    use serde_json::json;

    for (code, date) in [("000906", "2007-01-15"), ("000852", "2014-10-17")] {
        let listed: TradeDate = date.parse().unwrap();
        let security = broad_based_indices(listed)
            .unwrap()
            .into_iter()
            .find(|sec| sec.security_id.code() == code)
            .unwrap();
        let index = security.security_id;
        assert!(!has_index_constituent_sources(index));
        let temp = Temp::new(code);
        let store = &temp.0;
        let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, listed]).unwrap();
        store.publish_trading_calendar(&calendar).unwrap();
        store.publish_security_info(&[security]).unwrap();
        let cache = RawCache::new(store.raw_dir());
        for (path, payload) in [
            (
                index_csindex_rel(index),
                json!({"code": 200, "data": [{
                    "tradeDate": date.replace('-', ""), "open": 100, "close": 101,
                    "high": 102, "low": 99, "change": 1,
                    "tradingVol": 100, "tradingValue": "0.0001"
                }]}),
            ),
            (index_sohu_year_rel(index, listed.year()), json!({})),
            (
                index_tencent_year_rel(index, listed.year()),
                json!({
                    "code": 0, "data": { (format!("sh{code}")): {
                        "day": [[date, "100", "101", "102", "101", "2"]]
                    }}
                }),
            ),
        ] {
            cache
                .write(
                    &path,
                    "fixture",
                    200,
                    &serde_json::to_vec(&payload).unwrap(),
                )
                .unwrap();
        }
        let mut audit = AuditLog::create(&store.logs_dir(), "build").unwrap();
        let (bars, members, manifest) =
            build_index_tables(store, listed, Some(&mut audit)).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].index_id, index);
        assert_eq!(bars[0].trade_date, listed);
        assert_eq!(bars[0].pre_close, Decimal::from(100));
        assert_eq!(bars[0].close, Decimal::from(101));
        assert_eq!(bars[0].low, Decimal::from(99));
        assert_eq!(bars[0].volume, 100);
        assert!(events(&audit).iter().any(|event| matches!(
            event, AuditEvent::DiscrepancyResolved { key, majority_sources, dissenting_source, .. }
            if key.ends_with("/low") && majority_sources == &["csindex"] && dissenting_source == "tencent"
        )));
        assert!(members.is_empty());
        assert_eq!(store.verify_index_daily_bar().unwrap(), bars);
        assert!(manifest.tables.index_constituent.is_none());
    }
}
