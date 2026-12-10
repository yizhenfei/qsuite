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
    let conflict = String::from_utf8(CS.to_vec())
        .unwrap()
        .replace("20050407", "20050408");
    assert!(parse_csindex_daily_bars(conflict.as_bytes()).is_err());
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
    let cs = parse_csindex_daily_bars(&cache.read_verified(&index_csindex_rel(id())).unwrap().0)
        .unwrap();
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
    cs.amount = Some(Decimal::from(1_266_000_000_000_i64));
    sohu.amount = Some(Decimal::from(1_000_000_000_000_i64));
    assert_eq!(
        Some(reconcile(&[cs], &[sohu], &[], &mut audit).unwrap().amount),
        cs.amount
    );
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
