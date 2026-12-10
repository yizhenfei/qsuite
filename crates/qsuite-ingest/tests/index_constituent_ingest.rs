#[path = "support/index.rs"]
mod index;
#[path = "support/xlsx.rs"]
mod xlsx;
use qsuite_core::*;
use qsuite_ingest::*;
use qsuite_store::DataStore;
use std::{
    collections::BTreeSet,
    fs,
    sync::{Arc, Mutex},
    time::Duration,
};
fn d(s: &str) -> TradeDate {
    s.parse().unwrap()
}
fn id() -> SecurityId {
    CSI300_INDEX_ID.parse().unwrap()
}
fn codes(ids: &[&str]) -> BTreeSet<SecurityId> {
    ids.iter().map(|s| s.parse().unwrap()).collect()
}
const A: &str = "600000.SH";
const B: &str = "600001.SH";
const C: &str = "000001.SZ";
fn snap(date: &str, ids: &[&str]) -> BaoStockSnapshot {
    BaoStockSnapshot {
        query_date: d(date),
        update_date: Some(d(date)),
        codes: codes(ids),
    }
}
struct Temp(DataStore);
impl Temp {
    fn new(tag: &str) -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("qsuite-members-{}-{tag}-{seq}", std::process::id()));
        fs::create_dir(&root).unwrap();
        Self(DataStore::new(root))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.0.root());
    }
}
fn calendar(dates: &[&str]) -> TradingCalendar {
    TradingCalendar::new(
        std::iter::once(CALENDAR_START_DATE)
            .chain(dates.iter().map(|s| d(s)))
            .collect(),
    )
    .unwrap()
}
fn refs(ids: impl IntoIterator<Item = SecurityId>) -> Vec<SecurityInfo> {
    let mut refs = vec![SecurityInfo::index(id(), "沪深300", csi300_list_date(), None).unwrap()];
    for stock in ids {
        refs.push(
            SecurityInfo::stock(
                stock,
                infer_stock_board(stock).unwrap(),
                stock.to_string(),
                CALENDAR_START_DATE,
                None,
            )
            .unwrap(),
        );
    }
    refs.sort_by_key(|s| s.security_id);
    refs
}
fn active_codes(rows: &[IndexConstituent], day: &str) -> BTreeSet<SecurityId> {
    rows.iter()
        .filter(|row| row.is_active_on(d(day)))
        .map(|row| row.security_id)
        .collect()
}
#[test]
fn wire_and_snapshots() {
    assert_eq!(crc32_ieee(b"123456789"), 0xcbf4_3926);
    let request = baostock_request("61", "测试");
    assert!(request.starts_with("00.9.30\x0161\x010000000002测试\x01"));
    let rows =
        r#"{"record":[["2006-01-02","sh.600000","浦发"],["2006-01-02","sz.000001","平安"]]}"#;
    let frame = |s: &str| {
        baostock_request(
            "62",
            &format!("0\x01success\x01query\x01anonymous\x011\x012000\x01{s}"),
        )
        .trim_end()
        .to_string()
            + "<![CDATA[]]>\n"
    };
    let date = d("2006-01-03");
    let result = parse_baostock_response(date, &frame(rows)).unwrap();
    assert_eq!(
        (result.codes, result.update_date),
        (codes(&[A, C]), Some(d("2006-01-02")))
    );
    let empty = parse_baostock_response(date, &frame(r#"{"record":[]}"#)).unwrap();
    assert!(empty.codes.is_empty() && empty.update_date.is_none());
    assert!(parse_baostock_response(date, frame(rows).trim_end()).is_err());
}

#[test]
fn baostock_index_kind_maps_full_security_ids() {
    for (id, kind, code, api) in [
        (
            "000300.SH",
            BaoStockIndexKind::Hs300,
            "61",
            "query_hs300_stocks",
        ),
        (
            "000016.SH",
            BaoStockIndexKind::Sz50,
            "63",
            "query_sz50_stocks",
        ),
        (
            "000905.SH",
            BaoStockIndexKind::Zz500,
            "65",
            "query_zz500_stocks",
        ),
    ] {
        assert_eq!(
            BaoStockIndexKind::from_index_id(id.parse().unwrap()),
            Some(kind)
        );
        assert_eq!((kind.msg_type(), kind.api_name()), (code, api));
    }
    for unsupported in [
        "000016.SZ",
        "000300.SZ",
        "000905.SZ",
        "000852.SH",
        "399006.SZ",
    ] {
        assert_eq!(
            BaoStockIndexKind::from_index_id(unsupported.parse().unwrap()),
            None
        );
    }
}

#[test]
fn adaptive_queries_locate_week_and_cutoff() {
    struct Mock(BTreeSet<TradeDate>);
    impl BaoStockTransport for Mock {
        fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
            assert!(self.0.insert(date), "duplicate query {date}");
            let ids = if date < d("2025-02-17") { &[A] } else { &[B] };
            Ok(snap(&date.to_string(), ids))
        }
    }
    let mut mock = Mock(Default::default());
    assert!(
        fetch_baostock_year_snapshots(&mut mock, id(), 2005, csi300_list_date(), d("2005-12-30"),)
            .unwrap()
            .is_empty()
    );
    assert!(mock.0.is_empty());
    let frames =
        fetch_baostock_year_snapshots(&mut mock, id(), 2025, csi300_list_date(), d("2025-03-12"))
            .unwrap();
    for s in [
        "2025-01-06",
        "2025-02-03",
        "2025-02-10",
        "2025-02-17",
        "2025-03-03",
        "2025-03-12",
    ] {
        assert!(mock.0.contains(&d(s)))
    }
    assert!(frames.windows(2).all(|p| p[0].query_date < p[1].query_date));
}
#[test]
fn source_formats() {
    let bytes = xlsx::build_xlsx_numeric(
        &[
            &["Exchange", "Constituent Code", "Date"],
            &["Shenzhen", "1", "20250908"],
            &["上海", "600000", "2025-09-08"],
        ],
        1,
        1,
    );
    let cs = parse_csindex_cons_xls(&bytes).unwrap();
    assert_eq!(
        (cs.effective_date, cs.codes),
        (d("2025-09-08"), codes(&[A, C]))
    );
    for (l, r, a, b) in [
        ("调入", "调出", "000001", "600000"),
        ("调出", "调入", "600000", "000001"),
    ] {
        let notice =
            parse_csindex_adjustment_notice(&index::notice("2005年7月1日", l, r, a, b)).unwrap();
        assert_eq!(notice.effective_date, d("2005-07-01"));
        assert_eq!(notice.added, ["000001".into()].into());
        assert_eq!(notice.removed, ["600000".into()].into());
    }
    let html = "<TR><TD><div>600000</div></TD><TD>浦发银行</TD><TD>&nbsp;2005-04-08</TD><TD>2009-12-31</TD></TR>";
    let rows = parse_sina_history_component_page(&encoding_rs::GB18030.encode(html).0).unwrap();
    assert_eq!(
        rows,
        vec![SinaHistoryRecord {
            code: "600000".into(),
            in_date: csi300_list_date(),
            out_date: d("2009-12-31")
        }]
    );
}

#[test]
fn intervals_denoise_merger_gap_and_readmission() {
    let tmp = Temp::new("intervals");
    let mut audit = AuditLog::create(&tmp.0.logs_dir(), "test").unwrap();
    let dates = [
        "2025-08-04",
        "2025-08-11",
        "2025-08-18",
        "2025-08-25",
        "2025-09-01",
        "2025-09-08",
        "2025-10-06",
        "2025-11-03",
    ];
    let cal = calendar(&dates);
    let mut sec = refs(codes(&[A, B, C]));
    let delist = d("2025-09-03");
    sec.iter_mut()
        .find(|s| s.security_id == A.parse().unwrap())
        .unwrap()
        .delist_date = Some(delist);
    let sets: [&[&str]; 8] = [
        &[A, C],
        &[A, B],
        &[A, C],
        &[A, C],
        &[A, C],
        &[B, C],
        &[C],
        &[B, C],
    ];
    let frames = dates
        .into_iter()
        .zip(sets)
        .map(|(date, ids)| snap(date, ids))
        .collect::<Vec<_>>();
    let rows = reconcile_index_constituents(
        id(),
        csi300_list_date(),
        &cal,
        &sec,
        &frames,
        &[],
        None,
        &[],
        d(dates[7]),
        Some(&mut audit),
    )
    .unwrap();
    let active = |date| {
        rows.iter()
            .filter(|r| r.is_active_on(date))
            .map(|r| r.security_id)
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(active(d(dates[1])), codes(&[A, C]));
    assert_eq!(active(delist), codes(&[C]));
    assert_eq!(active(d("2025-09-07")), codes(&[C]));
    assert_eq!(active(d(dates[5])), codes(&[B, C]));
    assert_eq!(active(d(dates[6])), codes(&[C]));
    assert_eq!(active(d(dates[7])), codes(&[B, C]));
    assert_eq!(rows.len(), 4);
    let log = fs::read_to_string(audit.path()).unwrap();
    for rule in [
        "baostock_single_week_glitch_denoised",
        "delist_date_transition_calibration",
    ] {
        assert!(log.contains(rule))
    }
    assert_eq!(log.matches("single_source_fallback").count(), 3);
}
#[test]
fn historical_replacements_use_their_effective_dates_through_each_cutoff() {
    let april_old = ["000406.SZ", "000866.SZ", "000956.SZ"];
    let april_new = ["000793.SZ", "600271.SH", "000869.SZ"];
    let may_old = ["600832.SH", "601299.SH"];
    let may_new = ["000738.SZ", "300003.SZ"];
    let fourth_old = "600002.SH";
    let fourth_new = "600627.SH";
    let mut securities = refs(
        [
            april_old.as_slice(),
            &april_new,
            &may_old,
            &may_new,
            &[fourth_old, fourth_new, A],
        ]
        .concat()
        .iter()
        .map(|code| code.parse().unwrap()),
    );
    for (outgoing, date) in [
        (april_old.as_slice(), "2006-04-21"),
        (&[fourth_old], "2006-04-24"),
        (may_old.as_slice(), "2015-05-20"),
    ] {
        let outgoing = codes(outgoing);
        for sec in &mut securities {
            if outgoing.contains(&sec.security_id) {
                sec.delist_date = Some(d(date));
            }
        }
    }
    let dates = [
        "2006-04-17",
        "2006-04-20",
        "2006-04-21",
        "2006-04-24",
        "2015-05-18",
        "2015-05-19",
        "2015-05-20",
        "2015-05-21",
        "2015-05-22",
        "2015-05-25",
    ];
    let cal = calendar(&dates);
    let frames = [
        snap(dates[0], &[&april_old[..], &[fourth_old, A]].concat()),
        snap(dates[3], &[&april_new[..], &[fourth_new, A]].concat()),
        snap(dates[4], &[&may_old[..], &[A]].concat()),
        snap(dates[8], &[&may_old[..], &[A]].concat()),
        snap(dates[9], &[&may_new[..], &[A]].concat()),
    ];
    let reconcile = |securities: &[SecurityInfo], cutoff| {
        reconcile_index_constituents(
            id(),
            csi300_list_date(),
            &cal,
            securities,
            &frames,
            &[],
            None,
            &[],
            cutoff,
            None,
        )
        .unwrap()
    };
    let expected = [
        [&april_old[..], &[fourth_old, A]].concat(),
        [&april_old[..], &[fourth_old, A]].concat(),
        [&april_new[..], &[fourth_old, A]].concat(),
        [&april_new[..], &[fourth_new, A]].concat(),
        [&may_old[..], &[A]].concat(),
        [&may_old[..], &[A]].concat(),
        vec![A],
        [&may_new[..], &[A]].concat(),
        [&may_new[..], &[A]].concat(),
        [&may_new[..], &[A]].concat(),
    ];
    let active = |rows: &[IndexConstituent], date| {
        rows.iter()
            .filter(|row| row.is_active_on(date))
            .map(|row| row.security_id)
            .collect::<BTreeSet<_>>()
    };
    let full = reconcile(&securities, d(dates[9]));
    for (day, expected) in dates.into_iter().zip(expected) {
        let day = d(day);
        assert_eq!(active(&full, day), codes(&expected), "full build on {day}");
        assert_eq!(
            active(&reconcile(&securities, day), day),
            codes(&expected),
            "cutoff on {day}"
        );
    }
    for (outgoing, day) in [
        (april_old.as_slice(), dates[2]),
        (may_old.as_slice(), dates[6]),
    ] {
        for stock in codes(outgoing) {
            let row = full.iter().find(|row| row.security_id == stock).unwrap();
            assert_eq!(row.out_date, Some(d(day)), "{stock}");
        }
    }
    securities.retain(|sec| sec.security_id != april_new[0].parse().unwrap());
    assert_eq!(
        active(&reconcile(&securities, d(dates[2])), d(dates[2])),
        codes(&[fourth_old, A])
    );
}

#[test]
fn baostock_stall_uses_future_observation_and_discards_stale_snapshots() {
    let tmp = Temp::new("baostock-stall");
    let mut audit = AuditLog::create(&tmp.0.logs_dir(), "test").unwrap();
    let cal = calendar(&[
        "2022-12-05",
        "2022-12-12",
        "2022-12-19",
        "2022-12-30",
        "2023-03-17",
        "2023-03-20",
    ]);
    let frames = [
        snap("2022-12-05", &[A, C]),
        snap("2022-12-19", &[A, C, "600123.SH"]),
        snap("2023-03-17", &[A, C]),
        BaoStockSnapshot {
            query_date: d("2023-03-21"),
            ..snap("2023-03-20", &[B, C])
        },
    ];
    for cutoff in ["2022-12-30", "2023-03-21"] {
        let rows = reconcile_index_constituents(
            id(),
            csi300_list_date(),
            &cal,
            &refs(codes(&[A, B, C])),
            &frames,
            &[],
            None,
            &[],
            d(cutoff),
            Some(&mut audit),
        )
        .unwrap();
        assert_eq!(active_codes(&rows, "2022-12-09"), codes(&[A, C]));
        for day in ["2022-12-12", "2022-12-19", "2022-12-30", "2023-03-19"] {
            if day <= cutoff {
                assert_eq!(active_codes(&rows, day), codes(&[B, C]), "{cutoff}/{day}");
            }
        }
        if cutoff == "2023-03-21" {
            assert_eq!(active_codes(&rows, "2023-03-20"), codes(&[B, C]));
        }
    }
    let events = fs::read_to_string(audit.path()).unwrap();
    assert_eq!(
        events.matches("baostock_effective_date_backdated").count(),
        2
    );
    assert_eq!(
        events
            .matches(
                "backdated BaoStock observation 2023-03-20 to official effective date 2022-12-12"
            )
            .count(),
        2
    );
}

#[test]
fn merger_replacement_keeps_300_members_through_year_end() {
    let old = "000024.SZ".parse().unwrap();
    let new = "001979.SZ".parse().unwrap();
    let effective = d("2015-12-30");
    let common: BTreeSet<SecurityId> = (600100..600399)
        .map(|code| format!("{code}.SH").parse().unwrap())
        .collect();
    let mut securities = refs(common.iter().copied().chain([old, new]));
    securities
        .iter_mut()
        .find(|s| s.security_id == old)
        .unwrap()
        .delist_date = Some(effective);
    securities
        .iter_mut()
        .find(|s| s.security_id == new)
        .unwrap()
        .list_date = effective;
    let cal = calendar(&[
        "2015-12-28",
        "2015-12-29",
        "2015-12-30",
        "2015-12-31",
        "2016-01-04",
    ]);
    let outgoing: BTreeSet<_> = common.iter().copied().chain([old]).collect();
    let incoming: BTreeSet<_> = common.iter().copied().chain([new]).collect();
    let frames = [
        BaoStockSnapshot {
            codes: outgoing.clone(),
            ..snap("2015-12-28", &[])
        },
        BaoStockSnapshot {
            update_date: None,
            codes: incoming.clone(),
            ..snap("2016-01-04", &[])
        },
    ];
    for cutoff in ["2015-12-31", "2016-01-04"] {
        let rows = reconcile_index_constituents(
            id(),
            csi300_list_date(),
            &cal,
            &securities,
            &frames,
            &[],
            None,
            &[],
            d(cutoff),
            None,
        )
        .unwrap();
        assert_eq!(active_codes(&rows, "2015-12-29"), outgoing);
        assert_eq!(active_codes(&rows, "2015-12-30"), incoming);
        assert_eq!(active_codes(&rows, "2015-12-31"), incoming);
    }
}

#[test]
fn weekly_observations_cover_fast_entries_and_consecutive_rebalances() {
    let (old, new) = ("600849.SH", "601607.SH");
    let fixtures: [(&str, &str, &[&str], &[&str]); 6] = [
        (
            "2007-05-29",
            "2007-06-04",
            &["601328.SH", "600472.SH", new],
            &["601328.SH", "600472.SH", old],
        ),
        (
            "2007-12-26",
            "2008-01-02",
            &["601328.SH", "600380.SH", new],
            &["601328.SH", "600380.SH", old],
        ),
        (
            "2008-01-02",
            "2008-01-07",
            &["600380.SH", B, new],
            &["600380.SH", B, old],
        ),
        (
            "2008-03-18",
            "2008-03-24",
            &["600380.SH", C, new],
            &["600380.SH", C, old],
        ),
        (
            "2025-03-04",
            "2025-03-10",
            &["601058.SH", new],
            &["601058.SH", new],
        ),
        (
            "2025-09-05",
            "2025-09-08",
            &["601298.SH", new],
            &["601298.SH", new],
        ),
    ];
    let prior = [A, "600472.SH", new];
    let recode = d("2010-03-09");
    let mut stock_codes = codes(&[A, old]);
    let mut frames = vec![snap("2006-01-02", &prior)];
    for (_, observed, observed_codes, _) in fixtures {
        frames.push(snap(observed, observed_codes));
        stock_codes.extend(codes(observed_codes));
    }
    let mut securities = refs(stock_codes);
    for sec in &mut securities {
        match sec.security_id.code() {
            "600849" => sec.delist_date = Some(recode),
            "601607" => sec.list_date = recode,
            "601328" => sec.list_date = d("2007-05-15"),
            "600380" => sec.list_date = d("2007-12-26"),
            "600472" => sec.delist_date = Some(d("2007-12-26")),
            "600001" => sec.delist_date = Some(d("2008-03-24")),
            "601058" => sec.list_date = d("2025-03-04"),
            "601298" => sec.list_date = d("2025-09-05"),
            _ => {}
        }
    }
    let cal = calendar(&[
        "2005-04-08",
        "2005-12-30",
        "2006-01-04",
        "2006-12-29",
        "2007-05-28",
        "2007-05-29",
        "2007-06-01",
        "2007-06-04",
        "2007-12-25",
        "2007-12-26",
        "2007-12-31",
        "2008-01-02",
        "2008-01-07",
        "2008-03-17",
        "2008-03-18",
        "2008-03-21",
        "2008-03-24",
        "2008-12-31",
        "2010-03-08",
        "2010-03-09",
        "2025-03-03",
        "2025-03-04",
        "2025-03-10",
        "2025-09-04",
        "2025-09-05",
        "2025-09-08",
    ]);
    let notices = [CsIndexNoticeAdjustment {
        effective_date: d("2006-01-01"),
        added: BTreeSet::new(),
        removed: BTreeSet::new(),
    }];
    let reconcile = |cutoff, securities: &[SecurityInfo], frames: &[BaoStockSnapshot]| {
        reconcile_index_constituents(
            id(),
            csi300_list_date(),
            &cal,
            securities,
            frames,
            &notices,
            None,
            &[],
            d(cutoff),
            None,
        )
        .unwrap()
    };
    let rows = reconcile("2025-09-08", &securities, &frames);
    for (effective, _, _, expected) in fixtures {
        assert_eq!(
            active_codes(&rows, effective),
            codes(expected),
            "{effective}"
        );
        let early = reconcile(effective, &securities, &frames);
        assert_eq!(
            active_codes(&early, effective),
            codes(expected),
            "cutoff {effective}"
        );
    }
    assert_eq!(active_codes(&rows, "2007-06-01"), codes(fixtures[0].3));
    assert_eq!(active_codes(&rows, "2007-12-25"), codes(fixtures[0].3));
    assert_eq!(active_codes(&rows, "2008-03-17"), codes(fixtures[2].3));
    assert_eq!(active_codes(&rows, "2008-03-21"), codes(fixtures[3].3));
    for day in [
        "2005-12-30",
        "2006-12-29",
        "2007-12-26",
        "2008-12-31",
        "2010-03-08",
    ] {
        let active = active_codes(&rows, day);
        assert!(active.contains(&old.parse().unwrap()), "{day}");
        assert!(!active.contains(&new.parse().unwrap()), "{day}");
    }
    assert_eq!(
        active_codes(&rows, "2010-03-09"),
        codes(&["600380.SH", C, new])
    );
    frames[2].query_date = d("2008-01-01");
    frames[2].update_date = Some(d("2007-12-31"));
    for (day, expected) in [("2007-12-26", fixtures[1].3), ("2008-01-02", fixtures[2].3)] {
        let early = reconcile(day, &securities, &frames);
        assert_eq!(
            active_codes(&early, day),
            codes(expected),
            "alternate observation on {day}"
        );
    }
    securities
        .iter_mut()
        .find(|s| s.security_id.code() == "601298")
        .unwrap()
        .list_date = d("2025-09-08");
    assert_eq!(
        active_codes(&reconcile("2025-09-05", &securities, &frames), "2025-09-05"),
        codes(fixtures[4].3)
    );
}

#[test]
fn cache_backfill_official_override_and_atomic_publish() {
    let tmp = Temp::new("publish");
    let store = &tmp.0;
    let until = d("2025-09-08");
    let cache = RawCache::new(store.raw_dir());
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(index::IndexSources),
    );
    let mut calls = 0;
    let mut fetch = |cutoff| {
        let mut years = vec![];
        fetch_index_constituent_raw_with_progress(
            &http,
            &mut || {
                calls += 1;
                Ok(Box::new(index::FixedBaoStock))
            },
            &cache,
            id(),
            csi300_list_date(),
            cutoff,
            false,
            |p| {
                if p.stage == "baostock" && !p.skipped {
                    years.push(p.rel_path.to_string())
                }
            },
        )
        .unwrap();
        years
    };
    assert_eq!(fetch(d("2024-03-04")).len(), 19);
    assert_eq!(
        fetch(until),
        [
            index_baostock_year_rel(id(), 2024),
            index_baostock_year_rel(id(), 2025)
        ]
    );
    assert!(fetch(until).is_empty());
    assert_eq!(calls, 2);
    fetch_index_daily_bar_raw(&http, &cache, id(), csi300_list_date(), until, false).unwrap();
    store
        .publish_trading_calendar(&calendar(&index::BAR_DATES))
        .unwrap();
    store
        .publish_security_info(&refs(codes(&[A, B, C])))
        .unwrap();
    let official = xlsx::build_xlsx(&[&["日期", "证券代码"], &["20250908", "1"]]);
    cache
        .write(&index_cons_xls_rel(id()), "official", 200, &official)
        .unwrap();
    let mut log = AuditLog::create(&store.logs_dir(), "test").unwrap();
    let (bars, rows, manifest) = build_index_tables(store, until, Some(&mut log)).unwrap();
    assert!(
        manifest.tables.index_constituent.is_some() && manifest.tables.index_daily_bar.is_some()
    );
    assert_eq!(bars, store.verify_index_daily_bar().unwrap());
    assert_eq!(rows, store.verify_index_constituent().unwrap());
    for (day, ids) in index::BAR_DATES.into_iter().zip([[A], [B], [A], [C]]) {
        assert_eq!(
            rows.iter()
                .filter(|r| r.is_active_on(d(day)))
                .map(|r| r.security_id)
                .collect::<BTreeSet<_>>(),
            codes(&ids)
        );
    }
    let events = fs::read_to_string(log.path()).unwrap();
    assert!(events.contains("sina_removal_aligned") && events.contains("discrepancy_resolved"));
    let early = prepare_index_constituents(store, d("2005-06-30"), None).unwrap();
    assert_eq!(
        early,
        vec![IndexConstituent::new(id(), A.parse().unwrap(), csi300_list_date(), None).unwrap()]
    );
    let before = fs::read(store.manifest_path()).unwrap();
    let bad = xlsx::build_xlsx(&[&["日期", "证券代码"], &["20250908", "600123"]]);
    cache
        .write(&index_cons_xls_rel(id()), "official", 200, &bad)
        .unwrap();
    assert!(
        build_index_tables(store, until, None)
            .unwrap_err()
            .to_string()
            .contains("missing stock 600123.SH")
    );
    assert_eq!(fs::read(store.manifest_path()).unwrap(), before);
}

#[test]
fn offline_constituents_for_all_baostock_indices() {
    #[derive(Default)]
    struct Http(Mutex<Vec<String>>);
    impl HttpTransport for Http {
        fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            self.0.lock().unwrap().push(url.into());
            let stock = ["000016", "000300", "000905"]
                .into_iter()
                .zip(["000001", "600000", "600000"])
                .find_map(|(code, stock)| (url == csindex_cons_xls_url(code)).then_some(stock));
            let body = if let Some(stock) = stock {
                assert!(headers.contains(&("Referer", CSINDEX_REFERER)));
                xlsx::build_xlsx(&[&["日期", "证券代码"], &["20070226", stock]])
            } else if url == sina_history_component_url("000016", 1) {
                assert!(headers.contains(&("Referer", "https://vip.stock.finance.sina.com.cn/")));
                [
                    ("600000", "2005-04-08", "2006-02-12"),
                    ("600001", "2004-01-05", "2004-01-06"),
                    ("600001", "2004-01-06", "2004-01-07"),
                    ("600001", "2004-01-06", "2004-01-07"),
                    ("600001", "2004-01-09", "2004-01-09"),
                    ("000001", "2005-04-08", "2006-01-10"),
                    ("000001", "2005-12-31", "2006-01-07"),
                    ("000001", "2004-01-05", "2004-01-06"),
                    ("000001", "2004-01-09", "2004-01-08"),
                    ("600001", "2003-12-31", "2004-01-02"),
                    ("600123", "2004-01-05", "2004-01-06"),
                ]
                .map(|(code, start, end)| {
                    format!("<tr><td>{code}</td><td>{start}</td><td>{end}</td></tr>")
                })
                .concat()
                .into_bytes()
            } else {
                return index::IndexSources.get(url, headers);
            };
            Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body,
            })
        }
    }
    struct Bao(BaoStockIndexKind, Arc<Mutex<Vec<TradeDate>>>);
    impl BaoStockTransport for Bao {
        fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
            self.query_index_stocks(BaoStockIndexKind::Hs300, date)
        }
        fn query_index_stocks(
            &mut self,
            kind: BaoStockIndexKind,
            date: TradeDate,
        ) -> Result<BaoStockSnapshot, IngestError> {
            use BaoStockIndexKind::*;
            assert_eq!(kind, self.0);
            self.1.lock().unwrap().push(date);
            let (effective, members): (_, &[_]) = match kind {
                Hs300 => (date, &[A]),
                Sz50 if date < d("2006-01-09") => (date, &[]),
                Sz50 if date < d("2006-02-13") => (d("2004-01-02"), &[A]),
                Sz50 => (d("2006-02-13"), &[B]),
                Zz500 if date < d("2007-01-29") => (d("2007-01-08"), &[B]),
                Zz500 => (d("2007-01-29"), &[A]),
            };
            Ok(BaoStockSnapshot {
                query_date: date,
                update_date: Some(effective),
                codes: codes(members),
            })
        }
    }
    let tmp = Temp::new("three-indices");
    let store = &tmp.0;
    let cutoff = d("2007-02-26");
    let cache = RawCache::new(store.raw_dir());
    let transport = Arc::new(Http::default());
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        transport.clone(),
    );
    let mut securities = refs(codes(&[A, B, C]));
    securities
        .iter_mut()
        .find(|s| s.security_id.to_string() == C)
        .unwrap()
        .list_date = d("2004-01-07");
    for (code, kind, list, first, midpoint) in [
        (
            "000016",
            BaoStockIndexKind::Sz50,
            "2004-01-02",
            "2006-01-02",
            Some("2006-01-09"),
        ),
        (
            "000300",
            BaoStockIndexKind::Hs300,
            "2005-04-08",
            "2006-01-02",
            None,
        ),
        (
            "000905",
            BaoStockIndexKind::Zz500,
            "2007-01-15",
            "2007-01-15",
            Some("2007-01-29"),
        ),
    ] {
        let id: SecurityId = format!("{code}.SH").parse().unwrap();
        let spec = broad_index_spec(id).unwrap();
        assert_eq!(spec.list_trade_date(), d(list));
        if kind != BaoStockIndexKind::Hs300 {
            securities.push(SecurityInfo::index(id, spec.name, d(list), None).unwrap());
        }
        let queries = Arc::new(Mutex::new(Vec::new()));
        let mut progress = Vec::new();
        let report = fetch_index_constituent_raw_with_progress(
            &http,
            &mut || Ok(Box::new(Bao(kind, queries.clone()))),
            &cache,
            id,
            d(list),
            cutoff,
            false,
            |p| {
                if p.stage == "csindex" {
                    progress.push((p.index, p.total));
                }
            },
        )
        .unwrap();
        let queries = queries.lock().unwrap();
        assert_eq!(queries.iter().min(), Some(&d(first)));
        assert_eq!(queries.iter().max(), Some(&cutoff));
        assert!(midpoint.is_none_or(|day| queries.contains(&d(day))));
        let mut expected = vec![csindex_cons_xls_url(code)];
        if kind == BaoStockIndexKind::Hs300 {
            expected.extend([csindex_notice_url(87), csindex_notice_url(1593)]);
        } else {
            for notice in [87, 1593] {
                assert!(!cache.is_valid(&index_notice_rel(id, notice)));
            }
        }
        assert_eq!(
            progress,
            (1..=expected.len())
                .map(|i| (i, expected.len()))
                .collect::<Vec<_>>()
        );
        expected.push(sina_history_component_url(code, 1));
        if kind != BaoStockIndexKind::Zz500 {
            expected.push(sina_history_component_url(code, 2));
        }
        assert_eq!(
            std::mem::take(&mut *transport.0.lock().unwrap()),
            expected,
            "{id}"
        );
        let first_year = d(first).year();
        assert_eq!(
            cache
                .read_meta(&index_baostock_year_rel(id, first_year))
                .unwrap()
                .url,
            format!(
                "tcp://{BAOSTOCK_HOST}:{BAOSTOCK_PORT}/{}?start={first}&end={}",
                kind.api_name(),
                if first_year == 2006 {
                    "2006-12-31"
                } else {
                    "2007-02-26"
                },
            )
        );
        let cached = fetch_index_constituent_raw_with_progress(
            &http,
            &mut || panic!("cached BaoStock years"),
            &cache,
            id,
            d(list),
            cutoff,
            false,
            |_| {},
        )
        .unwrap();
        assert_eq!((cached.fetched, cached.skipped_cached), (0, report.fetched));
        assert!(transport.0.lock().unwrap().is_empty());
    }
    let calendar = calendar(&[
        "2004-01-02",
        "2004-01-05",
        "2004-01-06",
        "2004-01-07",
        "2004-01-08",
        "2004-01-09",
        "2004-01-12",
        "2005-04-08",
        "2005-07-01",
        "2005-12-30",
        "2006-01-04",
        "2006-01-09",
        "2006-02-13",
        "2007-01-15",
        "2007-01-29",
        "2007-02-26",
    ]);
    securities.sort_by_key(|s| s.security_id);
    store.publish_trading_calendar(&calendar).unwrap();
    store.publish_security_info(&securities).unwrap();
    let mut audit = AuditLog::create(&store.logs_dir(), "indices").unwrap();
    let (rows, manifest) = build_index_constituents(store, cutoff, Some(&mut audit)).unwrap();
    assert!(manifest.tables.index_constituent.is_some());
    let key = |r: &IndexConstituent| (r.index_id, r.security_id, r.in_date);
    assert!(rows.windows(2).all(|p| key(&p[0]) < key(&p[1])));
    let actual: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r.index_id.to_string(),
                r.security_id.to_string(),
                r.in_date.to_string(),
                r.out_date.map(|d| d.to_string()),
            )
        })
        .collect();
    let expected = [
        ("000016.SH", C, "2006-01-04", Some("2006-01-09")),
        ("000016.SH", C, "2007-02-26", None),
        ("000016.SH", A, "2005-04-08", Some("2006-02-13")),
        ("000016.SH", B, "2004-01-05", Some("2004-01-08")),
        ("000016.SH", B, "2004-01-09", Some("2004-01-12")),
        ("000016.SH", B, "2006-02-13", Some("2007-02-26")),
        ("000300.SH", A, "2005-04-08", Some("2005-07-01")),
        ("000300.SH", A, "2006-01-04", None),
        ("000300.SH", B, "2005-07-01", Some("2006-01-04")),
        ("000905.SH", A, "2007-01-29", None),
        ("000905.SH", B, "2007-01-15", Some("2007-01-29")),
    ]
    .map(|(id, stock, start, end)| (id.into(), stock.into(), start.into(), end.map(String::from)));
    assert_eq!(actual, expected);
    assert_eq!(store.verify_index_constituent().unwrap(), rows);
    let events = fs::read_to_string(audit.path()).unwrap();
    assert!(
        events
            .lines()
            .any(|line| line.contains("000016.SH/2006-02-13/600000.SH")
                && line.contains("sina_removal_aligned"))
    );
}

#[test]
fn csindex_can_anchor_sina_when_baostock_has_no_members() {
    let id = "000016.SH".parse().unwrap();
    let list = d("2004-01-02");
    let cutoff = d("2006-01-09");
    let calendar = calendar(&[
        "2004-01-02",
        "2005-12-29",
        "2005-12-30",
        "2006-01-04",
        "2006-01-09",
    ]);
    let mut securities = refs(codes(&[A, B]));
    securities.push(SecurityInfo::index(id, "上证50", list, None).unwrap());
    let current = CsIndexCurrentSnapshot {
        effective_date: cutoff,
        codes: codes(&[A]),
    };
    let build = |notices: &[CsIndexNoticeAdjustment]| {
        reconcile_index_constituents(
            id,
            list,
            &calendar,
            &securities,
            &[snap("2006-01-04", &[])],
            notices,
            Some(&current),
            &[
                SinaHistoryRecord {
                    code: "600000".into(),
                    in_date: d("2005-12-29"),
                    out_date: cutoff,
                },
                SinaHistoryRecord {
                    code: "600001".into(),
                    in_date: d("2005-12-30"),
                    out_date: d("2005-12-31"),
                },
            ],
            cutoff,
            None,
        )
    };
    assert_eq!(
        build(&[]).unwrap(),
        [
            IndexConstituent::new(id, A.parse().unwrap(), d("2005-12-29"), None).unwrap(),
            IndexConstituent::new(
                id,
                B.parse().unwrap(),
                d("2005-12-30"),
                Some(d("2006-01-04"))
            )
            .unwrap(),
        ]
    );
    let notice = parse_csindex_adjustment_notice(&index::notice(
        "2005年7月1日",
        "调入",
        "调出",
        "600000",
        "600001",
    ))
    .unwrap();
    assert!(
        build(&[notice])
            .unwrap_err()
            .to_string()
            .contains("CSI300 notices require index 000300.SH")
    );
}

#[test]
#[ignore = "fetches live CSIndex cons xls, notices, Sina history, and BaoStock snapshots"]
fn live_csi300_constituent_fetch_build_and_verify() {
    let tmp = Temp::new("live");
    let http = HttpClient::new(HttpConfig::default())
        .with_domain_interval(CSINDEX_HOST, Duration::from_millis(CSINDEX_MIN_INTERVAL_MS));
    let get =
        |url: String, referer: &str| http.get_bytes(&url, &[("Referer", referer)]).unwrap().body;
    let current =
        parse_csindex_cons_xls(&get(csindex_cons_xls_url("000300"), CSINDEX_REFERER)).unwrap();
    assert_eq!(current.codes.len(), 300);
    let notices = [87, 1593].map(|n| {
        parse_csindex_adjustment_notice(&get(csindex_notice_url(n), CSINDEX_REFERER)).unwrap()
    });
    assert_eq!(
        notices
            .each_ref()
            .map(|n| (n.effective_date, n.added.len(), n.removed.len())),
        [(d("2005-07-01"), 14, 14), (d("2006-01-01"), 14, 14)]
    );
    let mut sina = Vec::new();
    for page in 1..=20 {
        let rows = parse_sina_history_component_page(&get(
            sina_history_component_url("000300", page),
            "https://vip.stock.finance.sina.com.cn/",
        ))
        .unwrap();
        if rows.is_empty() {
            break;
        }
        sina.extend(rows);
    }
    let cutoff = current.effective_date;
    let bars = parse_csindex_daily_bars(&get(
        csindex_daily_url(
            "000300",
            "20050408",
            &cutoff.as_naive_date().format("%Y%m%d").to_string(),
        ),
        CSINDEX_REFERER,
    ))
    .unwrap();
    let calendar = TradingCalendar::new(
        std::iter::once(CALENDAR_START_DATE)
            .chain(
                bars.iter()
                    .map(|b| b.trade_date)
                    .filter(|d| *d >= csi300_list_date()),
            )
            .collect(),
    )
    .unwrap();
    let mut bs = TcpBaoStockClient::connect_default().unwrap();
    let mut snapshots = Vec::new();
    for year in [2006, 2025, 2026, cutoff.year()]
        .into_iter()
        .collect::<BTreeSet<_>>()
    {
        snapshots.extend(
            fetch_baostock_year_snapshots(&mut bs, id(), year, csi300_list_date(), cutoff).unwrap(),
        );
    }
    let affected: SecurityId = "601989.SH".parse().unwrap();
    let glitch_day = d("2025-08-18");
    for date in ["2025-08-11", "2025-08-18", "2025-08-25"] {
        snapshots.push(bs.query_hs300(d(date)).unwrap());
    }
    let reported_glitch = !snapshots.last_chunk::<3>().unwrap()[1]
        .codes
        .contains(&affected);
    let latest = bs.query_hs300(cutoff).unwrap();
    if !latest.codes.is_empty() {
        snapshots.push(latest);
    }
    assert_eq!(snapshots[0].codes.len(), 300);
    let mut ids = current.codes.clone();
    for s in &snapshots {
        ids.extend(&s.codes);
    }
    for n in &notices {
        for code in n.added.union(&n.removed) {
            ids.insert(
                SecurityId::new(
                    code,
                    if code.starts_with('6') {
                        Exchange::Sse
                    } else {
                        Exchange::Szse
                    },
                )
                .unwrap(),
            );
        }
    }
    // Build a reference fixture for the sampled years from the observed stock IDs.
    let securities = refs(ids);
    let mut log = AuditLog::create(&tmp.0.logs_dir(), "live").unwrap();
    let rows = reconcile_index_constituents(
        id(),
        csi300_list_date(),
        &calendar,
        &securities,
        &snapshots,
        &notices,
        Some(&current),
        &sina,
        cutoff,
        Some(&mut log),
    )
    .unwrap();
    let active = |date| {
        rows.iter()
            .filter(|r| r.is_active_on(date))
            .map(|r| r.security_id)
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(active(cutoff), current.codes);
    for n in &notices {
        let before = active(calendar.prev_trade_date(n.effective_date).unwrap());
        let after = active(
            calendar
                .next_trade_date(n.effective_date.prev_day().unwrap())
                .unwrap(),
        );
        assert_eq!((before.len(), after.len()), (300, 300));
        assert_eq!(
            before
                .difference(&after)
                .map(|id| id.code().to_string())
                .collect::<BTreeSet<_>>(),
            n.removed
        );
        assert_eq!(
            after
                .difference(&before)
                .map(|id| id.code().to_string())
                .collect::<BTreeSet<_>>(),
            n.added
        );
    }
    let audit = fs::read_to_string(log.path()).unwrap();
    assert!(audit.contains("sina_removal_aligned"));
    assert!(active(glitch_day).contains(&affected));
    if reported_glitch {
        assert!(
            audit
                .lines()
                .any(|line| line.contains("2025-08-18/601989.SH")
                    && line.contains("baostock_single_week_glitch_denoised"))
        );
    }
    tmp.0.publish_trading_calendar(&calendar).unwrap();
    tmp.0.publish_security_info(&securities).unwrap();
    tmp.0.publish_index_constituent(&rows).unwrap();
    assert_eq!(tmp.0.verify_index_constituent().unwrap(), rows);
}

#[test]
fn january_announcement_precedes_weekly_observation() {
    let adjust = |date, add: &str, remove: &str| CsIndexNoticeAdjustment {
        effective_date: d(date),
        added: [add.into()].into(),
        removed: [remove.into()].into(),
    };
    let notices = [
        adjust("2005-07-01", "600001", "000001"),
        adjust("2006-01-01", "600000", "600001"),
    ];
    let cal = calendar(&["2005-04-08", "2005-07-01", "2006-01-04", "2006-01-09"]);
    let frames = [snap("2006-01-02", &[B]), snap("2006-01-09", &[A])];
    let result = reconcile_index_constituents(
        id(),
        csi300_list_date(),
        &cal,
        &refs(codes(&[A, B, C])),
        &frames,
        &notices,
        None,
        &[],
        cal.last(),
        None,
    )
    .unwrap();
    for (day, expected) in [
        ("2005-04-08", C),
        ("2005-07-01", B),
        ("2006-01-04", A),
        ("2006-01-09", A),
    ] {
        assert_eq!(
            result
                .iter()
                .filter(|r| r.is_active_on(d(day)))
                .map(|r| r.security_id)
                .collect::<BTreeSet<_>>(),
            codes(&[expected])
        );
    }
}

#[test]
fn nontrading_pulses_merge_and_terminal_delisting() {
    let tmp = Temp::new("pulses");
    let mut log = AuditLog::create(&tmp.0.logs_dir(), "test").unwrap();
    let cal = calendar(&["2025-03-03", "2025-03-10", "2025-03-17"]);
    let mut refs = refs(codes(&[A, B, C]));
    let delist = d("2025-03-12");
    refs.iter_mut()
        .find(|s| s.security_id == A.parse().unwrap())
        .unwrap()
        .delist_date = Some(delist);
    // Both weekend changes fall on the following trading day.
    let frames = [snap("2025-03-03", &[A, B]), snap("2025-03-08", &[A, C])];
    let cs = CsIndexCurrentSnapshot {
        effective_date: d("2025-03-09"),
        codes: codes(&[A, B]),
    };
    let rows = reconcile_index_constituents(
        id(),
        csi300_list_date(),
        &cal,
        &refs,
        &frames,
        &[],
        Some(&cs),
        &[],
        cal.last(),
        Some(&mut log),
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            IndexConstituent::new(id(), A.parse().unwrap(), d("2025-03-03"), Some(delist)).unwrap(),
            IndexConstituent::new(id(), B.parse().unwrap(), d("2025-03-03"), None).unwrap()
        ]
    );
    let audit = fs::read_to_string(log.path()).unwrap();
    assert!(
        audit.contains("invalid_short_pulse")
            && audit.contains("delist_date_transition_calibration")
    );
}

#[test]
fn recoded_constituent_splits_between_identical_weekly_snapshots() {
    let (old, new) = ("600849.SH", "601607.SH");
    let mut securities = refs(codes(&[old, new]));
    let recode = d("2010-03-09");
    for sec in &mut securities {
        if sec.security_id == old.parse().unwrap() {
            sec.delist_date = Some(recode);
        } else if sec.security_id == new.parse().unwrap() {
            sec.list_date = recode;
        }
    }
    let calendar = calendar(&["2010-03-08", "2010-03-09", "2010-03-15"]);
    let rows = reconcile_index_constituents(
        id(),
        csi300_list_date(),
        &calendar,
        &securities,
        &[snap("2010-03-08", &[new]), snap("2010-03-15", &[new])],
        &[],
        None,
        &[],
        d("2010-03-15"),
        None,
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (rows[0].security_id, rows[0].out_date),
        (old.parse().unwrap(), Some(recode))
    );
    assert_eq!(
        (rows[1].security_id, rows[1].in_date),
        (new.parse().unwrap(), recode)
    );
    qsuite_store::validate_index_constituents_against_refs(&rows, &calendar, &securities).unwrap();
}
