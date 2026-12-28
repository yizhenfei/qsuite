use qsuite_core::{
    Board, CALENDAR_START_DATE, SecurityIndustry, SecurityInfo, TradeDate, TradingCalendar,
};
use qsuite_store::{
    DataStore, Manifest, SnapshotTables, StoreError, write_security_industry_parquet,
};
use std::fs;

const A: &str = "600000.SH";
const B: &str = "600001.SH";
const FIRST: &str = "2022-01-04";
const MID: &str = "2022-04-21";
const LAST: &str = "2022-07-05";
const LATER: &str = "2023-04-03";

fn day(date: &str) -> TradeDate {
    date.parse().unwrap()
}

fn row(id: &str, start: &str, end: Option<&str>, name: &str) -> SecurityIndustry {
    SecurityIndustry {
        security_id: id.parse().unwrap(),
        in_date: day(start),
        out_date: end.map(day),
        sector: name.into(),
        industry: name.into(),
        subindustry: name.into(),
    }
}

fn calendar(end: &str) -> TradingCalendar {
    TradingCalendar::new(vec![CALENDAR_START_DATE, day(FIRST), day(end)]).unwrap()
}

fn securities() -> [SecurityInfo; 2] {
    [A, B].map(|id| {
        SecurityInfo::stock(id.parse().unwrap(), Board::Main, id, day(FIRST), None).unwrap()
    })
}

fn fixture(rows: &[SecurityIndustry]) -> (tempfile::TempDir, DataStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    store.publish_trading_calendar(&calendar(LAST)).unwrap();
    store.publish_security_info(&securities()).unwrap();
    store.publish_security_industry(rows).unwrap();
    (dir, store)
}

fn assert_preserved(store: &DataStore, old: &[u8], rows: &[SecurityIndustry]) {
    assert_eq!(fs::read(store.manifest_path()).unwrap(), old);
    assert_eq!(store.verify_security_industry().unwrap(), rows);
    assert_eq!(fs::read_dir(store.staging_dir()).unwrap().count(), 0);
}

fn loss(result: Result<Manifest, StoreError>) -> String {
    let StoreError::InvariantViolation(message) = result.unwrap_err() else {
        panic!("expected a coverage error");
    };
    assert!(
        message.contains("security_industry coverage loss"),
        "{message}"
    );
    assert!(message.contains("review"), "{message}");
    message
}

#[test]
fn replacement_reports_each_lost_interval_before_switch_and_retry_keeps_pinned_history() {
    let old = [row(A, FIRST, Some(MID), "银行"), row(A, MID, None, "煤炭")];
    let (_dir, store) = fixture(&old);
    let (id, pinned) = store.open_snapshot(None).unwrap();
    let bytes = fs::read(store.manifest_path()).unwrap();
    let data_len = fs::read_dir(store.data_dir()).unwrap().count();
    let history_len = || {
        fs::read_dir(store.root().join("manifest.history"))
            .unwrap()
            .count()
    };
    let count = history_len();
    for candidate in [
        vec![],
        vec![row(A, LATER, None, "煤炭")],
        vec![row(B, FIRST, None, "钢铁")],
    ] {
        let err = loss(store.publish_security_industry(&candidate));
        assert!(err.contains("600000.SH [2022-01-04, 2022-04-21)"), "{err}");
        assert!(err.contains("600000.SH [2022-04-21, 2022-07-06)"), "{err}");
        assert_eq!(history_len(), count);
        assert_eq!(fs::read_dir(store.data_dir()).unwrap().count(), data_len);
        assert_preserved(&store, &bytes, &old);
    }
    let renamed = [row(A, FIRST, None, "计算机")];
    store.publish_security_industry(&renamed).unwrap();
    assert_eq!(store.verify_security_industry().unwrap(), renamed);
    assert_eq!(pinned.read_security_industry().unwrap(), old);
    assert_eq!(
        store
            .open_snapshot(Some(&id))
            .unwrap()
            .1
            .verify_security_industry()
            .unwrap(),
        old
    );
    assert_ne!(store.current_manifest_id().unwrap(), Some(id));
    store.publish_security_industry(&old).unwrap();
    assert_eq!(store.verify_security_industry().unwrap(), old);
}

#[test]
fn same_count_and_more_rows_cannot_hide_holes_or_cross_security_loss() {
    let old = [
        row(A, FIRST, Some("2022-01-08"), "银行"),
        row(A, MID, None, "煤炭"),
        row(B, FIRST, None, "银行"),
    ];
    let (_dir, store) = fixture(&old);
    let bytes = fs::read(store.manifest_path()).unwrap();
    let mut candidate = vec![
        row(A, FIRST, Some("2022-01-07"), "银行"),
        row(A, "2022-04-22", Some("2022-05-07"), "煤炭"),
        row(B, FIRST, Some(LAST), "银行"),
    ];
    let err = loss(store.publish_security_industry(&candidate));
    assert!(err.contains("600000.SH [2022-04-21, 2022-04-22)"));
    assert!(err.contains("600001.SH [2022-07-05, 2022-07-06)"));
    assert_preserved(&store, &bytes, &old);
    candidate.insert(2, row(A, "2022-05-08", Some("2022-06-01"), "煤炭"));
    candidate.insert(3, row(A, "2022-06-03", None, "煤炭"));
    let err = loss(store.publish_security_industry(&candidate));
    for gap in [
        "600000.SH [2022-01-07, 2022-01-08)",
        "600000.SH [2022-04-21, 2022-04-22)",
        "600000.SH [2022-05-07, 2022-05-08)",
        "600000.SH [2022-06-01, 2022-06-03)",
        "600001.SH [2022-07-05, 2022-07-06)",
    ] {
        assert!(err.contains(gap), "{err}");
    }
    assert_eq!(err.matches(".SH [").count(), 5);
    assert_preserved(&store, &bytes, &old);
    // The existing gap and the day after the common watermark need no coverage.
    let allowed = [
        old[0].clone(),
        row(A, MID, Some("2022-07-06"), "电子"),
        old[2].clone(),
    ];
    store.publish_security_industry(&allowed).unwrap();
    assert_eq!(store.read_security_industry().unwrap(), allowed);
}

#[test]
fn snapshot_rebuild_and_manifest_only_replacement_use_the_locked_live_baseline() {
    let old = [row(A, FIRST, None, "银行")];
    let (_dir, store) = fixture(&old);
    let bytes = fs::read(store.manifest_path()).unwrap();
    let before = store.read_manifest().unwrap();
    for force in [false, true] {
        let err = loss(store.publish_snapshot(
            &before,
            SnapshotTables {
                calendar: &calendar(LATER),
                securities: &securities(),
                index: None,
                industry: Some(&[row(A, MID, None, "煤炭")]),
                actions: &[],
                bars_by_year: &Default::default(),
            },
            force,
        ));
        assert!(err.contains("600000.SH [2022-01-04, 2022-04-21)"));
        assert_preserved(&store, &bytes, &old);
    }
    let mut without_table = before.clone();
    without_table.tables.security_industry = None;
    let err = loss(store.begin_publish().unwrap().commit(without_table));
    assert!(err.contains("600000.SH [2022-01-04, 2022-07-06)"));
    assert_preserved(&store, &bytes, &old);
    // Restoring an older manifest is also a publication, even without newly staged files.
    let mut restored = before.clone();
    let mut session = store.begin_publish().unwrap();
    restored.tables.security_industry = Some(
        session
            .stage_file("data", "security_industry", 1, |p| {
                write_security_industry_parquet(p, &[row(A, FIRST, Some("2022-07-06"), "银行")])
            })
            .unwrap(),
    );
    session.commit(restored.clone()).unwrap();
    let current = [row(A, FIRST, None, "银行"), row(B, FIRST, None, "医药生物")];
    store.publish_security_industry(&current).unwrap();
    let bytes = fs::read(store.manifest_path()).unwrap();
    let err = loss(
        store
            .begin_publish()
            .unwrap()
            .commit_checked(restored, |_| Ok(())),
    );
    assert!(err.contains("600001.SH [2022-01-04, 2022-07-06)"));
    assert_preserved(&store, &bytes, &current);
}

#[test]
fn listing_dates_clip_legacy_open_ends_but_a_shorter_listing_cannot_erase_history() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    store.publish_trading_calendar(&calendar(LAST)).unwrap();
    let mut stocks = securities();
    stocks[0].delist_date = Some(day(MID));
    store.publish_security_info(&stocks).unwrap();
    store
        .publish_security_industry(&[row(A, "1990-12-19", None, "银行")])
        .unwrap();
    let normalized = [row(A, FIRST, Some(MID), "银行")];
    store.publish_security_industry(&normalized).unwrap();
    let bytes = fs::read(store.manifest_path()).unwrap();
    stocks[0].list_date = day("2022-02-01");
    stocks[0].delist_date = Some(day("2022-04-20"));
    let err = loss(store.publish_security_info(&stocks));
    assert!(err.contains("600000.SH [2022-01-04, 2022-02-01)"));
    assert!(err.contains("600000.SH [2022-04-20, 2022-04-21)"));
    assert_preserved(&store, &bytes, &normalized);
}

#[test]
fn only_the_shared_natural_date_range_is_compared_when_watermarks_change() {
    let old = [row(A, FIRST, None, "银行"), row(B, LAST, None, "钢铁")];
    let (_dir, store) = fixture(&old);
    let before = store.read_manifest().unwrap();
    let replace = |through: &str, rows: &[SecurityIndustry]| {
        let mut session = store.begin_publish().unwrap();
        let mut candidate = store.read_manifest().unwrap();
        let cal = calendar(through);
        candidate.latest_trade_date = through.into();
        candidate.tables.trading_calendar = Some(
            session
                .stage_file("data", "trading_calendar", cal.len() as u64, |path| {
                    qsuite_store::write_trading_calendar_parquet(path, &cal)
                })
                .unwrap(),
        );
        candidate.tables.security_industry = Some(
            session
                .stage_file("data", "security_industry", rows.len() as u64, |path| {
                    write_security_industry_parquet(path, rows)
                })
                .unwrap(),
        );
        session.commit(candidate)
    };
    let err = loss(replace(MID, &[row(A, FIRST, Some(MID), "银行")]));
    assert!(err.contains("600000.SH [2022-04-21, 2022-04-22)"));
    assert!(!err.contains(B));
    assert_eq!(store.read_manifest().unwrap(), before);
    let shorter = [row(A, FIRST, Some("2022-04-22"), "计算机")];
    replace(MID, &shorter).unwrap();
    assert_eq!(store.verify_security_industry().unwrap(), shorter);
    // A later calendar alone does not turn a previous open end into a promise
    // of coverage beyond the earlier watermark.
    replace(LATER, &old).unwrap();
    let err = loss(replace(LATER, &shorter));
    assert!(err.contains("600000.SH [2022-04-22, 2023-04-04)"));
    assert!(err.contains("600001.SH [2022-07-05, 2023-04-04)"));
    assert_eq!(store.verify_security_industry().unwrap(), old);
}

#[test]
fn manifest_only_recovery_checks_candidate_metadata_and_stock_references() {
    let old = [row(A, FIRST, None, "银行")];
    let (_dir, store) = fixture(&old);
    let previous = fs::read(store.manifest_path()).unwrap();
    let mut invalid = store.read_manifest().unwrap();
    invalid.tables.security_industry = None;
    invalid.latest_trade_date = CALENDAR_START_DATE.to_string();
    let err = store.begin_publish().unwrap().commit(invalid).unwrap_err();
    assert!(
        err.to_string()
            .contains("trading_calendar last date 2022-07-05 != manifest latest_trade_date")
    );
    let mut invalid = store.read_manifest().unwrap();
    invalid.tables.security_industry.as_mut().unwrap().row_count = 2;
    let err = store.begin_publish().unwrap().commit(invalid).unwrap_err();
    assert!(
        err.to_string()
            .contains("security_industry row_count 1 != manifest 2")
    );
    let mut session = store.begin_publish().unwrap();
    let mut invalid = store.read_manifest().unwrap();
    invalid.tables.security_info = Some(
        session
            .stage_file("data", "security_info", 1, |path| {
                qsuite_store::write_security_info_parquet(path, &securities()[1..])
            })
            .unwrap(),
    );
    let err = session.commit(invalid).unwrap_err();
    assert!(
        err.to_string()
            .contains("industry references missing stock 600000.SH")
    );
    assert_preserved(&store, &previous, &old);
}
