use parquet::{
    basic::{LogicalType, Type},
    file::reader::{FileReader, SerializedFileReader},
};
use qsuite_core::*;
use qsuite_store::*;
use std::{
    fs::{self, File},
    path::Path,
    time::Duration,
};

struct TestStore(DataStore);
impl TestStore {
    fn new() -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "qsuite-index-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(DataStore::new(path))
    }
}
impl Drop for TestStore {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.0.root());
    }
}

fn day(offset: i32) -> TradeDate {
    TradeDate::from_days_since_epoch(CALENDAR_START_DATE.days_since_epoch() + offset).unwrap()
}
fn id(s: &str) -> SecurityId {
    s.parse().unwrap()
}
fn bar(offset: i32) -> IndexDailyBar {
    IndexDailyBar::new(
        id("000300.SH"),
        day(offset),
        Decimal::new(112345, 4),
        10.into(),
        14.into(),
        9.into(),
        12.into(),
        12345678901,
        Decimal::new(998765, 4),
    )
    .unwrap()
}
fn member(start: i32, end: Option<i32>) -> IndexConstituent {
    IndexConstituent::new(id("000300.SH"), id("600000.SH"), day(start), end.map(day)).unwrap()
}
fn refs() -> (TradingCalendar, Vec<SecurityInfo>) {
    let calendar = TradingCalendar::new([0, 1, 2, 3, 6, 7].map(day).to_vec()).unwrap();
    let securities = vec![
        SecurityInfo::index(id("000300.SH"), "index", day(1), Some(day(6))).unwrap(),
        SecurityInfo::etf(
            id("510300.SH"),
            "ETF",
            day(0),
            None,
            SettlementCycle::TPlus0,
        )
        .unwrap(),
        SecurityInfo::stock(id("600000.SH"), Board::Main, "stock", day(0), Some(day(5))).unwrap(),
        SecurityInfo::stock(id("600001.SH"), Board::Main, "second stock", day(0), None).unwrap(),
    ];
    (calendar, securities)
}

fn check_schema(path: &Path, expected: &[(&str, Type, Option<LogicalType>, bool)]) {
    let reader = SerializedFileReader::new(File::open(path).unwrap()).unwrap();
    let schema = reader.metadata().file_metadata().schema_descr();
    assert_eq!(schema.num_columns(), expected.len());
    for (column, (name, physical, logical, nullable)) in schema.columns().iter().zip(expected) {
        assert_eq!(column.name(), *name);
        assert_eq!(column.physical_type(), *physical);
        assert_eq!(column.logical_type_ref(), logical.as_ref());
        assert_eq!(column.max_def_level(), i16::from(*nullable));
    }
}

#[test]
fn parquet_round_trip_and_schema() {
    let fixture = TestStore::new();
    let path = fixture.0.root().join("rows.parquet");
    let bars = [bar(1), bar(2)];
    write_index_daily_bar_parquet(&path, &bars).unwrap();
    assert_eq!(read_index_daily_bar_parquet(&path).unwrap(), bars);
    assert!(read_index_constituent_parquet(&path).is_err());
    let decimal = |name| (name, Type::INT64, Some(LogicalType::decimal(4, 18)), false);
    check_schema(
        &path,
        &[
            (
                "index_id",
                Type::BYTE_ARRAY,
                Some(LogicalType::String),
                false,
            ),
            ("trade_date", Type::INT32, Some(LogicalType::Date), false),
            decimal("pre_close"),
            decimal("open"),
            decimal("high"),
            decimal("low"),
            decimal("close"),
            ("volume", Type::INT64, None, false),
            decimal("amount"),
        ],
    );
    let members = [member(1, Some(2)), member(2, None)];
    write_index_constituent_parquet(&path, &members).unwrap();
    assert_eq!(read_index_constituent_parquet(&path).unwrap(), members);
    assert!(read_index_daily_bar_parquet(&path).is_err());
    check_schema(
        &path,
        &[
            (
                "index_id",
                Type::BYTE_ARRAY,
                Some(LogicalType::String),
                false,
            ),
            (
                "security_id",
                Type::BYTE_ARRAY,
                Some(LogicalType::String),
                false,
            ),
            ("in_date", Type::INT32, Some(LogicalType::Date), false),
            ("out_date", Type::INT32, Some(LogicalType::Date), true),
        ],
    );
}

#[test]
fn table_order_and_membership_intervals() {
    let first = member(1, Some(2));
    let next = member(2, None);
    for rows in [
        vec![],
        vec![next, first],
        vec![first, first],
        vec![member(1, Some(3)), next],
        vec![member(1, None), next],
    ] {
        assert!(validate_index_constituent_table(&rows).is_err(), "{rows:?}");
    }
    validate_index_constituent_table(&[first, next]).unwrap();
    validate_index_constituent_table(&[first, member(3, Some(6)), member(7, None)]).unwrap();
    for rows in [vec![], vec![bar(2), bar(1)], vec![bar(1), bar(1)]] {
        assert!(validate_index_daily_bar_table(&rows).is_err(), "{rows:?}");
    }
}

#[test]
fn reference_types_calendar_and_listing_dates() {
    let (calendar, securities) = refs();
    let missing = id("999999.SH");
    let stock = id("600000.SH");
    for invalid in [
        IndexDailyBar {
            index_id: missing,
            ..bar(1)
        },
        IndexDailyBar {
            index_id: stock,
            ..bar(1)
        },
        bar(0),
        bar(4),
        bar(6),
        bar(7),
    ] {
        assert!(
            validate_index_daily_bars_against_refs(&[invalid], &calendar, &securities).is_err(),
            "{invalid:?}"
        );
    }
    let row = member(1, None);
    for invalid in [
        IndexConstituent {
            index_id: missing,
            ..row
        },
        IndexConstituent {
            index_id: stock,
            security_id: id("600001.SH"),
            ..row
        },
        IndexConstituent {
            security_id: missing,
            ..row
        },
        IndexConstituent {
            security_id: id("510300.SH"),
            ..row
        },
        member(4, None),
        member(1, Some(4)),
    ] {
        assert!(
            validate_index_constituents_against_refs(&[invalid], &calendar, &securities).is_err(),
            "{invalid:?}"
        );
    }
    validate_index_constituents_against_refs(&[member(1, Some(5))], &calendar, &securities)
        .unwrap();
}

#[test]
fn publish_verify_atomic_replacement_and_gc() {
    let fixture = TestStore::new();
    let store = &fixture.0;
    let (calendar, securities) = refs();
    let bars = [bar(1), bar(2)];
    let members = [member(1, Some(2)), member(2, None)];
    assert!(store.publish_index_tables(&bars, &members).is_err());
    store.publish_trading_calendar(&calendar).unwrap();
    assert!(store.publish_index_tables(&bars, &members).is_err());
    store.publish_security_info(&securities).unwrap();

    let first = store.publish_index_daily_bar(&bars[..1]).unwrap();
    assert!(first.tables.index_constituent.is_none());
    let second = store.publish_index_constituent(&members[..1]).unwrap();
    assert_eq!(first.tables.index_daily_bar, second.tables.index_daily_bar);
    let before = fs::read(store.manifest_path()).unwrap();
    assert!(
        store
            .publish_index_tables(&bars, &[member(4, None)])
            .is_err()
    );
    assert_eq!(fs::read(store.manifest_path()).unwrap(), before);
    assert_eq!(store.read_index_daily_bar().unwrap(), bars[..1]);
    let mut manifest = store.publish_index_tables(&bars, &members).unwrap();
    assert_eq!(store.read_index_daily_bar().unwrap(), bars);
    assert_eq!(store.read_index_constituent().unwrap(), members);
    let report = gc_unreferenced_parquet(store.root(), 0, Duration::ZERO).unwrap();
    assert_eq!((report.deleted_parquet_files, report.freed_bytes), (0, 0));
    assert!(
        second
            .referenced_paths()
            .iter()
            .all(|path| store.root().join(path).is_file())
    );
    assert_eq!(store.verify_index_daily_bar().unwrap(), bars);
    assert_eq!(store.verify_index_constituent().unwrap(), members);

    manifest.tables.index_daily_bar.as_mut().unwrap().row_count += 1;
    manifest
        .tables
        .index_constituent
        .as_mut()
        .unwrap()
        .row_count += 1;
    fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        store.verify_index_daily_bar(),
        Err(StoreError::InvariantViolation(_))
    ));
    assert!(matches!(
        store.verify_index_constituent(),
        Err(StoreError::InvariantViolation(_))
    ));
    fs::write(
        store
            .root()
            .join(manifest.tables.index_daily_bar.unwrap().path),
        b"tampered",
    )
    .unwrap();
    assert!(matches!(
        store.read_index_daily_bar(),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    assert!(matches!(
        store.verify_index_constituent(),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    fs::write(
        store
            .root()
            .join(manifest.tables.index_constituent.unwrap().path),
        b"tampered",
    )
    .unwrap();
    assert!(matches!(
        store.read_index_constituent(),
        Err(StoreError::IntegrityMismatch { .. })
    ));
}

#[test]
fn verification_uses_current_snapshot_references() {
    let fixture = TestStore::new();
    let store = &fixture.0;
    let (calendar, securities) = refs();
    store.publish_trading_calendar(&calendar).unwrap();
    store.publish_security_info(&securities).unwrap();
    store
        .publish_index_tables(&[bar(1)], &[member(1, None)])
        .unwrap();
    store.publish_security_info(&securities[1..]).unwrap();
    assert!(matches!(
        store.verify_index_daily_bar(),
        Err(StoreError::InvariantViolation(_))
    ));
    assert!(matches!(
        store.verify_index_constituent(),
        Err(StoreError::InvariantViolation(_))
    ));
}

#[test]
fn union_intersects_coverage_and_merges_adjacent_memberships() {
    let fixture = TestStore::new();
    let store = &fixture.0;
    let (calendar, mut securities) = refs();
    let csi500 = id("000905.SH");
    let csi800 = id("000906.SH");
    let a = id("600000.SH");
    let b = id("600001.SH");
    for index in [csi500, csi800] {
        securities.push(SecurityInfo::index(index, "index", day(1), None).unwrap());
    }
    securities.sort_by_key(|s| s.security_id);
    store.publish_trading_calendar(&calendar).unwrap();
    store.publish_security_info(&securities).unwrap();
    let raw = [
        member(1, Some(3)),
        IndexConstituent::new(id("000300.SH"), b, day(2), None).unwrap(),
        IndexConstituent::new(csi500, a, day(3), Some(day(5))).unwrap(),
        IndexConstituent::new(csi500, b, day(2), Some(day(3))).unwrap(),
        IndexConstituent::new(csi500, b, day(7), None).unwrap(),
    ];
    let manifest = store.publish_index_tables(&[bar(1), bar(3)], &raw).unwrap();
    let actual = store.verify_index_constituent().unwrap();
    assert_eq!(actual[..raw.len()], raw);
    assert_eq!(
        actual[raw.len()..],
        [
            IndexConstituent::new(csi800, a, day(2), Some(day(5))).unwrap(),
            IndexConstituent::new(csi800, b, day(2), Some(day(6))).unwrap(),
            IndexConstituent::new(csi800, b, day(7), None).unwrap(),
        ]
    );
    let info = store.read_index_info().unwrap();
    assert_eq!(
        (info[0].daily_start, info[0].daily_end),
        (Some(day(1)), Some(day(3)))
    );
    assert_eq!(info[2].constituent_start, Some(day(2)));
    assert_eq!(info[2].daily_start, None);
    assert!(
        manifest
            .referenced_paths()
            .contains(&manifest.tables.index_info.as_ref().unwrap().path.as_str())
    );
    gc_unreferenced_parquet(store.root(), 5, Duration::ZERO).unwrap();
    assert_eq!(store.read_index_info().unwrap(), info);
    let mut legacy = manifest;
    legacy.tables.index_info = None;
    fs::write(store.manifest_path(), serde_json::to_vec(&legacy).unwrap()).unwrap();
    assert_eq!(store.read_index_info().unwrap(), info);
    store.publish_index_constituent(&raw[..2]).unwrap();
    assert_eq!(store.read_index_constituent().unwrap(), raw[..2]);
    assert_eq!(store.read_index_info().unwrap()[2].constituent_start, None);
}

#[test]
fn weights_apply_next_session_and_ignore_incomplete_months() {
    let fixture = TestStore::new();
    let store = &fixture.0;
    let [jan, feb, feb_end, mar, apr, apr_end, may] = [
        "2024-01-31",
        "2024-02-01",
        "2024-02-29",
        "2024-03-01",
        "2024-04-01",
        "2024-04-30",
        "2024-05-06",
    ]
    .map(|s| s.parse::<TradeDate>().unwrap());
    let mut dates = vec![CALENDAR_START_DATE, jan, feb, feb_end, mar, apr, apr_end];
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    let [a, b, c] = ["600000.SH", "600001.SH", "600002.SH"].map(id);
    let mut securities = vec![
        SecurityInfo::stock(a, Board::Main, "A", jan, None).unwrap(),
        SecurityInfo::stock(b, Board::Main, "B", feb_end, Some(apr)).unwrap(),
        SecurityInfo::stock(c, Board::Main, "C", jan, None).unwrap(),
    ];
    let mut weights = vec![];
    let mut expected = vec![];
    let mut advanced = vec![];
    for index in ["000688.SH", "000852.SH", "399006.SZ"].map(id) {
        securities.push(SecurityInfo::index(index, "index", jan, None).unwrap());
        for (date, stock) in [(jan, a), (jan, b), (feb_end, c), (apr_end, b), (apr_end, c)] {
            weights.push(IndexWeight {
                index_id: index,
                security_id: stock,
                trade_date: date,
                weight: if stock == b {
                    Decimal::ZERO
                } else {
                    Decimal::ONE
                },
            });
        }
        let clipped = IndexConstituent::new(index, b, feb_end, Some(apr)).unwrap();
        expected.extend([IndexConstituent::new(index, a, feb, None).unwrap(), clipped]);
        advanced.extend([
            IndexConstituent::new(index, a, feb, Some(may)).unwrap(),
            clipped,
            IndexConstituent::new(index, c, may, None).unwrap(),
        ]);
    }
    securities.sort_by_key(|s| s.security_id);
    weights.sort_by_key(|w| (w.index_id, w.trade_date, w.security_id));
    expected.sort_by_key(|r| (r.index_id, r.security_id));
    advanced.sort_by_key(|r| (r.index_id, r.security_id));
    store.publish_security_info(&securities).unwrap();
    assert!(
        store
            .read_index_info()
            .unwrap()
            .iter()
            .all(|r| r.constituent_start.is_none())
    );
    let manifest = store.publish_index_weight(&weights).unwrap();
    assert_eq!(store.verify_index_constituent().unwrap(), expected);
    assert!(
        store
            .read_index_info()
            .unwrap()
            .iter()
            .all(|r| r.constituent_start == Some(feb) && r.daily_start.is_none())
    );
    let mut invalid = weights.clone();
    invalid[0].weight = Decimal::from(2);
    assert!(store.publish_index_weight(&invalid).is_err());
    assert_eq!(store.read_manifest().unwrap(), manifest);
    dates.push(may);
    store
        .publish_trading_calendar(&TradingCalendar::new(dates).unwrap())
        .unwrap();
    assert_eq!(store.verify_index_constituent().unwrap(), advanced);
    assert_eq!(store.read_index_weight().unwrap(), weights);
}

#[test]
fn index_listing_upgrade_switches_together_with_bars() {
    let fixture = TestStore::new();
    let store = &fixture.0;
    let (calendar, securities) = refs();
    store.publish_trading_calendar(&calendar).unwrap();
    let old = store.publish_security_info(&securities).unwrap();
    let listing = SecurityInfo::index(id("399006.SZ"), "创业板指", day(2), None).unwrap();
    let listings = [listing];
    let mut added = IndexDailyBar {
        index_id: id("399006.SZ"),
        ..bar(1)
    };
    assert!(
        store
            .publish_index_snapshot(Some(&old), &listings, &[added], &[])
            .is_err()
    );
    assert_eq!(store.read_manifest().unwrap(), old);
    assert_eq!(store.read_security_info().unwrap(), securities);
    added.trade_date = day(2);
    let new = store
        .publish_index_snapshot(Some(&old), &listings, &[added], &[])
        .unwrap();
    assert_eq!(
        store.read_security_info().unwrap().len(),
        securities.len() + 1
    );
    assert_eq!(store.read_index_daily_bar().unwrap(), vec![added]);
    assert_eq!(
        store
            .read_index_info()
            .unwrap()
            .iter()
            .find(|row| row.index_id == added.index_id)
            .unwrap()
            .daily_start,
        Some(day(2))
    );
    assert!(
        store
            .publish_index_snapshot(Some(&old), &[], &[bar(2)], &[])
            .is_err()
    );
    assert_eq!(store.read_manifest().unwrap(), new);
}

#[test]
fn chinext_before_one_hundred_members_requires_the_complete_eligible_board() {
    let fixture = TestStore::new();
    let store = &fixture.0;
    let days: Vec<TradeDate> = [
        "2010-06-11",
        "2010-06-17",
        "2010-06-18",
        "2010-06-21",
        "2010-06-22",
        "2010-06-23",
        "2010-06-24",
        "2010-06-25",
        "2010-06-28",
        "2010-06-29",
        "2010-06-30",
        "2010-07-01",
    ]
    .map(|s| s.parse().unwrap())
    .to_vec();
    let calendar = TradingCalendar::new(
        std::iter::once(CALENDAR_START_DATE)
            .chain(days.iter().copied())
            .collect(),
    )
    .unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    let index_id = id("399006.SZ");
    let mut securities = Vec::new();
    let mut weights = Vec::new();
    for n in 1..=87 {
        let security_id = id(&format!("300{n:03}.SZ"));
        let listed = if n == 87 { days[1] } else { days[0] };
        securities
            .push(SecurityInfo::stock(security_id, Board::ChiNext, "stock", listed, None).unwrap());
        if n <= 86 {
            weights.push(IndexWeight {
                index_id,
                security_id,
                trade_date: days[10],
                weight: if n == 86 {
                    Decimal::new(138, 4)
                } else {
                    Decimal::new(116, 4)
                },
            });
        }
    }
    securities.push(SecurityInfo::index(index_id, "创业板指", days[0], None).unwrap());
    store.publish_security_info(&securities).unwrap();
    let partial = store.publish_index_weight(&weights[..85]).unwrap();
    assert!(partial.tables.index_constituent.is_none());
    store.publish_index_weight(&weights).unwrap();
    let members = store.read_index_constituent().unwrap();
    assert_eq!(members.len(), 86);
    assert!(members.iter().all(|m| m.in_date == days[11]));
}
