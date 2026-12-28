use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parquet::basic::{LogicalType, Type as PhysicalType};
use parquet::file::reader::{FileReader, SerializedFileReader};
use qsuite_core::{
    Board, CALENDAR_START_DATE as LISTED, DECIMAL_PRECISION, PRICE_SCALE, SecurityInfo,
    SettlementCycle, TradingCalendar,
};
use qsuite_store::{
    COL_TICK_SIZE, DataStore, StoreError, gc_unreferenced_parquet, read_security_info_parquet,
    write_security_info_parquet, write_trading_calendar_parquet,
};

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "qsuite_security_info_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn rows() -> Vec<SecurityInfo> {
    let end = Some(LISTED.next_day().unwrap());
    let index = SecurityInfo::index("000300.SH".parse().unwrap(), "沪深300", LISTED, None).unwrap();
    let mut rows = vec![index];
    for (active, delisted, board) in [
        ("600000.SH", "000001.SZ", Board::Main),
        ("300001.SZ", "301001.SZ", Board::ChiNext),
        ("688001.SH", "689001.SH", Board::Star),
    ] {
        for (key, date) in [(active, None), (delisted, end)] {
            rows.push(
                SecurityInfo::stock(key.parse().unwrap(), board, "股票", LISTED, date).unwrap(),
            );
        }
    }
    for (active, delisted, cycle) in [
        ("510300.SH", "159919.SZ", SettlementCycle::TPlus1),
        ("511010.SH", "511260.SH", SettlementCycle::TPlus0),
    ] {
        for (key, date) in [(active, None), (delisted, end)] {
            rows.push(SecurityInfo::etf(key.parse().unwrap(), "ETF", LISTED, date, cycle).unwrap());
        }
    }
    rows.sort_by_key(|r| r.security_id);
    rows
}

#[test]
fn round_trip_all_types_and_verify_parquet_physical_schema() {
    let dir = TempDir::new();
    let path = dir.0.join("security_info.parquet");
    let rows = rows();
    write_security_info_parquet(&path, &rows).unwrap();
    assert_eq!(read_security_info_parquet(&path).unwrap(), rows);
    let reader = SerializedFileReader::new(File::open(path).unwrap()).unwrap();
    let schema = reader.metadata().file_metadata().schema_descr();
    let expected = [
        ("security_id", false),
        ("security_type", false),
        ("exchange", false),
        ("board", false),
        ("display_name", false),
        ("list_date", false),
        ("delist_date", true),
        ("tick_size", true),
        ("min_order_qty", true),
        ("order_qty_step", true),
        ("settlement_cycle", false),
        ("fee_type", false),
    ];
    assert_eq!(schema.num_columns(), expected.len());
    for (column, (name, nullable)) in schema.columns().iter().zip(expected) {
        assert_eq!(column.name(), name);
        assert_eq!(column.max_def_level(), i16::from(nullable));
        if name == COL_TICK_SIZE {
            assert_eq!(column.physical_type(), PhysicalType::INT64);
            assert_eq!(
                column.logical_type_ref(),
                Some(&LogicalType::decimal(
                    PRICE_SCALE as i32,
                    DECIMAL_PRECISION as i32
                ))
            );
        }
    }
}

#[test]
fn reject_invalid_table_and_corrupt_parquet() {
    let dir = TempDir::new();
    let path = dir.0.join("invalid.parquet");
    let rows = rows();
    let first = &rows[0];
    let index = rows.iter().find(|r| r.board == Board::Index).unwrap();
    for invalid in [
        vec![],
        vec![first.clone(), first.clone()],
        vec![rows[1].clone(), first.clone()],
        vec![SecurityInfo {
            delist_date: Some(first.list_date),
            ..first.clone()
        }],
        vec![SecurityInfo {
            min_order_qty: Some(qsuite_core::MAIN_MIN_ORDER_QTY),
            ..index.clone()
        }],
    ] {
        assert!(write_security_info_parquet(&path, &invalid).is_err());
        assert!(!path.exists());
    }
    let cal = TradingCalendar::new(vec![LISTED]).unwrap();
    write_trading_calendar_parquet(&path, &cal).unwrap();
    assert!(matches!(
        read_security_info_parquet(&path),
        Err(StoreError::InvariantViolation(_))
    ));
}

#[test]
fn publish_read_verify_tamper_and_gc() {
    let dir = TempDir::new();
    let store = DataStore::new(&dir.0);
    let mut rows = rows();
    assert!(matches!(
        store.publish_security_info(&rows),
        Err(StoreError::ManifestNotFound(_))
    ));
    let cal = TradingCalendar::new(vec![LISTED, LISTED.next_day().unwrap()]).unwrap();
    let original = store.publish_trading_calendar(&cal).unwrap();
    let mut missing = original.clone();
    missing.tables.trading_calendar = None;
    fs::write(store.manifest_path(), serde_json::to_vec(&missing).unwrap()).unwrap();
    assert!(matches!(
        store.publish_security_info(&rows),
        Err(StoreError::InvariantViolation(_))
    ));
    fs::write(
        store.manifest_path(),
        serde_json::to_vec(&original).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        store.verify_security_info(),
        Err(StoreError::InvariantViolation(_))
    ));
    let manifest = store.publish_security_info(&rows).unwrap();
    assert_eq!(manifest.latest_trade_date, original.latest_trade_date);
    assert_eq!(
        manifest.tables.trading_calendar,
        original.tables.trading_calendar
    );
    assert_eq!(store.read_security_info().unwrap(), rows);
    assert_eq!(store.verify_security_info().unwrap(), rows);
    let mut wrong_count = manifest.clone();
    wrong_count.tables.security_info.as_mut().unwrap().row_count += 1;
    fs::write(
        store.manifest_path(),
        serde_json::to_vec(&wrong_count).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        store.verify_security_info(),
        Err(StoreError::InvariantViolation(_))
    ));
    let old_path = dir.0.join(manifest.tables.security_info.unwrap().path);
    rows[0].display_name.push_str("更新");
    let updated = store.publish_security_info(&rows).unwrap();
    let active = dir.0.join(updated.tables.security_info.unwrap().path);
    assert_ne!(active, old_path);
    assert!(old_path.is_file());
    let report = gc_unreferenced_parquet(store.root(), 0, Duration::ZERO).unwrap();
    assert_eq!((report.deleted_parquet_files, report.freed_bytes), (0, 0));
    assert!(old_path.is_file());
    assert_eq!(store.verify_security_info().unwrap(), rows);
    let calendar_path = dir.0.join(original.tables.trading_calendar.unwrap().path);
    let calendar_bytes = fs::read(&calendar_path).unwrap();
    fs::write(&calendar_path, b"tampered calendar").unwrap();
    assert!(matches!(
        store.verify_security_info(),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    assert_eq!(store.read_security_info().unwrap(), rows);
    fs::write(calendar_path, calendar_bytes).unwrap();
    fs::write(active, b"tampered security_info").unwrap();
    assert!(matches!(
        store.read_security_info(),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    assert!(matches!(
        store.verify_security_info(),
        Err(StoreError::IntegrityMismatch { .. })
    ));
}
