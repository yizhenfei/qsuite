use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::{Date32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use qsuite_core::{CALENDAR_START_DATE, TradeDate, TradingCalendar};
use qsuite_store::{
    CURRENT_SCHEMA_VERSION, DataStore, HASH_PREFIX_LEN, StoreError, gc_unreferenced_parquet,
    read_trading_calendar_parquet,
};

struct TempRoot {
    path: PathBuf,
}

impl TempRoot {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "qsuite_store_test_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn d(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn cal(dates: &[&str]) -> TradingCalendar {
    TradingCalendar::new(dates.iter().map(|s| d(s)).collect()).unwrap()
}

#[test]
fn publish_read_and_verify_round_trip() {
    let tmp = TempRoot::new("round_trip");
    let store = DataStore::new(tmp.path());
    let expected = cal(&["1990-12-19", "1990-12-20", "1990-12-21"]);

    let manifest = store.publish_trading_calendar(&expected).unwrap();
    assert_eq!(manifest.schema_version, CURRENT_SCHEMA_VERSION);
    assert_eq!(
        manifest.calendar_start_date,
        CALENDAR_START_DATE.to_string()
    );
    assert_eq!(manifest.latest_trade_date, "1990-12-21");

    let entry = manifest.tables.trading_calendar.as_ref().unwrap();
    assert_eq!(entry.row_count, 3);
    assert!(entry.byte_size > 0);
    assert_eq!(entry.sha256.len(), 64);
    assert_eq!(
        entry.path,
        format!(
            "data/trading_calendar.{}.parquet",
            &entry.sha256[..HASH_PREFIX_LEN]
        )
    );
    assert!(tmp.path().join(&entry.path).is_file());

    let loaded = store.read_trading_calendar().unwrap();
    assert_eq!(loaded, expected);
    assert_eq!(store.verify_trading_calendar().unwrap(), expected);
}

#[test]
fn reject_invalid_start_date_and_unsorted_raw_parquet() {
    let tmp = TempRoot::new("invalid_cal");
    let store = DataStore::new(tmp.path());
    let bad_start = cal(&["1990-12-20", "1990-12-21"]);
    assert!(matches!(
        store.publish_trading_calendar(&bad_start),
        Err(StoreError::InvariantViolation(_))
    ));
    assert!(!store.manifest_path().exists());

    let raw_parquet = tmp.path().join("unsorted.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "trade_date",
        DataType::Date32,
        false,
    )]));
    let array = Date32Array::from(vec![
        d("1990-12-20").days_since_epoch(),
        d("1990-12-19").days_since_epoch(),
    ]);
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();
    let file = File::create(&raw_parquet).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    assert!(read_trading_calendar_parquet(&raw_parquet).is_err());
}

#[test]
fn route_b_atomic_abort_preservation_and_gc() {
    let tmp = TempRoot::new("route_b");
    let store = DataStore::new(tmp.path());

    let c1 = cal(&["1990-12-19", "1990-12-20"]);
    let m1 = store.publish_trading_calendar(&c1).unwrap();
    let p1_rel = m1.tables.trading_calendar.as_ref().unwrap().path.clone();

    // Uncommitted staging session must leave snapshot v1 completely untouched and clean up staging.
    {
        let mut session = store.begin_publish().unwrap();
        let c_tmp = cal(&["1990-12-19", "1990-12-20", "1990-12-24"]);
        let _ = session
            .stage_file("data", "trading_calendar", c_tmp.len() as u64, |p| {
                qsuite_store::write_trading_calendar_parquet(p, &c_tmp)
            })
            .unwrap();
    }
    assert_eq!(store.verify_trading_calendar().unwrap(), c1);
    assert_eq!(fs::read_dir(store.staging_dir()).unwrap().count(), 0);

    // Republishing identical calendar is idempotent and keeps the single file.
    let m1_again = store.publish_trading_calendar(&c1).unwrap();
    assert_eq!(
        m1_again.tables.trading_calendar.as_ref().unwrap().path,
        p1_rel
    );

    // Publishing v2 preserves v1 file on disk for lock-free concurrent readers until GC runs.
    let c2 = cal(&["1990-12-19", "1990-12-20", "1990-12-21"]);
    let m2 = store.publish_trading_calendar(&c2).unwrap();
    let p2_rel = m2.tables.trading_calendar.as_ref().unwrap().path.clone();
    assert_ne!(p1_rel, p2_rel);
    assert!(tmp.path().join(&p1_rel).is_file());
    assert!(tmp.path().join(&p2_rel).is_file());
    assert_eq!(store.verify_trading_calendar().unwrap(), c2);

    // Age gate protects recent unreferenced files; zero min_age reclaims v1 immediately.
    let skipped = gc_unreferenced_parquet(store.root(), 0, Duration::from_secs(3600)).unwrap();
    assert_eq!(skipped.deleted_parquet_files, 0);
    assert!(tmp.path().join(&p1_rel).is_file());

    let cleaned = gc_unreferenced_parquet(store.root(), 0, Duration::ZERO).unwrap();
    assert_eq!(cleaned.deleted_parquet_files, 1);
    assert!(cleaned.freed_bytes > 0);
    assert!(!tmp.path().join(&p1_rel).exists());
    assert!(tmp.path().join(&p2_rel).is_file());
    assert_eq!(store.verify_trading_calendar().unwrap(), c2);
}

#[test]
fn write_lock_exclusion_tamper_detection_and_schema_version() {
    let tmp = TempRoot::new("locks_and_tamper");
    let store = DataStore::new(tmp.path());
    let c1 = cal(&["1990-12-19", "1990-12-20"]);
    let manifest = store.publish_trading_calendar(&c1).unwrap();
    let data_path = tmp
        .path()
        .join(&manifest.tables.trading_calendar.as_ref().unwrap().path);

    {
        let _active_session = store.begin_publish().unwrap();
        assert!(matches!(
            store.begin_publish(),
            Err(StoreError::LockBusy(_))
        ));
        assert!(matches!(
            store.gc(Duration::ZERO),
            Err(StoreError::LockBusy(_))
        ));
        // Lock-free reader succeeds while writer holds .lock.
        assert_eq!(store.verify_trading_calendar().unwrap(), c1);
    }

    // Tamper published parquet bytes -> verify fails with IntegrityMismatch.
    {
        let mut f = OpenOptions::new().append(true).open(&data_path).unwrap();
        f.write_all(b"tamper").unwrap();
    }
    assert!(matches!(
        store.verify_trading_calendar(),
        Err(StoreError::IntegrityMismatch { .. })
    ));

    // Unsupported schema_version -> read_manifest fails with UnsupportedSchemaVersion.
    let mut bad_manifest = manifest;
    bad_manifest.schema_version = 99;
    fs::write(
        store.manifest_path(),
        serde_json::to_vec_pretty(&bad_manifest).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        store.read_manifest(),
        Err(StoreError::UnsupportedSchemaVersion {
            found: 99,
            expected: CURRENT_SCHEMA_VERSION
        })
    ));
}
