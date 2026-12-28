//! An independent store can adopt an existing file under its own lock, before
//! or after a different store runs GC. No file replacement is necessary.
use std::collections::HashSet;
use std::fs::{self, File};
use std::time::{SystemTime, UNIX_EPOCH};

use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
use qsuite_store::{
    DataStore, GcReport, MarketGcConfig, StoreError, execute_market_gc_coordinated,
    plan_market_gc_at, validate_market_manifest,
};

#[test]
fn existing_data_can_be_adopted_in_either_direction_under_an_independent_lock() {
    for (subdir, ancestor_publishes) in [
        ("market", true),
        ("data", false),
        ("data/daily_bar", false),
        ("ordinary/child", false),
        (".staging/abandoned/deep", false),
    ] {
        for publish_first in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let top = DataStore::new(dir.path());
            let nested = DataStore::new(dir.path().join(subdir));
            let (collector, publisher, rel) = if ancestor_publishes {
                (&nested, &top, format!("{subdir}/prior.parquet"))
            } else {
                (&top, &nested, "prior.parquet".into())
            };
            let dates = TradingCalendar::new(vec![CALENDAR_START_DATE]).unwrap();
            let mut manifest = collector.publish_trading_calendar(&dates).unwrap();
            let entry = manifest.tables.trading_calendar.as_mut().unwrap();
            let file = publisher.root().join(&rel);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::copy(collector.root().join(&entry.path), &file).unwrap();
            entry.path = rel;
            File::open(&file).unwrap().set_modified(UNIX_EPOCH).unwrap();
            if subdir.starts_with(".staging/") {
                File::open(top.staging_dir().join("abandoned"))
                    .unwrap()
                    .set_modified(UNIX_EPOCH)
                    .unwrap();
            }
            let original = fs::read(&file).unwrap();
            let now = SystemTime::now();
            let config = MarketGcConfig::default();
            let plan = plan_market_gc_at(collector.root(), config, now, &HashSet::new()).unwrap();
            assert_eq!(plan.to_gc_report(), GcReport::default());
            assert_eq!(plan.stale_staging.count, 0);
            let gc = || {
                let applied = execute_market_gc_coordinated(collector.root(), config, now, || {
                    Ok::<_, StoreError>((HashSet::new(), ()))
                })
                .unwrap();
                assert_eq!(applied, plan);
                assert_eq!(fs::read(&file).unwrap(), original);
            };
            if !publish_first {
                gc();
            }
            let guard = collector.begin_publish().unwrap();
            assert!(matches!(
                collector.begin_publish(),
                Err(StoreError::LockBusy(_))
            ));
            publisher.begin_publish().unwrap().commit(manifest).unwrap();
            assert_eq!(publisher.verify_trading_calendar().unwrap(), dates);
            drop(guard);
            if publish_first {
                gc();
            }
            for store in [collector, publisher] {
                validate_market_manifest(store.root()).unwrap();
                let (_, reopened) = DataStore::new(store.root()).open_snapshot(None).unwrap();
                assert_eq!(reopened.verify_trading_calendar().unwrap(), dates);
            }
        }
    }
}

#[test]
fn only_verified_archive_names_leave_the_history_directory() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let old = TradingCalendar::new(vec![CALENDAR_START_DATE]).unwrap();
    store.publish_trading_calendar(&old).unwrap();
    let id = store.current_manifest_id().unwrap().unwrap();
    let new =
        TradingCalendar::new(vec![CALENDAR_START_DATE, "1990-12-20".parse().unwrap()]).unwrap();
    store.publish_trading_calendar(&new).unwrap();
    let history = store.root().join("manifest.history");
    let archive = history.join(format!("{id}.json"));
    let bytes = fs::read(&archive).unwrap();
    let unknown = history.join("local-notes.json");
    let malformed = history.join("20000101T000000.000000000Z.json");
    fs::write(&unknown, &bytes).unwrap();
    fs::write(&malformed, b"not a manifest").unwrap();
    for path in [&archive, &unknown, &malformed] {
        File::open(path).unwrap().set_modified(UNIX_EPOCH).unwrap();
    }
    let config = MarketGcConfig {
        keep_history: 0,
        ..Default::default()
    };
    let now = SystemTime::now();
    let preview = plan_market_gc_at(store.root(), config, now, &HashSet::new()).unwrap();
    assert_eq!(preview.expired_manifests.count, 1);
    assert_eq!(preview.expired_manifests.bytes, bytes.len() as u64);
    assert_eq!(preview.retained_reasons["unknown_file"].count, 2);
    assert!(archive.is_file());
    let execute = || {
        execute_market_gc_coordinated(store.root(), config, now, || {
            Ok::<_, StoreError>((HashSet::new(), ()))
        })
        .unwrap()
    };
    assert_eq!(execute(), preview);
    assert_eq!(execute().to_gc_report(), GcReport::default());
    assert!(!archive.exists());
    assert_eq!(fs::read(unknown).unwrap(), bytes);
    assert_eq!(fs::read(malformed).unwrap(), b"not a manifest");
    assert_eq!(store.verify_trading_calendar().unwrap(), new);
}
