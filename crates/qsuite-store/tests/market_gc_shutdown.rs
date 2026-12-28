use std::cell::Cell;
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use qsuite_core::{CALENDAR_START_DATE, TradeDate, TradingCalendar};
use qsuite_store::{
    DataStore, LOCK_FILE, MarketGcConfig, MarketGcSummary, StoreError,
    execute_market_gc_coordinated_cancellable, plan_market_gc_at, validate_market_manifest,
};

fn publish(store: &DataStore, days: i32) -> (String, PathBuf) {
    let dates = (0..days)
        .map(|i| {
            TradeDate::from_days_since_epoch(CALENDAR_START_DATE.days_since_epoch() + i).unwrap()
        })
        .collect();
    let manifest = store
        .publish_trading_calendar(&TradingCalendar::new(dates).unwrap())
        .unwrap();
    let path = store
        .root()
        .join(manifest.tables.trading_calendar.unwrap().path);
    (store.current_manifest_id().unwrap().unwrap(), path)
}

fn contents(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(contents(&path));
        } else {
            files.insert(path.clone(), fs::read(path).unwrap());
        }
    }
    files
}

#[test]
fn a_single_stop_at_any_probe_discards_the_entire_plan_and_releases_both_locks() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let (pin, pinned) = publish(&store, 2);
    let (expired_id, expired) = publish(&store, 3);
    let (retained_id, retained) = publish(&store, 4);
    let (_, current) = publish(&store, 5);
    let history = root.join("manifest.history");
    let canonical = history.join(format!("{pin}.json"));
    let legacy = history.join("20000101T000000.000000000Z.json");
    fs::rename(&canonical, &legacy).unwrap();
    let duplicate = history.join("20010101T000000.000000000Z.json");
    fs::copy(history.join(format!("{retained_id}.json")), &duplicate).unwrap();
    let staging = store.staging_dir().join("abandoned");
    fs::create_dir(&staging).unwrap();
    fs::write(staging.join("payload"), b"staged").unwrap();
    let orphan = store.data_dir().join("orphan.parquet");
    fs::write(&orphan, b"orphan").unwrap();
    for path in [
        &expired,
        &history.join(format!("{expired_id}.json")),
        &orphan,
        &staging,
    ] {
        File::open(path)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH)
            .unwrap();
    }
    let cfg = MarketGcConfig {
        keep_history: 1,
        ..Default::default()
    };
    let now = SystemTime::now();
    let pins = HashSet::from([pin]);
    let expected = plan_market_gc_at(root, cfg, now, &pins).unwrap();
    assert_eq!(expected.expired_manifests.count, 2);
    assert_eq!(expected.parquet_orphans.count, 0);
    assert_eq!(expected.stale_staging.count, 0);
    let original = contents(root);
    let coord = Mutex::new(());
    // A one-shot request catches cancellation swallowed as a bad, unpinned history.
    // Sweep up to the last pre-apply check without assuming an order for read_dir.
    for stop_at in 1..=256 {
        let calls = Cell::new(0);
        let result: Result<MarketGcSummary, StoreError> = execute_market_gc_coordinated_cancellable(
            root,
            cfg,
            now,
            || {
                assert_ne!(stop_at, 1, "stop before collecting pins");
                Ok((pins.clone(), coord.lock().unwrap()))
            },
            || {
                calls.set(calls.get() + 1);
                calls.get() == stop_at
            },
        );
        drop(coord.try_lock().unwrap());
        File::open(root.join(LOCK_FILE))
            .unwrap()
            .try_lock()
            .unwrap();
        match result {
            Err(StoreError::MarketGcCancelled) => {
                assert_eq!(calls.get(), stop_at);
                assert_eq!(contents(root), original, "probe {stop_at}");
            }
            Ok(summary) => {
                assert_eq!(calls.get() + 1, stop_at);
                assert_eq!(summary, expected);
                assert!(
                    canonical.exists() && pinned.exists() && retained.exists() && current.exists()
                );
                assert!(!legacy.exists() && !duplicate.exists());
                assert_eq!(fs::read(&orphan).unwrap(), b"orphan");
                assert_eq!(fs::read(staging.join("payload")).unwrap(), b"staged");
                assert!(expired.is_file());
                assert!(!history.join(format!("{expired_id}.json")).exists());
                assert_eq!(
                    plan_market_gc_at(root, cfg, now, &pins)
                        .unwrap()
                        .parquet_orphans
                        .count,
                    0
                );
                return;
            }
            Err(err) => panic!("unexpected failure at probe {stop_at}: {err}"),
        }
    }
    panic!("the uncancelled control never completed");
}

#[test]
fn chunk_probes_cover_both_missing_lock_preflight_and_locked_verification() {
    let probes = |days, interrupt_at: Option<u64>| {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let (_, file) = publish(&store, days);
        let lock = dir.path().join(LOCK_FILE);
        fs::remove_file(&lock).unwrap();
        let count = Cell::new(0);
        let run = |locked, stop| -> Result<MarketGcSummary, StoreError> {
            count.set(0);
            execute_market_gc_coordinated_cancellable(
                dir.path(),
                MarketGcConfig::default(),
                SystemTime::now(),
                || Ok((HashSet::new(), ())),
                || {
                    if lock.exists() != locked {
                        return true;
                    }
                    count.set(count.get() + 1);
                    stop == Some(count.get())
                },
            )
        };
        let interrupt = |locked| {
            if let Some(n) = interrupt_at {
                assert!(matches!(
                    run(locked, Some(n)),
                    Err(StoreError::MarketGcCancelled)
                ));
                assert_eq!(count.get(), n);
                assert_eq!(lock.exists(), locked);
            }
        };
        interrupt(false);
        assert!(matches!(
            run(false, None),
            Err(StoreError::MarketGcCancelled)
        ));
        let before_lock = count.get();
        interrupt(true);
        assert_eq!(run(true, None).unwrap().parquet_orphans.count, 0);
        let locked = count.get();
        (
            fs::metadata(file).unwrap().len().div_ceil(64 * 1024),
            before_lock,
            locked,
        )
    };
    let (small, preflight, locked) = probes(2, None);
    // At the short file's final preflight probe both large-file scans are between reads.
    let (large, large_preflight, large_locked) = probes(100_000, Some(preflight));
    assert_eq!(small, 1);
    assert!(large >= 3);
    assert_eq!(large_preflight - preflight, large - small);
    assert_eq!(large_locked - locked, large - small);
}

#[test]
fn shutdown_after_the_last_sample_cannot_split_an_apply_across_batches() {
    let run = |signal_after: Option<usize>| {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let archives: Vec<_> = (2..67)
            .map(|days| {
                let (id, _) = publish(&store, days);
                store.root().join(format!("manifest.history/{id}.json"))
            })
            .collect();
        let (_, current) = publish(&store, 67);
        let orphan = store.root().join("orphan.parquet");
        fs::write(&orphan, b"untouched").unwrap();
        let pending = Cell::new(false);
        let calls = Cell::new(0);
        let result: Result<MarketGcSummary, StoreError> = execute_market_gc_coordinated_cancellable(
            dir.path(),
            MarketGcConfig {
                keep_history: 0,
                ..Default::default()
            },
            SystemTime::now() + Duration::from_secs(172_800),
            || Ok((HashSet::new(), ())),
            || {
                assert!(
                    archives.iter().all(|path| path.exists()),
                    "probe during apply"
                );
                let sampled = pending.get();
                calls.set(calls.get() + 1);
                if signal_after == Some(calls.get()) {
                    pending.set(true);
                }
                sampled
            },
        );
        assert_eq!(pending.get(), signal_after.is_some());
        assert_eq!(result.unwrap().expired_manifests.count, archives.len());
        assert_eq!(fs::read(orphan).unwrap(), b"untouched");
        assert!(archives.iter().all(|path| !path.exists()));
        assert!(current.exists());
        calls.get()
    };
    let last = run(None);
    assert_eq!(run(Some(last)), last);
}

#[test]
fn cancellation_does_not_mask_same_length_corruption_on_retry() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let (id, file) = publish(&store, 3);
    let (_, current) = publish(&store, 4);
    let orphan = root.join("orphan.parquet");
    fs::write(&orphan, b"untouched").unwrap();
    let now = SystemTime::now() + Duration::from_secs(172_800);
    let run = |cancel| -> Result<MarketGcSummary, StoreError> {
        execute_market_gc_coordinated_cancellable(
            root,
            MarketGcConfig::default(),
            now,
            || Ok((HashSet::from([id.clone()]), ())),
            || cancel,
        )
    };
    for path in [file, current] {
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(run(true), Err(StoreError::MarketGcCancelled)));
        assert!(
            matches!(run(false), Err(StoreError::IntegrityMismatch { detail, .. }) if detail.contains("sha256"))
        );
        assert_eq!(fs::read(&orphan).unwrap(), b"untouched");
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();
    }
    assert_eq!(run(false).unwrap().parquet_orphans.count, 0);
    assert_eq!(fs::read(orphan).unwrap(), b"untouched");
    assert_eq!(
        validate_market_manifest(root).unwrap(),
        store.read_manifest().unwrap()
    );
}
