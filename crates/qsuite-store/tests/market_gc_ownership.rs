use std::cell::Cell;
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use qsuite_core::{
    BarInterval, CALENDAR_START_DATE, CryptoInstrument, CryptoKline, CryptoTradeStatus, Decimal,
    MINUTE_MS, TradingCalendar,
};
use qsuite_storage::{PathSource, StorageLayout};
use qsuite_store::{
    CryptoDataStore, CryptoSnapshotInput, DataStore, GcReport, LOCK_FILE, MANIFEST_FILE,
    MarketGcConfig, MarketGcSummary, StoreError, execute_market_gc_coordinated,
    execute_market_gc_coordinated_cancellable, gc_unreferenced_crypto_parquet,
    gc_unreferenced_parquet, gc_unreferenced_parquet_locked, gc_unreferenced_parquet_with_pins,
    plan_market_gc_at, preview_unreferenced_crypto_parquet, preview_unreferenced_parquet,
    preview_unreferenced_parquet_locked, preview_unreferenced_parquet_with_pins, verify_crypto,
};

fn age(path: &Path) {
    File::open(path).unwrap().set_modified(UNIX_EPOCH).unwrap();
}

fn old_file(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
    age(path);
}

fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut result = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            result.extend(files(&path));
        } else {
            result.insert(path.clone(), fs::read(path).unwrap());
        }
    }
    result
}

fn calendar(store: &DataStore, end: &str) -> String {
    let dates = TradingCalendar::new(vec![CALENDAR_START_DATE, end.parse().unwrap()]).unwrap();
    let manifest = store.publish_trading_calendar(&dates).unwrap();
    age(&store
        .root()
        .join(manifest.tables.trading_calendar.unwrap().path));
    store.current_manifest_id().unwrap().unwrap()
}

fn crypto_snapshot(store: &CryptoDataStore, price: i64) -> String {
    let start = 1_735_689_600_000;
    let instrument = CryptoInstrument::binance_spot_default("BTCUSDT", start).unwrap();
    let p = Decimal::new(price, 0);
    let bar = CryptoKline {
        instrument_id: instrument.instrument_id,
        open_time_ms: start,
        open: p,
        high: p,
        low: p,
        close: p,
        volume: Decimal::ONE,
        quote_amount: p,
        trade_count: 1,
        taker_buy_volume: Decimal::ONE,
        taker_buy_quote_amount: p,
        trade_status: CryptoTradeStatus::Trading,
    };
    let manifest = store
        .publish_snapshot(&CryptoSnapshotInput {
            symbols: vec!["BTCUSDT".into()],
            cutoff_time_ms: start + MINUTE_MS,
            instruments: vec![instrument],
            klines: BTreeMap::from([(BarInterval::M1, BTreeMap::from([(2025, vec![bar])]))]),
            ..Default::default()
        })
        .unwrap();
    for (rel, _, _) in manifest.referenced_files() {
        age(&store.root().join(rel));
    }
    store.open_snapshot(None).unwrap().0
}

#[test]
fn both_stores_preserve_unclaimed_data_after_cancellation_and_reopen() {
    for child in ["crypto", "configured/independent", "data/nested"] {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
        let root = &layout.market_dir;
        let outer = DataStore::new(root);
        let inner = CryptoDataStore::new(root.join(child));
        if child == "crypto" {
            assert_eq!(inner.root(), layout.crypto_market_dir());
        }
        let old_cn = calendar(&outer, "1990-12-20");
        let new_cn = calendar(&outer, "1990-12-21");
        let old_crypto = crypto_snapshot(&inner, 100_000);
        let new_crypto = crypto_snapshot(&inner, 100_001);
        age(&root.join(format!("manifest.history/{old_cn}.json")));
        age(&inner
            .root()
            .join(format!("manifest.history/{old_crypto}.json")));
        let reopen = || {
            for (snapshot, id, end) in [
                (Some(old_cn.as_str()), &old_cn, "1990-12-20"),
                (None, &new_cn, "1990-12-21"),
            ] {
                let (actual, view) = DataStore::new(root).open_snapshot(snapshot).unwrap();
                assert_eq!(&actual, id);
                assert_eq!(
                    view.verify_trading_calendar().unwrap().last().to_string(),
                    end
                );
            }
            for (snapshot, id, price) in [
                (Some(old_crypto.as_str()), &old_crypto, 100_000),
                (None, &new_crypto, 100_001),
            ] {
                let (actual, view) = CryptoDataStore::new(inner.root())
                    .open_snapshot(snapshot)
                    .unwrap();
                assert_eq!(&actual, id);
                assert_eq!(verify_crypto(&view).unwrap().verified_files, 2);
                let bars = view
                    .read_klines(&view.read_manifest().unwrap(), BarInterval::M1, None)
                    .unwrap();
                assert_eq!(bars.len(), 1);
                assert_eq!(bars[0].close, Decimal::new(price, 0));
            }
        };
        reopen();
        let outer_orphan = outer.data_dir().join("other/2024/old.parquet");
        let inner_orphan = inner.data_dir().join("old.parquet");
        old_file(&outer_orphan, b"outer");
        old_file(&inner_orphan, b"inner file");
        let expected = files(root);
        let cfg = MarketGcConfig::default();
        let pins = HashSet::from([old_cn.clone()]);
        let now = SystemTime::now();
        let preview = plan_market_gc_at(root, cfg, now, &pins).unwrap();
        assert_eq!(
            (preview.parquet_orphans.count, preview.parquet_orphans.bytes),
            (0, 0)
        );
        let inner_plan =
            preview_unreferenced_crypto_parquet(inner.root(), cfg.keep_history, cfg.min_age)
                .unwrap();
        assert_eq!(
            (inner_plan.deleted_parquet_files, inner_plan.freed_bytes),
            (0, 0)
        );
        let writer = inner.acquire_write_lock().unwrap();
        assert!(matches!(
            gc_unreferenced_crypto_parquet(inner.root(), cfg.keep_history, cfg.min_age),
            Err(StoreError::LockBusy(_))
        ));
        let coord = Mutex::new(());
        let collected = Cell::new(false);
        let stopped: Result<MarketGcSummary, StoreError> =
            execute_market_gc_coordinated_cancellable(
                root,
                cfg,
                now,
                || {
                    collected.set(true);
                    Ok((pins.clone(), coord.lock().unwrap()))
                },
                || collected.get() && coord.try_lock().is_ok(),
            );
        assert!(matches!(stopped, Err(StoreError::MarketGcCancelled)));
        assert_eq!(files(root), expected);
        let applied = execute_market_gc_coordinated(root, cfg, now, || {
            Ok::<_, StoreError>((pins.clone(), coord.lock().unwrap()))
        })
        .unwrap();
        assert_eq!(applied, preview);
        assert_eq!(files(root), expected);
        drop(writer);
        reopen();
        assert_eq!(
            gc_unreferenced_crypto_parquet(inner.root(), cfg.keep_history, cfg.min_age).unwrap(),
            inner_plan
        );
        assert_eq!(files(root), expected);
        reopen();
    }
}

#[test]
fn reserved_and_incomplete_substores_survive_all_legacy_gc_wrappers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    calendar(&store, "1990-12-20");
    for name in ["crypto", "bad", "writer", "historical", "not_regular"] {
        old_file(&root.join(name).join("data/file.parquet"), b"protected");
    }
    fs::write(root.join("bad").join(MANIFEST_FILE), b"invalid").unwrap();
    fs::write(root.join("writer").join(LOCK_FILE), b"").unwrap();
    fs::create_dir(root.join("historical/manifest.history")).unwrap();
    fs::create_dir(root.join("not_regular").join(MANIFEST_FILE)).unwrap();
    let cfg = MarketGcConfig::default();
    let (keep, age) = (cfg.keep_history, cfg.min_age);
    let plan = GcReport::default();
    let orphan = root.join("crypto-backfill/data/unowned.parquet");
    old_file(&orphan, b"orphan");
    let expected = files(root);
    let no_pins = || Ok::<_, StoreError>(HashSet::new());
    assert_eq!(preview_unreferenced_parquet(root, keep, age).unwrap(), plan);
    assert_eq!(
        preview_unreferenced_parquet_with_pins(root, keep, age, &HashSet::new()).unwrap(),
        plan
    );
    assert_eq!(
        preview_unreferenced_parquet_locked(root, keep, age, no_pins).unwrap(),
        plan
    );
    assert_eq!(gc_unreferenced_parquet(root, keep, age).unwrap(), plan);
    assert_eq!(files(root), expected);
    assert_eq!(
        gc_unreferenced_parquet_with_pins(root, keep, age, &HashSet::new()).unwrap(),
        plan
    );
    assert_eq!(files(root), expected);
    assert_eq!(
        gc_unreferenced_parquet_locked(root, keep, age, no_pins).unwrap(),
        plan
    );
    assert_eq!(files(root), expected);
}

#[cfg(unix)]
#[test]
fn unreadable_manifest_link_still_marks_an_independent_root() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    calendar(&DataStore::new(root), "1990-12-20");
    let child = root.join("substore");
    let parquet = child.join("data/owned.parquet");
    old_file(&parquet, b"retained");
    let marker = child.join(MANIFEST_FILE);
    std::os::unix::fs::symlink("missing.json", &marker).unwrap();
    let cfg = MarketGcConfig::default();
    assert_eq!(
        gc_unreferenced_parquet(root, cfg.keep_history, cfg.min_age).unwrap(),
        GcReport::default()
    );
    assert!(marker.is_symlink());
    assert_eq!(fs::read(parquet).unwrap(), b"retained");
}

#[test]
fn stale_staging_cannot_recursively_remove_an_independent_store() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let outer = DataStore::new(root);
    calendar(&outer, "1990-12-20");
    let staging = outer.staging_dir();
    let run = staging.join("run");
    let nested = CryptoDataStore::new(run.join("nested/child"));
    crypto_snapshot(&nested, 100_000);
    age(&run);
    let stale = staging.join("stale");
    old_file(&stale.join("data/old.parquet"), b"staged");
    age(&stale);
    let expected = files(root);
    let cfg = MarketGcConfig::default();
    let now = SystemTime::now();
    let preview = plan_market_gc_at(root, cfg, now, &HashSet::new()).unwrap();
    assert_eq!(preview.stale_staging.count, 0);
    let applied = qsuite_store::execute_market_gc_at(root, cfg, now, &HashSet::new()).unwrap();
    assert_eq!(applied, preview);
    assert!(stale.is_dir());
    assert_eq!(files(root), expected);
    assert_eq!(verify_crypto(&nested).unwrap().verified_files, 2);
}

#[test]
fn no_data_or_staging_enters_the_plan_even_if_ownership_changes_at_the_last_sample() {
    // Calibrate against an identical single-store run. No sleeps, file-order
    // assumptions or waits for another publisher inside the stop probe.
    let run = |lock_at: Option<usize>, staging_owner: &str| {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let outer = DataStore::new(root);
        calendar(&outer, "1990-12-20");
        let keep = [
            root.join("direct/old.parquet"),
            root.join("data/child/subdata/old.parquet"),
            root.join(".staging/run/a/b/old.parquet"),
        ];
        for p in &keep {
            old_file(p, b"old");
        }
        age(&outer.staging_dir().join("run"));
        let orphan = root.join("data/other/orphan.parquet");
        old_file(&orphan, b"orphan");
        let children = ["direct", "data/child", staging_owner]
            .map(|name| CryptoDataStore::new(root.join(name)));
        let calls = Cell::new(0);
        let writers = Cell::new(None);
        let result: Result<MarketGcSummary, StoreError> = execute_market_gc_coordinated_cancellable(
            root,
            MarketGcConfig::default(),
            SystemTime::now(),
            || Ok((HashSet::new(), ())),
            || {
                calls.set(calls.get() + 1);
                if lock_at == Some(calls.get()) {
                    writers.set(Some(
                        children.each_ref().map(|s| s.acquire_write_lock().unwrap()),
                    ));
                }
                false
            },
        );
        let applied = result.unwrap();
        assert_eq!(fs::read(orphan).unwrap(), b"orphan");
        assert_eq!(applied.to_gc_report(), GcReport::default());
        assert_eq!(applied.stale_staging.count, 0);
        for p in &keep {
            assert_eq!(fs::read(p).unwrap(), b"old");
        }
        if let Some(last) = lock_at {
            assert_eq!(calls.get(), last);
            let _guards = writers.take().unwrap();
            for child in &children {
                assert!(!child.manifest_path().exists());
                assert!(matches!(
                    child.acquire_write_lock(),
                    Err(StoreError::LockBusy(_))
                ));
            }
        }
        calls.get()
    };
    let last = run(None, ".staging");
    run(Some(last), ".staging");
    run(Some(last), ".staging/run/a/b");
}

#[test]
fn a_store_at_the_history_root_blocks_the_entire_plan() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let outer = DataStore::new(root);
    let pin = calendar(&outer, "1990-12-20");
    calendar(&outer, "1990-12-21");
    let nested = CryptoDataStore::new(root.join("manifest.history"));
    let history = crypto_snapshot(&nested, 100_000);
    crypto_snapshot(&nested, 100_001);
    old_file(&root.join("other.parquet"), b"orphan");
    let expected = files(root);
    let cfg = MarketGcConfig::default();
    let now = SystemTime::now();
    let pins = HashSet::from([pin.clone()]);
    let preview = plan_market_gc_at(root, cfg, now, &pins);
    let execute = execute_market_gc_coordinated(root, cfg, now, || Ok::<_, StoreError>((pins, ())));
    for result in [preview, execute] {
        assert!(matches!(result, Err(StoreError::InvariantViolation(reason))
            if reason.contains("ambiguous market history ownership")));
    }
    assert_eq!(files(root), expected);
    for snapshot in [Some(history.as_str()), None] {
        let (_, view) = nested.open_snapshot(snapshot).unwrap();
        assert_eq!(verify_crypto(&view).unwrap().verified_files, 2);
    }
    for (id, end) in [(Some(pin.as_str()), "1990-12-20"), (None, "1990-12-21")] {
        let (_, view) = outer.open_snapshot(id).unwrap();
        assert_eq!(
            view.verify_trading_calendar().unwrap().last().to_string(),
            end
        );
    }
}

#[test]
fn crypto_prunes_only_its_own_archive_and_leaves_staging_and_unknown_entries() {
    let dir = tempfile::tempdir().unwrap();
    let store = CryptoDataStore::new(dir.path().join("crypto"));
    let root = store.root();
    let first = crypto_snapshot(&store, 100_000);
    let current = crypto_snapshot(&store, 100_001);
    let history = root.join("manifest.history");
    let archive = history.join(format!("{first}.json"));
    age(&archive);
    let saved = fs::read(&archive).unwrap();
    old_file(&history.join("private.json"), &saved);
    old_file(&history.join("20000101T000000.000000000Z.json"), b"unknown");
    old_file(&root.join("data/other/blob.parquet"), b"another owner");
    let run = root.join(".staging/abandoned");
    let nested = DataStore::new(run.join("nested"));
    calendar(&nested, "1990-12-20");
    age(&run);
    let mut expected = files(root);
    let age = MarketGcConfig::default().min_age;
    let plan = preview_unreferenced_crypto_parquet(root, 0, age).unwrap();
    assert_eq!(
        plan,
        GcReport {
            pruned_manifests: 1,
            ..Default::default()
        }
    );
    assert_eq!(files(root), expected);
    assert_eq!(gc_unreferenced_crypto_parquet(root, 0, age).unwrap(), plan);
    expected.remove(&archive).unwrap();
    assert_eq!(files(root), expected);
    assert_eq!(
        gc_unreferenced_crypto_parquet(root, 0, age).unwrap(),
        GcReport::default()
    );
    let (actual, view) = CryptoDataStore::new(root).open_snapshot(None).unwrap();
    assert_eq!(actual, current);
    assert_eq!(verify_crypto(&view).unwrap().verified_files, 2);
    assert_eq!(
        nested.verify_trading_calendar().unwrap().last().to_string(),
        "1990-12-20"
    );
}

#[cfg(unix)]
#[test]
fn crypto_gc_rejects_a_redirected_store_or_conflicting_history_before_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let store = CryptoDataStore::new(dir.path().join("crypto"));
    let first = crypto_snapshot(&store, 100_000);
    crypto_snapshot(&store, 100_001);
    let history = store.root().join("manifest.history");
    age(&history.join(format!("{first}.json")));
    let alias = dir.path().join("alias");
    std::os::unix::fs::symlink(store.root(), &alias).unwrap();
    let check = |root: &Path| {
        let before = files(store.root());
        let age = MarketGcConfig::default().min_age;
        for result in [
            preview_unreferenced_crypto_parquet(root, 0, age),
            gc_unreferenced_crypto_parquet(root, 0, age),
        ] {
            assert!(matches!(result, Err(StoreError::InvariantViolation(_))));
        }
        assert_eq!(files(store.root()), before);
    };
    check(&alias);
    let nested = DataStore::new(&history);
    calendar(&nested, "1990-12-20");
    check(store.root());
    assert_eq!(
        verify_crypto(&store.open_snapshot(Some(&first)).unwrap().1)
            .unwrap()
            .verified_files,
        2
    );
}
