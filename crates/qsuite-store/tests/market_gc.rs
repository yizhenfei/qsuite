use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};

use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
use qsuite_store::{
    DataStore, GcReport, LOCK_FILE, MIN_MARKET_GC_AGE, Manifest, MarketGcConfig, StoreError,
    execute_market_gc_at, gc_unreferenced_parquet, gc_unreferenced_parquet_with_pins,
    manifest_id_of_bytes, plan_market_gc_at, preview_unreferenced_parquet,
    validate_market_manifest,
};

const HISTORY: &str = "manifest.history";
const MIN_AGE: Duration = Duration::from_secs(86_400);

fn publish(store: &DataStore, date: &str) -> Manifest {
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, date.parse().unwrap()]).unwrap();
    store.publish_trading_calendar(&calendar).unwrap()
}

fn file(store: &DataStore, manifest: &Manifest) -> PathBuf {
    store
        .root()
        .join(&manifest.tables.trading_calendar.as_ref().unwrap().path)
}

fn set_mtime(path: &Path, seconds: u64) {
    File::open(path)
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(seconds))
        .unwrap();
}

fn archive_path(history: &Path, archived: &[u8]) -> PathBuf {
    fs::read_dir(history)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| fs::read(path).unwrap() == archived)
        .unwrap()
}

#[test]
fn archives_original_bytes_on_every_replacement_with_sortable_utc_names() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let manifest = publish(&store, "1990-12-20");
    let canonical = fs::read(store.manifest_path()).unwrap();
    let mut original = canonical.clone();
    original.extend_from_slice(b" \n\t");
    let original_id = manifest_id_of_bytes(&original);
    fs::write(store.manifest_path(), &original).unwrap();
    for _ in 0..3 {
        store
            .begin_publish()
            .unwrap()
            .commit(manifest.clone())
            .unwrap();
        assert_eq!(fs::read(store.manifest_path()).unwrap(), canonical);
    }

    // Content-addressed archiving stores distinct replaced bytes once under <id>.json.
    let paths: Vec<_> = fs::read_dir(root.join(HISTORY))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(
        paths,
        vec![root.join(HISTORY).join(format!("{original_id}.json"))]
    );
    assert_eq!(fs::read(&paths[0]).unwrap(), original);

    let report = gc_unreferenced_parquet(root, 0, Duration::ZERO).unwrap();
    assert_eq!(report.pruned_manifests, 1);
    assert_eq!(report.deleted_parquet_files, 0);
    assert!(!paths[0].exists());
}

#[test]
fn prunes_only_the_expired_archive_and_preserves_all_parquet() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let oldest = publish(&store, "1990-12-20");
    let oldest_bytes = fs::read(store.manifest_path()).unwrap();
    let history = root.join(HISTORY);
    assert!(!history.exists());
    let retained = publish(&store, "1990-12-21");
    let retained_bytes = fs::read(store.manifest_path()).unwrap();
    let current = publish(&store, "1990-12-24");
    let oldest_archive = archive_path(&history, &oldest_bytes);
    let retained_archive = archive_path(&history, &retained_bytes);
    set_mtime(&oldest_archive, 10);
    set_mtime(&retained_archive, 20);

    let oldest_file = file(&store, &oldest);
    let retained_file = file(&store, &retained);
    set_mtime(&oldest_file, 10);
    set_mtime(&retained_file, 10);
    set_mtime(&file(&store, &current), 10);

    let orphan = root.join("orphan.parquet");
    let partition_orphan = store.daily_bar_dir().join("orphan.parquet");
    let recent = store.data_dir().join("recent.parquet");
    let patch = root.join("patches/year/market/patch.parquet");
    let note = patch.with_extension("json");
    fs::create_dir_all(patch.parent().unwrap()).unwrap();
    for path in [&orphan, &partition_orphan, &recent, &patch, &note] {
        fs::write(path, b"data").unwrap();
        set_mtime(path, 10);
    }
    File::open(&recent)
        .unwrap()
        .set_modified(SystemTime::now())
        .unwrap();
    let report = GcReport {
        deleted_parquet_files: 0,
        freed_bytes: 0,
        pruned_manifests: 1,
    };
    assert_eq!(
        preview_unreferenced_parquet(root, 1, MIN_AGE).unwrap(),
        report
    );
    assert!(oldest_file.is_file() && oldest_archive.is_file() && orphan.is_file());
    assert_eq!(gc_unreferenced_parquet(root, 1, MIN_AGE).unwrap(), report);
    assert!(!oldest_archive.exists());
    for path in [
        &oldest_file,
        &orphan,
        &partition_orphan,
        &patch,
        &retained_file,
        &retained_archive,
        &recent,
        &note,
        &file(&store, &current),
    ] {
        assert!(path.is_file(), "{}", path.display());
    }
    assert_eq!(validate_market_manifest(root).unwrap(), current);
    assert_eq!(
        gc_unreferenced_parquet(root, 1, MIN_AGE).unwrap(),
        GcReport::default()
    );
}

#[test]
fn invalid_current_manifest_leaves_orphans_and_history_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let previous = publish(&store, "1990-12-20");
    let previous_bytes = fs::read(store.manifest_path()).unwrap();
    let current = publish(&store, "1990-12-21");
    set_mtime(&archive_path(&root.join(HISTORY), &previous_bytes), 10);
    let history = root.join(HISTORY);
    let archived = fs::read_dir(&history)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let archived_bytes = fs::read(&archived).unwrap();
    let old_file = file(&store, &previous);
    set_mtime(&old_file, 10);
    let orphan = store.data_dir().join("orphan.parquet");
    fs::write(&orphan, b"orphan").unwrap();
    set_mtime(&orphan, 10);
    let lock = root.join(LOCK_FILE);
    fs::remove_file(&lock).unwrap();
    let manifest_path = store.manifest_path();
    let current_bytes = fs::read(&manifest_path).unwrap();
    let current_file = file(&store, &current);
    let current_file_bytes = fs::read(&current_file).unwrap();

    let assert_closed = || {
        let before = fs::read(&manifest_path).ok();
        assert!(validate_market_manifest(root).is_err());
        assert!(preview_unreferenced_parquet(root, 0, MIN_AGE).is_err());
        assert!(gc_unreferenced_parquet(root, 0, MIN_AGE).is_err());
        assert!(!lock.exists());
        assert_eq!(fs::read_dir(&history).unwrap().count(), 1);
        assert_eq!(fs::read(&archived).unwrap(), archived_bytes);
        assert_eq!(fs::read(&manifest_path).ok(), before);
        assert_eq!(fs::read(&orphan).unwrap(), b"orphan");
        assert!(old_file.is_file());
    };
    fs::remove_file(&manifest_path).unwrap();
    assert_closed();
    fs::write(&manifest_path, b"{").unwrap();
    assert_closed();
    let mut bad = current.clone();
    bad.schema_version += 1;
    fs::write(&manifest_path, serde_json::to_vec(&bad).unwrap()).unwrap();
    assert_closed();
    bad = current;
    let active_entry = bad.tables.trading_calendar.as_mut().unwrap();
    active_entry.path = format!("data/../{}", active_entry.path);
    fs::write(&manifest_path, serde_json::to_vec(&bad).unwrap()).unwrap();
    assert_closed();
    let mut unknown_table: serde_json::Value = serde_json::from_slice(&current_bytes).unwrap();
    unknown_table["tables"]["unknown"] = unknown_table["tables"]["trading_calendar"].clone();
    fs::write(&manifest_path, serde_json::to_vec(&unknown_table).unwrap()).unwrap();
    assert_closed();
    fs::write(&manifest_path, current_bytes).unwrap();
    fs::remove_file(&current_file).unwrap();
    assert_closed();
    let mut corrupted = current_file_bytes;
    corrupted[0] ^= 1;
    fs::write(&current_file, &corrupted).unwrap();
    assert_closed();
    assert_eq!(fs::read(&current_file).unwrap(), corrupted);
}

#[test]
fn invalid_references_do_not_displace_valid_history_or_authorize_data_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let older = publish(&store, "1990-12-20");
    let older_bytes = fs::read(store.manifest_path()).unwrap();
    let newer = publish(&store, "1990-12-21");
    let newer_bytes = fs::read(store.manifest_path()).unwrap();
    let corrupt = publish(&store, "1990-12-24");
    let corrupt_bytes = fs::read(store.manifest_path()).unwrap();
    let current = publish(&store, "1990-12-25");
    let history = root.join(HISTORY);
    let older_archive = history.join("19700101T000010.000000000Z.json");
    fs::rename(archive_path(&history, &older_bytes), &older_archive).unwrap();
    set_mtime(&older_archive, 10);
    let newer_archive = archive_path(&history, &newer_bytes);
    let corrupt_archive = archive_path(&history, &corrupt_bytes);
    let older_file = file(&store, &older);
    let newer_file = file(&store, &newer);
    let corrupt_file = file(&store, &corrupt);
    let mut corrupt_data = fs::read(&corrupt_file).unwrap();
    corrupt_data[0] ^= 1;
    fs::write(&corrupt_file, &corrupt_data).unwrap();
    for path in [&older_file, &newer_file, &corrupt_file] {
        set_mtime(path, 10);
    }
    let malformed = history.join("99991231T000000.000000000Z.json");
    fs::write(&malformed, b"{").unwrap();
    let unsafe_reference = history.join("99991230T000000.000000000Z.json");
    let mut escaping = older;
    escaping.tables.trading_calendar.as_mut().unwrap().path = "../outside.parquet".into();
    fs::write(&unsafe_reference, serde_json::to_vec(&escaping).unwrap()).unwrap();
    let invalid_path = history.join("99991229T000000.000000000Z.json");
    escaping.tables.trading_calendar.as_mut().unwrap().path = "data/invalid\0.parquet".into();
    fs::write(&invalid_path, serde_json::to_vec(&escaping).unwrap()).unwrap();

    let report = GcReport {
        deleted_parquet_files: 0,
        freed_bytes: 0,
        pruned_manifests: 3,
    };
    assert_eq!(
        preview_unreferenced_parquet(root, 2, MIN_AGE).unwrap(),
        report
    );
    assert!(malformed.is_file() && corrupt_archive.is_file() && corrupt_file.is_file());
    assert_eq!(gc_unreferenced_parquet(root, 2, MIN_AGE).unwrap(), report);
    assert_eq!(fs::read(&malformed).unwrap(), b"{");
    assert_eq!(fs::read(&corrupt_file).unwrap(), corrupt_data);
    for path in [&unsafe_reference, &invalid_path, &corrupt_archive] {
        assert!(!path.exists(), "{}", path.display());
    }
    let migrated_older_archive =
        history.join(format!("{}.json", manifest_id_of_bytes(&older_bytes)));
    assert!(!older_archive.exists());
    for path in [
        &migrated_older_archive,
        &newer_archive,
        &older_file,
        &newer_file,
    ] {
        assert!(path.is_file(), "{}", path.display());
    }
    assert_eq!(validate_market_manifest(root).unwrap(), current);
}

#[test]
fn unified_gc_preserves_archives_referenced_parquet_and_unmarked_staging() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let previous = publish(&store, "1990-12-20");
    let previous_bytes = fs::read(store.manifest_path()).unwrap();
    let previous_file = file(&store, &previous);
    let archived_stage = store.staging_dir().join("archived");
    let staged_file = archived_stage.join("calendar.parquet");
    fs::create_dir(&archived_stage).unwrap();
    fs::copy(&previous_file, &staged_file).unwrap();
    let mut staged = previous.clone();
    staged.tables.trading_calendar.as_mut().unwrap().path =
        ".staging/archived/calendar.parquet".into();
    store.begin_publish().unwrap().commit(staged).unwrap();
    let staged_bytes = fs::read(store.manifest_path()).unwrap();
    let current = publish(&store, "1990-12-21");
    let archive = archive_path(&root.join(HISTORY), &previous_bytes);
    let staged_archive = archive_path(&root.join(HISTORY), &staged_bytes);
    let orphan = store.data_dir().join("orphan.parquet");
    let patch = root.join("patch.parquet");
    let stale_stage = store.staging_dir().join("stale");
    fs::write(&orphan, b"orphan").unwrap();
    fs::write(&patch, b"patch").unwrap();
    fs::create_dir(&stale_stage).unwrap();
    for path in [
        &orphan,
        &patch,
        &previous_file,
        &stale_stage,
        &archived_stage,
    ] {
        set_mtime(path, 10);
    }

    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(100_000);
    let cfg = MarketGcConfig {
        keep_history: 5,
        min_age: MIN_AGE,
    };
    let pins = std::collections::HashSet::new();
    let plan = plan_market_gc_at(root, cfg, now, &pins).unwrap();
    let applied = execute_market_gc_at(root, cfg, now, &pins).unwrap();
    assert_eq!(plan, applied);
    assert_eq!(applied.parquet_orphans.count, 0);
    assert_eq!(applied.parquet_orphans.bytes, 0);
    assert_eq!(applied.stale_staging.count, 0);
    assert_eq!(applied.expired_manifests.count, 0);
    assert_eq!(fs::read(&archive).unwrap(), previous_bytes);
    assert_eq!(fs::read(&staged_archive).unwrap(), staged_bytes);
    assert!(previous_file.is_file());
    assert!(staged_file.is_file());
    assert_eq!(fs::read(orphan).unwrap(), b"orphan");
    assert_eq!(fs::read(patch).unwrap(), b"patch");
    assert!(stale_stage.is_dir());
    assert_eq!(validate_market_manifest(root).unwrap(), current);
    assert_eq!(
        store
            .begin_publish()
            .unwrap()
            .commit(previous.clone())
            .unwrap(),
        previous
    );
}

#[test]
fn preview_leaves_a_legacy_store_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let current = publish(&store, "1990-12-20");
    fs::remove_file(root.join(LOCK_FILE)).unwrap();
    let orphan = store.daily_bar_dir().join("orphan.parquet");
    fs::write(&orphan, b"orphan").unwrap();
    set_mtime(&orphan, 10);
    assert_eq!(validate_market_manifest(root).unwrap(), current);
    assert_eq!(
        preview_unreferenced_parquet(root, 5, MIN_AGE)
            .unwrap()
            .deleted_parquet_files,
        0
    );
    assert!(!root.join(LOCK_FILE).exists());
    assert!(!root.join(HISTORY).exists());
    assert!(orphan.is_file());
}

#[cfg(unix)]
#[test]
fn prunes_regular_history_without_following_symlinks() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);
    let outside = tempfile::tempdir().unwrap();
    let target = outside.path().join("target.parquet");
    fs::write(&target, b"outside").unwrap();
    set_mtime(&target, 10);
    let previous = publish(&store, "1990-12-20");
    let previous_bytes = fs::read(store.manifest_path()).unwrap();
    let current = publish(&store, "1990-12-21");
    set_mtime(&archive_path(&root.join(HISTORY), &previous_bytes), 10);

    let parquet_link = store.data_dir().join("linked.parquet");
    symlink(&target, &parquet_link).unwrap();
    let history_link = root.join(HISTORY).join("linked.json");
    symlink(&target, &history_link).unwrap();
    fs::remove_dir(store.daily_bar_dir()).unwrap();
    symlink(outside.path(), store.daily_bar_dir()).unwrap();
    let linked_root = outside.path().join("linked-market");
    symlink(root, &linked_root).unwrap();
    assert!(gc_unreferenced_parquet(&linked_root.join("."), 0, MIN_AGE).is_err());
    let old_file = file(&store, &previous);
    set_mtime(&old_file, 10);

    let report = gc_unreferenced_parquet(root, 0, MIN_AGE).unwrap();
    assert_eq!(report.deleted_parquet_files, 0);
    assert_eq!(report.pruned_manifests, 1);
    assert!(parquet_link.is_symlink() && history_link.is_symlink());
    assert!(store.daily_bar_dir().is_symlink() && target.is_file());
    assert!(old_file.is_file());

    let active = file(&store, &current);
    fs::copy(&active, &target).unwrap();
    fs::remove_file(&active).unwrap();
    symlink(&target, &active).unwrap();
    assert!(validate_market_manifest(root).is_err());
    assert!(gc_unreferenced_parquet(root, 0, MIN_AGE).is_err());
    assert!(active.is_symlink() && target.is_file());
}

#[test]
fn publisher_excludes_gc_in_another_process() {
    const LOCK_TEST_ROOT: &str = "QSUITE_MARKET_GC_LOCK_TEST_ROOT";
    if let Some(root) = std::env::var_os(LOCK_TEST_ROOT) {
        let root = Path::new(&root);
        assert!(matches!(
            gc_unreferenced_parquet(root, 0, MIN_AGE),
            Err(StoreError::LockBusy(_))
        ));
        assert!(matches!(
            preview_unreferenced_parquet(root, 0, MIN_AGE),
            Err(StoreError::LockBusy(_))
        ));
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let manifest = publish(&store, "1990-12-20");
    let session = store.begin_publish().unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "publisher_excludes_gc_in_another_process"])
        .env(LOCK_TEST_ROOT, dir.path())
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stdout)
    );
    drop(session);
    assert_eq!(validate_market_manifest(dir.path()).unwrap(), manifest);
    assert_eq!(
        gc_unreferenced_parquet(dir.path(), 0, MIN_AGE).unwrap(),
        GcReport::default()
    );
}

#[test]
fn gc_unreferenced_parquet_with_pins_preserves_pinned_history_and_blobs() {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);

    let m1 = publish(&store, "1990-12-20");
    let m1_bytes = fs::read(store.manifest_path()).unwrap();
    let m1_id = format!("{:x}", Sha256::digest(&m1_bytes));
    let m1_file = file(&store, &m1);

    let m2 = publish(&store, "1990-12-21");
    let m2_bytes = fs::read(store.manifest_path()).unwrap();
    let m2_file = file(&store, &m2);

    let _m3 = publish(&store, "1990-12-24");
    let history = root.join(HISTORY);
    let m1_archive = archive_path(&history, &m1_bytes);
    let m2_archive = archive_path(&history, &m2_bytes);

    let mut pins = std::collections::HashSet::new();
    pins.insert(m1_id);
    // A pin protects the manifest. Parquet files remain after their history expires.
    let report = gc_unreferenced_parquet_with_pins(root, 0, Duration::ZERO, &pins).unwrap();
    assert_eq!(report.pruned_manifests, 1);
    assert_eq!(report.deleted_parquet_files, 0);
    assert!(m1_archive.exists());
    assert!(m1_file.exists());
    assert!(!m2_archive.exists());
    assert!(m2_file.is_file());
}

#[test]
fn fixed_clock_enforces_24h_boundary_extra_pins_future_mtime_and_idempotence() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DataStore::new(root);

    let m1 = publish(&store, "1990-12-20");
    let m1_bytes = fs::read(store.manifest_path()).unwrap();
    let m1_id = manifest_id_of_bytes(&m1_bytes);
    let m1_file = file(&store, &m1);

    let m2 = publish(&store, "1990-12-21");
    let m2_bytes = fs::read(store.manifest_path()).unwrap();
    let m2_file = file(&store, &m2);

    let m3 = publish(&store, "1990-12-24");
    let m3_bytes = fs::read(store.manifest_path()).unwrap();
    let m3_file = file(&store, &m3);

    let _m4 = publish(&store, "1990-12-25");

    let history = root.join(HISTORY);
    let m1_hist = archive_path(&history, &m1_bytes);
    let m2_hist = archive_path(&history, &m2_bytes);
    let m3_hist = archive_path(&history, &m3_bytes);
    let base_secs = 2_000_000_000u64;
    let at_minus_1s = SystemTime::UNIX_EPOCH + Duration::from_secs(base_secs + 86_399);
    let at_exact_24h = SystemTime::UNIX_EPOCH + Duration::from_secs(base_secs + 86_400);

    for p in [&m1_hist, &m2_hist, &m3_hist, &m1_file, &m2_file, &m3_file] {
        set_mtime(p, base_secs);
    }
    set_mtime(&m2_hist, base_secs);
    set_mtime(&m3_hist, base_secs + 20);
    set_mtime(&m1_hist, base_secs - 10);

    let orphan = store.data_dir().join("orphan.parquet");
    let future_orphan = store.data_dir().join("future.parquet");
    let unknown_file = store.data_dir().join("notes.txt");
    let unknown_hist = history.join("README.txt");
    let staging_dir = store.staging_dir().join("abandoned");
    fs::write(&orphan, b"orphan").unwrap();
    fs::write(&future_orphan, b"future").unwrap();
    fs::write(&unknown_file, b"keep-me").unwrap();
    fs::write(&unknown_hist, b"keep-hist").unwrap();
    fs::create_dir(&staging_dir).unwrap();
    set_mtime(&orphan, base_secs);
    set_mtime(&staging_dir, base_secs);
    set_mtime(&future_orphan, base_secs + 90_000);

    let mut pins = std::collections::HashSet::new();
    pins.insert(m1_id);
    // keep_history = 1 + pinned oldest (m1): m1 and m3 both survive; m2 is expired unpinned!
    let cfg = MarketGcConfig {
        keep_history: 1,
        min_age: MIN_MARKET_GC_AGE,
    };

    // 1 second BEFORE 24h: orphan, expired manifest m2, and staging are ALL retained!
    let before = plan_market_gc_at(root, cfg, at_minus_1s, &pins).unwrap();
    assert_eq!(before.parquet_orphans.count, 0);
    assert_eq!(before.expired_manifests.count, 0);
    assert_eq!(before.stale_staging.count, 0);
    assert_eq!(fs::read(&orphan).unwrap(), b"orphan");
    assert!(
        before
            .retained_reasons
            .contains_key("expired_manifest_within_min_age")
    );
    // Force a future archive outside the retention budget to exercise the age guard.
    set_mtime(&m3_hist, base_secs + 90_000);
    let future = plan_market_gc_at(
        root,
        MarketGcConfig {
            keep_history: 0,
            ..cfg
        },
        at_minus_1s,
        &pins,
    )
    .unwrap();
    assert!(future.retained_reasons.contains_key("future_mtime"));
    assert!(!future.warnings.is_empty());
    set_mtime(&m3_hist, base_secs + 20);
    assert!(before.retained_reasons.contains_key("unknown_file"));
    assert!(unknown_hist.is_file());

    // At EXACTLY 24h: plan and execute match identically!
    let plan = plan_market_gc_at(root, cfg, at_exact_24h, &pins).unwrap();
    let executed = execute_market_gc_at(root, cfg, at_exact_24h, &pins).unwrap();
    assert_eq!(plan, executed);
    assert_eq!(executed.expired_manifests.count, 1);
    assert_eq!(executed.parquet_orphans.count, 0);
    assert_eq!(fs::read(orphan).unwrap(), b"orphan");
    assert_eq!(executed.stale_staging.count, 0);
    assert!(staging_dir.is_dir());
    assert!(m1_hist.is_file() && m1_file.is_file());
    assert!(m3_hist.is_file() && m3_file.is_file());
    assert!(!m2_hist.exists());
    assert!(m2_file.is_file());
    assert!(future_orphan.is_file() && unknown_file.is_file() && unknown_hist.is_file());

    // Consecutive GC pass is a strict no-op.
    let second = execute_market_gc_at(root, cfg, at_exact_24h, &pins).unwrap();
    assert_eq!(second.expired_manifests.count, 0);
    assert_eq!(second.parquet_orphans.count, 0);
    assert_eq!(second.stale_staging.count, 0);
}
