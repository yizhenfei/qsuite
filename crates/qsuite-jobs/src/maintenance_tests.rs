use super::*;
use crate::JobsConfig;
use chrono::TimeZone as _;
use qsuite_storage::PathSource;
use qsuite_store::{CURRENT_SCHEMA_VERSION, MANIFEST_FILE, Manifest};
use rusqlite::Connection;
use std::sync::Mutex;

fn fixture(settings: StorageSettings) -> (TempDir, StorageMaintenanceWorker) {
    let root = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(root.path().join("home"), PathSource::Cli);
    let manager = JobManager::new(JobsConfig {
        storage: settings.clone(),
        seed_defaults: false,
        ..JobsConfig::new(layout)
    })
    .unwrap();
    (root, StorageMaintenanceWorker::new(manager, settings))
}

fn at(day: u32, hour: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, day, hour, 0, 0).unwrap()
}

fn alert(worker: &StorageMaintenanceWorker, kind: &str) -> Option<crate::MaintenanceEvent> {
    worker
        .manager
        .store()
        .active_storage_alerts()
        .unwrap()
        .into_iter()
        .find(|event| event.event_type == kind)
}

fn write_valid_manifest(path: &Path) {
    let manifest = Manifest {
        schema_version: CURRENT_SCHEMA_VERSION,
        calendar_start_date: qsuite_core::CALENDAR_START_DATE.to_string(),
        latest_trade_date: "2026-12-04".into(),
        generated_at: at(4, 19).to_rfc3339(),
        tables: Default::default(),
    };
    fs::write(path, serde_json::to_vec(&manifest).unwrap()).unwrap();
}

#[test]
fn disk_alert_is_refreshed_and_resolved_only_after_both_probes_recover() {
    let (_root, worker) = fixture(StorageSettings {
        disk_warn_free_bytes: 200,
        disk_warn_free_percent: 20,
        ..StorageSettings::default()
    });
    let layout = worker.manager.layout();
    let paths = [layout.home_dir.as_path(), layout.backup_dir.as_path()];
    let usage = |free_bytes, free_percent| {
        Some(DiskUsage {
            total_bytes: 1000,
            free_bytes,
            free_percent,
        })
    };

    worker.update_disk_alert(paths, [usage(300, 12), usage(300, 30)]);
    let first = alert(&worker, DISK_LOW_SPACE.kind).unwrap();
    assert!(
        first
            .summary
            .contains(&format!("{} has 300 bytes free (12%)", paths[0].display()))
    );

    worker.update_disk_alert(paths, [usage(180, 30), usage(160, 16)]);
    let refreshed = alert(&worker, DISK_LOW_SPACE.kind).unwrap();
    assert_eq!(refreshed.id, first.id);
    assert_eq!(refreshed.created_at, first.created_at);
    assert!(refreshed.updated_at >= first.updated_at);
    assert!(refreshed.summary.contains("180 bytes free"));
    assert!(refreshed.summary.contains("160 bytes free"));
    assert_eq!(worker.manager.store().pending_count().unwrap(), 1);

    worker.update_disk_alert(paths, [usage(300, 30), None]);
    assert_eq!(alert(&worker, DISK_LOW_SPACE.kind).unwrap().id, first.id);
    worker.update_disk_alert(paths, [usage(300, 30), usage(300, 30)]);
    assert!(alert(&worker, DISK_LOW_SPACE.kind).is_none());
    let events = worker
        .manager
        .store()
        .list_events(Some("resolved"), 10, 0)
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].id, first.id);
    assert!(events[0].resolved_at.is_some());
}

#[test]
fn worker_reports_and_resolves_alerts_through_an_injected_sink() {
    #[derive(Default)]
    struct RecordingSink {
        reports: Mutex<Vec<(&'static str, Vec<String>)>>,
        resolved: Mutex<Vec<&'static str>>,
    }

    impl StorageAlertSink for RecordingSink {
        fn report(&self, alert: &StorageAlert, details: &[String]) -> Result<()> {
            self.reports
                .lock()
                .unwrap()
                .push((alert.kind, details.to_vec()));
            Ok(())
        }

        fn resolve(&self, alert: &StorageAlert) -> Result<()> {
            self.resolved.lock().unwrap().push(alert.kind);
            Ok(())
        }
    }

    let (_root, worker) = fixture(StorageSettings {
        disk_warn_free_bytes: 200,
        disk_warn_free_percent: 0,
        ..StorageSettings::default()
    });
    let sink = Arc::new(RecordingSink::default());
    let worker = worker.with_alert_sink(sink.clone());
    let layout = worker.manager.layout();
    let paths = [layout.home_dir.as_path(), layout.backup_dir.as_path()];
    let usage = |free_bytes| {
        Some(DiskUsage {
            total_bytes: 1000,
            free_bytes,
            free_percent: 30,
        })
    };

    worker.update_disk_alert(paths, [usage(100), usage(300)]);
    worker.update_disk_alert(paths, [usage(300), usage(300)]);

    let reports = sink.reports.lock().unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].0, "disk_low_space");
    assert!(reports[0].1[0].contains("100 bytes free"));
    assert_eq!(*sink.resolved.lock().unwrap(), ["disk_low_space"]);
    assert_eq!(worker.manager.store().pending_count().unwrap(), 0);
}

#[test]
fn online_backup_includes_committed_wal_and_rotates_daily_and_weekly_copies() {
    let (_root, worker) = fixture(StorageSettings {
        backup_keep_daily: 2,
        backup_keep_weekly: 1,
        ..StorageSettings::default()
    });
    let layout = worker.manager.layout();
    let writer = Connection::open(layout.db_path()).unwrap();
    writer
        .execute_batch("PRAGMA wal_autocheckpoint = 0; CREATE TABLE probe (value INTEGER);")
        .unwrap();
    let mut reader = Connection::open(layout.db_path()).unwrap();
    let read_transaction = reader.transaction().unwrap();
    let count = |conn: &Connection| {
        conn.query_row("SELECT count(*) FROM probe", [], |row| row.get::<_, u64>(0))
            .unwrap()
    };
    assert_eq!(count(&read_transaction), 0);
    writer.execute("INSERT INTO probe VALUES (1)", []).unwrap();
    let mut uncommitted = Connection::open(layout.db_path()).unwrap();
    let write_transaction = uncommitted.transaction().unwrap();
    write_transaction
        .execute("INSERT INTO probe VALUES (2)", [])
        .unwrap();

    let backup = |day| backup_now(layout, &worker.settings, at(day, 19), None).unwrap();
    let first = backup(6);
    assert_eq!(
        first,
        [
            layout.backup_daily_dir().join("qsuite-2026-12-06.db"),
            layout.backup_weekly_dir().join("qsuite-2026-W49.db"),
        ]
    );
    for path in &first {
        let snapshot = sqlite::open_read_only(path, &SqliteConfig::default()).unwrap();
        assert_eq!(count(&snapshot), 1);
        assert_eq!(sqlite::quick_check(&snapshot).unwrap(), ["ok"]);
    }
    assert_eq!(count(&read_transaction), 0);
    write_transaction.rollback().unwrap();
    read_transaction.commit().unwrap();

    let unrelated = layout.backup_daily_dir().join("keep-me.db");
    fs::write(&unrelated, "not a managed snapshot").unwrap();
    let second = backup(7);
    let third = backup(8);
    assert_eq!(
        second,
        [layout.backup_daily_dir().join("qsuite-2026-12-07.db")]
    );
    assert!(!first[0].exists());
    assert!(first[1].exists());
    assert!(second[0].exists());
    assert!(third[0].exists());

    let fourth = backup(13);
    assert_eq!(
        fourth,
        [
            layout.backup_daily_dir().join("qsuite-2026-12-13.db"),
            layout.backup_weekly_dir().join("qsuite-2026-W50.db"),
        ]
    );
    assert!(!first[1].exists());
    assert!(!second[0].exists());
    assert!(third[0].exists());
    assert!(fourth.iter().all(|path| path.is_file()));
    assert!(unrelated.is_file());
    assert_eq!(
        maintenance_timestamps(layout).last_backup_at,
        Some(at(13, 19))
    );
}

#[test]
fn sunday_backup_replaces_both_copies_and_rotates_by_iso_week_across_years() {
    let (_root, worker) = fixture(StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        ..StorageSettings::default()
    });
    let layout = worker.manager.layout();
    let writer = Connection::open(layout.db_path()).unwrap();
    writer
        .execute_batch("CREATE TABLE probe (value INTEGER); INSERT INTO probe VALUES (1);")
        .unwrap();
    let backup = |day, hour| {
        let now = Utc.with_ymd_and_hms(2027, 1, day, hour, 0, 0).unwrap();
        backup_now(layout, &worker.settings, now, None).unwrap()
    };
    let first = backup(3, 19);
    assert_eq!(
        first,
        [
            layout.backup_daily_dir().join("qsuite-2027-01-03.db"),
            layout.backup_weekly_dir().join("qsuite-2026-W53.db"),
        ]
    );
    writer.execute("UPDATE probe SET value = 2", []).unwrap();
    assert_eq!(backup(3, 20), first);
    for path in &first {
        let conn = sqlite::open_read_only(path, &SqliteConfig::default()).unwrap();
        let value = conn
            .query_row("SELECT value FROM probe", [], |row| row.get::<_, i64>(0))
            .unwrap();
        assert_eq!(value, 2);
    }

    let wrong_tier = layout.backup_weekly_dir().join("qsuite-2027-01-10.db");
    fs::write(&wrong_tier, "unmanaged file").unwrap();
    let next = backup(10, 19);
    assert_eq!(
        next,
        [
            layout.backup_daily_dir().join("qsuite-2027-01-10.db"),
            layout.backup_weekly_dir().join("qsuite-2027-W01.db"),
        ]
    );
    assert_eq!(backup(3, 21), first);
    assert!(first.iter().all(|path| !path.exists()));
    assert!(next.iter().all(|path| path.is_file()));
    assert!(wrong_tier.is_file());
}

#[test]
fn same_date_backups_survive_failures_before_publication() {
    let (root, worker) = fixture(StorageSettings {
        backup_keep_daily: 2,
        backup_keep_weekly: 2,
        ..StorageSettings::default()
    });
    let layout = worker.manager.layout();
    let previous = backup_now(layout, &worker.settings, at(6, 19), None).unwrap();
    let current = backup_now(layout, &worker.settings, at(13, 19), None).unwrap();
    let original = current
        .iter()
        .map(|path| fs::read(path).unwrap())
        .collect::<Vec<_>>();
    let writer = Connection::open(layout.db_path()).unwrap();
    writer
        .execute("CREATE TABLE probe (value INTEGER)", [])
        .unwrap();
    let settings = StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        ..worker.settings.clone()
    };

    let weekly_sidecar = layout.backup_weekly_dir().join("qsuite-2026-W50.db-shm");
    fs::write(&weekly_sidecar, b"existing sidecar").unwrap();
    assert!(backup_now(layout, &settings, at(13, 20), None).is_err());
    assert_eq!(fs::read(&weekly_sidecar).unwrap(), b"existing sidecar");
    fs::remove_file(weekly_sidecar).unwrap();

    let mut missing_source = layout.clone();
    missing_source.home_dir = root.path().join("missing");
    assert!(backup_now(&missing_source, &settings, at(13, 20), None).is_err());
    for (path, bytes) in current.iter().zip(original) {
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
    assert!(previous.iter().all(|path| path.is_file()));
    assert_eq!(
        maintenance_timestamps(layout).last_backup_at,
        Some(at(13, 19))
    );
}

#[test]
fn backup_failure_preserves_both_tiers_and_worker_recovers_on_success() {
    let (_root, worker) = fixture(StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        ..StorageSettings::default()
    });
    let layout = worker.manager.layout();
    let first = backup_now(layout, &worker.settings, at(6, 19), None).unwrap();
    let sunday = at(13, 19);
    let weekly_sidecar = layout.backup_weekly_dir().join("qsuite-2026-W50.db-wal");
    fs::write(&weekly_sidecar, "existing sidecar").unwrap();

    worker.run_at(at(13, 18));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    worker.run_at(sunday);
    let failed = alert(&worker, BACKUP_FAILED.kind).unwrap();
    assert!(failed.summary.contains("already exists"));
    assert_eq!(
        maintenance_timestamps(layout).last_backup_at,
        Some(at(6, 19))
    );
    assert_eq!(
        maintenance_timestamps(layout).last_quick_check_at,
        Some(sunday)
    );
    assert!(first.iter().all(|path| path.is_file()));
    assert!(
        !layout
            .backup_daily_dir()
            .join("qsuite-2026-12-13.db")
            .exists()
    );

    fs::remove_file(&weekly_sidecar).unwrap();
    worker.run_at(at(13, 20));
    assert_eq!(alert(&worker, BACKUP_FAILED.kind).unwrap().id, failed.id);
    worker.run_at(at(14, 19));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(!first[0].exists());
    assert!(first[1].is_file());
    assert_eq!(
        maintenance_timestamps(layout).last_backup_at,
        Some(at(14, 19))
    );
    assert_eq!(
        maintenance_timestamps(layout).last_quick_check_at,
        Some(sunday)
    );
}

#[test]
fn explicit_backup_leaves_existing_paths_and_sqlite_sidecars_untouched() {
    let (root, worker) = fixture(StorageSettings::default());
    let layout = worker.manager.layout();
    let backup = |path: &Path| backup_now(layout, &worker.settings, at(6, 19), Some(path));
    let target = root.path().join("manual.db");
    let orphan = root.path().join("manual.db-journal");
    fs::write(&orphan, "journal").unwrap();
    assert!(backup(&target).is_err());
    assert!(!target.exists());
    assert_eq!(fs::read_to_string(&orphan).unwrap(), "journal");
    assert!(backup(&layout.db_path()).is_err());
    let source_sidecar = layout.db_dir().join("qsuite.db-journal");
    assert!(backup(&source_sidecar).is_err());
    assert!(!source_sidecar.exists());
    assert!(maintenance_timestamps(layout).last_backup_at.is_none());

    fs::remove_file(orphan).unwrap();
    assert_eq!(backup(&target).unwrap(), std::slice::from_ref(&target));
    fs::write(&target, "existing destination").unwrap();
    assert!(backup(&target).is_err());
    assert_eq!(fs::read_to_string(target).unwrap(), "existing destination");
    assert_eq!(
        maintenance_timestamps(layout).last_backup_at,
        Some(at(6, 19))
    );
}

#[test]
fn worker_truncates_wal_and_resolves_its_alert_after_readers_release() {
    let (_root, worker) = fixture(StorageSettings {
        backup_enabled: false,
        sqlite_busy_timeout_ms: 1,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        ..StorageSettings::default()
    });
    let layout = worker.manager.layout();
    let writer = Connection::open(layout.db_path()).unwrap();
    writer
        .execute_batch("CREATE TABLE probe (value INTEGER);")
        .unwrap();
    sqlite::wal_checkpoint_truncate(&writer).unwrap();
    let mut reader = Connection::open(layout.db_path()).unwrap();
    let reader_transaction = reader.transaction().unwrap();
    reader_transaction
        .query_row("SELECT count(*) FROM probe", [], |_| Ok(()))
        .unwrap();
    writer.execute("INSERT INTO probe VALUES (1)", []).unwrap();

    write_valid_manifest(&layout.market_dir().join(MANIFEST_FILE));

    for day in [4, 5] {
        worker.run_at(at(day, 19));
        assert!(alert(&worker, STORAGE_ALERT.kind).is_none());
    }
    worker.run_at(at(6, 19));
    let failure = alert(&worker, STORAGE_ALERT.kind).unwrap();
    assert!(failure.summary.contains("WAL truncation failed for 3 days"));
    reader_transaction.commit().unwrap();

    let today = at(7, 19).date_naive();
    let mut state = read_state(&layout.db_dir().join(WORKER_STATE_FILE)).unwrap();
    assert!(worker.checkpoint_and_optimize(today, &mut state).is_none());
    assert_eq!(
        fs::metadata(layout.db_dir().join("qsuite.db-wal"))
            .unwrap()
            .len(),
        0
    );
    worker.run_at(at(7, 19));
    assert!(alert(&worker, STORAGE_ALERT.kind).is_none());
}

#[test]
fn market_gc_waits_for_a_valid_manifest_and_resolves_the_alert_after_recovery() {
    let (_root, worker) = fixture(StorageSettings {
        backup_enabled: false,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        ..StorageSettings::default()
    });
    let market = worker.manager.layout().market_dir();
    let manifest = market.join(MANIFEST_FILE);
    fs::write(&manifest, b"invalid json").unwrap();
    let orphan = market.join("orphan.parquet");
    File::create(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();

    worker.run_at(at(4, 19));
    assert!(
        alert(&worker, STORAGE_ALERT.kind)
            .unwrap()
            .summary
            .contains("manifest json error")
    );
    assert!(orphan.is_file());

    write_valid_manifest(&manifest);
    worker.run_at(at(5, 19));
    assert!(alert(&worker, STORAGE_ALERT.kind).is_none());
    assert!(!orphan.exists());
}

#[test]
fn worker_leaves_read_only_market_untouched() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("qsuited.toml");
    fs::write(
        &config,
        "[paths]\nhome_dir = 'home'\nmarket_dir = 'shared'\nmarket_read_only = true\n[storage]\nbackup_enabled = false",
    )
    .unwrap();
    let (layout, storage) = qsuite_storage::config::resolve_with_settings(Some(config)).unwrap();
    fs::create_dir(&layout.market_dir).unwrap();
    let manifest = layout.market_dir.join(MANIFEST_FILE);
    let orphan = layout.market_dir.join("orphan.parquet");
    File::create(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    fs::write(&manifest, b"invalid json").unwrap();
    let manager = JobManager::new(JobsConfig {
        storage: storage.clone(),
        seed_defaults: false,
        ..JobsConfig::new(layout)
    })
    .unwrap();
    let worker = StorageMaintenanceWorker::new(manager, storage);

    worker.run_at(at(4, 19));
    assert!(alert(&worker, STORAGE_ALERT.kind).is_none());
    assert_eq!(fs::read(&manifest).unwrap(), b"invalid json");
    assert!(orphan.is_file());

    write_valid_manifest(&manifest);
    worker.run_at(at(5, 19));
    assert!(alert(&worker, STORAGE_ALERT.kind).is_none());
    assert!(orphan.is_file());
    assert_eq!(fs::read_dir(manifest.parent().unwrap()).unwrap().count(), 2);
}
