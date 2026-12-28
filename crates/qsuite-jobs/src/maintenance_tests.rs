#[path = "maintenance/revision_tests.rs"]
mod revision_tests;

#[path = "maintenance/backup_tests.rs"]
mod backup_tests;

#[path = "maintenance/backup_shutdown_tests.rs"]
mod backup_shutdown_tests;

use super::*;
use crate::JobsConfig;
use chrono::TimeZone as _;
use qsuite_storage::PathSource;
use qsuite_store::{CURRENT_SCHEMA_VERSION, MANIFEST_FILE, Manifest};
use rusqlite::Connection;
use std::sync::Mutex;

// Exercise real admission without requiring 10 GiB free in a temporary test directory.
fn small_backup_settings() -> StorageSettings {
    StorageSettings {
        disk_warn_free_bytes: 1024 * 1024,
        disk_warn_free_percent: 1,
        ..StorageSettings::default()
    }
}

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
fn disabled_checks_close_stale_alerts_before_the_daily_window() {
    let (_root, worker) = fixture(StorageSettings {
        backup_enabled: false,
        quick_check_interval_days: 0,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        ..StorageSettings::default()
    });
    let store = worker.manager.store();
    for alert in [
        BACKUP_FAILED,
        DB_INTEGRITY_ERROR,
        DISK_LOW_SPACE,
        STORAGE_ALERT,
    ] {
        store.report(&alert, &["Failure".into()]).unwrap();
    }
    worker.run_at(at(7, 1));
    worker.run_at(at(7, 2));
    assert_eq!(store.pending_count().unwrap(), 1);
    assert!(alert(&worker, STORAGE_ALERT.kind).is_some());
    let history = store.list_events(Some("resolved"), 10, 0).unwrap();
    assert_eq!(history.len(), 3);
    for event in history {
        assert!(event.resolution_note.unwrap().contains("disabled"));
        assert!(event.resolved_at.is_some());
    }
}

#[test]
fn weekly_only_backups_and_checks_not_yet_due_keep_their_alerts() {
    let (_root, mut worker) = fixture(StorageSettings {
        backup_keep_daily: 0,
        backup_keep_weekly: 1,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        ..StorageSettings::default()
    });
    for item in [BACKUP_FAILED, DB_INTEGRITY_ERROR] {
        worker
            .manager
            .store()
            .report(&item, &["Failure".into()])
            .unwrap();
    }
    worker.run_at(at(7, 19));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_some());
    assert!(alert(&worker, DB_INTEGRITY_ERROR.kind).is_some());

    worker.settings.backup_keep_weekly = 0;
    worker.run_at(at(7, 20));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(alert(&worker, DB_INTEGRITY_ERROR.kind).is_some());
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
        ..small_backup_settings()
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
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(13, 19))
    );
}

#[test]
fn sunday_backup_replaces_both_copies_and_rotates_by_iso_week_across_years() {
    let (_root, worker) = fixture(StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        ..small_backup_settings()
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
        ..small_backup_settings()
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
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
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
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(6, 19))
    );
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_quick_check_at,
        Some(sunday)
    );
    assert!(first.iter().all(|path| path.is_file()));
    assert!(
        !layout
            .backup_daily_dir()
            .join("qsuite-2026-12-13.db")
            .exists()
    );

    worker.run_at(at(13, 20));
    assert_eq!(alert(&worker, BACKUP_FAILED.kind).unwrap().id, failed.id);
    assert!(first.iter().all(|path| path.is_file()));
    fs::remove_file(&weekly_sidecar).unwrap();
    worker.run_at(at(13, 21));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(first.iter().all(|path| !path.exists()));
    let weekly = layout.backup_weekly_dir().join("qsuite-2026-W50.db");
    assert_eq!(
        fs::read(&weekly).unwrap(),
        fs::read(layout.backup_daily_dir().join("qsuite-2026-12-13.db")).unwrap()
    );
    worker.run_at(at(14, 19));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(!first[0].exists());
    assert!(weekly.is_file());
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(14, 19))
    );
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_quick_check_at,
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
    assert!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at
            .is_none()
    );

    fs::remove_file(orphan).unwrap();
    assert_eq!(backup(&target).unwrap(), std::slice::from_ref(&target));
    fs::write(&target, "existing destination").unwrap();
    assert!(backup(&target).is_err());
    assert_eq!(fs::read_to_string(target).unwrap(), "existing destination");
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        None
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
    let mut state = worker.manager.store().get_maintenance_state().unwrap();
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
    assert!(orphan.is_file());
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

#[test]
fn in_place_upgrade_and_incremental_backup_preserve_every_referenced_model() {
    use qsuite_storage::blobs::{blob_path, read_blob};
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let layout = StorageLayout::new(home.clone(), PathSource::Cli);
    let settings = StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        ..small_backup_settings()
    };
    layout.ensure_dirs().unwrap();
    let mut db = Connection::open(layout.db_path()).unwrap();
    sqlite::migrate(
        &mut db,
        "factor",
        &qsuite_factor_service::FACTOR_MIGRATIONS[..13],
    )
    .unwrap();
    sqlite::migrate(
        &mut db,
        "backtest",
        &qsuite_backtest_store::BACKTEST_MIGRATIONS[..3],
    )
    .unwrap();
    sqlite::migrate(&mut db, "jobs", &crate::JOBS_MIGRATIONS[..14]).unwrap();
    db.execute_batch("INSERT INTO factors(id,kind,expr_toml,expr_hash,source,created_at,updated_at)
        VALUES(7,'lgbm','','combo','manual','d','d');
        INSERT INTO jobs(id,title,pricing_model,currency,max_cost_per_factor,window_secs,created_at,updated_at,config_toml_path)
        VALUES(1,'mine','model','USD','1',10,'d','d','missing/config.toml');").unwrap();
    let model = "tree\nversion=v4\n";
    let raw = serde_json::json!([{"fold_index":0,"pred_start":"2025-01-02","pred_end":"2025-01-03","best_iteration":3,
        "model_path":"combo/fold_0.txt","sha256":format!("{:x}",Sha256::digest(model.as_bytes()))}]);
    db.execute("INSERT INTO factor_lgbm_specs(factor_id,train_universe,train_benchmark,train_min_list_days,
        train_start_date,train_end_date,combine_config_json,input_factors_json,model_artifacts_json,
        folds_json,feature_importance_json,oos_predicted_cells) VALUES(7,'all-stock','index',30,'s','e','{}','[]',?1,'[]','[]',1)",[raw.to_string()]).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut db).unwrap();
    drop(db);
    for (name, text) in [
        ("jobs/1/run.log", "mining"),
        ("jobs/1/run.log.1.gz", "segment"),
        ("artifacts/backtests/tasks/2/run.log", "backtest"),
        ("artifacts/models/combo/fold_0.txt", model),
        (
            "db/.storage-maintenance.json",
            r#"{"last_quick_check_at":"2026-12-01T19:00:00Z"}"#,
        ),
        ("db/.last-backup-at.json", r#""2026-12-02T19:00:00Z""#),
        (".local-qworker.toml", "stale"),
    ] {
        let path = home.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
    assert!(matches!(
        Store::open(&layout, &settings, false),
        Err(JobsError::Invalid(_))
    ));
    assert!(home.join("artifacts/models/combo/fold_0.txt").exists());
    fs::write(home.join("jobs/1/config.toml"), "[llm]").unwrap();
    let store = Store::open(&layout, &settings, false).unwrap();
    assert_eq!(store.get_job(1).unwrap().config_toml, "[llm]");
    assert_eq!(
        fs::read_to_string(layout.task_log_path(1)).unwrap(),
        "mining"
    );
    assert_eq!(
        fs::read_to_string(layout.task_log_dir(1).join("run.log.1.gz")).unwrap(),
        "segment"
    );
    assert_eq!(
        fs::read_to_string(layout.task_log_path(2)).unwrap(),
        "backtest"
    );
    let times = store.maintenance_timestamps().unwrap();
    assert_eq!(times.last_quick_check_at, Some(at(1, 19)));
    assert_eq!(times.last_backup_at, Some(at(2, 19)));
    for retired in [
        "jobs",
        "artifacts",
        "db/.storage-maintenance.json",
        "db/.last-backup-at.json",
        ".local-qworker.toml",
    ] {
        assert!(!home.join(retired).exists());
    }
    let sha = qsuite_factor_service::active_model_blob_hashes_in(&store.pool().read())
        .unwrap()
        .pop_first()
        .unwrap();
    let bytes = read_blob(&layout.blobs_dir(), &sha).unwrap();
    let folds = qsuite_factor_types::combine::decode_fold_models_blob(&bytes).unwrap();
    assert_eq!(folds[0].model_str, model);
    fs::remove_dir_all(&layout.backup_dir).unwrap();
    let dest = root.path().join("manual.db");
    backup_now(&layout, &settings, at(5, 19), Some(&dest)).unwrap();
    assert!(dest.is_file());
    assert!(!layout.backup_dir.exists());
    assert_eq!(
        store.maintenance_timestamps().unwrap().last_backup_at,
        Some(at(2, 19))
    );
    let backups = backup_now(&layout, &settings, at(6, 19), None).unwrap();
    assert_eq!(read_blob(&layout.backup_blobs_dir(), &sha).unwrap(), bytes);
    fs::remove_file(blob_path(&layout.blobs_dir(), &sha).unwrap()).unwrap();
    assert!(backup_now_with_store(&store, &layout, &settings, at(7, 19), None).is_err());
    assert!(backups.iter().all(|path| path.is_file()));
    assert_eq!(
        store.maintenance_timestamps().unwrap().last_backup_at,
        Some(at(6, 19))
    );
    store
        .pool()
        .write_tx(|tx| {
            tx.execute("DELETE FROM factor_combine_specs", [])?;
            Ok::<_, JobsError>(())
        })
        .unwrap();
    backup_now_with_store(&store, &layout, &settings, at(7, 19), None).unwrap();
    assert_eq!(read_blob(&layout.backup_blobs_dir(), &sha).unwrap(), bytes);
    backup_now_with_store(&store, &layout, &settings, at(13, 19), None).unwrap();
    assert!(
        !blob_path(&layout.backup_blobs_dir(), &sha)
            .unwrap()
            .exists()
    );
    store.set_last_backup_at(at(11, 19)).unwrap();
    assert_eq!(
        store.maintenance_timestamps().unwrap().last_backup_at,
        Some(at(13, 19))
    );
}

#[test]
fn online_backup_takes_a_committed_snapshot_while_writer_is_busy() {
    let (root, worker) = fixture(StorageSettings::default());
    let dest = root.path().join("online.db");
    let store = worker.manager.store();
    let layout = worker.manager.layout();
    let pool = store.pool();
    pool.write_tx(|tx| tx.execute_batch("CREATE TABLE probe(n); INSERT INTO probe VALUES(1)"))
        .unwrap();
    let (done, ready) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let completed = pool
            .write_tx(|tx| {
                tx.execute("INSERT INTO probe VALUES(2)", [])?;
                scope.spawn(|| {
                    let result = backup_now_with_store(
                        store,
                        layout,
                        &worker.settings,
                        at(6, 19),
                        Some(&dest),
                    );
                    done.send(result).unwrap();
                });
                Ok::<_, JobsError>(ready.recv_timeout(std::time::Duration::from_secs(5)))
            })
            .unwrap();
        completed
            .expect("backup waited for the pool writer")
            .unwrap();
    });
    let count = |db: &Connection| {
        db.query_row("SELECT count(*) FROM probe", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(count(&Connection::open(dest).unwrap()), 1);
    assert_eq!(count(&pool.read()), 2);
}

#[test]
fn fingerprint_gc_and_backup_pruning_follow_independent_references() {
    use qsuite_storage::blobs::{blob_path, put_blob, read_blob};
    let (_root, worker) = fixture(StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        ..small_backup_settings()
    });
    let layout = worker.manager.layout();
    let root = layout.blobs_dir();
    let backup = layout.backup_blobs_dir();
    let sha = put_blob(&root, b"fingerprint").unwrap();
    let path = blob_path(&root, &sha).unwrap();
    File::open(&path)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let pool = worker.manager.db_pool();
    pool.write_tx(|tx| {
        tx.execute_batch("INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
            VALUES(7,'expr','formula','h','h','h','manual','d','d')")?;
        tx.execute("INSERT INTO factor_fingerprints(factor_id,fp_config_hash,data_latest_date,start_date,end_date,
            universe,neutralize,sample_days,security_count,coverage_ratio,created_at,blob_sha256)
            VALUES(7,'fp','d','s','e','u','sector',1,1,1,'created',?1)", [&sha])?;
        Ok::<_, JobsError>(())
    }).unwrap();
    worker.collect_model_blobs().unwrap();
    assert_eq!(read_blob(&root, &sha).unwrap(), b"fingerprint");
    let save = |day| {
        backup_now_with_store(
            worker.manager.store(),
            layout,
            &worker.settings,
            at(day, 19),
            None,
        )
        .unwrap()
    };
    save(6);
    assert_eq!(read_blob(&backup, &sha).unwrap(), b"fingerprint");
    pool.write_tx(|tx| {
        tx.execute("DELETE FROM factor_fingerprints", [])?;
        Ok::<_, JobsError>(())
    })
    .unwrap();
    worker.collect_model_blobs().unwrap();
    assert!(!path.exists());
    save(7);
    assert_eq!(read_blob(&backup, &sha).unwrap(), b"fingerprint");
    save(13);
    assert!(!blob_path(&backup, &sha).unwrap().exists());
}

#[test]
fn backup_blob_pruning_ignores_pre_cas_historical_backups() {
    use qsuite_storage::blobs::{blob_path, put_blob, read_blob};
    let (_root, worker) = fixture(StorageSettings {
        backup_keep_daily: 2,
        backup_keep_weekly: 2,
        ..small_backup_settings()
    });
    let layout = worker.manager.layout();
    let root = layout.blobs_dir();
    let backup = layout.backup_blobs_dir();
    let active_sha = put_blob(&root, b"active-fingerprint").unwrap();
    let orphan_sha = put_blob(&backup, b"orphan-cas-blob").unwrap();
    let pool = worker.manager.db_pool();
    pool.write_tx(|tx| {
        tx.execute_batch(
            "INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
             VALUES(9,'expr','formula','h','h','h','manual','d','d')",
        )?;
        tx.execute(
            "INSERT INTO factor_fingerprints(factor_id,fp_config_hash,data_latest_date,start_date,end_date,
             universe,neutralize,sample_days,security_count,coverage_ratio,created_at,blob_sha256)
             VALUES(9,'fp','d','s','e','u','sector',1,1,1,'created',?1)",
            [&active_sha],
        )?;
        Ok::<_, JobsError>(())
    })
    .unwrap();
    // Place a retained pre-CAS weekly backup DB whose factor_lgbm_specs lacks model_blob_sha256.
    fs::create_dir_all(layout.backup_weekly_dir()).unwrap();
    let legacy_weekly = layout.backup_weekly_dir().join("qsuite-2026-W01.db");
    let legacy_conn = Connection::open(&legacy_weekly).unwrap();
    legacy_conn
        .execute_batch(
            "CREATE TABLE factor_lgbm_specs (
                factor_id INTEGER PRIMARY KEY,
                combine_run_id INTEGER,
                feature_specs_json TEXT NOT NULL,
                model_artifacts_json TEXT NOT NULL,
                combine_config_json TEXT NOT NULL
             );
             CREATE TABLE factor_gru_specs (
                factor_id INTEGER PRIMARY KEY,
                config_json TEXT NOT NULL
             );",
        )
        .unwrap();
    drop(legacy_conn);

    backup_now_with_store(
        worker.manager.store(),
        layout,
        &worker.settings,
        at(6, 19),
        None,
    )
    .unwrap();
    assert!(legacy_weekly.is_file());
    assert_eq!(
        read_blob(&backup, &active_sha).unwrap(),
        b"active-fingerprint"
    );
    assert!(!blob_path(&backup, &orphan_sha).unwrap().exists());
}

#[test]
fn archive_chunks_follow_live_and_retained_backup_references() {
    let (_root, worker) = fixture(StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        ..small_backup_settings()
    });
    let layout = worker.manager.layout();
    let blob = qsuite_storage::blobs::put_blob(&layout.blobs_dir(), b"archive").unwrap();
    let copy = qsuite_storage::blobs::blob_path(&layout.backup_blobs_dir(), &blob).unwrap();
    let db = Connection::open(layout.db_path()).unwrap();
    db.execute_batch("PRAGMA foreign_keys=ON;
        INSERT INTO backtest_runs(id,strategy_name,strategy_version,strategy_description,plugin_sha256,
        start_date,end_date,data_latest_date,initial_cash,final_equity,config_json,params_json,metrics_json,created_at)
        VALUES(1,'test','1','','test','2026-01-01','2026-01-02','2026-01-02','1','1','{}','{}','{}','test');
        INSERT INTO backtest_archives(run_id,position_parts,log_parts) VALUES(1,1,1);").unwrap();
    db.execute(
        "INSERT INTO backtest_archive_chunks VALUES(1,0,?1),(1,1,?1)",
        [&blob],
    )
    .unwrap();
    assert!(active_blob_hashes_in(&db).unwrap().contains(&blob));
    backup_now(layout, &worker.settings, at(6, 19), None).unwrap();
    assert_eq!(fs::read(&copy).unwrap(), b"archive");
    db.execute("DELETE FROM backtest_runs WHERE id=1", [])
        .unwrap();
    assert!(!active_blob_hashes_in(&db).unwrap().contains(&blob));
    backup_now(layout, &worker.settings, at(7, 19), None).unwrap();
    assert!(
        copy.exists(),
        "weekly snapshot still references the archive"
    );
    backup_now(layout, &worker.settings, at(13, 19), None).unwrap();
    assert!(!copy.exists());
}

#[cfg(unix)]
#[test]
fn managed_backups_are_0644_inside_0700_dirs_and_manual_backups_stay_0600() {
    use std::os::unix::fs::PermissionsExt;

    let (root, worker) = fixture(StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        ..small_backup_settings()
    });
    let layout = worker.manager.layout();
    let managed = backup_now(layout, &worker.settings, at(6, 19), None).unwrap();
    assert_eq!(managed.len(), 2);
    for dir in [layout.backup_daily_dir(), layout.backup_weekly_dir()] {
        assert_eq!(
            fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    for path in &managed {
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o644
        );
    }
    let manual = root.path().join("manual-backup.db");
    let created = backup_now(layout, &worker.settings, at(6, 19), Some(&manual)).unwrap();
    assert_eq!(created, std::slice::from_ref(&manual));
    assert_eq!(
        fs::metadata(&manual).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[test]
fn market_gc_preserves_persistently_pinned_manifest_until_terminal() {
    use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
    use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};
    use qsuite_store::DataStore;

    let (_root, worker) = fixture(StorageSettings {
        backup_enabled: false,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        market_snapshots_keep: 0,
        ..StorageSettings::default()
    });
    let market = worker.manager.layout().market_dir();
    let store = DataStore::new(&market);
    store
        .publish_trading_calendar(
            &TradingCalendar::new(vec![CALENDAR_START_DATE, "1990-12-20".parse().unwrap()])
                .unwrap(),
        )
        .unwrap();
    let v1_manifest = store.read_manifest().unwrap();
    let v1_id = store.current_manifest_id().unwrap().unwrap();
    let v1_parquet = market.join(v1_manifest.tables.trading_calendar.unwrap().path);

    // Publish v2 so v1 moves to manifest.history/<v1_id>.json.
    store
        .publish_trading_calendar(
            &TradingCalendar::new(vec![
                CALENDAR_START_DATE,
                "1990-12-20".parse().unwrap(),
                "1990-12-21".parse().unwrap(),
            ])
            .unwrap(),
        )
        .unwrap();
    let v1_hist = market.join(format!("manifest.history/{v1_id}.json"));
    let v1_original_bytes = fs::read(&v1_hist).unwrap();
    assert!(v1_hist.is_file());
    File::open(&v1_parquet)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let orphan = market.join("data/orphan.parquet");
    File::create(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();

    // Create a paused task pinned to v1.
    let task_id = worker
        .manager
        .db_pool()
        .write_tx(|tx| {
            let id = TaskStore::create_task_in(
                tx,
                TaskKind::Backtest,
                "pinned",
                None,
                TaskPriority::Normal,
                None,
                "2026-12-01T00:00:00Z",
            )?;
            let claimed = TaskStore::claim_next_task_in(tx, 4, "2026-12-01T00:00:01Z")?.unwrap();
            TaskStore::bind_task_snapshot_in(
                tx,
                id,
                claimed.run_epoch,
                &v1_id,
                r#"{"segment":1}"#,
                "2026-12-01T00:00:02Z",
            )?;
            let t = TaskStore::transition_task_state_in(
                tx,
                id,
                claimed.state_version,
                TaskStatus::Pausing,
                "2026-12-01T00:00:03Z",
            )?;
            TaskStore::transition_task_state_in(
                tx,
                id,
                t.state_version,
                TaskStatus::Paused,
                "2026-12-01T00:00:04Z",
            )?;
            Ok::<_, crate::JobsError>(id)
        })
        .unwrap();

    // Corrupt pinned v1: GC must abort without deleting orphan.
    fs::write(&v1_hist, b"tampered").unwrap();
    worker.run_at(at(4, 19));
    assert!(alert(&worker, STORAGE_ALERT.kind).is_some());
    assert!(orphan.is_file());
    assert!(v1_parquet.is_file());

    // Restore v1: with keep=0, the paused pin keeps v1 alive. Unclaimed Parquet stays in place.
    fs::write(&v1_hist, &v1_original_bytes).unwrap();
    File::open(&v1_hist)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    worker.run_at(at(5, 19));
    assert!(alert(&worker, STORAGE_ALERT.kind).is_none());
    assert!(orphan.is_file());
    assert!(v1_hist.is_file());
    assert!(v1_parquet.is_file());

    // Cancel task: pin protection is released and only the v1 manifest expires.
    worker
        .manager
        .db_pool()
        .write_tx(|tx| {
            let task = TaskStore::get_task_in(tx, task_id)?.unwrap();
            TaskStore::transition_task_state_in(
                tx,
                task_id,
                task.state_version,
                TaskStatus::Cancelled,
                "2026-12-06T00:00:00Z",
            )?;
            Ok::<_, crate::JobsError>(())
        })
        .unwrap();
    worker.run_at(at(6, 19));
    assert!(alert(&worker, STORAGE_ALERT.kind).is_none());
    assert!(!v1_hist.exists());
    assert!(v1_parquet.is_file());
}

#[test]
fn backup_rotation_preserves_archive_manifest_blobs() {
    use qsuite_storage::archive::{ArchiveKind, ArchiveStore};

    let (_root, worker) = fixture(StorageSettings {
        backup_enabled: true,
        backup_keep_daily: 1,
        backup_keep_weekly: 0,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        ..StorageSettings::default()
    });
    let layout = worker.manager.layout();
    let archive_src = layout.home_dir.join("archived_raw.gz");
    fs::write(&archive_src, b"unique-archived-raw-bytes").unwrap();
    let sha = format!(
        "{:x}",
        <sha2::Sha256 as sha2::Digest>::digest(b"unique-archived-raw-bytes")
    );
    let archive = ArchiveStore::new(&layout.backup_dir);
    let entry = archive
        .archive_file(
            &archive_src,
            ArchiveKind::RawGeneration,
            "calendar/sina.gz",
            &sha,
            25,
            true,
            at(1, 0),
        )
        .unwrap();
    assert!(archive.has_verified_entry(&sha).unwrap());

    // Run two consecutive daily backups (keep_daily = 1 triggers rotation + prune_backup_blobs).
    worker.run_at(at(1, 19));
    worker.run_at(at(2, 19));
    assert!(archive.has_verified_entry(&sha).unwrap());
    assert!(archive.verify_entry_readback(&sha).unwrap().is_some());
    let restored = layout.home_dir.join("restored_raw.gz");
    let restored_entry = archive.restore_file(&sha, &restored).unwrap();
    assert_eq!(restored_entry.stored_sha256, entry.stored_sha256);
    assert_eq!(fs::read(&restored).unwrap(), b"unique-archived-raw-bytes");
}
