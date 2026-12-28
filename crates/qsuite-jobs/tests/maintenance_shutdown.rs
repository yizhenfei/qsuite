use std::fs::{self, File};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, UNIX_EPOCH};

use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
use qsuite_jobs::maintenance::{StorageAlert, StorageAlertSink, StorageMaintenanceWorker};
use qsuite_jobs::{JobManager, JobsConfig, MaintenanceEvent, Store};
use qsuite_storage::blobs::{blob_path, put_blob, read_blob};
use qsuite_storage::{PathSource, StorageLayout, StorageSettings};
use qsuite_store::{DataStore, LOCK_FILE, validate_market_manifest};
use tokio::sync::watch;

// Use existing maintenance notifications to send the daemon's normal stop signal
// either before market GC or once the entire collection has completed.
struct StopOnRecovery {
    store: Store,
    kind: &'static str,
    shutdown: watch::Sender<bool>,
    sent: OnceLock<Instant>,
}

impl StorageAlertSink for StopOnRecovery {
    fn report(&self, alert: &StorageAlert, details: &[String]) -> qsuite_jobs::Result<()> {
        self.store.report(alert, details)
    }

    fn resolve(&self, alert: &StorageAlert) -> qsuite_jobs::Result<()> {
        self.store.resolve(alert)?;
        if alert.kind == self.kind {
            self.sent.set(Instant::now()).unwrap();
            self.shutdown.send_replace(true);
        }
        Ok(())
    }
}

async fn run_until(manager: &JobManager, settings: &StorageSettings, kind: &'static str) {
    let (shutdown, rx) = watch::channel(false);
    let sink = Arc::new(StopOnRecovery {
        store: manager.store().clone(),
        kind,
        shutdown,
        sent: OnceLock::new(),
    });
    let worker = StorageMaintenanceWorker::new(manager.clone(), settings.clone())
        .with_alert_sink(sink.clone());
    tokio::time::timeout(Duration::from_secs(30), worker.run(rx))
        .await
        .unwrap()
        .unwrap();
    eprintln!(
        "{kind} stop to join: {:?}",
        sink.sent.get().unwrap().elapsed()
    );
}

fn alert(manager: &JobManager) -> Option<MaintenanceEvent> {
    manager
        .store()
        .active_storage_alerts()
        .unwrap()
        .into_iter()
        .find(|event| event.event_type == "storage_alert")
}

fn daily_state(manager: &JobManager) -> (Option<String>, Option<String>) {
    manager
        .db_pool()
        .read()
        .query_row(
            "SELECT json_extract(value_json, '$.last_daily_date'),
                    json_extract(value_json, '$.pending_backups.daily') FROM settings
             WHERE key='storage_maintenance_state'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

fn age(path: &Path) {
    File::open(path).unwrap().set_modified(UNIX_EPOCH).unwrap();
}

#[tokio::test]
async fn stopped_gc_preserves_alert_and_pending_day_then_retries_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    let settings = StorageSettings {
        maintenance_hour_utc: 0,
        // The default seven-day interval only runs a fresh store on Sunday.
        quick_check_interval_days: 1,
        // Keep admission enabled even on small temporary filesystems.
        disk_warn_free_bytes: 1024 * 1024,
        disk_warn_free_percent: 1,
        ..StorageSettings::default()
    };
    let open = || {
        JobManager::new(JobsConfig {
            storage: settings.clone(),
            seed_defaults: false,
            ..JobsConfig::new(layout.clone())
        })
        .unwrap()
    };
    let manager = open();
    let market = DataStore::new(&layout.market_dir);
    let current = market
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE]).unwrap())
        .unwrap();
    let orphan = market.data_dir().join("orphan.parquet");
    fs::write(&orphan, b"orphan").unwrap();
    age(&orphan);
    let blobs = layout.blobs_dir();
    let old = put_blob(&blobs, b"unreferenced").unwrap();
    let old_path = blob_path(&blobs, &old).unwrap();
    age(&old_path);
    manager
        .store()
        .upsert_storage_alert(
            "storage_alert",
            "prior failure",
            "still pending",
            r#"{"diagnostics":["still pending"]}"#,
        )
        .unwrap();
    let prior = alert(&manager).unwrap();

    run_until(&manager, &settings, "db_integrity_error").await;
    let timestamps = manager.store().maintenance_timestamps().unwrap();
    let published = timestamps.last_backup_at.unwrap();
    let pending_day = (None, Some(published.date_naive().to_string()));
    assert!(timestamps.last_quick_check_at.is_none());
    assert_eq!(daily_state(&manager), pending_day);
    let pending = alert(&manager).unwrap();
    assert_eq!(pending.id, prior.id);
    assert_eq!(pending.summary, prior.summary);
    assert_eq!(fs::read(&orphan).unwrap(), b"orphan");
    assert_eq!(read_blob(&blobs, &old).unwrap(), b"unreferenced");
    File::open(layout.market_dir.join(LOCK_FILE))
        .unwrap()
        .try_lock()
        .unwrap();
    drop(manager);

    let reopened = open();
    assert_eq!(daily_state(&reopened), pending_day);
    assert_eq!(
        validate_market_manifest(&layout.market_dir).unwrap(),
        current
    );
    run_until(&reopened, &settings, "storage_alert").await;
    let completed = reopened.store().maintenance_timestamps().unwrap();
    let checked = completed.last_quick_check_at.unwrap();
    if checked.date_naive() == published.date_naive() {
        assert_eq!(completed.last_backup_at, Some(published));
    }
    assert_eq!(
        daily_state(&reopened),
        (Some(checked.date_naive().to_string()), None)
    );
    assert!(alert(&reopened).is_none());
    assert_eq!(fs::read(orphan).unwrap(), b"orphan");
    assert!(!old_path.exists());
    assert_eq!(
        validate_market_manifest(&layout.market_dir).unwrap(),
        current
    );
}
