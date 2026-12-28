use std::{fs::TryLockError, os::unix::fs::symlink, time::UNIX_EPOCH};

use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
use qsuite_storage::blobs;
use qsuite_store::{DataStore, LOCK_FILE};

use super::{
    backup_tests::{full, identity, reopen, seed_fingerprint, settings, sunday},
    *,
};

#[test]
fn shutdown_during_market_planning_reuses_sunday_points_and_only_repairs_missing_weekly() {
    for defer_weekly in [false, true] {
        let (_root, mut worker) = fixture(StorageSettings {
            market_snapshots_keep: 0,
            ..settings()
        });
        let layout = worker.manager.layout().clone();
        let store = DataStore::new(&layout.market_dir);
        store
            .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE]).unwrap())
            .unwrap();
        let id = store.current_manifest_id().unwrap().unwrap();
        let old = layout
            .market_dir
            .join(format!("manifest.history/{id}.json"));
        store
            .publish_trading_calendar(
                &TradingCalendar::new(vec![CALENDAR_START_DATE, "1990-12-20".parse().unwrap()])
                    .unwrap(),
            )
            .unwrap();
        let hash = seed_fingerprint(&worker);
        let release = layout.backup_dir.join("pre-release-aaa-to-bbb.db");
        backup_now(&layout, &worker.settings, at(13, 18), Some(&release)).unwrap();
        let release_id = identity(&release);
        let extra = blobs::put_blob(&layout.blobs_dir(), b"expired").unwrap();
        let orphan = layout.blob_path(&extra).unwrap();
        for path in [&old, &orphan] {
            File::open(path).unwrap().set_modified(UNIX_EPOCH).unwrap();
        }
        worker
            .manager
            .store()
            .upsert_storage_alert(STORAGE_ALERT.kind, "previous", "keep", "{}")
            .unwrap();
        let prior = alert(&worker, STORAGE_ALERT.kind).unwrap();
        if defer_weekly {
            worker.backup_probe = |path| {
                if path.ends_with("weekly") {
                    return full(path);
                }
                headroom::volume(path)
            };
        }
        // Cancel once GC holds the market lock, independently of the
        // number of preflight and per-file probes.
        let lock = File::open(layout.market_dir.join(LOCK_FILE)).unwrap();
        worker.run_at_with_cancel(at(13, 19), || match lock.try_lock() {
            Ok(()) => {
                lock.unlock().unwrap();
                false
            }
            Err(TryLockError::WouldBlock) => true,
            Err(error) => panic!("probing the market lock: {error}"),
        });
        lock.try_lock().unwrap();
        lock.unlock().unwrap();
        let [day, week] = sunday(&layout);
        let saved = identity(&day);
        let weekly = week.exists().then(|| identity(&week));
        assert_eq!(weekly.is_none(), defer_weekly);
        let state = worker.manager.store().get_maintenance_state().unwrap();
        assert_eq!(state.last_daily_date, None);
        assert_eq!(state.pending_backups.attempted_at, Some(at(13, 19)));
        assert_eq!(alert(&worker, STORAGE_ALERT.kind).unwrap().id, prior.id);
        assert_eq!(alert(&worker, BACKUP_FAILED.kind).is_some(), defer_weekly);
        assert!(old.exists() && orphan.exists());

        // Only the pre-release database still needs the live copy. The
        // managed snapshot must keep its own copy through the resumed GC.
        worker
            .manager
            .db_pool()
            .write_tx(|tx| tx.execute_batch("DELETE FROM factor_fingerprints"))
            .unwrap();
        let worker = reopen(worker);
        let clock = || {
            worker
                .manager
                .store()
                .maintenance_timestamps()
                .unwrap()
                .last_backup_at
        };
        assert_eq!(clock(), Some(at(13, 19)));
        worker.run_at(at(13, 20));
        assert_eq!(identity(&day), saved);
        assert_eq!(fs::read(&week).unwrap(), saved.2);
        if let Some(original) = weekly {
            assert_eq!(identity(&week), original);
        }
        assert_eq!(clock(), Some(at(13, if defer_weekly { 20 } else { 19 })));
        assert_eq!(identity(&release), release_id);
        for dir in [layout.blobs_dir(), layout.backup_blobs_dir()] {
            assert_eq!(blobs::read_blob(&dir, &hash).unwrap(), b"valid");
        }
        let state = worker.manager.store().get_maintenance_state().unwrap();
        assert_eq!(state.last_daily_date, Some(at(13, 20).date_naive()));
        assert!(state.pending_backups.is_empty());
        assert!(alert(&worker, STORAGE_ALERT.kind).is_none());
        assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
        assert!(!old.exists() && !orphan.exists());
    }
}

#[test]
fn market_archive_rechecks_isolation_after_planning_even_with_backup_disabled() {
    let (_root, worker) = fixture(StorageSettings {
        backup_enabled: false,
        ..settings()
    });
    let layout = worker.manager.layout();
    write_valid_manifest(&layout.market_dir.join(MANIFEST_FILE));
    let mirror = layout.backup_blobs_dir();
    fs::remove_dir(&mirror).unwrap();
    symlink(layout.blobs_dir(), &mirror).unwrap();
    worker.run_at(at(13, 19));
    let alert = alert(&worker, STORAGE_ALERT.kind).unwrap();
    assert!(
        alert.summary.contains("Market archive deferred"),
        "{alert:?}"
    );
}
