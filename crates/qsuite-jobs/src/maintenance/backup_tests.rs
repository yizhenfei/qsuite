use super::*;
use crate::maintenance::headroom::{self, Allocation, Headroom, Volume};
use qsuite_storage::blobs::{blob_path, put_blob, read_blob};
use std::{os::unix::fs::MetadataExt, time::UNIX_EPOCH};

pub(super) fn settings() -> StorageSettings {
    StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        ..StorageSettings::default()
    }
}

pub(super) fn reopen(worker: StorageMaintenanceWorker) -> StorageMaintenanceWorker {
    let config = JobsConfig {
        storage: worker.settings.clone(),
        seed_defaults: false,
        ..JobsConfig::new(worker.manager.layout().clone())
    };
    let settings = worker.settings.clone();
    drop(worker);
    StorageMaintenanceWorker::new(JobManager::new(config).unwrap(), settings)
}

pub(super) fn identity(path: &Path) -> (u64, std::time::SystemTime, Vec<u8>) {
    let meta = fs::metadata(path).unwrap();
    (
        meta.ino(),
        meta.modified().unwrap(),
        fs::read(path).unwrap(),
    )
}

pub(super) fn sunday(layout: &StorageLayout) -> [PathBuf; 2] {
    [
        layout.backup_daily_dir().join("qsuite-2026-12-13.db"),
        layout.backup_weekly_dir().join("qsuite-2026-W50.db"),
    ]
}

fn assert_no_stage(layout: &StorageLayout) {
    for dir in [layout.backup_daily_dir(), layout.backup_weekly_dir()] {
        let files = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        assert!(
            files
                .iter()
                .all(|name| !name.to_string_lossy().starts_with(".backup.")),
            "{files:?}"
        );
    }
}

pub(super) fn full(path: &Path) -> io::Result<Volume> {
    Ok(Volume {
        available: 0,
        ..headroom::volume(path)?
    })
}

fn failed_probe(_: &Path) -> io::Result<Volume> {
    Err(io::Error::other("statvfs unavailable"))
}

#[test]
fn ordinary_available_budget_includes_sidecars_rounding_and_largest_release_per_volume() {
    let dir = tempfile::tempdir().unwrap();
    let mut layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.backup_dir = dir.path().join("mirror");
    layout.ensure_dirs().unwrap();
    for (name, size) in [
        ("qsuite.db", 31),
        ("qsuite.db-wal", 5),
        ("qsuite.db-shm", 3),
    ] {
        fs::write(layout.db_dir().join(name), vec![1u8; size]).unwrap();
    }
    let mut cfg = settings();
    cfg.disk_warn_free_bytes = 2;
    cfg.disk_warn_free_percent = 10;
    let simulated = |_: &Path| {
        Ok(Volume {
            dev: 1,
            total: 1001,
            available: 200,
            block: 4,
        })
    };
    let target = layout.backup_daily_dir();
    // ceil(39/4)*4 temporary + ceil(39*1.5) rollback + ceil(1001*10%) business.
    let budget = Headroom::new(&layout, &cfg, simulated);
    let journal = budget
        .check(&target, Allocation::Vacuum)
        .unwrap_err()
        .to_string();
    assert!(
        journal.contains("required=212, shortfall=12, temporary=52"),
        "{journal}"
    );
    let stage = budget
        .check(&target, Allocation::StageCopy(40))
        .unwrap_err()
        .to_string();
    assert!(stage.contains("temporary=48"), "{stage}");
    budget.check(&target, Allocation::Remaining(40)).unwrap();
    let err = budget
        .check(&target, Allocation::Remaining(41))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("temporary=44, business=101, rollback=59"),
        "{err}"
    );
    assert!(err.contains("shortfall=4"));
    let default = layout.home_dir.join("backups");
    fs::create_dir_all(&default).unwrap();
    fs::write(default.join("pre-release-a-to-b.db"), [0; 51]).unwrap();
    fs::write(layout.backup_dir.join("pre-release-b-to-c.db"), [0; 45]).unwrap();
    fs::write(layout.backup_dir.join("other.db"), [0; 120]).unwrap();
    let err = budget
        .check(&target, Allocation::Vacuum)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("rollback=77") && err.contains("required=230"),
        "{err}"
    );
    let split = |path: &Path| {
        Ok(Volume {
            dev: if path.ends_with("db") { 1 } else { 2 },
            total: 1001,
            available: if path.ends_with("db") { 178 } else { 141 },
            block: 1,
        })
    };
    let budget = Headroom::new(&layout, &cfg, split);
    for size in [39, 40] {
        budget.check(&target, Allocation::Remaining(size)).unwrap();
    }
    let err = budget
        .check(&target, Allocation::Remaining(41))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("shortfall=1") && err.contains("rollback=0"),
        "{err}"
    );
    cfg.disk_warn_free_bytes = 102;
    let err = Headroom::new(&layout, &cfg, split)
        .check(&target, Allocation::Remaining(0))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("required=179, shortfall=1, temporary=0, business=102, rollback=77"),
        "{err}"
    );
    let real = headroom::volume(&target).unwrap();
    let stat = rustix::fs::statvfs(&target).unwrap();
    assert_eq!(
        real.total,
        u128::from(stat.f_blocks) * u128::from(stat.f_frsize)
    );
    assert!(real.available <= real.total);
}

#[test]
fn sunday_retry_reuses_verified_siblings_without_refreshing_the_clock() {
    let (_root, worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    worker.run_at(at(13, 19));
    let [daily, weekly] = sunday(&layout);
    let original = [identity(&daily), identity(&weekly)];
    assert_eq!(original[0].2, original[1].2);
    let mut state = worker.manager.store().get_maintenance_state().unwrap();
    // Simulate interruption after publication and before general GC finishes.
    state.last_daily_date = None;
    worker
        .manager
        .store()
        .set_maintenance_state(&state)
        .unwrap();
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("CREATE TABLE after_backup(n)"))
        .unwrap();
    let mut worker = reopen(worker);
    worker.backup_probe = failed_probe;
    worker.run_at(at(13, 20));
    assert_eq!([identity(&daily), identity(&weekly)], original);
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(13, 19))
    );
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    for (index, path) in [&daily, &weekly].into_iter().enumerate() {
        fs::write(path, b"not SQLite").unwrap();
        worker = reopen(worker);
        worker.run_at(at(13, 21 + index as u32));
        assert_eq!(fs::read(path).unwrap(), original[index].2);
        let other = [&weekly, &daily][index];
        assert_eq!(identity(other).2, original[1 - index].2);
        assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    }
    assert_no_stage(&layout);
}

#[test]
fn failed_probe_and_low_space_retry_across_restart_without_repeating_daily_maintenance() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    let previous = backup_now(&layout, &worker.settings, at(6, 19), None).unwrap();
    let original = previous.iter().map(|p| identity(p)).collect::<Vec<_>>();
    worker.backup_probe = failed_probe;
    worker.run_at(at(13, 19));
    let failed = alert(&worker, BACKUP_FAILED.kind).unwrap();
    assert!(failed.summary.contains("statvfs unavailable"));
    assert!(failed.summary.contains("shortfall unknown"));
    assert!(failed.summary.contains("next UTC hour or restart"));
    let mut worker = reopen(worker);
    worker.backup_probe = full;
    worker.run_at(at(13, 20));
    let refreshed = alert(&worker, BACKUP_FAILED.kind).unwrap();
    assert_eq!(refreshed.id, failed.id);
    assert!(
        refreshed.summary.contains("shortfall=") && refreshed.summary.contains("weekly 2026-W50")
    );
    assert_eq!(
        previous.iter().map(|p| identity(p)).collect::<Vec<_>>(),
        original
    );
    assert!(sunday(&layout).iter().all(|p| !p.exists()));
    assert_no_stage(&layout);
    let store = worker.manager.store();
    let state = store.get_maintenance_state().unwrap();
    assert!(!state.pending_backups.is_empty());
    assert_eq!(state.last_quick_check_at, Some(at(13, 19)));
    assert_eq!(
        store.maintenance_timestamps().unwrap().last_backup_at,
        Some(at(6, 19))
    );
    let worker = reopen(worker);
    worker.run_at(at(13, 21));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(sunday(&layout).iter().all(|p| p.is_file()));
    assert!(previous.iter().all(|p| !p.exists()));
    let store = worker.manager.store();
    assert!(
        store
            .get_maintenance_state()
            .unwrap()
            .pending_backups
            .is_empty()
    );
    assert_eq!(
        store.maintenance_timestamps().unwrap().last_backup_at,
        Some(at(13, 21))
    );
    assert_eq!(
        store.maintenance_timestamps().unwrap().last_quick_check_at,
        Some(at(13, 19))
    );
    let history = store.list_events(Some("resolved"), 20, 0).unwrap();
    assert_eq!(
        history.iter().filter(|event| event.id == failed.id).count(),
        1
    );
}

#[test]
fn weekly_capacity_drop_after_daily_publish_preserves_both_old_points_and_retries_on_monday() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    let previous = backup_now(&layout, &worker.settings, at(6, 19), None).unwrap();
    let original = previous.iter().map(|p| identity(p)).collect::<Vec<_>>();
    worker.backup_probe = |path| {
        if path.components().any(|part| part.as_os_str() == "weekly") {
            return full(path);
        }
        headroom::volume(path)
    };
    worker.run_at(at(13, 19));
    let [daily, weekly] = sunday(&layout);
    let published = identity(&daily);
    assert!(!weekly.exists());
    assert!(
        alert(&worker, BACKUP_FAILED.kind)
            .unwrap()
            .summary
            .contains("weekly")
    );
    assert_eq!(
        previous.iter().map(|p| identity(p)).collect::<Vec<_>>(),
        original
    );
    assert_no_stage(&layout);
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("CREATE TABLE later(n)"))
        .unwrap();
    let worker = reopen(worker);
    worker.run_at(at(14, 1));
    assert_eq!(identity(&daily), published);
    assert_eq!(fs::read(&weekly).unwrap(), published.2);
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(14, 1))
    );
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(previous.iter().all(|p| !p.exists()));
    assert!(
        !layout
            .backup_daily_dir()
            .join("qsuite-2026-12-14.db")
            .exists()
    );
    let id = identity(&weekly);
    worker.run_at(at(14, 19));
    assert_eq!(identity(&weekly), id);
    assert!(
        layout
            .backup_daily_dir()
            .join("qsuite-2026-12-14.db")
            .is_file()
    );
    assert_no_stage(&layout);
}

#[test]
fn no_backdating_or_backlog_after_a_missed_iso_year_boundary_and_disable() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    worker.backup_probe = full;
    let sunday = Utc.with_ymd_and_hms(2027, 1, 3, 19, 0, 0).unwrap();
    worker.run_at(sunday);
    assert!(
        alert(&worker, BACKUP_FAILED.kind)
            .unwrap()
            .summary
            .contains("2026-W53")
    );
    let monday = sunday + TimeDelta::hours(6);
    let worker = reopen(worker);
    worker.run_at(monday);
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(
        !layout
            .backup_weekly_dir()
            .join("qsuite-2026-W53.db")
            .exists()
    );
    assert!(
        !layout
            .backup_daily_dir()
            .join("qsuite-2027-01-03.db")
            .exists()
    );
    let weekly = layout.backup_weekly_dir().join("qsuite-2027-W01.db");
    let daily = layout.backup_daily_dir().join("qsuite-2027-01-04.db");
    assert!(weekly.is_file() && daily.is_file());
    let weekly_id = identity(&weekly);
    let daily_id = identity(&daily);
    assert_eq!(weekly_id.2, daily_id.2);
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("CREATE TABLE after_monday(n)"))
        .unwrap();
    worker.run_at(sunday + TimeDelta::days(1));
    assert_eq!(identity(&daily), daily_id);
    worker.run_at(sunday + TimeDelta::days(7));
    assert_eq!(identity(&weekly), weekly_id);
    let next = layout.backup_daily_dir().join("qsuite-2027-01-10.db");
    let fresh = sqlite::open_read_only(&next, &SqliteConfig::default()).unwrap();
    assert!(
        fresh
            .prepare("SELECT 1 FROM sqlite_schema WHERE name='after_monday'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    let mut worker = reopen(worker);
    worker.backup_probe = full;
    for day in 8..=21 {
        worker.run_at(sunday + TimeDelta::days(day));
    }
    let store = worker.manager.store();
    let pending = store.get_maintenance_state().unwrap().pending_backups;
    assert_eq!(pending.to_string(), "daily 2027-01-24, weekly 2027-W03");
    assert_eq!(fs::read_dir(layout.backup_weekly_dir()).unwrap().count(), 1);
    assert_eq!(fs::read_dir(layout.backup_daily_dir()).unwrap().count(), 1);
    worker.settings.backup_enabled = false;
    worker.run_at(sunday + TimeDelta::days(21) + TimeDelta::hours(1));
    assert!(
        store
            .get_maintenance_state()
            .unwrap()
            .pending_backups
            .is_empty()
    );
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
}

pub(super) fn seed_fingerprint(worker: &StorageMaintenanceWorker) -> String {
    let layout = worker.manager.layout();
    let hash = put_blob(&layout.blobs_dir(), b"valid").unwrap();
    File::open(layout.blob_path(&hash).unwrap())
        .unwrap()
        .set_modified(UNIX_EPOCH)
        .unwrap();
    worker.manager.db_pool().write_tx(|tx| {
        tx.execute_batch("INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
            VALUES(7,'expr','formula','h','h','h','manual','d','d')")?;
        tx.execute("INSERT INTO factor_fingerprints(factor_id,fp_config_hash,data_latest_date,start_date,end_date,
            universe,neutralize,sample_days,security_count,coverage_ratio,created_at,blob_sha256)
            VALUES(7,'fp','d','s','e','u','sector',1,1,1,'created',?1)", [&hash])?;
        Ok::<_, JobsError>(())
    }).unwrap();
    hash
}

#[test]
fn missing_or_same_length_bad_cas_cannot_pass_as_a_completed_snapshot() {
    let (_root, worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    let hash = seed_fingerprint(&worker);
    let backup = layout.backup_blobs_dir();
    let dst = blob_path(&backup, &hash).unwrap();
    worker.run_at(at(13, 19));
    let [daily, weekly] = sunday(&layout);
    let original = [identity(&daily), identity(&weekly)];
    fs::remove_file(&dst).unwrap();
    fs::write(&dst, b"wrong").unwrap();
    let mut worker = reopen(worker);
    worker.backup_probe = full;
    worker.run_at(at(13, 20));
    assert!(
        alert(&worker, BACKUP_FAILED.kind)
            .unwrap()
            .summary
            .contains("insufficient space")
    );
    assert_eq!([identity(&daily), identity(&weekly)], original);
    worker.backup_probe = headroom::volume;
    worker.run_at(at(13, 21));
    assert_eq!(read_blob(&backup, &hash).unwrap(), b"valid");
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    fs::remove_file(&dst).unwrap();
    fs::remove_file(layout.blob_path(&hash).unwrap()).unwrap();
    let worker = reopen(worker);
    worker.run_at(at(13, 22));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_some());
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(13, 21))
    );
    assert_no_stage(&layout);
    assert_eq!(put_blob(&layout.blobs_dir(), b"valid").unwrap(), hash);
    worker.run_at(at(13, 23));
    assert_eq!(read_blob(&backup, &hash).unwrap(), b"valid");
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
}

#[test]
fn release_backup_pins_live_blobs_across_rotation_and_gc_until_removed() {
    let (_root, worker) = fixture(settings());
    let layout = worker.manager.layout();
    let hash = seed_fingerprint(&worker);
    let release = layout.backup_dir.join("pre-release-abc-to-def.db");
    backup_now(layout, &worker.settings, at(6, 19), Some(&release)).unwrap();
    let id = identity(&release);
    worker.run_at(at(6, 19));
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("DELETE FROM factor_fingerprints"))
        .unwrap();
    worker.run_at(at(13, 19));
    assert_eq!(identity(&release), id);
    let db = sqlite::open_read_only(&release, &SqliteConfig::default()).unwrap();
    assert!(active_blob_hashes_in(&db).unwrap().contains(&hash));
    drop(db);
    for root in [layout.blobs_dir(), layout.backup_blobs_dir()] {
        assert_eq!(read_blob(&root, &hash).unwrap(), b"valid");
    }
    fs::remove_file(&release).unwrap();
    worker.run_at(at(14, 19));
    assert!(!layout.blob_path(&hash).unwrap().exists());
    assert!(
        !blob_path(&layout.backup_blobs_dir(), &hash)
            .unwrap()
            .exists()
    );
}

#[test]
fn decline_after_staging_leaves_previous_points_and_unknown_directories_intact() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    let previous = backup_now(&layout, &worker.settings, at(6, 19), None).unwrap();
    let before = previous.iter().map(|p| identity(p)).collect::<Vec<_>>();
    let stale = layout.backup_daily_dir().join(".backup.managed.A1b2C3");
    let unknown = layout.backup_daily_dir().join(".backup.managed.D4e5F6");
    for dir in [&stale, &unknown] {
        fs::create_dir(dir).unwrap();
        fs::write(dir.join(".vacuum.A1b2C3"), b"temp").unwrap();
    }
    fs::write(unknown.join("keep"), b"unmanaged").unwrap();
    worker.backup_probe = |path| {
        if path.ends_with("daily")
            && fs::read_dir(path)?.any(|entry| entry.unwrap().path().join("qsuite.db").is_file())
        {
            return full(path);
        }
        headroom::volume(path)
    };
    worker.run_at(at(13, 19));
    assert!(
        alert(&worker, BACKUP_FAILED.kind)
            .unwrap()
            .summary
            .contains("temporary=0")
    );
    assert_eq!(fs::read(stale.join(".vacuum.A1b2C3")).unwrap(), b"temp");
    assert_eq!(fs::read(unknown.join("keep")).unwrap(), b"unmanaged");
    assert_eq!(fs::read(unknown.join(".vacuum.A1b2C3")).unwrap(), b"temp");
    assert!(sunday(&layout).iter().all(|p| !p.exists()));
    assert_eq!(
        previous.iter().map(|p| identity(p)).collect::<Vec<_>>(),
        before
    );
    worker.backup_probe = headroom::volume;
    worker.run_at(at(13, 20));
    assert!(sunday(&layout).iter().all(|p| p.is_file()));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
}

#[test]
fn failed_space_check_during_vacuum_aborts_and_removes_every_temporary_file() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    worker
        .manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                "CREATE TABLE many_rows(n);
         WITH RECURSIVE input(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM input WHERE n<50000)
         INSERT INTO many_rows SELECT n FROM input;",
            )
        })
        .unwrap();
    worker.backup_probe = |dir| {
        if dir
            .file_name()
            .is_some_and(|n| n.to_string_lossy().starts_with(".backup.managed."))
        {
            return full(dir);
        }
        headroom::volume(dir)
    };
    worker.run_at(at(13, 19));
    let failed = alert(&worker, BACKUP_FAILED.kind).unwrap();
    assert!(
        failed.summary.contains("shortfall=") && failed.summary.contains(".backup.managed."),
        "{}",
        failed.summary
    );
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        None
    );
    assert!(sunday(&layout).iter().all(|p| !p.exists()));
    assert_no_stage(&layout);
    worker.backup_probe = headroom::volume;
    worker.run_at(at(13, 20));
    for path in sunday(&layout) {
        let db = sqlite::open_read_only(&path, &SqliteConfig::default()).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM many_rows", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            50000
        );
    }
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
}

#[test]
fn lost_publication_clock_is_recovered_but_empty_foreign_and_wrong_date_databases_are_not_success()
{
    let (_root, worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    worker.run_at(at(13, 19));
    let [daily, weekly] = sunday(&layout);
    let valid = [identity(&daily), identity(&weekly)];
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("DELETE FROM settings WHERE key='storage_last_backup_at'"))
        .unwrap();
    let worker = reopen(worker);
    worker.run_at(at(13, 21));
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(13, 19))
    );
    assert_eq!([identity(&daily), identity(&weekly)], valid);
    let next = layout.backup_daily_dir().join("qsuite-2026-12-14.db");
    fs::copy(&daily, &next).unwrap();
    let mut worker = worker;
    worker.backup_probe = failed_probe;
    worker.run_at(at(14, 19));
    let failure = alert(&worker, BACKUP_FAILED.kind).unwrap();
    assert!(failure.summary.contains("statvfs unavailable"));
    fs::write(&next, []).unwrap();
    worker.run_at(at(14, 20));
    assert_eq!(alert(&worker, BACKUP_FAILED.kind).unwrap().id, failure.id);
    sqlite::open_foreign_keys_connection(&next)
        .unwrap()
        .execute_batch("CREATE TABLE foreign_db(id)")
        .unwrap();
    worker.run_at(at(14, 21));
    assert_eq!(alert(&worker, BACKUP_FAILED.kind).unwrap().id, failure.id);
    fs::copy(&daily, &next).unwrap();
    sqlite::open_foreign_keys_connection(&next)
        .unwrap()
        .execute_batch(
            "PRAGMA foreign_keys=OFF; CREATE TABLE orphan(f INTEGER REFERENCES factors(id));
         INSERT INTO orphan VALUES(999)",
        )
        .unwrap();
    worker.run_at(at(14, 22));
    assert_eq!(alert(&worker, BACKUP_FAILED.kind).unwrap().id, failure.id);
    assert_eq!([identity(&daily), identity(&weekly)], valid);
    worker.backup_probe = headroom::volume;
    worker.run_at(at(14, 23));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    let db = sqlite::open_read_only(&next, &SqliteConfig::default()).unwrap();
    assert!(
        !db.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(14, 23))
    );
}

#[test]
fn weekly_only_legacy_success_needs_verified_cas_and_independent_clock() {
    let (_root, mut worker) = fixture(StorageSettings {
        backup_keep_daily: 0,
        ..settings()
    });
    let layout = worker.manager.layout().clone();
    assert!(
        backup_now(&layout, &worker.settings, at(7, 19), None)
            .unwrap_err()
            .to_string()
            .contains("no backup tier")
    );
    let expected = backup_now(&layout, &worker.settings, at(13, 17), None).unwrap();
    // Legacy snapshots predate the per-file capture marker.
    sqlite::open_foreign_keys_connection(&expected[0])
        .unwrap()
        .execute(
            "DELETE FROM settings WHERE key='storage_maintenance_state'",
            [],
        )
        .unwrap();
    let original = identity(&expected[0]);
    assert_eq!(expected, vec![sunday(&layout)[1].clone()]);
    worker.backup_probe = failed_probe;
    worker.run_at(at(13, 19));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert_eq!(identity(&expected[0]), original);
    assert_eq!(
        worker
            .manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at,
        Some(at(13, 17))
    );
    worker.run_at(at(20, 19));
    assert!(
        alert(&worker, BACKUP_FAILED.kind)
            .unwrap()
            .summary
            .contains("weekly 2026-W51")
    );
    worker.settings.backup_keep_weekly = 0;
    worker.settings.backup_keep_daily = 1;
    worker.run_at(at(20, 20));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(
        worker
            .manager
            .store()
            .get_maintenance_state()
            .unwrap()
            .pending_backups
            .is_empty()
    );
    assert_eq!(identity(&expected[0]), original);
}

#[test]
fn catch_up_remembers_actual_targets_before_publication_across_two_midnights() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    worker.backup_probe = full;
    worker.run_at(at(13, 19));
    let id = alert(&worker, BACKUP_FAILED.kind).unwrap().id;
    let mut worker = reopen(worker);
    worker.backup_probe = |path| {
        if path.ends_with("daily") {
            let home = path.parent().unwrap().parent().unwrap();
            let db = sqlite::open_read_only(&home.join("db/qsuite.db"), &SqliteConfig::default())
                .unwrap();
            let state: String = db
                .query_row(
                    "SELECT value_json FROM settings WHERE key='storage_maintenance_state'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let state: MaintenanceState = serde_json::from_str(&state).unwrap();
            assert_eq!(
                state.pending_backups.to_string(),
                "daily 2026-12-14, weekly 2026-W51"
            );
        }
        if path.ends_with("weekly") {
            return full(path);
        }
        headroom::volume(path)
    };
    worker.run_at(at(14, 1));
    let monday = layout.backup_daily_dir().join("qsuite-2026-12-14.db");
    let weekly = layout.backup_weekly_dir().join("qsuite-2026-W51.db");
    let day = identity(&monday);
    assert!(!weekly.exists());
    assert_eq!(alert(&worker, BACKUP_FAILED.kind).unwrap().id, id);
    let worker = reopen(worker);
    worker.run_at(at(15, 1));
    assert_eq!(identity(&monday), day);
    assert_eq!(fs::read(&weekly).unwrap(), day.2);
    assert_eq!(fs::read_dir(layout.backup_daily_dir()).unwrap().count(), 1);
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert_no_stage(&layout);
}

#[test]
fn failed_intent_write_and_alert_resolution_retry_without_rewriting_the_snapshot() {
    let (_root, worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    worker.run_at(at(13, 19));
    let [daily, weekly] = sunday(&layout);
    let original = [identity(&daily), identity(&weekly)];
    worker.manager.db_pool().write_tx(|tx| {
        tx.execute_batch(
            "CREATE TRIGGER refuse_intent BEFORE INSERT ON settings
             WHEN NEW.key = 'storage_maintenance_state' BEGIN SELECT RAISE(ABORT, 'intent refused'); END;"
        )
    }).unwrap();
    let worker = reopen(worker);
    worker.run_at(at(13, 20));
    let failure = alert(&worker, BACKUP_FAILED.kind).unwrap();
    assert!(
        failure.summary.contains("intent refused"),
        "{}",
        failure.summary
    );
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("DROP TRIGGER refuse_intent"))
        .unwrap();

    struct Offline;
    impl StorageAlertSink for Offline {
        fn report(&self, alert: &StorageAlert, _: &[String]) -> Result<()> {
            panic!("unexpected report {}", alert.kind);
        }

        fn resolve(&self, alert: &StorageAlert) -> Result<()> {
            if alert.kind == BACKUP_FAILED.kind {
                return Err(JobsError::External("offline".into()));
            }
            Ok(())
        }
    }

    let mut worker = worker.with_alert_sink(Arc::new(Offline));
    worker.run_at(at(13, 21));
    assert!(
        !worker
            .manager
            .store()
            .get_maintenance_state()
            .unwrap()
            .pending_backups
            .is_empty()
    );
    assert_eq!(alert(&worker, BACKUP_FAILED.kind).unwrap().id, failure.id);
    worker.alert_sink = None;
    worker.backup_probe = failed_probe;
    worker.run_at(at(13, 22));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert!(
        worker
            .manager
            .store()
            .get_maintenance_state()
            .unwrap()
            .pending_backups
            .is_empty()
    );
    assert_eq!([identity(&daily), identity(&weekly)], original);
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
fn default_business_reserve_binds_on_both_small_and_large_volumes() {
    const GIB: u128 = 1024 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    fs::write(layout.db_path(), [0; 3]).unwrap();
    let target = layout.backup_daily_dir();
    let cfg = StorageSettings::default();
    let small = Headroom::new(&layout, &cfg, |_| {
        Ok(Volume {
            dev: 1,
            total: 30 * GIB,
            available: 10 * GIB + 10,
            block: 1,
        })
    });
    let large = Headroom::new(&layout, &cfg, |_| {
        Ok(Volume {
            dev: 1,
            total: 100 * GIB,
            available: 15 * GIB + 10,
            block: 1,
        })
    });
    for (budget, floor) in [(small, 10 * GIB), (large, 15 * GIB)] {
        // The database is three bytes, so rollback needs five bytes.
        budget.check(&target, Allocation::StageCopy(2)).unwrap();
        budget.check(&target, Allocation::StageCopy(3)).unwrap();
        let shortage = budget
            .check(&target, Allocation::Vacuum)
            .unwrap_err()
            .to_string();
        assert!(
            shortage.contains(&format!(
                "shortfall=1, temporary=6, business={floor}, rollback=5"
            )),
            "{shortage}"
        );
    }
}

#[test]
fn valid_migration_ledger_without_core_tables_and_copy_time_blob_loss_are_rejected() {
    let (_root, mut worker) = fixture(settings());
    let hash = seed_fingerprint(&worker);
    let layout = worker.manager.layout().clone();
    let [daily, weekly] = sunday(&layout);
    let dst = blob_path(&layout.backup_blobs_dir(), &hash).unwrap();
    worker.backup_probe = |path| {
        if path.ends_with("weekly") {
            let root = path.parent().unwrap().join("blobs");
            let hash = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(b"valid"));
            let path = root.join(&hash[..2]).join(hash);
            if path.exists() {
                fs::remove_file(path)?;
            }
        }
        headroom::volume(path)
    };
    worker.run_at(at(13, 19));
    assert!(daily.is_file() && !weekly.exists() && !dst.exists());
    let before = identity(&daily);
    assert!(alert(&worker, BACKUP_FAILED.kind).is_some());
    assert_no_stage(&layout);
    fs::copy(layout.blob_path(&hash).unwrap(), &dst).unwrap();
    worker.backup_probe = headroom::volume;
    worker.run_at(at(13, 20));
    assert_eq!(identity(&daily), before);
    assert_eq!(fs::read(&weekly).unwrap(), before.2);
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());

    sqlite::open_foreign_keys_connection(&weekly)
        .unwrap()
        .execute_batch("PRAGMA foreign_keys=OFF; DROP TABLE tasks")
        .unwrap();
    let mut worker = reopen(worker);
    worker.backup_probe = failed_probe;
    worker.run_at(at(13, 21));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_some());
    assert_eq!(identity(&daily), before);
    worker.backup_probe = headroom::volume;
    worker.run_at(at(13, 22));
    assert_eq!(fs::read(&weekly).unwrap(), before.2);
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
}

#[test]
fn overdue_weekly_published_first_supplies_the_matching_daily_after_restart() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    worker.backup_probe = full;
    worker.run_at(at(13, 19));
    let failed = alert(&worker, BACKUP_FAILED.kind).unwrap().id;
    // On Monday evening the old weekly job precedes the new daily job.
    worker.backup_probe = |path| {
        if path.ends_with("daily") {
            return full(path);
        }
        headroom::volume(path)
    };
    worker.run_at(at(14, 19));
    let daily = layout.backup_daily_dir().join("qsuite-2026-12-14.db");
    let weekly = layout.backup_weekly_dir().join("qsuite-2026-W51.db");
    let first = identity(&weekly);
    assert!(!daily.exists());
    assert_eq!(alert(&worker, BACKUP_FAILED.kind).unwrap().id, failed);
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("CREATE TABLE after_weekly(n)"))
        .unwrap();
    let worker = reopen(worker);
    worker.run_at(at(14, 20));
    assert_eq!(identity(&weekly), first);
    assert_eq!(fs::read(daily).unwrap(), first.2);
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert_no_stage(&layout);
}
