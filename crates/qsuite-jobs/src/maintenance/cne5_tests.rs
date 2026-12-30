use super::*;
use crate::JobsConfig;
use chrono::TimeZone as _;
use qsuite_core::cne5::Cne5ReturnKind;
use qsuite_factor_service::{Cne5Archive, FactorService};
use qsuite_storage::{
    PathSource,
    blobs::{blob_path, put_blob, read_blob},
};
use std::time::SystemTime;

const CURVE: &[u8] = b"cne5 daily curve";

fn fixture() -> (TempDir, StorageMaintenanceWorker, String) {
    let root = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(root.path().join("home"), PathSource::Cli);
    let settings = StorageSettings {
        backup_keep_daily: 1,
        backup_keep_weekly: 1,
        disk_warn_free_bytes: 0,
        disk_warn_free_percent: 0,
        ..Default::default()
    };
    let manager = JobManager::new(JobsConfig {
        storage: settings.clone(),
        seed_defaults: false,
        ..JobsConfig::new(layout)
    })
    .unwrap();
    let sha = put_blob(&manager.layout().blobs_dir(), CURVE).unwrap();
    let input = Cne5Archive {
        study_id: 1,
        segment_seq: 1,
        start_date: "2025-01-02".parse().unwrap(),
        end_date: "2025-06-30".parse().unwrap(),
        data_latest_date: "2025-06-30".parse().unwrap(),
        universe: "all-stock".into(),
        ret_kind: Cne5ReturnKind::O2o,
        eval_config_hash: "a".repeat(64),
        cne5_spec_hash: "b".repeat(64),
        daily_blob_sha256: sha.clone(),
        summary: Default::default(),
    };
    manager.db_pool().write_tx(|tx| {
        tx.execute_batch(r#"INSERT INTO studies(id,name,universe,benchmark,neutralize,exec_price,created_at,updated_at)
            VALUES(1,'cne5','all-stock','000300.SH','market','open','now','now');
            INSERT INTO study_segments(study_id,seq,name,start_date,end_date,unlocked_at)
            VALUES(1,1,'train','2025-01-01','2025-06-30','now');
            INSERT INTO factors(id,source,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,created_at,updated_at)
            VALUES(7,'manual','[steps]
output="close"','expr','canon','oriented','now','now');
            INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
            VALUES(1,7,'accepted','manual','now','now');"#)?;
        FactorService::archive_factor_cne5_in(tx, 7, &input)
    }).unwrap();
    (root, StorageMaintenanceWorker::new(manager, settings), sha)
}

fn delete_factor(worker: &StorageMaintenanceWorker) {
    worker
        .manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                "DELETE FROM study_factors WHERE factor_id=7; DELETE FROM factors WHERE id=7;",
            )
        })
        .unwrap();
}

fn backup(worker: &StorageMaintenanceWorker, day: u32, dest: Option<&Path>) {
    backup_now_with_store(
        worker.manager.store(),
        worker.manager.layout(),
        &worker.settings,
        Utc.with_ymd_and_hms(2026, 12, day, 19, 0, 0).unwrap(),
        dest,
    )
    .unwrap();
}

fn age(path: &Path, minutes: u64) {
    File::open(path)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(minutes * 60))
        .unwrap();
}

#[test]
fn daily_curve_gc_observes_live_references_grace_period_and_retained_backups() {
    let (_root, worker, sha) = fixture();
    let layout = worker.manager.layout();
    let live = layout.blob_path(&sha).unwrap();
    let mirror = layout.backup_blobs_dir();
    age(&live, 61);
    worker.collect_model_blobs().unwrap();
    assert_eq!(read_blob(&layout.blobs_dir(), &sha).unwrap(), CURVE);

    fs::create_dir_all(layout.backup_weekly_dir()).unwrap();
    let legacy = layout.backup_weekly_dir().join("qsuite-2026-W48.db");
    drop(FactorService::open_at_version(&legacy, 45).unwrap());
    let orphan = put_blob(&mirror, b"unreferenced").unwrap();
    backup(&worker, 4, None);
    assert!(legacy.is_file());
    assert!(!blob_path(&mirror, &orphan).unwrap().exists());
    assert_eq!(read_blob(&mirror, &sha).unwrap(), CURVE);

    backup(&worker, 6, None);
    delete_factor(&worker);
    age(&live, 59);
    worker.collect_model_blobs().unwrap();
    assert!(live.is_file());
    age(&live, 61);
    worker.collect_model_blobs().unwrap();
    assert!(!live.exists());

    // Monday replaces the daily copy. Only Sunday's weekly copy still refers to the curve.
    backup(&worker, 7, None);
    assert_eq!(read_blob(&mirror, &sha).unwrap(), CURVE);
    backup(&worker, 13, None);
    assert!(!blob_path(&mirror, &sha).unwrap().exists());
}

#[test]
fn pre_release_alone_pins_daily_curve_in_both_blob_stores() {
    let (_root, worker, sha) = fixture();
    let layout = worker.manager.layout();
    let release = layout.backup_dir.join("pre-release-abc-to-def.db");
    age(&layout.blob_path(&sha).unwrap(), 61);
    backup(&worker, 6, Some(&release));
    backup(&worker, 6, None);
    delete_factor(&worker);
    backup(&worker, 13, None);
    worker.collect_model_blobs().unwrap();
    for root in [layout.blobs_dir(), layout.backup_blobs_dir()] {
        assert_eq!(read_blob(&root, &sha).unwrap(), CURVE);
    }

    fs::remove_file(release).unwrap();
    backup(&worker, 14, None);
    worker.collect_model_blobs().unwrap();
    for root in [layout.blobs_dir(), layout.backup_blobs_dir()] {
        assert!(!blob_path(&root, &sha).unwrap().exists());
    }
}
