use std::{collections::BTreeSet, os::unix::fs::symlink, time::UNIX_EPOCH};

use super::{
    backup_tests::{full, identity, reopen, seed_fingerprint, settings, sunday},
    *,
};
use qsuite_storage::{blobs, config};

fn clock(worker: &StorageMaintenanceWorker) -> Option<DateTime<Utc>> {
    worker
        .manager
        .store()
        .maintenance_timestamps()
        .unwrap()
        .last_backup_at
}

fn epoch(path: &Path) -> i64 {
    let db = sqlite::open_read_only(path, &SqliteConfig::default()).unwrap();
    assert_eq!(sqlite::quick_check(&db).unwrap(), ["ok"]);
    db.query_row("SELECT n FROM epoch", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn manual_capture_overrides_yesterdays_intent_only_in_its_own_snapshot() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("CREATE TABLE epoch(n); INSERT INTO epoch VALUES (101)"))
        .unwrap();
    worker.backup_probe = full;
    worker.run_at(at(14, 20));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_some());
    let manual = backup_now(&layout, &worker.settings, at(15, 18), None).unwrap();
    let point = &manual[0];
    let saved = identity(point);
    assert_eq!(epoch(point), 101);
    let pending = worker
        .manager
        .store()
        .get_maintenance_state()
        .unwrap()
        .pending_backups;
    assert_eq!(pending.attempted_at, Some(at(14, 20)));
    assert_eq!(clock(&worker), Some(at(15, 18)));
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("UPDATE epoch SET n=102"))
        .unwrap();
    let mut worker = reopen(worker);
    worker.backup_probe = full;
    worker.run_at(at(15, 20));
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
    assert_eq!(identity(point), saved);
    assert_eq!(clock(&worker), Some(at(15, 18)));
    let dest = layout.home_dir.join("independent.db");
    backup_now(&layout, &worker.settings, at(15, 21), Some(&dest)).unwrap();
    assert_eq!(clock(&worker), Some(at(15, 18)));
    assert_eq!(epoch(&dest), 102);
    backup_now(&layout, &worker.settings, at(15, 22), None).unwrap();
    assert_ne!(identity(point).0, saved.0);
    assert_eq!(epoch(point), 102);
    assert_eq!(clock(&worker), Some(at(15, 22)));
    // A real global success time cannot make a renamed previous-day file current.
    let tomorrow = layout.backup_daily_dir().join("qsuite-2026-12-16.db");
    fs::copy(point, &tomorrow).unwrap();
    worker
        .manager
        .store()
        .set_last_backup_at(at(16, 18))
        .unwrap();
    worker.run_at(at(16, 20));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_some());
    assert_eq!(clock(&worker), Some(at(16, 18)));
}

#[test]
fn sunday_manual_partial_repairs_only_the_weekly_across_monday_restart() {
    let (_root, mut worker) = fixture(settings());
    let layout = worker.manager.layout().clone();
    let [daily, weekly] = sunday(&layout);
    worker.backup_probe = full;
    worker.run_at(at(6, 20));
    let mut state = MaintenanceState::default();
    state
        .pending_backups
        .schedule(&worker.settings, at(13, 18).date_naive(), true);
    let plan = BackupPlan::new(&layout, &worker.settings, None, at(13, 18), |path| {
        if path.ends_with("weekly") {
            full(path)
        } else {
            headroom::volume(path)
        }
    });
    assert!(plan.publish(&mut state, false).is_err());
    let saved = identity(&daily);
    assert!(!weekly.exists());
    assert_eq!(clock(&worker), Some(at(13, 18)));
    worker.run_at(at(13, 20));
    assert_eq!(identity(&daily), saved);
    assert!(alert(&worker, BACKUP_FAILED.kind).is_some());
    let worker = reopen(worker);
    worker.run_at(at(14, 1));
    assert_eq!(identity(&daily), saved);
    assert_eq!(fs::read(weekly).unwrap(), saved.2);
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert_eq!(clock(&worker), Some(at(14, 1)));
}

fn configured_layout(root: &TempDir) -> StorageLayout {
    let cfg = root.path().join("qsuited.toml");
    fs::write(&cfg, "[paths]\nhome_dir='home'\nbackup_dir='managed'\n").unwrap();
    let layout = config::resolve(Some(cfg)).unwrap();
    layout.ensure_dirs().unwrap();
    layout
}

#[test]
fn compose_config_pins_live_objects_and_budgets_a_nested_release_until_removed() {
    let (root, worker) = fixture(settings());
    let layout = configured_layout(&root);
    let hash = seed_fingerprint(&worker);
    let dir = root.path().join("backups");
    fs::create_dir(&dir).unwrap();
    let path = dir.join("pre-release-aaa-to-bbb.db");
    let ledger = root.path().join("release-history.jsonl");
    backup_now(&layout, &settings(), at(6, 19), Some(&path)).unwrap();
    let point = identity(&path);
    let cfg = SqliteConfig::default();
    let gc = || collect_live_blobs(&layout, &cfg, false, || Ok(BTreeSet::new()));
    fs::write(&ledger, "\n{\"result\":\"succeeded\",\"action\":\"deploy\",\"has_migration\":true,\"pre_migration_backup\":\"/host/backups/pre-release-aaa-to-bbb.db\"}\n").unwrap();
    assert_eq!(release::largest(&layout).unwrap(), point.2.len() as u64);
    worker
        .manager
        .db_pool()
        .write_tx(|tx| tx.execute_batch("DELETE FROM factor_fingerprints"))
        .unwrap();
    let mirror = layout.backup_blobs_dir();
    assert_eq!(blobs::put_blob(&mirror, b"valid").unwrap(), hash);
    backup_now(&layout, &settings(), at(13, 19), None).unwrap();
    assert_eq!(gc().unwrap().deleted_blobs, 0);
    assert_eq!(identity(&path), point);
    for store in [layout.blobs_dir(), mirror] {
        assert_eq!(blobs::read_blob(&store, &hash).unwrap(), b"valid");
    }
    let live = layout.blob_path(&hash).unwrap();
    let before = sunday(&layout).map(|p| identity(&p));
    fs::remove_file(&live).unwrap();
    assert!(gc().is_err());
    assert!(backup_now(&layout, &settings(), at(20, 19), None).is_err());
    assert_eq!(sunday(&layout).map(|p| identity(&p)), before);
    fs::write(&live, b"valid").unwrap();
    File::open(&live).unwrap().set_modified(UNIX_EPOCH).unwrap();
    let protection = release::Protection::load(&layout, &cfg).unwrap();
    fs::remove_file(&path).unwrap();
    assert!(gc().is_err());
    assert!(live.exists());
    fs::write(
        &ledger,
        "{\"result\":\"succeeded\",\"has_migration\":false}",
    )
    .unwrap();
    assert!(protection.recheck(&layout).is_err());
    assert_eq!(gc().unwrap().deleted_blobs, 1);
    assert!(!live.exists());
}

#[test]
fn ambiguous_or_unreadable_releases_prevent_publication_and_both_gc_paths() {
    let (root, worker) = fixture(settings());
    let mut layout = configured_layout(&root);
    let hash = seed_fingerprint(&worker);
    let source = layout.blob_path(&hash).unwrap();
    let dir = root.path().join("backups");
    fs::create_dir(&dir).unwrap();
    let path = dir.join("pre-release-x-to-y.db");
    let cfg = SqliteConfig::default();
    let deny = || {
        for dry in [true, false] {
            assert!(collect_live_blobs(&layout, &cfg, dry, || Ok(BTreeSet::new())).is_err());
        }
        assert!(backup_now(&layout, &settings(), at(13, 19), None).is_err());
        assert!(sunday(&layout).iter().all(|p| !p.exists()));
        assert_eq!(fs::read(&source).unwrap(), b"valid");
    };
    let sidecar = path.with_extension("db-wal");
    fs::write(&sidecar, b"busy").unwrap();
    deny();
    fs::remove_file(sidecar).unwrap();
    symlink(layout.db_path(), &path).unwrap();
    deny();
    fs::remove_file(&path).unwrap();
    fs::write(&path, []).unwrap();
    deny();
    sqlite::open_foreign_keys_connection(&path)
        .unwrap()
        .execute_batch("CREATE TABLE foreign_db(n)")
        .unwrap();
    deny();
    fs::remove_file(&path).unwrap();
    fs::remove_dir(&dir).unwrap();
    symlink(&layout.backup_dir, &dir).unwrap();
    deny();
    fs::remove_file(&dir).unwrap();
    let ledger = root.path().join("release-history.jsonl");
    fs::write(&ledger, b"bad").unwrap();
    deny();
    fs::remove_file(ledger).unwrap();
    let file = layout.config_path.as_ref().unwrap();
    fs::write(file, "[paths]\nhome_dir='other'").unwrap();
    deny();
    fs::remove_file(file).unwrap();
    deny();
    // The actual config is the boundary. A peer's unbound parent is not scanned.
    fs::create_dir(&dir).unwrap();
    fs::write(&path, b"peer").unwrap();
    layout.config_path = Some(layout.home_dir.join("qsuited.toml"));
    fs::write(
        layout.config_path.as_ref().unwrap(),
        format!(
            "[paths]\nhome_dir='{}'\nbackup_dir='{}'\n",
            layout.home_dir.display(),
            layout.backup_dir.display()
        ),
    )
    .unwrap();
    assert_eq!(release::largest(&layout).unwrap(), 0);
}

#[test]
fn overlap_checks_follow_runtime_retargeting_and_leave_both_cas_sets_intact() {
    let (root, worker) = fixture(settings());
    let mut layout = worker.manager.layout().clone();
    let hash = seed_fingerprint(&worker);
    let old = backup_now(&layout, &settings(), at(13, 18), None).unwrap();
    let before = old.iter().map(|p| identity(p)).collect::<Vec<_>>();
    let live = layout.blobs_dir();
    let mirror = layout.backup_blobs_dir();
    let separate = root.path().join("separate");
    fs::rename(&mirror, &separate).unwrap();
    symlink(&live, &mirror).unwrap();
    worker.run_at(at(13, 20));
    assert!(
        alert(&worker, BACKUP_FAILED.kind)
            .unwrap()
            .summary
            .contains("unsafe backup layout")
    );
    assert!(alert(&worker, STORAGE_ALERT.kind).is_some());
    assert_eq!(old.iter().map(|p| identity(p)).collect::<Vec<_>>(), before);
    assert_eq!(clock(&worker), Some(at(13, 18)));
    assert_eq!(blobs::read_blob(&live, &hash).unwrap(), b"valid");
    assert_eq!(blobs::read_blob(&separate, &hash).unwrap(), b"valid");
    fs::remove_file(&mirror).unwrap();
    fs::rename(&separate, &mirror).unwrap();
    let worker = reopen(worker);
    worker.run_at(at(13, 21));
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert_eq!(old.iter().map(|p| identity(p)).collect::<Vec<_>>(), before);
    let link = root.path().join("alias");
    symlink(&layout.home_dir, &link).unwrap();
    for dir in [
        layout.home_dir.clone(),
        link,
        live.join("nested"),
        layout.db_dir(),
    ] {
        layout.backup_dir = dir;
        assert!(layout.check_backup_isolation().is_err());
        assert!(backup_now(&layout, &settings(), at(13, 22), None).is_err());
        assert!(
            collect_live_blobs(&layout, &SqliteConfig::default(), false, || Ok(
                BTreeSet::new()
            ))
            .is_err()
        );
        assert_eq!(blobs::read_blob(&live, &hash).unwrap(), b"valid");
    }
}

#[test]
fn live_gc_rechecks_layout_after_reading_references() {
    let (_root, worker) = fixture(settings());
    let layout = worker.manager.layout();
    let hash = seed_fingerprint(&worker);
    let mirror = layout.backup_blobs_dir();
    let result = collect_live_blobs(layout, &SqliteConfig::default(), false, || {
        fs::remove_dir(&mirror)?;
        symlink(layout.blobs_dir(), &mirror)?;
        Ok(BTreeSet::new())
    });
    assert!(result.is_err());
    assert_eq!(
        blobs::read_blob(&layout.blobs_dir(), &hash).unwrap(),
        b"valid"
    );
}

#[test]
fn receipts_reclaim_only_the_exact_interrupted_inodes_under_the_original_locks() {
    let (_root, worker) = fixture(settings());
    let layout = worker.manager.layout();
    let db = database_lock(layout).unwrap();
    let lock = backup_lock(layout).unwrap();
    let owner = staging::Owner::new(&db, &lock).unwrap();
    let tier = layout.backup_weekly_dir();
    let stage = tempfile::Builder::new()
        .prefix(staging::STAGE)
        .tempdir_in(&tier)
        .unwrap();
    let path = stage.path().join(".vacuum.abc123");
    let output = File::create_new(&path).unwrap();
    let receipt = staging::claim(owner, &tier, &path, &output, None).unwrap();
    fs::write(&path, b"owned db").unwrap();
    let renamed = stage.path().join("qsuite.db");
    fs::rename(&path, &renamed).unwrap();
    fs::write(stage.path().join("other"), b"unknown").unwrap();
    let hash = blobs::put_blob(&layout.backup_blobs_dir(), b"formal").unwrap();
    let object = blobs::blob_path(&layout.backup_blobs_dir(), &hash).unwrap();
    let shard = backup_parent(&object);
    let partial = shard.join(format!(".tmp.{hash}.ABC123"));
    let cas = File::create_new(&partial).unwrap();
    let marker = staging::claim(owner, &tier, &partial, &cas, Some(&hash)).unwrap();
    fs::write(&partial, b"partial").unwrap();
    let other = shard.join(format!(".tmp.{hash}.other1"));
    let file = File::create_new(&other).unwrap();
    let replaced = staging::claim(owner, &tier, &other, &file, Some(&hash)).unwrap();
    fs::rename(&other, shard.join(".tmp.moved")).unwrap();
    fs::write(&other, b"someone else").unwrap();
    fs::write(tier.join(".backup-owner.abc123"), b"unrelated").unwrap();
    assert!(File::open(layout.db_dir()).unwrap().try_lock().is_err());
    assert!(
        File::open(layout.backup_dir.join(".backup.lock"))
            .unwrap()
            .try_lock()
            .is_err()
    );
    drop((output, cas, file, lock, db));
    let db = database_lock(layout).unwrap();
    let lock = backup_lock(layout).unwrap();
    let owner = staging::Owner::new(&db, &lock).unwrap();
    staging::reclaim(layout, owner, &tier).unwrap();
    assert!(!partial.exists() && !renamed.exists());
    assert!(!marker.path().exists() && !receipt.path().exists());
    assert!(replaced.path().is_file());
    assert_eq!(fs::read(&other).unwrap(), b"someone else");
    assert_eq!(fs::read(stage.path().join("other")).unwrap(), b"unknown");
    assert_eq!(
        fs::read(tier.join(".backup-owner.abc123")).unwrap(),
        b"unrelated"
    );
    assert_eq!(fs::read(object).unwrap(), b"formal");
    fs::rename(
        layout.backup_dir.join(".backup.lock"),
        layout.backup_dir.join("retired"),
    )
    .unwrap();
    let replacement = backup_lock(layout).unwrap();
    assert!(owner.recheck(layout).is_err());
    staging::reclaim(
        layout,
        staging::Owner::new(&db, &replacement).unwrap(),
        &tier,
    )
    .unwrap();
    assert_eq!(fs::read(&other).unwrap(), b"someone else");
}

#[test]
fn a_copy_revalidates_available_space_after_accounting_for_the_receipt() {
    let (_root, mut worker) = fixture(settings());
    let hash = seed_fingerprint(&worker);
    let layout = worker.manager.layout().clone();
    let backup = layout.backup_blobs_dir();
    let object = blobs::blob_path(&backup, &hash).unwrap();
    let shard = backup_parent(&object);
    fs::create_dir_all(shard).unwrap();
    fs::write(&object, b"wrong").unwrap();
    let unknown = shard.join(format!(".tmp.{hash}.random"));
    fs::write(&unknown, b"unrelated writer").unwrap();
    worker.backup_probe = |dir| {
        if dir.ends_with("daily")
            && fs::read_dir(dir)?.any(|e| e.unwrap().path().join("qsuite.db").is_file())
        {
            let probe = headroom::volume(dir)?;
            return Ok(headroom::Volume {
                available: 99_999_999,
                block: 100_000_000,
                ..probe
            });
        }
        headroom::volume(dir)
    };
    worker.run_at(at(13, 19));
    assert!(
        alert(&worker, BACKUP_FAILED.kind)
            .unwrap()
            .summary
            .contains("temporary=100000000")
    );
    assert_eq!(fs::read(&object).unwrap(), b"wrong");
    assert!(!sunday(&layout)[0].exists());
    let worker = reopen(worker);
    worker.run_at(at(13, 20));
    assert_eq!(blobs::read_blob(&backup, &hash).unwrap(), b"valid");
    assert_eq!(fs::read(unknown).unwrap(), b"unrelated writer");
    assert!(alert(&worker, BACKUP_FAILED.kind).is_none());
    assert_eq!(clock(&worker), Some(at(13, 20)));
}

#[test]
fn changing_a_shard_or_replacing_a_directory_blocks_a_sweep() {
    let (root, worker) = fixture(settings());
    let layout = worker.manager.layout();
    let hash = seed_fingerprint(&worker);
    let other = root.path().join("retired");
    let live = layout.blob_path(&hash).unwrap();
    let shard = layout.backup_blobs_dir().join(&hash[..2]);
    let cfg = SqliteConfig::default();
    symlink(backup_parent(&live), &shard).unwrap();
    let gc = || collect_live_blobs(layout, &cfg, false, || Ok(BTreeSet::new()));
    assert!(gc().is_err());
    assert!(backup_now(layout, &settings(), at(13, 19), None).is_err());
    assert_eq!(fs::read(&live).unwrap(), b"valid");
    fs::remove_file(&shard).unwrap();
    let result = collect_live_blobs(layout, &cfg, false, || {
        fs::rename(layout.backup_blobs_dir(), &other)?;
        fs::create_dir(layout.backup_blobs_dir())?;
        Ok(BTreeSet::new())
    });
    assert!(result.is_err());
    assert_eq!(fs::read(&live).unwrap(), b"valid");
    let mut redirected = layout.clone();
    redirected.backup_dir = root.path().join("mirror");
    symlink(&layout.backup_dir, &redirected.backup_dir).unwrap();
    backup_now(&redirected, &settings(), at(13, 20), None).unwrap();
    assert_eq!(
        blobs::read_blob(&layout.backup_blobs_dir(), &hash).unwrap(),
        b"valid"
    );
}

#[test]
fn interrupted_after_rename_removes_only_proven_receipts() {
    let (_root, worker) = fixture(settings());
    let layout = worker.manager.layout();
    let db = database_lock(layout).unwrap();
    let lock = backup_lock(layout).unwrap();
    let owner = staging::Owner::new(&db, &lock).unwrap();
    let tier = layout.backup_daily_dir();
    let stage = tempfile::Builder::new()
        .prefix(staging::STAGE)
        .tempdir_in(&tier)
        .unwrap();
    let tmp = staged_backup(&stage);
    let db_out = File::create_new(&tmp).unwrap();
    let db_marker = staging::claim(owner, &tier, &tmp, &db_out, None).unwrap();
    fs::write(&tmp, b"published db").unwrap();
    let published = sunday(layout)[0].clone();
    fs::rename(&tmp, &published).unwrap();
    let hash = blobs::put_blob(&layout.blobs_dir(), b"published blob").unwrap();
    let dst = blobs::blob_path(&layout.backup_blobs_dir(), &hash).unwrap();
    let shard = backup_parent(&dst);
    fs::create_dir_all(shard).unwrap();
    let partial = shard.join(format!(".tmp.{hash}.A12345"));
    let output = File::create_new(&partial).unwrap();
    let marker = staging::claim(owner, &tier, &partial, &output, Some(&hash)).unwrap();
    fs::write(&partial, b"published blob").unwrap();
    fs::rename(&partial, &dst).unwrap();
    drop((output, db_out));
    staging::reclaim(layout, owner, &tier).unwrap();
    assert!(!marker.path().exists() && !db_marker.path().exists());
    assert_eq!(fs::read(&published).unwrap(), b"published db");
    assert_eq!(
        blobs::read_blob(&layout.backup_blobs_dir(), &hash).unwrap(),
        b"published blob"
    );
    assert!(!stage.path().exists());
    assert_eq!(clock(&worker), None);
}

#[test]
fn offline_config_at_the_mount_must_belong_to_the_same_instance() {
    let (root, worker) = fixture(settings());
    let layout = configured_layout(&root);
    let cfg = root.path().join("offline.toml");
    fs::copy(layout.config_path.as_ref().unwrap(), &cfg).unwrap();
    let dir = root.path().join("backups");
    fs::create_dir(&dir).unwrap();
    let point = dir.join("pre-release-a-to-b.db");
    let hash = seed_fingerprint(&worker);
    backup_now(&layout, &settings(), at(13, 18), Some(&point)).unwrap();
    let alternate = config::resolve(Some(cfg.clone())).unwrap();
    assert_eq!(
        release::largest(&alternate).unwrap(),
        fs::metadata(&point).unwrap().len()
    );
    let report = collect_live_blobs(&alternate, &SqliteConfig::default(), false, || {
        Ok(BTreeSet::new())
    })
    .unwrap();
    assert_eq!(report.deleted_blobs, 0);
    assert_eq!(
        blobs::read_blob(&layout.blobs_dir(), &hash).unwrap(),
        b"valid"
    );
    fs::write(&cfg, "[paths]\nhome_dir='peer'").unwrap();
    let peer = config::resolve(Some(cfg)).unwrap();
    peer.ensure_dirs().unwrap();
    assert_eq!(release::largest(&peer).unwrap(), 0);
    assert!(point.exists());
}
