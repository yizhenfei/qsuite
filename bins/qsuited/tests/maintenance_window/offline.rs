use super::*;
use qsuite_storage::tasks::TaskStore;
use rusqlite::{Connection, config::DbConfig};
use std::io::{Seek, SeekFrom};

fn writer(home: &Home) -> Connection {
    let db = sqlite::open_read_write(&home.db, &Default::default()).unwrap();
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    db.execute_batch("PRAGMA wal_autocheckpoint=0; PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    db
}

fn seed_wal(home: &Home) {
    writer(home)
        .execute(
            "INSERT INTO settings VALUES ('last_commit','8','2026-01-01')",
            [],
        )
        .unwrap();
    assert!(home.db.with_extension("db-wal").metadata().unwrap().len() > 32);
    assert!(home.db.with_extension("db-shm").exists());
}

#[tokio::test]
async fn offline_evidence_precedes_sqlite_and_cannot_be_reset_on_reboot() {
    let home = Home::new().await;
    seed_wal(&home);
    let pin = home.database_digest();
    let wal = home.db.with_extension("db-wal");
    let shm = home.db.with_extension("db-shm");
    let saved = home.db.with_extension("aside");
    let original_wal = fs::read(&wal).unwrap();
    let modified = wal.metadata().unwrap().modified().unwrap();
    let mut edited = original_wal.clone();
    *edited.last_mut().unwrap() ^= 1;
    let rewrite = |bytes: &[u8]| {
        fs::write(&wal, bytes).unwrap();
        fs::File::open(&wal)
            .unwrap()
            .set_modified(modified)
            .unwrap();
    };
    // Same inode, size and mtime as the offline receipt. Only the streamed
    // WAL digest distinguishes these bytes before the first SQLite read.
    rewrite(&edited);
    assert!(!home.prepare(&pin).status.success());
    assert_eq!(fs::read(&wal).unwrap(), edited);
    rewrite(&original_wal);
    fs::rename(&shm, &saved).unwrap();
    assert!(!home.prepare(&pin).status.success());
    assert!(!shm.exists());
    fs::rename(&saved, &shm).unwrap();
    fs::rename(&wal, &saved).unwrap();
    fs::rename(&shm, home.db.with_extension("index")).unwrap();
    assert!(!home.prepare(&pin).status.success());
    assert!(!wal.exists() && !shm.exists());
    fs::rename(&saved, &wal).unwrap();
    fs::rename(home.db.with_extension("index"), &shm).unwrap();
    assert!(home.prepare(&pin).status.success());
    let mut daemon = home.start();
    assert_eq!(home.status("held").await["database_sha256"], pin);
    daemon.kill().await.unwrap();
    let original = fs::read_to_string(&home.config).unwrap();
    let missing = original
        .lines()
        .filter(|s| !s.starts_with("# database "))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(&home.config, missing).unwrap();
    assert!(!exited(&mut home.start()).await);
    fs::write(&home.config, original).unwrap();
    fs::rename(&wal, &saved).unwrap();
    fs::rename(&shm, home.db.with_extension("index")).unwrap();
    assert!(!home.prepare(&home.database_digest()).status.success());
    assert!(!exited(&mut home.start()).await);
    assert!(!wal.exists() && !shm.exists());
    assert_eq!(fs::read(&saved).unwrap(), original_wal);
    assert!(TcpStream::connect(home.http).is_err());
}

#[tokio::test]
async fn held_rejects_disappearance_substitution_and_same_inode_changes_after_issuance() {
    for case in [
        "pair",
        "wal",
        "shm",
        "main",
        "replace-wal",
        "replace-shm",
        "replace-main",
        "edit-wal",
        "edit-shm",
        "edit-main",
    ] {
        let home = Home::new().await;
        seed_wal(&home);
        home.arm();
        let mut daemon = home.start();
        let status = home.status("held").await;
        let proof = home.proof("activate");
        let path = match case.rsplit('-').next().unwrap() {
            "main" => home.db.clone(),
            "shm" => home.db.with_extension("db-shm"),
            _ => home.db.with_extension("db-wal"),
        };
        let saved = home.db.with_extension("moved");
        if case.starts_with("edit-") {
            let id = inode(&path);
            let mut f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            let time = f.metadata().unwrap().modified().unwrap();
            let mut byte = [0];
            f.seek(SeekFrom::End(-1)).unwrap();
            f.read_exact(&mut byte).unwrap();
            f.seek(SeekFrom::End(-1)).unwrap();
            f.write_all(&[byte[0] ^ 1]).unwrap();
            f.set_modified(time).unwrap();
            assert_eq!(id, inode(&path));
        } else {
            fs::rename(&path, &saved).unwrap();
            if case == "pair" {
                fs::rename(
                    home.db.with_extension("db-shm"),
                    home.db.with_extension("index"),
                )
                .unwrap();
            } else if case.starts_with("replace-") {
                fs::copy(&saved, &path).unwrap();
                assert_ne!(inode(&path), inode(&saved));
            }
        }
        let observe = || {
            [
                home.db.clone(),
                home.db.with_extension("db-wal"),
                home.db.with_extension("db-shm"),
            ]
            .map(|p| fs::read(p).ok())
        };
        let damaged = observe();
        assert!(!home.ctl(&["status"], &[]).status.success(), "{case}");
        assert!(
            !home.apply("activate", &status, &proof).status.success(),
            "{case}"
        );
        assert!(
            !home
                .ctl(&["status", "--issue-for", "activate"], &[])
                .status
                .success(),
            "{case}"
        );
        assert!(damaged == observe(), "{case}");
        assert!(TcpStream::connect(home.http).is_err() && TcpStream::connect(home.rpc).is_err());
        assert!(home.cloud.lock().unwrap().is_empty());
        assert!(daemon.try_wait().unwrap().is_none());
        daemon.kill().await.unwrap();
        assert!(!exited(&mut home.start()).await, "{case}");
        assert!(damaged == observe(), "{case}");
    }
}

#[tokio::test]
async fn final_http_commit_and_metering_survive_wal_activation_and_next_restart_once() {
    let home = Home::new().await;
    let db = writer(&home);
    db.execute("UPDATE tasks SET status='paused',run_epoch=6,state_version=state_version+1 WHERE task_id IN (?1,?2)",
        [home.job, home.gp]).unwrap();
    db.execute("UPDATE jobs SET max_waves=1 WHERE task_id=?", [home.job])
        .unwrap();
    drop(db);
    let mut old = home.start();
    home.status("active").await;
    let mut meter = writer(&home);
    let mut accepted = TcpStream::connect(home.http).unwrap();
    accepted
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let body = br#"{"id":"last-provider","name":"last-provider","protocol":"openai_compat","endpoint":"http://127.0.0.1:1","sort_order":5}"#;
    write!(accepted, "POST /api/llm/providers HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nConnection: close\r\nExpect: 100-continue\r\nContent-Length: {}\r\n\r\n",home.http,body.len()).unwrap();
    let mut interim = [0; 25];
    accepted.read_exact(&mut interim).unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    assert!(
        Command::new("kill")
            .args(["-TERM", &old.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    timeout(Duration::from_secs(5), async {
        while TcpStream::connect(home.http).is_ok() {
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert!(old.try_wait().unwrap().is_none());
    let tx = meter.transaction().unwrap();
    tx.execute("UPDATE tasks SET status='running',run_epoch=7,state_version=state_version+1 WHERE task_id=?", [home.job]).unwrap();
    tx.execute(
        "UPDATE jobs SET waves_completed=1 WHERE task_id=?",
        [home.job],
    )
    .unwrap();
    assert_eq!(
        TaskStore::add_task_core_secs_in(&tx, home.job, 7, 8.0, "2026-01-01T00:00:00Z").unwrap(),
        1
    );
    tx.commit().unwrap();
    accepted.write_all(body).unwrap();
    let mut answer = String::new();
    accepted.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 201"), "{answer}");
    assert!(exited(&mut old).await);
    drop(meter);
    let state = |db: &Connection| {
        db.query_row(
        "SELECT status,run_epoch,total_core_secs=8,is_finalized,
          (SELECT count(*) FROM llm_providers WHERE id='last-provider'),
          (SELECT count(*) FROM task_events WHERE task_id=?1 AND from_status='running' AND to_status='queued' AND run_epoch>=8)
         FROM tasks JOIN task_stats USING(task_id) WHERE task_id=?1",
        [home.job],|r|Ok((r.get::<_,String>(0)?, r.get::<_,i64>(1)?,r.get::<_,bool>(2)?,r.get::<_,bool>(3)?,r.get::<_,i64>(4)?,r.get::<_,i64>(5)?))
    ).unwrap()
    };
    let main = home.db.with_extension("main");
    fs::copy(&home.db, &main).unwrap();
    assert_eq!(
        state(&Connection::open(main).unwrap()),
        ("paused".into(), 6, false, false, 0, 0)
    );
    let before = home.snapshot();
    let pin = home.database_digest();
    assert!(home.prepare(&pin).status.success());
    let mut held = home.start();
    let first = home.status("held").await;
    assert_eq!(first["database_sha256"], pin);
    held.kill().await.unwrap();
    let mut daemon = home.start();
    let second = home.status("held").await;
    assert_ne!(first["instance_id"], second["instance_id"]);
    assert!(home.snapshot() == before);
    home.change("activate", &second);
    let active = home.status("active").await;
    home.change("finish", &active);
    let expected = ("completed".into(), 9, true, true, 1, 1);
    let db = sqlite::open_read_only(&home.db, &Default::default()).unwrap();
    timeout(Duration::from_secs(10), async {
        while state(&db).0 != "completed" {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state(&db), expected);
    home.change("drain", &active);
    assert!(exited(&mut daemon).await);
    drop(db);
    home.arm();
    let mut reboot = home.start();
    let current = home.status("held").await;
    home.change("activate", &current);
    home.status("active").await;
    let db = sqlite::open_read_only(&home.db, &Default::default()).unwrap();
    assert_eq!(state(&db), expected);
    reboot.kill().await.unwrap();
}
