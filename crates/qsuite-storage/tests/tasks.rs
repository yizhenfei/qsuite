#![cfg(feature = "sqlite")]
use qsuite_storage::{Result, StorageError, config::WorkerConfig, tasks::*};
use rusqlite::Connection;

#[test]
fn task_core_secs_accumulate_until_finalized() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    migrate_task_schema(&mut db)?;
    let tx = db.transaction()?;
    let id = TaskStore::create_task_in(
        &tx,
        TaskKind::Seed,
        "seed",
        Some(7),
        TaskPriority::Normal,
        None,
        "0",
    )?;
    let add = |epoch, secs, time| TaskStore::add_task_core_secs_in(&tx, id, epoch, secs, time);
    for secs in [-1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(matches!(
            add(1, secs, "1"),
            Err(StorageError::InvalidInput(_))
        ));
    }
    assert_eq!(add(1, 0.0, "1")?, 0);
    assert!(!tx.prepare("SELECT 1 FROM task_stats")?.exists([])?);
    assert_eq!(add(1, 1.25, "2")?, 1);
    assert_eq!(add(1, 2.0, "3")?, 1);
    assert_eq!(add(2, 0.5, "4")?, 1);
    assert_eq!(add(1, 1.0, "5")?, 0);
    tx.execute("UPDATE task_stats SET is_finalized=1 WHERE task_id=?", [id])?;
    assert_eq!(add(3, 4.0, "6")?, 0);
    let row: (i64, f64, String) = tx.query_row(
        "SELECT last_run_epoch,total_core_secs,updated_at FROM task_stats WHERE task_id=?",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    assert_eq!(row, (2, 3.75, "4".into()));
    Ok(())
}

#[test]
fn migrate_gru_runs_preserves_attempts_and_syncs_tasks() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    migrate_task_schema(&mut db)?;
    let tx = db.transaction()?;
    TaskStore::create_task_in(
        &tx,
        TaskKind::Seed,
        "existing",
        Some(8),
        TaskPriority::Normal,
        None,
        "0",
    )?;
    tx.commit()?;
    db.execute_batch("PRAGMA foreign_keys=ON;
        CREATE TABLE gru_mining_runs(id INTEGER PRIMARY KEY AUTOINCREMENT,study_id INTEGER,
            config_toml TEXT,status TEXT,trials_total INTEGER,trials_completed INTEGER,
            started_at TEXT NOT NULL,updated_at TEXT NOT NULL);
        CREATE INDEX idx_gru ON gru_mining_runs(study_id,id DESC);
        INSERT INTO gru_mining_runs VALUES(1,8,'a','stopped',3,2,'1','2'),(2,8,'b','running',4,1,'3','4');
        CREATE TABLE gru_mining_attempts(id INTEGER PRIMARY KEY,run_id INTEGER NOT NULL
            REFERENCES gru_mining_runs(id) ON DELETE CASCADE,trial_index INTEGER,diagnostic_json TEXT,
            UNIQUE(run_id,trial_index));
        INSERT INTO gru_mining_attempts VALUES(9,1,0,'[1]'),(10,1,1,'[2]'),(11,2,0,'[3]');")?;
    migrate_task_schema(&mut db)?;
    migrate_task_schema(&mut db)?;
    assert!(!db.prepare("PRAGMA foreign_key_check")?.exists([])?);
    let rows = db
        .prepare(
            "SELECT a.id,run_id,trial_index,diagnostic_json,config_toml
        FROM gru_mining_attempts a JOIN gru_mining_runs r ON r.task_id=a.run_id ORDER BY a.id",
        )?
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    assert_eq!(
        rows,
        vec![
            (9, 2, 0, "[1]".into(), "a".into()),
            (10, 2, 1, "[2]".into(), "a".into()),
            (11, 3, 0, "[3]".into(), "b".into())
        ]
    );
    let task = |id| {
        db.query_row(
            "SELECT * FROM tasks WHERE task_id=?",
            [id],
            TaskRecord::from_row,
        )
    };
    assert_eq!(task(1)?.kind, TaskKind::Seed);
    let stopped = task(2)?;
    assert_eq!(stopped.kind, TaskKind::Gru);
    assert_eq!(stopped.progress_unit.as_deref(), Some("试验"));
    assert_eq!(stopped.status, TaskStatus::Cancelled);
    assert_eq!(stopped.created_at, "1");
    assert_eq!(
        (stopped.progress_done, stopped.progress_total),
        (2, Some(3))
    );
    assert_eq!(task(3)?.status, TaskStatus::Running);
    db.execute(
        "UPDATE gru_mining_runs SET trials_completed=2,status='stopped' WHERE task_id=3",
        [],
    )?;
    assert_eq!(task(3)?.status, TaskStatus::Cancelled);
    assert_eq!(task(3)?.progress_done, 2);
    db.execute(
        "UPDATE gru_mining_runs SET status='running' WHERE task_id=2",
        [],
    )?;
    assert_eq!(task(2)?.status, TaskStatus::Running);
    db.execute("UPDATE tasks SET status='cancelled' WHERE task_id=2", [])?;
    assert!(
        db.prepare("SELECT 1 FROM gru_mining_runs WHERE task_id=2 AND status='cancelled'")?
            .exists([])?
    );
    Ok(())
}

#[test]
fn migrate_overlapping_keys_and_preserve_children() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    db.execute_batch("PRAGMA foreign_keys=ON;")?;
    let tables = [
        ("jobs", "job_logs", "job_id", "mining"),
        ("background_tasks", "background_logs", "task_id", "curation"),
        (
            "study_seed_runs",
            "factor_curation_runs",
            "seed_run_id",
            "seed",
        ),
        ("study_combine_runs", "combine_results", "run_id", "combine"),
        ("backtest_tasks", "backtest_results", "task_id", "backtest"),
    ];
    for (parent, child, key, _) in tables {
        db.execute_batch(&format!("CREATE TABLE {parent}(id INTEGER PRIMARY KEY AUTOINCREMENT, status TEXT, title TEXT,created_at TEXT,updated_at TEXT,total_cost TEXT);
 CREATE INDEX idx_{parent} ON {parent}(status,id);
 INSERT INTO {parent} VALUES(1,'running','a','1','2','0.000000000000000001'),(2,'completed','b','3','4','103.100');
 CREATE TABLE {child}({key} INTEGER REFERENCES {parent}(id) ON DELETE CASCADE,artifact TEXT, UNIQUE({key},artifact));
 INSERT INTO {child} VALUES(1,'path/a'),(2,'path/b');"))?;
    }
    db.execute_batch("CREATE TABLE job_rounds(job_id INTEGER REFERENCES jobs(id),cost TEXT);INSERT INTO job_rounds VALUES(2,'0.1200000000000000001');")?;
    migrate_task_schema(&mut db)?;
    migrate_task_schema(&mut db)?;
    for (i, (parent, child, key, kind)) in tables.into_iter().enumerate() {
        let mut stmt=db.prepare(&format!("SELECT p.task_id,t.kind,t.status,p.total_cost,c.artifact FROM {parent} p JOIN tasks t USING(task_id) JOIN {child} c ON c.{key}=p.task_id ORDER BY p.task_id"))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, usize>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(
            rows,
            vec![
                (
                    2 * i + 1,
                    kind.into(),
                    "running".into(),
                    "0.000000000000000001".into(),
                    "path/a".into()
                ),
                (
                    2 * i + 2,
                    kind.into(),
                    "completed".into(),
                    "103.100".into(),
                    "path/b".into()
                )
            ]
        );
        assert!(db.prepare("SELECT 1 FROM pragma_foreign_key_list(?) WHERE \"table\"='tasks' AND \"from\"='task_id'")?.exists([parent])?);
    }
    assert_eq!(
        db.query_row("SELECT count(*) FROM tasks", [], |r| r.get::<_, i64>(0))?,
        10
    );
    assert!(
        db.prepare("SELECT 1 FROM job_rounds WHERE job_id=2 AND cost='0.1200000000000000001'")?
            .exists([])?
    );
    assert!(!db.prepare("PRAGMA foreign_key_check")?.exists([])?);
    assert!(
        !db.prepare("SELECT 1 FROM sqlite_temp_schema WHERE name LIKE 'task_%'")?
            .exists([])?
    );
    Ok(())
}
#[test]
fn orphan_rolls_back_all_tables() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    db.execute_batch("PRAGMA foreign_keys=OFF;CREATE TABLE jobs(id INTEGER PRIMARY KEY,title TEXT);INSERT INTO jobs VALUES(1,'ok');
 CREATE TABLE backtest_tasks(id INTEGER PRIMARY KEY,title TEXT);CREATE TABLE results(task_id INTEGER REFERENCES backtest_tasks(id));INSERT INTO results VALUES(9);PRAGMA foreign_keys=ON;")?;
    assert!(migrate_task_schema(&mut db).is_err());
    assert!(db.prepare("SELECT id FROM jobs")?.exists([])?);
    assert!(
        !db.prepare("SELECT 1 FROM sqlite_schema WHERE name='tasks'")?
            .exists([])?
    );
    assert!(db.pragma_query_value(None, "foreign_keys", |r| r.get::<_, bool>(0))?);
    Ok(())
}
#[test]
fn claim_and_checkpoint_fences() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    migrate_task_schema(&mut db)?;
    let tx = db.transaction()?;
    use TaskPriority::*;
    for (idx, (priority, time)) in [(Low, "0"), (High, "2"), (High, "1"), (High, "1")]
        .into_iter()
        .enumerate()
    {
        TaskStore::create_task_in(
            &tx,
            TaskKind::Seed,
            "seed",
            Some(7 + idx as i64),
            priority,
            None,
            time,
        )?;
    }
    let t = TaskStore::claim_next_task_in(&tx, 1, "3")?.unwrap();
    assert_eq!((t.task_id, t.state_version, t.run_epoch), (3, 2, 1));
    assert!(TaskStore::claim_next_task_in(&tx, 1, "3")?.is_none());
    let mut cp = TaskCheckpoint {
        task_id: 3,
        schema_version: 1,
        commit_seq: 1,
        cursor_json: "{}".into(),
        snapshot_ref: None,
        artifact_refs: None,
        updated_at: "4".into(),
    };
    assert!(TaskStore::upsert_checkpoint_in(&tx, 1, &cp)?);
    cp.cursor_json = "changed".into();
    assert!(!TaskStore::upsert_checkpoint_in(&tx, 1, &cp)?);
    assert_eq!(
        TaskStore::get_checkpoint_in(&tx, 3)?.unwrap().cursor_json,
        "{}"
    );
    cp.commit_seq = 3;
    assert!(TaskStore::upsert_checkpoint_in(&tx, 1, &cp).is_err());
    cp.commit_seq = 2;
    assert!(TaskStore::upsert_checkpoint_in(&tx, 0, &cp).is_err());
    assert!(matches!(
        TaskStore::transition_task_state_in(&tx, 3, 1, TaskStatus::Completed, "4"),
        Err(StorageError::TaskConflict(3))
    ));
    for (version, status) in [
        (2, TaskStatus::Pausing),
        (3, TaskStatus::Paused),
        (4, TaskStatus::Queued),
    ] {
        TaskStore::transition_task_state_in(&tx, 3, version, status, "5")?;
    }
    for id in [4, 2, 3, 1] {
        let t = TaskStore::claim_next_task_in(&tx, 4, "6")?.unwrap();
        assert_eq!(t.task_id, id);
    }
    assert!(TaskStore::upsert_checkpoint_in(&tx, 1, &cp).is_err());
    assert!(TaskStore::upsert_checkpoint_in(&tx, 2, &cp)?);
    Ok(())
}
#[test]
fn rollup_retention_and_alert_history() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    migrate_task_schema(&mut db)?;
    let tx = db.transaction()?;
    for minute in [1, 2] {
        let m = WorkerMetricBucket {
            granularity: "1m".into(),
            worker_id: "local".into(),
            worker_kind: "local".into(),
            bucket_utc: format!("2026-12-01T00:0{minute}:00Z"),
            sample_secs: 30,
            capacity_thread_secs: 60.,
            busy_thread_secs: 40.,
            remaining_core_secs_weighted: 4.,
            inflight_chunks_peak: minute,
            memory_used_mb_peak: 4 - minute,
            memory_limit_mb: 512,
            cache_hits: 1,
            cache_requests: 3,
            memory_wait_ms: 5,
            completed_core_secs: 6.,
        };
        TaskStore::upsert_worker_metric_in(&tx, &m)?;
    }
    TaskStore::rollup_worker_metrics_1m_to_1h_in(&tx, "2026-12-01T01:00:00Z")?;
    assert_eq!(
        TaskStore::cleanup_worker_metrics_in(&tx, "2026-12-03T00:00:00Z")?,
        2
    );
    assert!(tx.prepare("SELECT 1 FROM worker_metrics WHERE granularity='1h' AND sample_secs=60 AND capacity_thread_secs=120 AND busy_thread_secs=80 AND remaining_core_secs_weighted=8 AND inflight_chunks_peak=2 AND memory_used_mb_peak=3 AND cache_hits=2 AND cache_requests=6 AND memory_wait_ms=10 AND completed_core_secs=12")?.exists([])?);
    assert_eq!(
        TaskStore::cleanup_worker_metrics_in(&tx, "2026-12-09T00:00:00Z")?,
        1
    );
    let mut a = SystemAlert {
        alert_id: 0,
        target_kind: "worker".into(),
        target_id: "a".into(),
        alert_reason: "worker_offline".into(),
        severity: "error".into(),
        status: "active".into(),
        occurrence_count: 1,
        first_seen_at: "1".into(),
        last_seen_at: "2".into(),
        resolved_at: None,
        detail_json: None,
    };
    for status in ["active", "active", "resolved", "active"] {
        a.status = status.into();
        TaskStore::upsert_or_resolve_alert_in(&tx, &a)?;
    }
    assert!(
        tx.prepare("SELECT 1 FROM system_alerts WHERE status='resolved' AND occurrence_count=2")?
            .exists([])?
    );
    assert!(
        tx.prepare("SELECT 1 FROM system_alerts WHERE status='active' AND occurrence_count=1")?
            .exists([])?
    );
    Ok(())
}
#[test]
fn worker_config() {
    let old: WorkerConfig = toml::from_str("field_cache_mb=512\ndedup_panel_cache_mb=0").unwrap();
    assert!(old.local_enabled);
    assert_eq!(old.memory_limit_mb, None);
    assert_eq!(old.field_cache_mb, Some(512));
    assert_eq!(old.dedup_panel_cache_mb, Some(0));
    let new: WorkerConfig = toml::from_str("local_enabled=false\nmemory_limit_mb=1024").unwrap();
    assert!(!new.local_enabled);
    assert_eq!(new.memory_limit_mb, Some(1024));
    assert_eq!(new.field_cache_mb, None);
}

#[test]
fn shared_claim_and_event_cursor() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    db.execute_batch("CREATE TABLE jobs(id INTEGER PRIMARY KEY,title TEXT,status TEXT,created_at TEXT,updated_at TEXT);
        INSERT INTO jobs VALUES(7,'mining','queued','1','1');")?;
    migrate_task_schema(&mut db)?;
    let tx = db.transaction()?;
    let task = TaskStore::claim_next_task_in(&tx, 1, "2")?.unwrap();
    assert_eq!(task.task_id, 7);
    assert!(
        tx.prepare("SELECT 1 FROM jobs WHERE task_id=7 AND status='running'")?
            .exists([])?
    );
    let event = TaskEvent {
        event_id: 0,
        task_id: 7,
        run_epoch: 1,
        event_kind: "status_changed".into(),
        actor: None,
        from_status: Some(TaskStatus::Queued),
        to_status: Some(TaskStatus::Running),
        stage: None,
        wait_reason: None,
        detail_json: None,
        created_at: "2".into(),
    };
    let first = TaskStore::append_task_event_in(&tx, &event)?;
    let second = TaskStore::append_task_event_in(&tx, &event)?;
    assert_eq!(
        TaskStore::list_task_events_in(&tx, 7, first, 1)?[0].event_id,
        second
    );
    tx.execute("UPDATE jobs SET status='completed' WHERE task_id=7", [])?;
    let done = TaskStore::get_task_in(&tx, 7)?.unwrap();
    assert_eq!(
        (done.status, done.run_epoch, done.state_version),
        (TaskStatus::Completed, 1, 3)
    );
    Ok(())
}

#[test]
fn factor_set_task_extension_and_kind() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    db.execute_batch("PRAGMA foreign_keys=ON")?;
    migrate_task_schema(&mut db)?;
    assert!(
        !db.prepare("SELECT 1 FROM sqlite_schema WHERE name='study_factor_set_tasks'")?
            .exists([])?
    );
    db.execute_batch(
        "CREATE TABLE studies(id INTEGER PRIMARY KEY);
    CREATE TABLE study_factor_sets(id INTEGER PRIMARY KEY);
    INSERT INTO studies VALUES(1); INSERT INTO study_factor_sets VALUES(2);",
    )?;
    migrate_task_schema(&mut db)?;
    migrate_task_schema(&mut db)?;
    let tx = db.transaction()?;
    let task = TaskStore::create_task_in(
        &tx,
        TaskKind::FactorSet,
        "set",
        Some(1),
        TaskPriority::Normal,
        None,
        "0",
    )?;
    tx.execute("INSERT INTO study_factor_set_tasks VALUES(?,1,2,1)", [task])?;
    assert_eq!(
        tx.query_row(
            "SELECT kind FROM tasks WHERE task_id=? AND kind='factor_set'",
            [task],
            |r| r.get::<_, TaskKind>(0)
        )?,
        TaskKind::FactorSet
    );
    tx.execute("DELETE FROM study_factor_sets", [])?;
    assert!(
        !tx.prepare("SELECT 1 FROM study_factor_set_tasks")?
            .exists([])?
    );
    Ok(())
}

#[test]
fn write_tx_fence_blocks_mutating_but_allows_finalizing_on_cancelling() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let pool = qsuite_storage::sqlite::SqlitePool::open_with_init(
        dir.path().join("fence.db"),
        &Default::default(),
        2,
        migrate_task_schema,
    )?;
    let task_id = pool.write_tx(|tx| {
        let id = TaskStore::create_task_in(
            tx,
            TaskKind::Mining,
            "m",
            Some(1),
            TaskPriority::Normal,
            None,
            "0",
        )?;
        TaskStore::claim_next_task_in(tx, 4, "1")?;
        TaskStore::transition_task_state_in(tx, id, 2, TaskStatus::Cancelling, "2")?;
        Ok::<_, StorageError>(id)
    })?;
    let scoped = pool.for_task(task_id, 1);
    assert!(matches!(
        scoped.write_tx(|tx| {
            tx.execute("UPDATE tasks SET stage='bad' WHERE task_id=?", [task_id])?;
            Ok::<_, StorageError>(())
        }),
        Err(StorageError::Sqlite(rusqlite::Error::QueryReturnedNoRows))
    ));
    scoped.write_tx_finalizing(|tx| {
        tx.execute(
            "UPDATE tasks SET stage='finalized' WHERE task_id=?",
            [task_id],
        )?;
        Ok::<_, StorageError>(())
    })?;
    let stage: String =
        pool.read()
            .query_row("SELECT stage FROM tasks WHERE task_id=?", [task_id], |r| {
                r.get(0)
            })?;
    assert_eq!(stage, "finalized");
    // Once terminal (cancelled), even write_tx_finalizing must be fenced.
    pool.write_tx(|tx| {
        TaskStore::transition_task_state_in(tx, task_id, 3, TaskStatus::Cancelled, "3")?;
        Ok::<_, StorageError>(())
    })?;
    assert!(matches!(
        scoped.write_tx_finalizing(|tx| {
            tx.execute("UPDATE tasks SET stage='late' WHERE task_id=?", [task_id])?;
            Ok::<_, StorageError>(())
        }),
        Err(StorageError::Sqlite(rusqlite::Error::QueryReturnedNoRows))
    ));
    Ok(())
}

#[test]
fn persistent_snapshot_pinning_and_fail_closed_gc_queries() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    migrate_task_schema(&mut db)?;
    let tx = db.transaction()?;
    let task_id = TaskStore::create_task_in(
        &tx,
        TaskKind::Backtest,
        "bt",
        None,
        TaskPriority::Normal,
        None,
        "1",
    )?;
    let claimed = TaskStore::claim_next_task_in(&tx, 1, "2")?.unwrap();
    assert_eq!(claimed.task_id, task_id);
    let v1 = "A".repeat(64);
    let v1_lower = v1.to_ascii_lowercase();
    let v2 = "b".repeat(64);

    // Invalid manifest ID and stale run_epoch fail closed.
    assert!(matches!(
        TaskStore::bind_task_snapshot_in(&tx, task_id, claimed.run_epoch, "not-hex", "{}", "3"),
        Err(StorageError::InvalidSnapshotPin(_))
    ));
    assert!(matches!(
        TaskStore::bind_task_snapshot_in(&tx, task_id, claimed.run_epoch + 1, &v1, "{}", "3"),
        Err(StorageError::TaskConflict(_))
    ));

    // Initial bind normalizes lowercase, writes commit_seq=1, and logs snapshot_bound.
    let bound = TaskStore::bind_task_snapshot_in(
        &tx,
        task_id,
        claimed.run_epoch,
        &v1,
        r#"{"segment":1}"#,
        "3",
    )?;
    assert_eq!(bound, v1_lower);
    let cp = TaskStore::get_checkpoint_in(&tx, task_id)?.unwrap();
    assert_eq!(cp.snapshot_ref.as_deref(), Some(v1_lower.as_str()));
    assert_eq!(cp.commit_seq, 1);
    assert_eq!(cp.cursor_json, r#"{"segment":1}"#);

    // Repeated bind is idempotent and does not emit a duplicate snapshot_bound event.
    assert_eq!(
        TaskStore::bind_task_snapshot_in(&tx, task_id, claimed.run_epoch, &v2, "{}", "4")?,
        v1_lower
    );
    let events: i64 = tx.query_row(
        "SELECT count(*) FROM task_events WHERE task_id=? AND event_kind='snapshot_bound'",
        [task_id],
        |r| r.get(0),
    )?;
    assert_eq!(events, 1);

    // Upsert with snapshot_ref=None preserves existing pin; changing pin is rejected.
    let mut next_cp = TaskCheckpoint {
        commit_seq: 2,
        cursor_json: r#"{"segment":1,"step":2}"#.into(),
        snapshot_ref: None,
        ..cp.clone()
    };
    assert!(TaskStore::upsert_checkpoint_in(
        &tx,
        claimed.run_epoch,
        &next_cp
    )?);
    assert_eq!(
        TaskStore::get_checkpoint_in(&tx, task_id)?
            .unwrap()
            .snapshot_ref
            .as_deref(),
        Some(v1_lower.as_str())
    );
    next_cp.commit_seq = 3;
    next_cp.snapshot_ref = Some(v2.clone());
    assert!(matches!(
        TaskStore::upsert_checkpoint_in(&tx, claimed.run_epoch, &next_cp),
        Err(StorageError::TaskConflict(_))
    ));

    // Active task is returned by persistent_pinned_manifests_in.
    assert_eq!(
        TaskStore::persistent_pinned_manifests_in(&tx)?,
        std::collections::HashSet::from([v1_lower.clone()])
    );

    // Terminal task releases persistent pin protection.
    TaskStore::transition_task_state_in(
        &tx,
        task_id,
        claimed.state_version,
        TaskStatus::Completed,
        "5",
    )?;
    assert!(TaskStore::persistent_pinned_manifests_in(&tx)?.is_empty());

    // Fail closed on malformed snapshot_ref and unknown task status.
    let bad_task = TaskStore::create_task_in(
        &tx,
        TaskKind::Seed,
        "bad",
        None,
        TaskPriority::Normal,
        None,
        "6",
    )?;
    tx.execute(
        "INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,snapshot_ref,cursor_json,updated_at)
         VALUES(?1,1,1,'corrupt-ref','{}','6')",
        [bad_task],
    )?;
    assert!(matches!(
        TaskStore::persistent_pinned_manifests_in(&tx),
        Err(StorageError::InvalidSnapshotPin(_))
    ));
    tx.execute(
        "UPDATE task_checkpoints SET snapshot_ref=?1 WHERE task_id=?2",
        rusqlite::params![v2, bad_task],
    )?;
    tx.execute(
        "UPDATE tasks SET status='bogus_status' WHERE task_id=?1",
        [bad_task],
    )?;
    assert!(matches!(
        TaskStore::persistent_pinned_manifests_in(&tx),
        Err(StorageError::InvalidSnapshotPin(_))
    ));
    Ok(())
}
