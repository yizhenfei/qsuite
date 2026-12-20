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
fn task_migrations_are_versioned_and_cancel_task_follows_state_machine() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    migrate_task_schema(&mut db)?;
    migrate_task_schema(&mut db)?;
    let ver: i64 = db.query_row(
        "SELECT max(version) FROM schema_migrations WHERE namespace='tasks'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(ver, TASK_MIGRATIONS.len() as i64);

    let tx = db.transaction()?;
    let queued = TaskStore::create_task_in(
        &tx,
        TaskKind::Backtest,
        "q",
        Some(1),
        TaskPriority::Normal,
        None,
        "1",
    )?;
    let running = TaskStore::create_task_in(
        &tx,
        TaskKind::SegmentEval,
        "r",
        Some(1),
        TaskPriority::Normal,
        None,
        "2",
    )?;
    let claimed = TaskStore::claim_next_task_in(&tx, 2, "3")?.unwrap();
    assert_eq!(claimed.task_id, queued);
    let claimed2 = TaskStore::claim_next_task_in(&tx, 2, "3")?.unwrap();
    assert_eq!(claimed2.task_id, running);
    assert_eq!(claimed2.kind, TaskKind::SegmentEval);

    // Running -> Cancelling (idempotent on repeat), never jumps straight to Cancelled.
    let c1 = TaskStore::cancel_task_in(&tx, running, None, Some("stop"), None, "4")?;
    assert_eq!(c1.status, TaskStatus::Cancelling);
    assert_eq!(c1.error_message.as_deref(), Some("stop"));
    assert_eq!(
        TaskStore::cancel_task_in(&tx, running, None, None, None, "5")?.status,
        TaskStatus::Cancelling
    );

    // Paused -> Cancelled immediately; stale expected_version conflicts.
    let p1 = TaskStore::create_task_in(
        &tx,
        TaskKind::Curation,
        "p",
        None,
        TaskPriority::Normal,
        None,
        "6",
    )?;
    assert!(matches!(
        TaskStore::cancel_task_in(&tx, p1, Some(99), None, None, "7"),
        Err(StorageError::TaskConflict(_))
    ));
    let cancelled = TaskStore::cancel_task_in(&tx, p1, Some(1), None, Some("user_stopped"), "7")?;
    assert_eq!(cancelled.status, TaskStatus::Cancelled);
    assert_eq!(cancelled.stop_reason.as_deref(), Some("user_stopped"));
    // Completed conflicts.
    let done = TaskStore::transition_task_state_in(
        &tx,
        queued,
        claimed.state_version,
        TaskStatus::Completed,
        "8",
    )?;
    assert!(matches!(
        TaskStore::cancel_task_in(&tx, done.task_id, None, None, None, "9"),
        Err(StorageError::TaskConflict(_))
    ));
    Ok(())
}

#[test]
fn segment_eval_claim_skips_tasks_blocked_by_predecessor_combine_run() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    migrate_task_schema(&mut db)?;
    db.execute_batch(
        "CREATE TABLE study_combine_runs(task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id), study_id INTEGER NOT NULL);
         CREATE TABLE study_segment_eval_tasks(task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id), study_id INTEGER NOT NULL, segment_seq INTEGER NOT NULL, after_combine_task_id INTEGER NOT NULL);",
    )?;
    let tx = db.transaction()?;
    let combine = TaskStore::create_task_in(
        &tx,
        TaskKind::Combine,
        "combine",
        Some(1),
        TaskPriority::Low,
        None,
        "1",
    )?;
    let seg_eval = TaskStore::create_task_in(
        &tx,
        TaskKind::SegmentEval,
        "seg",
        Some(1),
        TaskPriority::High,
        None,
        "2",
    )?;
    let unrelated = TaskStore::create_task_in(
        &tx,
        TaskKind::Backtest,
        "bt",
        Some(1),
        TaskPriority::Low,
        None,
        "3",
    )?;
    tx.execute("INSERT INTO study_combine_runs VALUES(?, 1)", [combine])?;
    tx.execute(
        "INSERT INTO study_segment_eval_tasks VALUES(?, 1, 2, ?)",
        [seg_eval, combine],
    )?;
    // Even with High priority, segment_eval must wait while predecessor combine is queued/running/paused.
    let first = TaskStore::claim_next_task_in(&tx, 1, "4")?.unwrap();
    assert_eq!(first.task_id, combine);
    TaskStore::transition_task_state_in(
        &tx,
        combine,
        first.state_version,
        TaskStatus::Completed,
        "5",
    )?;
    let second = TaskStore::claim_next_task_in(&tx, 1, "6")?.unwrap();
    assert_eq!(second.task_id, seg_eval);
    let third = TaskStore::claim_next_task_in(&tx, 2, "7")?.unwrap();
    assert_eq!(third.task_id, unrelated);
    Ok(())
}

#[test]
fn convergence_helpers_drop_legacy_triggers_and_verify_except() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    migrate_task_schema(&mut db)?;
    db.execute_batch(
        "CREATE TABLE gru_mining_runs(id INTEGER PRIMARY KEY, study_id INTEGER, status TEXT, trials_total INTEGER, trials_completed INTEGER, started_at TEXT, updated_at TEXT);
         INSERT INTO gru_mining_runs VALUES(5, 2, 'stopped', 3, 2, '1', '2');
         CREATE TRIGGER checkpoint_gru_mining_runs AFTER UPDATE OF trials_completed ON gru_mining_runs BEGIN SELECT 1; END;
         CREATE TRIGGER sync_task_gru_mining_runs AFTER UPDATE OF status ON tasks BEGIN SELECT 1; END;",
    )?;
    let tx = db.transaction()?;
    drop_legacy_task_triggers_in(&tx)?;
    assert!(!tx
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name IN ('checkpoint_gru_mining_runs','sync_task_gru_mining_runs')")?
        .exists([])?);
    let allocated = ensure_global_task_ids_in(
        &tx,
        "gru_mining_runs",
        "gru",
        "'GRU #'||b.id",
        "b.study_id",
        "CASE WHEN b.status='stopped' THEN 'cancelled' ELSE b.status END",
        "NULL",
        "b.trials_completed",
        "b.trials_total",
        "'试验'",
        "NULL",
        "NULL",
        "b.started_at",
        "b.started_at",
        "NULL",
        "b.updated_at",
    )?;
    assert!(allocated);
    verify_bidirectional_except_in(
        &tx,
        "gru_test",
        "SELECT m.task_id, b.study_id FROM gru_mining_runs b JOIN _conv_id_map m ON m.old_id=b.id",
        "SELECT task_id, study_id FROM tasks WHERE kind='gru'",
    )?;
    assert!(verify_bidirectional_except_in(&tx, "gru_mismatch", "SELECT 1", "SELECT 2",).is_err());
    verify_foreign_keys_in(&tx)?;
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
    migrate_task_schema(&mut db)?;
    let tx = db.transaction()?;
    let id = TaskStore::create_task_in(
        &tx,
        TaskKind::Mining,
        "mining",
        None,
        TaskPriority::Normal,
        None,
        "1",
    )?;
    let task = TaskStore::claim_next_task_in(&tx, 1, "2")?.unwrap();
    assert_eq!(task.task_id, id);
    assert_eq!(task.status, TaskStatus::Running);
    let event = TaskEvent {
        event_id: 0,
        task_id: id,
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
        TaskStore::list_task_events_in(&tx, id, first, 1)?[0].event_id,
        second
    );
    let done = TaskStore::transition_task_state_in(
        &tx,
        id,
        task.state_version,
        TaskStatus::Completed,
        "3",
    )?;
    assert_eq!(
        (done.status, done.run_epoch, done.state_version),
        (TaskStatus::Completed, 1, 3)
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
