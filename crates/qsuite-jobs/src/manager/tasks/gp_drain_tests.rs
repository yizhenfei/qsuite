use super::*;
use qsuite_factor_service::{CreateGpMiningRunInput, CreateMiningArenaInput};
use qsuite_factor_types::gp::GpMineConfig;
use qsuite_storage::PathSource;
use std::task::{Context, Waker};

mod seen_hashes_tests;

#[expect(
    dead_code,
    reason = "reuse the long offline market without building the CLI"
)]
#[path = "../../../../../bins/qsuited/tests/support/workbench.rs"]
mod workbench;
#[path = "../../../tests/common/worker.rs"]
mod worker;

fn fixture() -> (tempfile::TempDir, TaskManager, i64) {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
    let mut config = JobsConfig::new(layout);
    config.worker.local_enabled = true;
    config.worker.compute_threads = Some(2);
    config.qworker_bin = worker::binary();
    let manager = TaskManager::new(config).unwrap();
    let arena = manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            name: "drain",
            market: "cn_a",
            bar_interval: "1d",
            exec_price: "open",
            universe: "all-stock",
            benchmark: "000300.SH",
            start_date: "2024-01-04",
            end_date: "2024-06-18",
            neutralize: "none",
            ic_horizon: Some(5),
            ..Default::default()
        })
        .unwrap();
    (dir, manager, arena.id)
}

fn submit(tx: &Transaction<'_>, arena: i64) -> Result<i64> {
    let mut config = GpMineConfig::default();
    config.evolution.population_size = 12;
    config.evolution.generations = 1;
    Ok(FactorService::create_gp_mining_run_in(
        tx,
        CreateGpMiningRunInput {
            mining_arena_id: arena,
            name: "first batch",
            config: &config,
            submitted_by: None,
        },
    )?
    .task_id)
}

#[tokio::test]
async fn drain_precedes_a_claim_waiting_for_the_writer() {
    let (_dir, manager, arena) = fixture();
    let (stop, shutdown) = watch::channel(false);
    let mut dispatch = Box::pin(manager.dispatch(shutdown, false));
    let id = manager
        .db_pool()
        .write_tx(|tx| {
            // The outer loop has already checked shutdown and spawned the blocking claim.
            assert!(
                dispatch
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            stop.send_replace(true);
            submit(tx, arena)
        })
        .unwrap();
    dispatch.await.unwrap();
    let task = manager.task(id).unwrap();
    assert_eq!((task.status, task.run_epoch), (Queued, 0));
    let db = manager.db_pool().read();
    assert!(
        !db.prepare(
            "SELECT 1 FROM task_stats WHERE task_id=?1
        UNION ALL SELECT 1 FROM task_checkpoints WHERE task_id=?1
        UNION ALL SELECT 1 FROM task_events WHERE task_id=?1 AND to_status='running'"
        )
        .unwrap()
        .exists([id])
        .unwrap()
    );
}

// Hold the writer across the first poll to keep the engine before its first progress
// update until the already claimed task sees the stop signal.
async fn drain_after_claim(manager: &TaskManager, arena: i64) -> TaskCheckpoint {
    let task = manager
        .db_pool()
        .write_tx(|tx| {
            let id = submit(tx, arena)?;
            let task = TaskStore::claim_next_task_in(tx, 1, &now())?.unwrap();
            assert_eq!(task.task_id, id);
            Ok::<_, JobsError>(task)
        })
        .unwrap();
    let (_send, rx) = watch::channel(ControlSignal::Run);
    let (_stop, shutdown) = watch::channel(true);
    let ctx = TaskContext {
        started: std::time::Instant::now(),
        task: task.clone(),
        manager: TaskManager {
            inner: manager.inner.clone(),
            store: manager.store.scoped(task.task_id, task.run_epoch),
            control: Some(rx),
            observation_claim: None,
        },
        shutdown,
    };
    let mut run = Box::pin(GpExecutor.run(ctx, None));
    manager
        .db_pool()
        .write_tx(|_| {
            assert!(
                run.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            Ok::<_, JobsError>(())
        })
        .unwrap();
    let outcome = run.await;
    assert!(matches!(outcome, TaskOutcome::Interrupted));
    manager.finish(&task, outcome, 1).unwrap();
    let queued = manager.task(task.task_id).unwrap();
    assert_eq!((queued.status, queued.run_epoch), (Queued, 1));
    manager
        .db_pool()
        .read()
        .query_row(
            "SELECT * FROM task_checkpoints WHERE task_id=?",
            [task.task_id],
            TaskCheckpoint::from_row,
        )
        .unwrap()
}

#[tokio::test]
async fn claimed_gp_before_evaluation_preserves_initial_population_and_resumes_once() {
    let (_dir, manager, arena) = fixture();
    let cp = drain_after_claim(&manager, arena).await;
    let state: qsuite_research::gp::GpCheckpointState =
        serde_json::from_str(&cp.cursor_json).unwrap();
    assert_eq!(
        (
            state.generation,
            state.pending_population.len(),
            state.total_evaluated
        ),
        (0, 12, 0)
    );
    assert_eq!(cp.commit_seq, 1);
    workbench::market_fixture(manager.layout(), 72, true);
    tokio::time::timeout(Duration::from_secs(30), manager.wake_tasks().unwrap())
        .await
        .unwrap()
        .unwrap();
    let task = manager.task_view(cp.task_id).unwrap();
    assert_eq!(
        (task.status, task.run_epoch),
        (Completed, 2),
        "{:?}",
        task.error_message
    );
    let counts = &task.biz_counters["compute"]["EvalGpBatch"];
    assert_eq!(counts["attempts"], 1);
    assert_eq!(counts["failures"], 0);
    let run = manager
        .factor_service()
        .get_gp_mining_run_detail(cp.task_id, None)
        .unwrap();
    assert_eq!((run.generations.len(), run.run.total_evaluated), (1, 12));
    assert!(run.run.core_secs > 0.0);
    let db = manager.db_pool().read();
    let mut saved = db
        .query_row(
            "SELECT * FROM task_checkpoints WHERE task_id=?",
            [cp.task_id],
            TaskCheckpoint::from_row,
        )
        .unwrap();
    assert_eq!(saved.commit_seq, 2);
    assert!(saved.snapshot_ref.is_some());
    validate_task_checkpoint(TaskKind::Gp, &db, &manager, cp.task_id, &saved).unwrap();
    saved.commit_seq = 0;
    assert!(validate_task_checkpoint(TaskKind::Gp, &db, &manager, cp.task_id, &saved).is_err());
    assert!(validate_task_checkpoint(TaskKind::Gp, &db, &manager, cp.task_id, &cp).is_err());
}

#[tokio::test]
async fn legacy_zero_requires_an_intact_initial_gp_without_committed_progress() {
    let (_dir, manager, arena) = fixture();
    let mut cp = drain_after_claim(&manager, arena).await;
    cp.commit_seq = 0;
    let id = cp.task_id;
    let check = |c: &TaskCheckpoint| {
        validate_task_checkpoint(TaskKind::Gp, &manager.db_pool().read(), &manager, id, c)
    };
    check(&cp).unwrap();
    for bad in [
        TaskCheckpoint {
            task_id: id + 1,
            ..cp.clone()
        },
        TaskCheckpoint {
            schema_version: 2,
            ..cp.clone()
        },
        TaskCheckpoint {
            commit_seq: -1,
            ..cp.clone()
        },
        TaskCheckpoint {
            cursor_json: "{}".into(),
            ..cp.clone()
        },
        TaskCheckpoint {
            snapshot_ref: Some("f".repeat(64)),
            ..cp.clone()
        },
        TaskCheckpoint {
            artifact_refs: Some(r#"["missing"]"#.into()),
            ..cp.clone()
        },
    ] {
        assert!(matches!(check(&bad), Err(JobsError::Invalid(_))));
    }
    assert!(
        validate_task_checkpoint(
            TaskKind::Curation,
            &manager.db_pool().read(),
            &manager,
            id,
            &cp
        )
        .is_err()
    );
    for (key, value) in [
        ("generation", serde_json::json!(1)),
        ("rng_seed", serde_json::json!(1234567)),
        ("total_evaluated", serde_json::json!(1)),
        ("pending_population", serde_json::json!([])),
        ("finished", serde_json::json!(true)),
    ] {
        let mut cursor: serde_json::Value = serde_json::from_str(&cp.cursor_json).unwrap();
        cursor[key] = value;
        let bad = TaskCheckpoint {
            cursor_json: cursor.to_string(),
            ..cp.clone()
        };
        assert!(matches!(check(&bad), Err(JobsError::Invalid(_))), "{key}");
    }

    workbench::market_fixture(manager.layout(), 24, true);
    let pin = DataStore::new(manager.layout().market_dir())
        .current_manifest_id()
        .unwrap()
        .unwrap();
    let mut bound = cp.clone();
    bound.cursor_json = manager
        .db_pool()
        .write_tx(|tx| initial_checkpoint_cursor_in(tx, id, TaskKind::Gp))
        .unwrap();
    bound.snapshot_ref = Some(pin.clone());
    assert!(check(&bound).is_err());
    bound.commit_seq = 1;
    check(&bound).unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE task_checkpoints SET commit_seq=0, snapshot_ref=?1 WHERE task_id=?2",
                params![pin, id],
            )
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), manager.wake_tasks().unwrap())
        .await
        .unwrap()
        .unwrap();
    let task = manager.task(id).unwrap();
    assert_eq!(
        (task.status, task.run_epoch, task.progress_done),
        (Completed, 2, 1)
    );
    let saved = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT * FROM task_checkpoints WHERE task_id=?",
            [id],
            TaskCheckpoint::from_row,
        )
        .unwrap();
    assert_eq!(saved.snapshot_ref.as_deref(), Some(pin.as_str()));
    assert_eq!(saved.commit_seq, 1);
    let state: qsuite_research::gp::GpCheckpointState =
        serde_json::from_str(&saved.cursor_json).unwrap();
    assert_eq!((state.generation, state.total_evaluated), (1, 12));
    assert!(check(&cp).is_err());
    assert!(check(&bound).is_err());
}
