//! Public jobs run more than one wave. Each wave here has one 5d round,
//! and the second response can be held before any attempt has settled.
use super::*;
use qsuite_storage::tasks::TaskCheckpoint;

async fn submit_job(router: &Router) -> i64 {
    let arena = create_arena(router).await;
    let response = api(
        router,
        Method::POST,
        "/api/jobs",
        Some(json!({
            "mining_arena_id": arena,
            "model_id": 1,
            "config_toml": "[llm]\nbatch_size=4\n[eval]\nend_date=''\n[budget]\nmax_rounds=1\n[window_probe]\nenabled=false\n[quality_gate]\nauto_flip_sign=false",
            "cost_policy": {"max_total_output_tokens":1640}
        })),
        StatusCode::ACCEPTED,
    ).await;
    response["id"].as_i64().unwrap()
}

fn checkpoint(m: &JobManager, id: i64) -> TaskCheckpoint {
    m.db_pool()
        .read()
        .query_row(
            "SELECT * FROM task_checkpoints WHERE task_id=?",
            [id],
            TaskCheckpoint::from_row,
        )
        .unwrap()
}

fn set_local(m: &JobManager, enabled: bool) {
    m.update_site_settings(UpdateSiteSettingsInput {
        local_enabled: Some(enabled),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(m.cluster_status().local_enabled, enabled);
}

fn check_ledger(m: &JobManager, id: i64, runs: [i64; 2], settled: usize) {
    let job = m.store().get_job(id).unwrap();
    let mut rounds = m.store().metrics(id, None, None, 10, 0).unwrap();
    rounds.reverse();
    assert_eq!(rounds.len(), settled);
    assert_eq!(job.total_rounds, settled as u64);
    assert_eq!(job.total_output_tokens, 820 * job.total_rounds);
    assert_eq!(job.total_generated, 4 * job.total_rounds);
    assert_eq!(
        job.total_cost.to_string(),
        if settled == 1 { "1.25" } else { "2.50" }
    );
    for (i, run) in runs.into_iter().enumerate() {
        let requests: (i64, i64) = m.db_pool().read().query_row(
            "SELECT count(*), (SELECT count(*) FROM mining_messages WHERE run_id=?2
                AND role='assistant' AND prompt_tokens=11004 AND cached_tokens=0 AND completion_tokens=820)
             FROM mining_requests WHERE task_id=?1 AND run_id=?2 AND round_no=1
                AND reconcile_status='confirmed' AND response_json IS NOT NULL",
            [id, run], |r| Ok((r.get(0)?, r.get(1)?))
        ).unwrap();
        assert_eq!(requests, (1, 1));
        let r = m.factor_service().get_mining_run(run).unwrap();
        assert_eq!((r.prompt_tokens, r.completion_tokens), (11004, 820));
        assert_eq!(r.rounds_completed, usize::from(i < settled));
        assert_eq!(r.total_generated, 4 * r.rounds_completed);
        if let Some(round) = rounds.get(i) {
            assert_eq!(
                (round.wave_no, round.run_id, round.round_no),
                ((i + 1) as u64, run, 1)
            );
            assert_eq!(
                (
                    round.input_cache_miss_tokens,
                    round.input_cache_hit_tokens,
                    round.output_tokens
                ),
                (11004, 0, 820)
            );
            assert_eq!(round.round_cost.to_string(), "1.25");
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Edge {
    Normal,
    RestoreWorker,
    Restart,
    CancelThenDrain,
    DrainThenCancel,
}

async fn exercise(edge: Edge) -> TaskStatus {
    let mut f = Fixture::new().await;
    let (m, router) = f.open(true);
    let id = submit_job(&router).await;
    let scheduler = start(&m).await;
    let first = f.request().await;
    let a = f.store.current_manifest_id().unwrap().unwrap();
    let one = m.store().get_job(id).unwrap().current_run_id.unwrap();
    first.send(()).unwrap();
    let second = f.request().await;
    let job = m.store().get_job(id).unwrap();
    let two = job.current_run_id.unwrap();
    assert_ne!(one, two);
    assert_eq!((job.total_rounds, job.waves_completed), (1, 1));
    // Bind, settle and complete wave one, then switch the run exactly once.
    let cp = checkpoint(&m, id);
    assert_eq!(cp.commit_seq, 4);
    assert_eq!(cp.snapshot_ref.as_ref(), Some(&a));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&cp.cursor_json).unwrap(),
        json!({"run":two,"rounds":1,"waves":1})
    );
    let prior = m.factor_service().get_mining_run(one).unwrap();
    if edge != Edge::Normal {
        set_local(&m, false);
    }
    let mut manifest = f.store.read_manifest().unwrap();
    manifest.generated_at = "2026-04-04T00:00:00Z".into();
    f.store.begin_publish().unwrap().commit(manifest).unwrap();
    assert_ne!(f.store.current_manifest_id().unwrap().unwrap(), a);
    second.send(()).unwrap();
    if edge != Edge::Normal {
        assert_eq!(waiting(&m, id, "worker").await, two);
        assert_eq!(checkpoint(&m, id), cp);
        f.assert_calls(2);
    }
    let (m, scheduler) = match edge {
        Edge::Normal => (m, scheduler),
        Edge::RestoreWorker => {
            set_local(&m, true);
            (m, scheduler)
        }
        Edge::Restart => {
            let epoch = m.task(id).unwrap().run_epoch;
            shutdown(scheduler).await;
            assert_eq!(m.task(id).unwrap().status, TaskStatus::Running);
            assert_eq!(
                m.factor_service().get_mining_run(two).unwrap().status,
                MiningRunStatus::Stopped
            );
            assert_eq!(checkpoint(&m, id), cp);
            check_ledger(&m, id, [one, two], 1);
            drop((m, router));
            let (m, _) = f.open(true);
            assert_eq!(m.task(id).unwrap().status, TaskStatus::Queued);
            assert!(m.task(id).unwrap().run_epoch > epoch);
            let scheduler = start(&m).await;
            (m, scheduler)
        }
        Edge::CancelThenDrain | Edge::DrainThenCancel => {
            if edge == Edge::DrainThenCancel {
                scheduler.0.send_replace(true);
                wait(|| {
                    std::fs::read_to_string(m.layout().task_log_path(id))
                        .is_ok_and(|log| log.contains("daemon shutting down"))
                })
                .await;
            }
            api(
                &router,
                Method::POST,
                &format!("/api/jobs/{id}/cancel"),
                None,
                StatusCode::OK,
            )
            .await;
            shutdown(scheduler).await;
            assert_eq!(m.task(id).unwrap().status, TaskStatus::Cancelled);
            drop((router, m));
            let (m, _) = f.open(true);
            assert_eq!(
                m.factor_service().get_mining_run(two).unwrap().status,
                MiningRunStatus::Stopped
            );
            assert_eq!(m.factor_service().get_mining_run(one).unwrap(), prior);
            assert_eq!(checkpoint(&m, id), cp);
            check_ledger(&m, id, [one, two], 1);
            f.assert_calls(2);
            return m.task(id).unwrap().status;
        }
    };
    wait(|| {
        matches!(
            m.task(id).unwrap().status,
            TaskStatus::Completed | TaskStatus::Failed
        )
    })
    .await;
    shutdown(scheduler).await;
    let task = m.task(id).unwrap();
    assert_eq!(checkpoint(&m, id).snapshot_ref.as_ref(), Some(&a));
    assert_eq!(m.factor_service().get_mining_run(one).unwrap(), prior);
    check_ledger(&m, id, [one, two], 2);
    f.assert_calls(2);
    task.status
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn normal_waves_and_restored_capacity_charge_each_response_once() {
    assert_eq!(exercise(Edge::Normal).await, TaskStatus::Completed);
    assert_eq!(exercise(Edge::RestoreWorker).await, TaskStatus::Completed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn confirmed_second_wave_restarts_with_same_snapshot_and_no_third_request() {
    assert_eq!(exercise(Edge::Restart).await, TaskStatus::Completed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn second_wave_cancel_and_drain_in_both_orders_preserve_paid_round() {
    assert_eq!(exercise(Edge::CancelThenDrain).await, TaskStatus::Cancelled);
    assert_eq!(exercise(Edge::DrainThenCancel).await, TaskStatus::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn damaged_wave_boundary_refuses_registration_before_the_next_request() {
    let mut f = Fixture::new().await;
    let (m, router) = f.open(true);
    let id = submit_job(&router).await;
    // Inject a mismatched predecessor after complete_wave clears the first run.
    m.db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                "CREATE TEMP TRIGGER damage_wave_cursor AFTER UPDATE OF cursor_json ON task_checkpoints
                 WHEN json_type(NEW.cursor_json,'$.run')='null'
                   AND json_extract(NEW.cursor_json,'$.waves')=1
                 BEGIN
                   UPDATE task_checkpoints SET cursor_json=json_set(NEW.cursor_json,'$.waves',9)
                   WHERE task_id=NEW.task_id;
                 END;",
            )
        })
        .unwrap();
    let scheduler = start(&m).await;
    f.request().await.send(()).unwrap();
    wait(|| m.task(id).unwrap().status == TaskStatus::Failed || !f.responses.is_empty()).await;
    f.assert_calls(1);
    shutdown(scheduler).await;
    let task = m.task(id).unwrap();
    assert_eq!(task.status, TaskStatus::Failed);
    assert!(
        task.error_message
            .unwrap()
            .contains("version, epoch or state conflict")
    );
    let cp = checkpoint(&m, id);
    assert_eq!(cp.commit_seq, 3);
    assert_eq!(cp.snapshot_ref, f.store.current_manifest_id().unwrap());
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&cp.cursor_json).unwrap(),
        json!({"run":null,"rounds":1,"waves":9})
    );
    let job = m.store().get_job(id).unwrap();
    assert_eq!(job.current_run_id, None);
    assert_eq!((job.total_rounds, job.waves_completed), (1, 1));
    assert_eq!(job.total_cost.to_string(), "1.25");
    let runs: i64 = m
        .db_pool()
        .read()
        .query_row("SELECT count(*) FROM mining_runs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(runs, 1);
}

#[tokio::test]
async fn stale_epoch_and_mismatched_cursor_roll_back_the_new_run() {
    let f = Fixture::new().await;
    let (m, router) = f.open(false);
    let id = submit_job(&router).await;
    let task = m
        .db_pool()
        .write_tx(|tx| TaskStore::claim_next_task_in(tx, 1, "2026-01-01T00:00:00Z"))
        .unwrap()
        .unwrap();
    let job = m.store().get_job(id).unwrap();
    let input = || qsuite_factor_service::CreateMiningRunInput {
        model: "local",
        endpoint: "",
        config_hash: "fixture",
        config_toml: "",
    };
    let mut old = task.clone();
    old.run_epoch -= 1;
    assert!(
        m.store()
            .create_mining_run_for_job(&old, &job, input())
            .is_err()
    );
    let mismatch = TaskCheckpoint {
        task_id: id,
        schema_version: 1,
        commit_seq: 1,
        snapshot_ref: f.store.current_manifest_id().unwrap(),
        cursor_json: json!({"run":null,"rounds":0,"waves":2}).to_string(),
        artifact_refs: Some("[]".into()),
        updated_at: "2026-01-01T00:00:01Z".into(),
    };
    m.db_pool()
        .write_tx(|tx| TaskStore::upsert_checkpoint_in(tx, task.run_epoch, &mismatch))
        .unwrap();
    assert!(
        m.store()
            .create_mining_run_for_job(&task, &job, input())
            .is_err()
    );
    assert_eq!(checkpoint(&m, id), mismatch);
    assert_eq!(m.store().get_job(id).unwrap().current_run_id, None);
    let runs: i64 = m
        .db_pool()
        .read()
        .query_row("SELECT count(*) FROM mining_runs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(runs, 0);
    f.assert_calls(0);
}
