//! One non-duplicate CPU trial. EvalGru(Prepare) binds before PrepareGru.
use super::*;
use qsuite_factor_service::{GruMiningOutcome, GruMiningRunStatus};

pub(super) fn cpu_trial() -> serde_json::Value {
    json!({
        "mode":"train", "device":"cpu", "name":"gru_case",
        "train_config":{
            "window_mode":"rolling", "train_window":3, "valid_window":0, "retrain_every":1,
            "label_horizon":1, "seq_len":2, "feature_set":"ohlcv_basic", "min_valid_steps_ratio":0.5,
            "gru":{
                "hidden_size":4, "num_layers":1, "epochs":2, "early_stopping_patience":2,
                "days_per_batch":2, "seeds":[42,43], "device":"cpu"
            }
        }
    })
}

async fn submit_gru(router: &Router, start: &str) -> i64 {
    let arena = api(
        router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market":"cn_a", "name":"gru_lock", "universe":"all-stock", "benchmark":"000300.SH",
            "min_list_days":0, "neutralize":"none", "start_date":start, "end_date":"2024-01-24", "ic_horizon":1
        })),
        StatusCode::CREATED,
    ).await;
    let run = api(
        router,
        Method::POST,
        &format!("/api/mining-arenas/{}/gru-runs", arena["id"]),
        Some(cpu_trial()),
        StatusCode::ACCEPTED,
    )
    .await;
    run["id"].as_i64().unwrap()
}

fn snapshot(m: &JobManager, id: i64) -> Option<String> {
    m.db_pool()
        .read()
        .query_row(
            "SELECT (SELECT snapshot_ref FROM task_checkpoints WHERE task_id=?)",
            [id],
            |r| r.get(0),
        )
        .unwrap()
}

fn assert_untrained(m: &JobManager, id: i64) {
    assert!(snapshot(m, id).is_none());
    assert!(
        m.factor_service()
            .list_gru_mining_attempts(id)
            .unwrap()
            .is_empty()
    );
    let uncharged:bool=m.db_pool().read().query_row("SELECT total_core_secs=0 AND NOT EXISTS(
        SELECT 1 FROM task_events WHERE task_id=?1 AND event_kind='snapshot_bound') FROM task_stats WHERE task_id=?1",[id],|r|r.get(0)).unwrap();
    assert!(uncharged);
    assert!(m.active_workers(id).is_empty());
}

async fn terminal(m: &JobManager, id: i64) -> TaskStatus {
    wait(|| {
        matches!(
            m.task(id).unwrap().status,
            TaskStatus::Completed | TaskStatus::Failed
        )
    })
    .await;
    m.task(id).unwrap().status
}

fn accepted(m: &JobManager, id: i64) {
    let trials = m.factor_service().list_gru_mining_attempts(id).unwrap();
    assert_eq!(trials.len(), 1);
    assert_eq!(trials[0].outcome, GruMiningOutcome::Accepted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn gru_expired_first_binding_has_one_wait_and_only_explicit_retry_trains() {
    let f = Fixture::with_stocks(40).await;
    let (m, router) = f.open(true);
    let id = submit_gru(&router, "2024-01-12").await;
    let publish = f.store.begin_publish().unwrap();
    m.db_pool()
        .write_tx(|tx| {
            tx.execute(
        "INSERT INTO task_events(task_id,run_epoch,event_kind,wait_reason,detail_json,created_at)
         VALUES(?1,0,'wait','backoff',?2,'2000-01-01T00:00:00Z')",
        rusqlite::params![id,MARKET_LOCK_WAIT])
        })
        .unwrap();
    let scheduler = start(&m).await;
    assert_eq!(terminal(&m, id).await, TaskStatus::Failed);
    let task = m.task(id).unwrap();
    let run = m.factor_service().get_gru_mining_run(id).unwrap();
    assert_eq!(run.status, GruMiningRunStatus::Failed);
    assert_eq!(run.error_message, task.error_message);
    assert_eq!(
        run.error_message.as_deref(),
        Some("market snapshot binding timed out after 1800s (data store lock busy)")
    );
    // Count binding and outer retry entries, independently of wall clock speed.
    let waits: (i64, i64) = m
        .db_pool()
        .read()
        .query_row(
            "SELECT count(*),sum(detail_json=?3) FROM task_events
         WHERE task_id=?1 AND run_epoch=?2 AND event_kind='wait' AND wait_reason='backoff'",
            rusqlite::params![id, task.run_epoch, MARKET_LOCK_WAIT],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(waits, (1, 1));
    assert_untrained(&m, id);
    drop(publish);
    shutdown(scheduler).await;
    drop((router, m));
    let (m, router) = f.open(true);
    let scheduler = start(&m).await;
    assert_eq!(m.task(id).unwrap().status, TaskStatus::Failed);
    let child = api(
        &router,
        Method::POST,
        &format!("/api/tasks/{id}/retry"),
        Some(json!({"expected_state_version":task.state_version,"op_id":"gru-retry"})),
        StatusCode::OK,
    )
    .await;
    let retry = child["task_id"].as_i64().unwrap();
    assert_eq!(m.task(retry).unwrap().source_task_id, Some(id));
    assert_eq!(terminal(&m, retry).await, TaskStatus::Completed);
    shutdown(scheduler).await;
    accepted(&m, retry);
    assert_eq!(m.task(id).unwrap().run_epoch, task.run_epoch);
    assert_eq!(m.task(id).unwrap().status, TaskStatus::Failed);
    assert_untrained(&m, id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn gru_release_after_drain_reuses_the_bound_snapshot_during_training() {
    let f = Fixture::with_stocks(40).await;
    let (m, router) = f.open(false);
    let id = submit_gru(&router, "2024-01-12").await;
    let publish = f.store.begin_publish().unwrap();
    let scheduler = start(&m).await;
    wait(|| m.task(id).unwrap().wait_reason.as_deref() == Some("backoff")).await;
    shutdown(scheduler).await;
    assert_eq!(m.task(id).unwrap().status, TaskStatus::Running);
    assert_untrained(&m, id);
    drop((router, m));
    let (m, _) = f.open(false);
    let scheduler = start(&m).await;
    wait(|| m.task(id).unwrap().wait_reason.as_deref() == Some("backoff")).await;
    drop(publish);
    wait(|| m.task(id).unwrap().wait_reason.as_deref() == Some("worker")).await;
    let a = f.store.current_manifest_id().unwrap();
    assert_eq!(snapshot(&m, id), a);
    let mut b = f.store.read_manifest().unwrap();
    b.generated_at = "2026-04-05T00:00:00Z".into();
    f.store.begin_publish().unwrap().commit(b).unwrap();
    assert_ne!(f.store.current_manifest_id().unwrap(), a);
    let _writer = f.store.begin_publish().unwrap();
    m.update_site_settings(UpdateSiteSettingsInput {
        local_enabled: Some(true),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(terminal(&m, id).await, TaskStatus::Completed);
    shutdown(scheduler).await;
    assert_eq!(snapshot(&m, id), a);
    accepted(&m, id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn gru_cancel_waiting_and_actual_training_errors_keep_separate_outcomes() {
    let f = Fixture::with_stocks(40).await;
    let (m, router) = f.open(true);
    let id = submit_gru(&router, "2024-01-12").await;
    let publish = f.store.begin_publish().unwrap();
    let scheduler = start(&m).await;
    wait(|| m.task(id).unwrap().wait_reason.as_deref() == Some("backoff")).await;
    api(
        &router,
        Method::POST,
        &format!("/api/tasks/{id}/cancel"),
        Some(json!({"expected_state_version":m.task(id).unwrap().state_version})),
        StatusCode::OK,
    )
    .await;
    shutdown(scheduler).await;
    assert_eq!(m.task(id).unwrap().status, TaskStatus::Cancelled);
    assert_untrained(&m, id);
    drop(publish);
    let fresh = Fixture::new().await;
    let (m, router) = fresh.open(true);
    // Only four days precede the training range. The worker needs seven.
    let id = submit_gru(&router, "2024-01-05").await;
    let scheduler = start(&m).await;
    assert_eq!(terminal(&m, id).await, TaskStatus::Failed);
    shutdown(scheduler).await;
    let trials = m.factor_service().list_gru_mining_attempts(id).unwrap();
    assert_eq!(trials.len(), 1);
    assert_eq!(trials[0].outcome, GruMiningOutcome::TrainFailed);
    assert!(
        m.task(id)
            .unwrap()
            .error_message
            .unwrap()
            .contains("insufficient history")
    );
}
