use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn gp_first_bind_timeout_requires_explicit_retry_and_keeps_the_failed_task() {
    let f = Fixture::new().await;
    let (m, router) = f.open(false);
    let arena = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market":"cn_a","name":"gp_lock","universe":"all-stock","benchmark":"000300.SH",
            "neutralize":"none","start_date":"2022-01-05","end_date":"2024-01-24","ic_horizon":5
        })),
        StatusCode::CREATED,
    )
    .await;
    let path = format!("/api/mining-arenas/{}/gp-runs", arena["id"]);
    let submitted = api(
        &router,
        Method::POST,
        &path,
        Some(json!({"name":"locked","config":{"space":{"field_groups":["ohlcv"]}}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = submitted["task_id"].as_i64().unwrap();
    let publish = f.store.begin_publish().unwrap();
    m.db_pool()
        .write_tx(|tx| {
            tx.execute(
        "INSERT INTO task_events(task_id,run_epoch,event_kind,wait_reason,detail_json,created_at)
         VALUES(?1,0,'wait','backoff',?2,'2000-01-01T00:00:00Z')",
         rusqlite::params![id, MARKET_LOCK_WAIT],
    )
        })
        .unwrap();
    let scheduler = start(&m).await;
    wait(|| {
        matches!(
            m.task(id).unwrap().status,
            TaskStatus::Failed | TaskStatus::Completed
        )
    })
    .await;
    shutdown(scheduler).await;
    let task = m.task(id).unwrap();
    assert_eq!(task.status, TaskStatus::Failed);
    let reason = task.error_message.as_ref().unwrap();
    assert!(
        reason.contains("market snapshot binding timed out after 1800s"),
        "{reason}"
    );
    assert!(!reason.contains(&f.dir.path().display().to_string()));
    let detail = get(&router, &format!("{path}/{id}")).await;
    let run = &detail["run"];
    assert_eq!(run["status"], "failed", "{detail}");
    assert_eq!(run["error_message"], *reason);
    assert_eq!(run["total_evaluated"], 0);
    let pins: i64 = m
        .db_pool()
        .read()
        .query_row(
            "SELECT count(*) FROM task_checkpoints WHERE task_id=? AND snapshot_ref IS NOT NULL",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(pins, 0);
    drop(publish);
    drop((router, m));
    let (m, router) = f.open(false);
    assert_eq!(m.task(id).unwrap().status, TaskStatus::Failed);
    let mut retries = Vec::new();
    for _ in 0..2 {
        let child = api(
            &router,
            Method::POST,
            &format!("/api/tasks/{id}/retry"),
            Some(json!({"expected_state_version":task.state_version,"op_id":"gp-market-retry"})),
            StatusCode::OK,
        )
        .await;
        retries.push(child["task_id"].as_i64().unwrap());
    }
    assert_eq!(retries[0], retries[1]);
    assert_ne!(retries[0], id);
    let child = m.task(retries[0]).unwrap();
    assert_eq!(child.source_task_id, Some(id));
    assert_eq!(child.status, TaskStatus::Queued);
    assert_eq!(m.task(id).unwrap().error_message, task.error_message);
    f.assert_calls(0);
}
