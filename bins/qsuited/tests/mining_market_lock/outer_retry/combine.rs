use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn first_binding_deadline_precedes_missing_history_without_masking_it_after_release() {
    let f = Fixture::with_stocks(40).await;
    let (m, r) = f.open(true);
    inputs(&m, &r, "frozen_last_fold").await;
    let service = m.factor_service();
    let submit = || {
        let id = service
            .create_study_combine_run(Some("inputs"), &small_model())
            .unwrap()
            .id;
        m.db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE study_combine_runs SET training_plan_json=NULL WHERE task_id=?",
                    [id],
                )
            })
            .unwrap();
        id
    };
    let expired = submit();
    let publish = f.store.begin_publish().unwrap();
    expire(&m, expired);
    let scheduler = start(&m).await;
    check(&m, expired).await;
    let pending = submit();
    wait(|| m.task(pending).unwrap().wait_reason.as_deref() == Some("backoff")).await;
    drop(publish);
    wait(|| m.task(pending).unwrap().status == TaskStatus::Failed).await;
    let message = m.task(pending).unwrap().error_message.unwrap();
    assert!(
        message.contains("原训练计划") && message.contains("换名新建"),
        "{message}"
    );
    for id in [expired, pending] {
        let no_retry_or_work:bool=m.db_pool().read().query_row(
            "SELECT total_core_secs=0 AND consecutive_failures=1 AND json_type(biz_counters_json,'$.compute') IS NULL
             FROM task_stats JOIN study_combine_runs USING(task_id) WHERE task_id=?", [id],|row|row.get(0)).unwrap();
        assert!(no_retry_or_work);
    }
    let normal = service
        .create_study_combine_run(Some("inputs"), &small_model())
        .unwrap()
        .id;
    wait(|| {
        matches!(
            m.task(normal).unwrap().status,
            TaskStatus::Completed | TaskStatus::Failed
        )
    })
    .await;
    assert_eq!(
        m.task(normal).unwrap().status,
        TaskStatus::Completed,
        "{:?}",
        m.task(normal).unwrap().error_message
    );
    shutdown(scheduler).await;
    f.assert_calls(0);
}
