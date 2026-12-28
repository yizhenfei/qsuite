//! The market lock has already consumed its own budget on return from the backend.
#[path = "outer_retry/combine.rs"]
mod combine;
use super::*;
use qsuite_factor_service::{CreateStudyCombineRunInput, StudyCombineRunStatus, StudySeedOptions};

async fn study(router: &Router, name: &str, policy: &str) -> i64 {
    let study = api(
        router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name":name, "holdout_policy":policy, "universe":"all-stock", "benchmark":"000300.SH",
            "min_list_days":0, "neutralize":"none", "exec_price":"open",
            "segments":[{"name":"train","start_date":"2024-01-11","end_date":"2024-01-17"},
                        {"name":"holdout","start_date":"2024-01-18"}],
            "phases":[{"phase_kind":"factor_screening","segment_seq":1},
                      {"phase_kind":"factor_combine","segment_seq":1},
                      {"phase_kind":"holdout_audit","segment_seq":2}]
        })),
        StatusCode::CREATED,
    )
    .await;
    study["id"].as_i64().unwrap()
}

async fn inputs(m: &JobManager, router: &Router, policy: &str) -> (i64, Vec<i64>) {
    let sid = study(router, "inputs", policy).await;
    let mut ids = Vec::new();
    for expr in ["close", "ts_ret(close, 2)"] {
        let factor = api(
            router,
            Method::POST,
            "/api/factors",
            Some(json!({
                "toml":format!("[steps]\noutput = '{expr}'"),"study":sid.to_string()
            })),
            StatusCode::CREATED,
        )
        .await;
        ids.push(factor["id"].as_i64().unwrap());
    }
    // Isolate the binding under test from evaluations of the two input factors.
    let added = m
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factors SET status='accepted' WHERE study_id=?",
                [sid],
            )
        })
        .unwrap();
    assert_eq!(added, 2);
    (sid, ids)
}

async fn accept(router: &Router, sid: i64, id: i64) {
    api(
        router,
        Method::PUT,
        &format!("/api/factors/{id}?study_id={sid}"),
        Some(json!({"status":"accepted"})),
        StatusCode::OK,
    )
    .await;
}

fn expire(m: &JobManager, id: i64) {
    m.db_pool().write_tx(|tx| {
        tx.execute(
            "INSERT INTO task_events(task_id,run_epoch,event_kind,wait_reason,detail_json,created_at)
             VALUES(?1,0,'wait','backoff',?2,'2000-01-01T00:00:00Z')",
            rusqlite::params![id, MARKET_LOCK_WAIT],
        )
    }).unwrap();
}

async fn check(m: &JobManager, id: i64) {
    wait(|| {
        matches!(
            m.task(id).unwrap().status,
            TaskStatus::Failed | TaskStatus::Completed
        )
    })
    .await;
    let task = m.task(id).unwrap();
    assert_eq!(task.status, TaskStatus::Failed);
    assert_eq!(
        task.error_message.as_deref(),
        Some("market snapshot binding timed out after 1800s (data store lock busy)")
    );
    let counts: (i64, i64, bool) = m.db_pool().read().query_row(
        "SELECT count(*) FILTER (WHERE wait_reason='backoff'),
                count(*) FILTER (WHERE detail_json=?3 AND wait_reason='backoff'),
                (SELECT total_core_secs=0 FROM task_stats WHERE task_id=?1) AND
                NOT EXISTS (SELECT 1 FROM task_checkpoints WHERE task_id=?1 AND snapshot_ref IS NOT NULL)
         FROM task_events WHERE task_id=?1 AND run_epoch=?2 AND event_kind='wait'",
        rusqlite::params![id, task.run_epoch, MARKET_LOCK_WAIT],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    assert_eq!(counts, (1, 1, true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_combine_and_factor_set_do_not_retry_an_expired_binding() {
    let f = Fixture::with_stocks(40).await;
    let (m, router) = f.open(true);
    let store = m.factor_service();
    inputs(&m, &router, "frozen_last_fold").await;
    study(&router, "seed", "frozen_last_fold").await;
    let seed = store
        .create_study_seed_run(Some("seed"), &StudySeedOptions { auto_curate: false })
        .unwrap()
        .id;
    let combine = store
        .create_study_combine_run(Some("inputs"), &Default::default())
        .unwrap()
        .id;
    let spec =
        serde_json::from_value(json!({"name":"lock","spec":{"max_abs_rank_corr":0.99}})).unwrap();
    let set = store
        .create_study_factor_set(Some("inputs"), &spec)
        .unwrap()
        .set
        .build_task_id
        .unwrap();
    let publish = f.store.begin_publish().unwrap();
    let ids = [seed, combine, set];
    for id in ids {
        expire(&m, id);
    }
    let scheduler = start(&m).await;
    for id in ids {
        check(&m, id).await;
    }
    // New work on the same manager has its own wait, including a manual retry.
    let retry = m
        .retry_study_seed_run("seed".into(), seed)
        .await
        .unwrap()
        .id;
    assert_eq!(m.task(retry).unwrap().source_task_id, Some(seed));
    wait(|| m.task(retry).unwrap().wait_reason.as_deref() == Some("backoff")).await;
    drop(publish);
    wait(|| {
        matches!(
            m.task(retry).unwrap().status,
            TaskStatus::Completed | TaskStatus::Failed
        )
    })
    .await;
    let child = m.task(retry).unwrap();
    assert_eq!(
        child.status,
        TaskStatus::Completed,
        "{:?}",
        child.error_message
    );
    for id in ids {
        assert_eq!(m.task(id).unwrap().status, TaskStatus::Failed);
    }
    shutdown(scheduler).await;
    f.assert_calls(0);
}

fn small_model() -> CreateStudyCombineRunInput {
    let mut input = CreateStudyCombineRunInput::default();
    let spec = &mut input.combine_config;
    spec.train_window = 4;
    spec.valid_window = 0;
    spec.label_horizon = 1;
    spec.retrain_every = 2;
    spec.lgbm.num_boost_round = 4;
    spec.lgbm.min_data_in_leaf = 2;
    input
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn segment_binding_timeout_keeps_the_completed_model_and_its_charges() {
    let f = Fixture::with_stocks(40).await;
    let (m, router) = f.open(true);
    let (sid, _) = inputs(&m, &router, "frozen_last_fold").await;
    let scheduler = start(&m).await;
    let run = m
        .start_study_combine("inputs".into(), small_model(), true)
        .await
        .unwrap();
    assert_eq!(run.status, StudyCombineRunStatus::Completed, "{run:?}");
    accept(&router, sid, run.result_factor_id.unwrap()).await;
    shutdown(scheduler).await;
    drop((m, router));
    check_segment(&f, sid, run.id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rolling_gru_holdout_can_bind_first_on_prepare_without_retraining() {
    let f = Fixture::with_stocks(40).await;
    let (m, router) = f.open(true);
    let (sid, ids) = inputs(&m, &router, "rolling_continuation").await;
    let store = m.factor_service();
    // A static set needs no rolling slice calculation before PrepareGru.
    let spec = serde_json::from_value(json!({"name":"static", "factor_ids":ids})).unwrap();
    let set = store
        .create_study_factor_set(Some("inputs"), &spec)
        .unwrap();
    let mut req = gru_lock::cpu_trial();
    req["factor_set_id"] = json!(set.set.id);
    let scheduler = start(&m).await;
    let run = m
        .start_study_gru_combine("inputs".into(), serde_json::from_value(req).unwrap())
        .await
        .unwrap();
    wait(|| {
        matches!(
            m.task(run.id).unwrap().status,
            TaskStatus::Failed | TaskStatus::Completed
        )
    })
    .await;
    let task = m.task(run.id).unwrap();
    assert_eq!(
        task.status,
        TaskStatus::Completed,
        "{:?}",
        task.error_message
    );
    let attempts = store.list_gru_mining_attempts(run.id).unwrap();
    assert_eq!(attempts.len(), 1);
    let factor = attempts[0].factor_id.unwrap();
    accept(&router, sid, factor).await;
    shutdown(scheduler).await;
    drop((store, m, router));
    check_segment(&f, sid, run.id).await;
    let (m, _) = f.open(true);
    let store = m.factor_service();
    assert!(
        store
            .get_segment_gru_model(factor, sid, 2)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.list_gru_mining_attempts(run.id).unwrap().len(), 1);
}

async fn check_segment(f: &Fixture, sid: i64, completed: i64) {
    let (m, _router) = f.open(true);
    let cost = || {
        m.db_pool()
            .read()
            .query_row(
                "SELECT total_core_secs FROM task_stats WHERE task_id=?",
                [completed],
                |r| r.get::<_, f64>(0),
            )
            .unwrap()
    };
    let paid = cost();
    assert!(paid > 0.);
    assert_eq!(m.advance_study("inputs").unwrap().current_segment_seq, 2);
    let id = m
        .factor_service()
        .enqueue_study_segment_eval(sid, 2)
        .unwrap()
        .unwrap();
    let publish = f.store.begin_publish().unwrap();
    expire(&m, id);
    let scheduler = start(&m).await;
    check(&m, id).await;
    assert_eq!(m.task(completed).unwrap().status, TaskStatus::Completed);
    assert_eq!(cost(), paid);
    drop(publish);
    shutdown(scheduler).await;
    f.assert_calls(0);
}
