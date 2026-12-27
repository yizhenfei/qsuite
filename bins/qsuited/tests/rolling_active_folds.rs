mod common;
#[expect(
    dead_code,
    reason = "only the synthetic market is needed for HTTP tests"
)]
#[path = "support/workbench.rs"]
mod workbench;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, fixture, get};
use qsuite_core::TradeDate;
use qsuite_factor_service::FactorSetSliceRecord;
use qsuite_factor_types::combine::decode_fold_models_blob;
use qsuite_jobs::JobManager;
use serde_json::{Value, json};
use tokio::time::{Duration, sleep, timeout};

struct Rolling {
    study: i64,
    set: i64,
    ids: [i64; 2],
    slices: Vec<FactorSetSliceRecord>,
    runs: String,
}

async fn terminal(router: &Router, url: &str) -> Value {
    timeout(Duration::from_secs(60), async {
        loop {
            let record = get(router, url).await;
            if !matches!(record["status"].as_str(), Some("queued" | "running")) {
                return record;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap()
}

async fn status(router: &Router, study: i64, id: i64, value: &str) {
    api(
        router,
        Method::PUT,
        &format!("/api/factors/{id}?study_id={study}"),
        Some(json!({"status":value})),
        StatusCode::OK,
    )
    .await;
}

async fn accepted_study(manager: &JobManager, router: &Router) -> (i64, [i64; 2]) {
    let dates = workbench::market_fixture_from(
        manager.layout(),
        48,
        true,
        TradeDate::from_ymd(2024, 7, 10).unwrap(),
    );
    let body = json!({
        "name":"active-folds", "universe":"000300.SH", "benchmark":"000300.SH",
        "min_list_days":0, "neutralize":"none", "exec_price":"open",
        "ignore_discovery_watermark":false,
        "segments":[{"name":"train","start_date":dates[47],"end_date":dates[119]}],
        "phases":[
            {"phase_kind":"factor_screening","segment_seq":1},
            {"phase_kind":"factor_combine","segment_seq":1}
        ]
    });
    let created = api(
        router,
        Method::POST,
        "/api/studies",
        Some(body),
        StatusCode::CREATED,
    )
    .await;
    let study = created["id"].as_i64().unwrap();
    let base = format!("/api/studies/{study}");
    let mut ids = [0; 2];
    for (id, (expr, watermark)) in ids
        .iter_mut()
        .zip([("close", "2024-07-01"), ("open", "2024-09-17")])
    {
        let body = json!({
            "study":study.to_string(), "watermark":watermark,
            "toml":format!("[steps]\noutput = '{expr}'")
        });
        let created = api(
            router,
            Method::POST,
            "/api/factors",
            Some(body),
            StatusCode::CREATED,
        )
        .await;
        *id = created["id"].as_i64().unwrap();
        let eval = api(
            router,
            Method::POST,
            &format!("{base}/factor-evals"),
            Some(json!({"factor":id.to_string()})),
            StatusCode::ACCEPTED,
        )
        .await;
        let task = terminal(router, &format!("/api/tasks/{}", eval["task_id"])).await;
        assert_eq!(task["status"], "completed", "{task}");
        status(router, study, *id, "accepted").await;
    }
    (study, ids)
}

async fn publish(manager: &JobManager, router: &Router) -> Rolling {
    let (study, ids) = accepted_study(manager, router).await;
    let base = format!("/api/studies/{study}");
    let set = api(
        router,
        Method::POST,
        &format!("{base}/factor-sets"),
        Some(json!({
            "name":"strict", "source_kind":"derived", "spec":{"accepted_only":true,
            "rolling":{"auto_import_global":false,"step_bars":10,"window_bars":40,"eval_horizon":5}}
        })),
        StatusCode::ACCEPTED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    let ready = terminal(router, &format!("{base}/factor-sets/{set}")).await;
    assert_eq!(ready["status"], "ready", "{ready}");
    assert_eq!(ready["factor_count"], 2);
    let slices = manager
        .factor_service()
        .load_factor_set_slices(set)
        .unwrap();
    assert_eq!(slices.len(), 8);
    assert_eq!(slices[0].factor_ids, [ids[0]]);
    for slice in &slices[1..] {
        let mut members = slice.factor_ids.clone();
        members.sort_unstable();
        assert_eq!(members, ids);
    }
    Rolling {
        study,
        set,
        ids,
        slices,
        runs: format!("{base}/combine-runs"),
    }
}

fn request_for(p: &Rolling, method: &str) -> Value {
    let mut config =
        json!({"train_window":26,"valid_window":0,"retrain_every":10,"label_horizon":5});
    if method != "lgbm" {
        config["linear"] = json!({"method":method});
    }
    json!({"factor_set_id":p.set,"combine_config":config})
}

async fn train(router: &Router, p: &Rolling, req: Value) -> Value {
    let preview = api(
        router,
        Method::POST,
        &format!("{}/dry-run", p.runs),
        Some(req.clone()),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["valid"], true);
    let run = api(
        router,
        Method::POST,
        &format!("{}?wait=true", p.runs),
        Some(req),
        StatusCode::OK,
    )
    .await;
    assert_eq!(run["status"], "completed", "{run}");
    assert_eq!(run["input_factor_ids"], json!(p.ids));
    run
}

async fn model_hash(manager: &JobManager, router: &Router, p: &Rolling, run: &Value) -> String {
    let factor = get(
        router,
        &format!(
            "/api/factors/{}?study_id={}",
            run["result_factor_id"], p.study
        ),
    )
    .await;
    let hash = factor["lgbm_spec"]["model_blob_sha256"].as_str().unwrap();
    let blob = qsuite_storage::blobs::read_blob(&manager.layout().blobs_dir(), hash).unwrap();
    let folds = decode_fold_models_blob(&blob).unwrap();
    assert_eq!(folds.len() as u64, run["done_folds"].as_u64().unwrap());
    for (i, fold) in folds.iter().enumerate() {
        assert_eq!(fold.fold_index, i);
        assert_eq!(fold.active_input_indices.as_deref(), Some(&[0, 1][..]));
    }
    assert_eq!(
        manager
            .factor_service()
            .load_factor_set_slices(p.set)
            .unwrap(),
        p.slices
    );
    hash.to_owned()
}

#[tokio::test]
async fn overlapping_extra_input_supplies_only_the_missing_column() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&manager, &router).await;
    let mut req = request_for(&p, "equal_rank");
    req["combine_config"]["extra_factor_ids"] = json!([p.ids[1]]);
    let run = train(&router, &p, req.clone()).await;
    assert_eq!(run["done_folds"], 8);
    let hash = model_hash(&manager, &router, &p, &run).await;
    // Marking the already active first column as extra as well cannot
    // alter the order, weights, or any other byte of the trained models.
    req["combine_config"]["extra_factor_ids"] = json!([p.ids[1], p.ids[0]]);
    let equivalent = train(&router, &p, req).await;
    assert_eq!(model_hash(&manager, &router, &p, &equivalent).await, hash);
}

#[tokio::test]
async fn unused_first_slice_does_not_block_regularized_or_lgbm_training() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&manager, &router).await;
    for method in ["regularized", "lgbm"] {
        let mut req = request_for(&p, method);
        req["combine_config"]["retrain_every"] = json!(20);
        if method == "lgbm" {
            req["combine_config"]["lgbm"] = json!({"num_boost_round":2,"num_threads":1});
        }
        let run = train(&router, &p, req).await;
        assert_eq!(run["done_folds"], 3);
        model_hash(&manager, &router, &p, &run).await;
    }
}

fn counters(manager: &JobManager) -> [i64; 5] {
    manager
        .db_pool()
        .read()
        .query_row(
            "SELECT (SELECT count(*) FROM tasks), (SELECT count(*) FROM study_combine_runs),
             (SELECT count(*) FROM task_checkpoints), (SELECT count(*) FROM task_retries),
             (SELECT count(*) FROM factor_combine_specs)",
            [],
            |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?]),
        )
        .unwrap()
}

fn guard_inserts(manager: &JobManager) {
    // A transaction rollback could hide a late check from the counter assertions.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                "CREATE TEMP TRIGGER reject_task_attempt BEFORE INSERT ON tasks
                 WHEN NEW.kind='combine'
                 BEGIN SELECT RAISE(ABORT, 'combine task insert attempted'); END;",
            )
        })
        .unwrap();
}

async fn invalid(router: &Router, p: &Rolling, request: Value) -> String {
    let mut messages = vec![];
    for suffix in ["/dry-run", "?wait=false", "?wait=true"] {
        let response = api(
            router,
            Method::POST,
            &format!("{}{suffix}", p.runs),
            Some(request.clone()),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(response["error"]["code"], "invalid_request");
        messages.push(response["error"]["message"].as_str().unwrap().to_owned());
    }
    assert_eq!(messages[0], messages[1]);
    assert_eq!(messages[0], messages[2]);
    messages.remove(0)
}

fn shortage(message: &str, fold: usize, slice: usize) {
    assert!(message.contains(&format!("fold #{fold} ")), "{message}");
    assert!(
        message.contains(&format!(
            "rolling slice #{slice} + extra_factor_ids has fewer than 2 active features"
        )),
        "{message}"
    );
    assert!(
        !message.contains("factor #") && !message.contains("close") && !message.contains("open"),
        "{message}"
    );
}

#[tokio::test]
async fn strict_rolling_preflight_and_both_wait_modes_reject_before_writing() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&manager, &router).await;
    let before = counters(&manager);
    guard_inserts(&manager);
    for method in [
        "equal_rank",
        "winsor_zscore",
        "regularized",
        "ic_ir_linear",
        "lgbm",
    ] {
        let message = invalid(&router, &p, request_for(&p, method)).await;
        shortage(&message, 0, 0);
        assert_eq!(counters(&manager), before);
    }
    let mut repeated = request_for(&p, "equal_rank");
    repeated["input_factor_ids"] = json!([p.ids[1], p.ids[0], p.ids[0]]);
    repeated["combine_config"]["extra_factor_ids"] = json!([p.ids[0]]);
    shortage(&invalid(&router, &p, repeated.clone()).await, 0, 0);
    repeated["combine_config"]["extra_factor_ids"] = json!([p.ids[1], p.ids[1]]);
    assert!(
        invalid(&router, &p, repeated)
            .await
            .contains("duplicate extra factor id")
    );
    let mut validation = request_for(&p, "regularized");
    validation["combine_config"]["retrain_every"] = json!(15);
    validation["combine_config"]["valid_window"] = json!(1);
    // Prediction starts in slice 1, but validation starts in slice 0.
    shortage(&invalid(&router, &p, validation).await, 0, 0);
    // A missing reference on a later slice takes priority over width,
    // including when the first slice already proves the width violation.
    let mut missing = request_for(&p, "equal_rank");
    missing["input_factor_ids"] = json!([p.ids[0]]);
    let message = invalid(&router, &p, missing).await;
    assert!(message.contains("slice #1") && message.contains("missing from input_factor_ids"));
    assert!(!message.contains("fold #"));
    assert_eq!(counters(&manager), before);
    let store = manager.factor_service();
    assert_eq!(store.load_factor_set_slices(p.set).unwrap(), p.slices);
    for id in p.ids {
        assert_eq!(
            store
                .get_factor_in_study(Some(p.study), &id.to_string())
                .unwrap()
                .status
                .to_string(),
            "accepted"
        );
    }
}

#[tokio::test]
async fn later_shortage_is_reported_at_the_scheduled_fold() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&manager, &router).await;
    // Model a historical membership change using only the two published
    // columns. The third slice repeats a single ID, even with an overlapping extra.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factor_set_slices SET factor_ids_json=CASE slice_seq
                 WHEN 0 THEN json_array(?2,?3) ELSE json_array(?2,?2) END
                 WHERE set_id=?1 AND slice_seq IN (0,2)",
                [p.set, p.ids[0], p.ids[1]],
            )
        })
        .unwrap();
    let before = counters(&manager);
    guard_inserts(&manager);
    let mut req = request_for(&p, "equal_rank");
    req["combine_config"]["extra_factor_ids"] = json!([p.ids[0]]);
    shortage(&invalid(&router, &p, req).await, 2, 2);
    let mut req = request_for(&p, "regularized");
    req["combine_config"]["retrain_every"] = json!(5);
    // The first prediction day precedes slice 0. Offsets 5,10,15,20,25 hit 0,0,1,1,2.
    shortage(&invalid(&router, &p, req).await, 4, 2);
    assert_eq!(counters(&manager), before);
}

async fn retry(router: &Router, id: i64, expected: StatusCode) -> Value {
    let task = get(router, &format!("/api/tasks/{id}")).await;
    assert_eq!(task["status"], "failed");
    api(
        router,
        Method::POST,
        &format!("/api/tasks/{id}/retry"),
        Some(json!({"op_id":"active-folds","expected_state_version":task["state_version"]})),
        expected,
    )
    .await
}

#[tokio::test]
async fn legacy_one_column_run_cannot_restart_or_retry_into_compute() {
    let (dir, manager, router) = fixture(None);
    let p = publish(&manager, &router).await;
    manager.disable_auto_dispatch();
    // An offline writer with no market snapshot can only check the stored
    // inputs. This reproduces the old queued row without editing any slices.
    let offline = qsuite_factor_service::FactorService::from_pool(manager.db_pool().clone());
    let input = serde_json::from_value(request_for(&p, "equal_rank")).unwrap();
    let frozen = offline
        .create_study_combine_run(Some(&p.study.to_string()), &input)
        .unwrap();
    assert_eq!(frozen.input_factor_ids, p.ids);
    let id = frozen.id;
    offline.mark_study_combine_run_running(id).unwrap();
    let config = qsuite_jobs::JobsConfig {
        qworker_bin: common::worker::binary(),
        ..qsuite_jobs::JobsConfig::new(manager.layout().clone())
    };
    drop((router, manager, offline));
    let manager = JobManager::new(config).unwrap();
    let router = qsuited::http::build_router(manager.clone(), dir.path().join("web"));
    let url = format!("/api/tasks/{id}");
    assert_eq!(get(&router, &url).await["status"], "queued");
    let (stop, rx) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(rx).await }
    });
    let task = terminal(&router, &url).await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
    assert_eq!(task["status"], "failed", "{task}");
    assert_eq!(task["total_core_secs"].as_f64(), Some(0.0));
    let run = get(&router, &format!("{}/{id}", p.runs)).await;
    shortage(run["error_message"].as_str().unwrap(), 0, 0);
    assert!(run["result_factor_id"].is_null());
    let before = counters(&manager);
    guard_inserts(&manager);
    let error = retry(&router, id, StatusCode::CONFLICT).await;
    shortage(error["error"]["message"].as_str().unwrap(), 0, 0);
    assert_eq!(counters(&manager), before);
    assert_eq!(get(&router, &format!("{}/{id}", p.runs)).await, run);
}

#[tokio::test]
async fn recovery_uses_the_checkpoint_calendar_after_a_market_update() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&manager, &router).await;
    manager.disable_auto_dispatch();
    let mut req = request_for(&p, "regularized");
    req["combine_config"]["retrain_every"] = json!(11);
    let input = serde_json::from_value(req.clone()).unwrap();
    let store = manager.factor_service();
    let run = store
        .create_study_combine_run(Some(&p.study.to_string()), &input)
        .unwrap();
    let run = store.mark_study_combine_run_running(run.id).unwrap();
    let task = manager.task(run.id).unwrap();
    let market = qsuite_store::DataStore::new(manager.layout().market_dir());
    let pin = market.current_manifest_id().unwrap().unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            qsuite_storage::tasks::TaskStore::bind_task_snapshot_in(
                tx,
                run.id,
                task.run_epoch,
                &pin,
                "{}",
                &task.updated_at,
            )
        })
        .unwrap();
    // Offset 11 used to hit slice 1 exactly. Adding a trading day moves
    // this prediction into slice 0 for a new run, but not for recovery.
    let mut dates = market.read_trading_calendar().unwrap().dates().to_vec();
    dates.insert(48, TradeDate::from_ymd(2024, 9, 14).unwrap());
    market
        .publish_trading_calendar(&qsuite_core::TradingCalendar::new(dates).unwrap())
        .unwrap();
    assert_ne!(market.current_manifest_id().unwrap().unwrap(), pin);
    let (_, snapshot) = market.open_snapshot(Some(&pin)).unwrap();
    assert_eq!(snapshot.read_trading_calendar().unwrap().dates().len(), 120);
    let (_, factors) = store.study_combine_inputs(&run).unwrap();
    assert_eq!(factors.iter().map(|f| f.id).collect::<Vec<_>>(), p.ids);
    store
        .record_study_combine_run_failure(run.id, "interrupted", true)
        .unwrap();
    guard_inserts(&manager);
    shortage(&invalid(&router, &p, req).await, 0, 0);
    let error = retry(&router, run.id, StatusCode::CONFLICT).await;
    shortage(error["error"]["message"].as_str().unwrap(), 0, 0);
}

#[tokio::test]
async fn retry_keeps_valid_frozen_extra_after_status_change() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&manager, &router).await;
    let mut req = request_for(&p, "equal_rank");
    req["combine_config"]["extra_factor_ids"] = json!([p.ids[1]]);
    let input = serde_json::from_value(req).unwrap();
    let store = manager.factor_service();
    let frozen = store
        .create_study_combine_run(Some(&p.study.to_string()), &input)
        .unwrap();
    store
        .record_study_combine_run_failure(frozen.id, "interrupted", true)
        .unwrap();
    status(&router, p.study, p.ids[1], "rejected").await;
    let retried = retry(&router, frozen.id, StatusCode::OK).await;
    let task = retried["task_id"].as_i64().unwrap();
    let run = terminal(&router, &format!("{}/{task}", p.runs)).await;
    assert_eq!(run["status"], "completed", "{run}");
    assert_eq!(run["input_factor_ids"], json!(frozen.input_factor_ids));
    assert_eq!(run["combine_config"], json!(frozen.combine_config));
    assert_eq!(run["done_folds"], 8);
    assert_eq!(
        retry(&router, frozen.id, StatusCode::OK).await["task_id"],
        task
    );
    model_hash(&manager, &router, &p, &run).await;
}
