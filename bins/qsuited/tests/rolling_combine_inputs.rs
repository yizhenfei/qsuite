mod common;
#[expect(dead_code, reason = "reuse the offline market without building a CLI")]
#[path = "support/workbench.rs"]
mod workbench;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, factor_set_builds::finish_local_task, fixture, get};
use qsuite_factor_service::{FactorService, FactorSetSliceRecord};
use qsuite_factor_types::combine::decode_fold_models_blob;
use qsuite_jobs::{JobManager, JobsConfig};
use serde_json::{Value, json};
use tokio::time::{Duration, sleep, timeout};

const WAIT: Duration = Duration::from_secs(60);

struct Published {
    study: i64,
    set: i64,
    ids: Vec<i64>,
    slices: Vec<FactorSetSliceRecord>,
    url: String,
}

impl Published {
    async fn train_full(&self, router: &Router, manager: &JobManager, req: Value) -> Value {
        let run = api(
            router,
            Method::POST,
            &format!("{}?wait=true", self.url),
            Some(req),
            StatusCode::OK,
        )
        .await;
        assert_eq!(run["status"], "completed", "{run}");
        assert_eq!(run["input_factor_ids"], json!(self.ids));
        let store = manager.factor_service();
        assert_eq!(store.load_factor_set_slices(self.set).unwrap(), self.slices);
        run
    }
}

async fn set_status(router: &Router, study: i64, id: i64, status: &str) {
    api(
        router,
        Method::PUT,
        &format!("/api/factors/{id}?study_id={study}"),
        Some(json!({"status":status})),
        StatusCode::OK,
    )
    .await;
}

async fn publish(router: &Router, manager: &JobManager, states: &[&str]) -> Published {
    let dates = workbench::market_fixture(manager.layout(), 48, true);
    let body = json!({
        "name": "rolling-inputs", "universe": "000300.SH", "benchmark": "000300.SH",
        "min_list_days": 0, "neutralize": "none", "exec_price": "open",
        "ignore_discovery_watermark": false,
        "segments": [{"name":"train", "start_date":dates[47], "end_date":dates[119]}],
        "phases":[{"phase_kind":"factor_screening","segment_seq":1},{"phase_kind":"factor_combine","segment_seq":1}]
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
    let mut ids = Vec::new();
    for i in 0..15 {
        // The eighth formula appears only in later windows. The last seven are
        // past the final cutoff or have no watermark and must stay out.
        let watermark = match i {
            0..=6 => Some(dates[1]),
            7 => Some(dates[74]),
            8..=11 => Some(dates[119]),
            _ => None,
        };
        let mut body = json!({
            "toml":format!("[steps]\noutput = 'ts_sma(close, {}, 1)'",i+2),
            "watermark": watermark,
        });
        if i < states.len() {
            body["study"] = json!(study.to_string());
        }
        let factor = api(
            router,
            Method::POST,
            "/api/factors",
            Some(body),
            StatusCode::CREATED,
        )
        .await;
        let fid = factor["id"].as_i64().unwrap();
        ids.push(fid);
        if states.get(i) == Some(&"rejected") {
            set_status(router, study, fid, "rejected").await;
        }
    }
    let sets = format!("/api/studies/{study}/factor-sets");
    let body = json!({
        "name":"rolling-386", "source_kind":"derived",
        "spec":{"accepted_only":false, "rolling":{"auto_import_global":true, "step_bars":10, "window_bars":40, "eval_horizon":5}}
    });
    let queued = api(
        router,
        Method::POST,
        &sets,
        Some(body),
        StatusCode::ACCEPTED,
    )
    .await;
    let set = queued["id"].as_i64().unwrap();
    let build_id = queued["build_task_id"].as_i64().unwrap();
    let ready = wait_for_terminal(router, &format!("{sets}/{set}")).await;
    let ready = finish_local_task(manager, build_id, ready).await;
    assert_eq!(ready["status"], "ready", "{ready}");
    assert_eq!(ready["factor_count"], 8);
    let store = manager.factor_service();
    let slices = store.load_factor_set_slices(set).unwrap();
    assert_eq!(slices.len(), 8);
    for (index, slice) in slices.iter().enumerate() {
        assert_eq!(slice.slice_seq, index);
        let mut members = slice.factor_ids.clone();
        members.sort_unstable();
        assert_eq!(members, ids[..if index < 4 { 7 } else { 8 }]);
    }
    for (i, &id) in ids[..8].iter().enumerate() {
        let factor = store
            .get_factor_in_study(Some(study), &id.to_string())
            .unwrap();
        assert_eq!(
            factor.status.to_string(),
            states.get(i).copied().unwrap_or("evaluated")
        );
    }
    ids.truncate(8);
    Published {
        study,
        set,
        ids,
        slices,
        url: format!("/api/studies/{study}/combine-runs"),
    }
}

fn equal_rank(set: i64) -> Value {
    json!({"factor_set_id":set, "combine_config":{
        "linear":{"method":"equal_rank"},"train_window":0,"valid_window":0,
        "retrain_every":20,"label_horizon":1,"preprocess":"none"
    }})
}

async fn wait_for_terminal(
    router: &Router,
    url: &str,
) -> Result<Value, tokio::time::error::Elapsed> {
    timeout(WAIT, async {
        loop {
            let run = get(router, url).await;
            if matches!(
                run["status"].as_str().unwrap(),
                "ready" | "completed" | "failed" | "cancelled"
            ) {
                break run;
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
}

fn counts(manager: &JobManager) -> [i64; 5] {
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

// Also catch a task insert that would otherwise be rolled back.
fn forbid_enqueue(manager: &JobManager) {
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                "CREATE TEMP TRIGGER forbid_combine BEFORE INSERT ON tasks WHEN NEW.kind='combine'
                 BEGIN SELECT RAISE(ABORT, 'unexpected combine enqueue'); END;",
            )
        })
        .unwrap();
}

async fn rejected(router: &Router, url: &str, req: Value) -> String {
    let mut messages = Vec::new();
    for suffix in ["/dry-run", "?wait=false", "?wait=true"] {
        let error = api(
            router,
            Method::POST,
            &format!("{url}{suffix}"),
            Some(req.clone()),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(error["error"]["code"], "invalid_request");
        assert_ne!(error["valid"], true);
        messages.push(error["error"]["message"].as_str().unwrap().to_owned());
    }
    assert_eq!(messages[0], messages[1]);
    assert_eq!(messages[0], messages[2]);
    messages.remove(0)
}

async fn check_statuses(states: &[&str]) {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&router, &manager, states).await;
    let before = counts(&manager);
    forbid_enqueue(&manager);
    for req in [equal_rank(p.set), json!({"factor_set_id":p.set})] {
        let message = rejected(&router, &p.url, req).await;
        let mut remaining = message.as_str();
        for &id in &p.slices[0].factor_ids {
            let Some(status) = states.get(p.ids.iter().position(|&fid| fid == id).unwrap()) else {
                continue;
            };
            let detail = format!("slice #0 references factor #{id} with status '{status}'");
            assert_eq!(message.matches(&detail).count(), 1, "{message}");
            remaining = remaining.split_once(&detail).unwrap().1;
        }
        assert!(message.contains("evaluated or accepted"));
    }
    let store = manager.factor_service();
    assert_eq!(store.load_factor_set_slices(p.set).unwrap(), p.slices);
    for (id, status) in p.ids.iter().zip(states) {
        let factor = store
            .get_factor_in_study(Some(p.study), &id.to_string())
            .unwrap();
        assert_eq!(factor.status.to_string(), *status);
    }
    assert_eq!(counts(&manager), before);
    // The GRU channel resolver retains the full ready set.
    let study = store.resolve_study(Some(&p.study.to_string())).unwrap();
    let gru = FactorService::gru_inputs_in(&manager.db_pool().read(), &study, p.set).unwrap();
    let mut channels: Vec<_> = gru.iter().map(|f| f.id.unwrap()).collect();
    channels.sort_unstable();
    assert_eq!(channels, p.ids);
}

#[tokio::test]
async fn draft_slice_member_blocks_submission() {
    check_statuses(&["draft"]).await;
}

#[tokio::test]
async fn rejected_slice_member_blocks_submission() {
    check_statuses(&["rejected"]).await;
}

#[tokio::test]
async fn mixed_slice_reports_each_ineligible_member_once() {
    check_statuses(&["rejected", "draft"]).await;
}

#[tokio::test]
async fn published_set_is_reusable_after_the_draft_is_evaluated_and_accepted() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&router, &manager, &["draft"]).await;
    let before = counts(&manager);
    assert!(
        rejected(&router, &p.url, equal_rank(p.set))
            .await
            .contains("draft")
    );
    assert_eq!(counts(&manager), before);
    let eval = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/factor-evals", p.study),
        Some(json!({"factor":p.ids[0].to_string()})),
        StatusCode::ACCEPTED,
    )
    .await;
    let eval_id = eval["task_id"].as_i64().unwrap();
    let task = wait_for_terminal(&router, &format!("/api/tasks/{eval_id}")).await;
    let task = finish_local_task(&manager, eval_id, task).await;
    assert_eq!(task["status"], "completed", "{task}");
    set_status(&router, p.study, p.ids[0], "accepted").await;
    p.train_full(&router, &manager, equal_rank(p.set)).await;
}

#[tokio::test]
async fn complete_rolling_union_preserves_columns_and_active_folds() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&router, &manager, &[]).await;
    let req = equal_rank(p.set);
    let preview = api(
        &router,
        Method::POST,
        &format!("{}/dry-run", p.url),
        Some(req.clone()),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["valid"], true);
    assert_eq!(preview["factor_count"], 8);
    let run = p.train_full(&router, &manager, req).await;
    let model = get(
        &router,
        &format!(
            "/api/factors/{}?study_id={}",
            run["result_factor_id"], p.study
        ),
    )
    .await;
    let sha = model["lgbm_spec"]["model_blob_sha256"].as_str().unwrap();
    let blob = qsuite_storage::blobs::read_blob(&manager.layout().blobs_dir(), sha).unwrap();
    let folds = decode_fold_models_blob(&blob).unwrap();
    assert_eq!(folds.len(), p.slices.len());
    for (fold, slice) in folds.iter().zip(&p.slices) {
        let active = fold
            .active_input_indices
            .as_ref()
            .unwrap()
            .iter()
            .map(|&i| p.ids[usize::from(i)])
            .collect::<Vec<_>>();
        let mut expected = slice.factor_ids.clone();
        expected.sort_unstable();
        assert_eq!(active, expected);
    }
}

#[tokio::test]
async fn later_slice_requires_coverage_by_primary_or_extra_inputs() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&router, &manager, &[]).await;
    let mut req = equal_rank(p.set);
    req["input_factor_ids"] = json!(p.ids[..7]);
    let before = counts(&manager);
    let message = rejected(&router, &p.url, req.clone()).await;
    assert!(
        message.contains(&format!("slice #4 references factor #{} missing", p.ids[7])),
        "{message}"
    );
    assert_eq!(counts(&manager), before);
    req["combine_config"]["extra_factor_ids"] = json!([p.ids[7], p.ids[0], p.ids[7]]);
    let message = rejected(&router, &p.url, req.clone()).await;
    assert!(message.contains("duplicate extra factor id"), "{message}");
    assert_eq!(counts(&manager), before);
    req["combine_config"]["extra_factor_ids"] = json!([p.ids[7], p.ids[0]]);
    // Primary IDs allow repeated columns and are normalized independently.
    req["input_factor_ids"] = json!(
        p.ids[..7]
            .iter()
            .rev()
            .chain([&p.ids[0]])
            .collect::<Vec<_>>()
    );
    let created = api(
        &router,
        Method::POST,
        &format!("{}?wait=false", p.url),
        Some(req),
        StatusCode::ACCEPTED,
    )
    .await;
    let run_id = created["id"].as_i64().unwrap();
    let done = wait_for_terminal(&router, &format!("{}/{run_id}", p.url)).await;
    let done = finish_local_task(&manager, run_id, done).await;
    assert_eq!(done["status"], "completed", "{done}");
    assert_eq!(done["input_factor_ids"], json!(p.ids[..7]));
    assert_eq!(
        done["combine_config"]["extra_factor_ids"],
        json!([p.ids[0], p.ids[7]])
    );
}

#[tokio::test]
async fn ready_set_with_a_stale_member_index_uses_actual_slice_references() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&router, &manager, &[]).await;
    // Fault injection only on the materialized membership index.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "DELETE FROM study_factor_set_items WHERE set_id=? AND factor_id=?",
                [p.set, p.ids[7]],
            )
        })
        .unwrap();
    let before = counts(&manager);
    let mut req = equal_rank(p.set);
    let message = rejected(&router, &p.url, req.clone()).await;
    assert!(
        message.contains(&format!("slice #4 references factor #{} missing", p.ids[7])),
        "{message}"
    );
    assert_eq!(counts(&manager), before);
    req["input_factor_ids"] = json!(p.ids);
    p.train_full(&router, &manager, req).await;
}

#[tokio::test]
async fn invisible_reference_does_not_disclose_an_id() {
    let (_dir, manager, router) = fixture(None);
    let p = publish(&router, &manager, &[]).await;
    // Simulate a stale reference after publication, without editing any slice.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "DELETE FROM study_factors WHERE study_id=? AND factor_id=?",
                [p.study, p.ids[7]],
            )
        })
        .unwrap();
    let before = counts(&manager);
    forbid_enqueue(&manager);
    let message = rejected(&router, &p.url, equal_rank(p.set)).await;
    assert!(
        message.contains("slice #4 references an expression unavailable in this study"),
        "{message}"
    );
    assert!(!message.contains("factor #"), "{message}");
    assert_eq!(counts(&manager), before);
}

async fn restart(
    manager: JobManager,
    router: Router,
    dir: &tempfile::TempDir,
    p: &Published,
    id: i64,
) -> (JobManager, Router, Value) {
    manager
        .factor_service()
        .mark_study_combine_run_running(id)
        .unwrap();
    let cfg = JobsConfig {
        qworker_bin: common::worker::binary(),
        ..JobsConfig::new(manager.layout().clone())
    };
    drop((router, manager));
    let manager = JobManager::new(cfg).unwrap();
    let router = qsuited::http::build_router(manager.clone(), dir.path().join("web"));
    let url = format!("{}/{id}", p.url);
    assert_eq!(get(&router, &url).await["status"], "queued");
    let (stop, rx) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let m = manager.clone();
        async move { m.run_scheduler(rx).await }
    });
    let run = wait_for_terminal(&router, &url).await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
    (manager, router, run.unwrap())
}

async fn retry(router: &Router, id: i64, code: StatusCode) -> Value {
    let url = format!("/api/tasks/{id}");
    let task = get(router, &url).await;
    assert_eq!(task["status"], "failed");
    api(
        router,
        Method::POST,
        &format!("{url}/retry"),
        Some(json!({"expected_state_version": task["state_version"], "op_id":"rolling-retry"})),
        code,
    )
    .await
}

#[tokio::test]
async fn incomplete_legacy_snapshot_fails_before_compute_and_cannot_be_retried() {
    let (dir, manager, router) = fixture(None);
    let p = publish(&router, &manager, &["rejected", "draft"]).await;
    manager.disable_auto_dispatch();
    // Recreate only the legacy task row: the old resolver froze the six
    // evaluated inputs while referencing the original eight-member set.
    let mut req = equal_rank(p.set);
    req["factor_set_id"] = Value::Null;
    req["input_factor_ids"] = json!(p.ids[2..]);
    let created = api(
        &router,
        Method::POST,
        &p.url,
        Some(req),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = created["id"].as_i64().unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_combine_runs SET factor_set_id=?,training_plan_json=NULL WHERE task_id=?",
                [p.set, id],
            )
        })
        .unwrap();
    let (manager, router, run) = restart(manager, router, &dir, &p, id).await;
    assert_eq!(run["status"], "failed", "{run}");
    assert!(run["result_factor_id"].is_null());
    assert_eq!(run["input_factor_ids"], json!(p.ids[2..]));
    let task = get(&router, &format!("/api/tasks/{id}")).await;
    assert_eq!(task["total_core_secs"].as_f64(), Some(0.0), "{task}");
    let before = counts(&manager);
    forbid_enqueue(&manager);
    let message = rejected(&router, &p.url, equal_rank(p.set)).await;
    assert!(
        message.contains("rejected") && message.contains("draft"),
        "{message}"
    );
    let err = retry(&router, id, StatusCode::CONFLICT).await;
    for message in [&run["error_message"], &err["error"]["message"]] {
        for fid in &p.ids[..2] {
            let reason =
                format!("slice #0 references factor #{fid} missing from the frozen combine inputs");
            assert!(message.as_str().unwrap().contains(&reason), "{message}");
        }
    }
    assert_eq!(counts(&manager), before);
    assert_eq!(get(&router, &format!("{}/{id}", p.url)).await, run);
}

#[tokio::test]
async fn complete_snapshot_retries_and_restarts_after_status_change() {
    let (dir, manager, router) = fixture(None);
    let p = publish(&router, &manager, &[]).await;
    manager.disable_auto_dispatch();
    let mut req = equal_rank(p.set);
    req["input_factor_ids"] = json!(p.ids[..7]);
    req["combine_config"]["extra_factor_ids"] = json!([p.ids[7]]);
    let created = api(
        &router,
        Method::POST,
        &p.url,
        Some(req.clone()),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = created["id"].as_i64().unwrap();
    manager
        .factor_service()
        .record_study_combine_run_failure(id, "interrupted", true)
        .unwrap();
    set_status(&router, p.study, p.ids[0], "draft").await;
    set_status(&router, p.study, p.ids[7], "rejected").await;
    let before = counts(&manager);
    let message = rejected(&router, &p.url, req).await;
    assert!(
        message.contains("slice #0")
            && message.contains("draft")
            && message.contains("slice #4")
            && message.contains("rejected"),
        "{message}"
    );
    assert_eq!(counts(&manager), before);
    let retried = retry(&router, id, StatusCode::OK).await;
    let new_id = retried["task_id"].as_i64().unwrap();
    let (manager, _, run) = restart(manager, router, &dir, &p, new_id).await;
    assert_eq!(run["status"], "completed", "{run}");
    assert_eq!(run["input_factor_ids"], created["input_factor_ids"]);
    assert_eq!(run["combine_config"], created["combine_config"]);
    let store = manager.factor_service();
    assert_eq!(store.load_factor_set_slices(p.set).unwrap(), p.slices);
    assert_eq!(
        store
            .get_factor_in_study(Some(p.study), &p.ids[7].to_string())
            .unwrap()
            .status
            .to_string(),
        "rejected"
    );
}
