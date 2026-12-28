#[path = "frozen_combine_plan/admission.rs"]
mod admission;
#[path = "support/combine_market.rs"]
mod combine_market;
mod common;
#[path = "frozen_combine_plan/features.rs"]
mod features;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, factor_set_builds::finish_local_task, fixture, get};
use qsuite_factor_types::combine::decode_fold_models_blob;
use qsuite_jobs::JobManager;
use serde_json::{Value, json};
use tokio::time::{Duration, sleep, timeout};

const RUNS: &str = "/api/studies/1/combine-runs";
const SETS: &str = "/api/studies/1/factor-sets";

async fn terminal(router: &Router, manager: &JobManager, url: &str, task: i64) -> Value {
    let result = timeout(Duration::from_secs(90), async {
        loop {
            let row = get(router, url).await;
            if matches!(
                row["status"].as_str(),
                Some("ready" | "completed" | "failed" | "cancelled")
            ) {
                return row;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    finish_local_task(manager, task, result).await
}

async fn market(router: &Router, manager: &JobManager) {
    combine_market::publish(&manager.layout().market_dir());
    let study=api(router,Method::POST,"/api/studies",Some(json!({
        "name":"frozen","universe":"000906.SH","benchmark":"000906.SH",
        "neutralize":"market","exec_price":"open","min_list_days":0,"ignore_discovery_watermark":false,
        "holdout_policy":"rolling_continuation",
        "segments":[{"name":"train","start_date":"2024-09-11","end_date":"2024-12-31"},
                    {"name":"future","start_date":"2025-01-01","end_date":"2025-02-11"}],
        "phases":[{"phase_kind":"factor_screening","segment_seq":1},
                  {"phase_kind":"factor_combine","segment_seq":1},{"phase_kind":"holdout_audit","segment_seq":2}]
    })),StatusCode::CREATED).await;
    assert_eq!(study["id"], 1);
    for (expr, day) in [
        ("close", "09-03"),
        ("volume", "10-01"),
        ("open", "07-03"),
        ("low", "06-13"),
        ("high-low", "07-01"),
        ("high-close", "09-17"),
        ("ts_delta(close,2)", "12-24"),
        ("ts_delta(volume,3)", "12-31"),
        ("ts_delta(open,4)", "11-13"),
        ("close / open", "08-20"),
    ] {
        api(
            router,
            Method::POST,
            "/api/factors",
            Some(json!({
                "toml":format!("[steps]\noutput='{expr}'"),"watermark":format!("2024-{day}")
            })),
            StatusCode::CREATED,
        )
        .await;
    }
}

async fn publish(router: &Router, manager: &JobManager, cap: &str, name: &str) -> i64 {
    let r=api(router,Method::POST,SETS,Some(json!({
        "name":name,"source_kind":"derived","spec":{
            "accepted_only":false,"max_discovery_end_date":format!("2024-12-{cap}"),
            "rolling":{"step_bars":10,"window_bars":40,"auto_import_global":true,"eval_horizon":5}
        }
    })),StatusCode::ACCEPTED).await;
    let id = r["id"].as_i64().unwrap();
    let row = terminal(
        router,
        manager,
        &format!("{SETS}/{id}"),
        r["build_task_id"].as_i64().unwrap(),
    )
    .await;
    assert_eq!(row["status"], "ready", "{row}");
    assert_eq!(row["slice_count"], 8);
    assert_eq!(row["factor_count"], 8);
    id
}

fn rolling(set: i64, name: &str) -> Value {
    json!({"target_name":name,"factor_set_id":set,"combine_config":{
        "train_window":26,"valid_window":0,"retrain_every":10,"label_horizon":5,"linear":{"method":"equal_rank"}
    }})
}

async fn train(router: &Router, body: Value) -> Value {
    let row = api(
        router,
        Method::POST,
        &format!("{RUNS}?wait=true"),
        Some(body),
        StatusCode::OK,
    )
    .await;
    assert_eq!(row["status"], "completed", "{row}");
    row
}

async fn reject(router: &Router, body: Value) -> String {
    let mut messages = Vec::new();
    for url in [format!("{RUNS}/dry-run"), RUNS.into()] {
        let err = api(
            router,
            Method::POST,
            &url,
            Some(body.clone()),
            StatusCode::CONFLICT,
        )
        .await;
        messages.push(err["error"]["message"].as_str().unwrap().to_owned());
    }
    assert_eq!(messages[0], messages[1]);
    messages.remove(0)
}

async fn accept(router: &Router, id: i64) {
    api(
        router,
        Method::PUT,
        &format!("/api/factors/{id}?study_id=1"),
        Some(json!({"status":"accepted"})),
        StatusCode::OK,
    )
    .await;
}

async fn remove(router: &Router, set: i64) {
    api(
        router,
        Method::DELETE,
        &format!("{SETS}/{set}"),
        None,
        StatusCode::OK,
    )
    .await;
}

// The worker orders a slice by its columns in the frozen input vector.
fn selected(ordered: &[i64], slice: &[i64]) -> Vec<i64> {
    ordered
        .iter()
        .copied()
        .filter(|id| slice.contains(id))
        .collect()
}

fn members(manager: &JobManager, sha: &str, ids: &[i64]) -> Vec<Vec<i64>> {
    let blob = qsuite_storage::blobs::read_blob(&manager.layout().blobs_dir(), sha).unwrap();
    decode_fold_models_blob(&blob)
        .unwrap()
        .into_iter()
        .map(|fold| {
            fold.active_input_indices
                .unwrap()
                .into_iter()
                .map(|i| ids[usize::from(i)])
                .collect()
        })
        .collect()
}

#[tokio::test]
async fn same_initial_folds_independent_cutoffs_after_delete_and_live_last_window() {
    let (_dir, manager, router) = fixture(None);
    market(&router, &manager).await;
    let broad = publish(&router, &manager, "31", "broad").await;
    let narrow = publish(&router, &manager, "10", "narrow").await;
    let copy = publish(&router, &manager, "31", "copy").await;
    let store = manager.factor_service();
    let initial = store.load_factor_set_slices(broad).unwrap();
    let a = train(&router, rolling(broad, "broad_model")).await;
    let mut equivalent = rolling(copy, "other_name");
    equivalent["combine_config"]["train_window"] = json!(123);
    assert!(
        reject(&router, equivalent)
            .await
            .contains("same combination")
    );
    let b = train(&router, rolling(narrow, "narrow_model")).await;
    let mut fixed = rolling(broad, "fixed_model");
    fixed["factor_set_id"] = Value::Null;
    fixed["input_factor_ids"] = a["input_factor_ids"].clone();
    let f = train(&router, fixed).await;
    assert_eq!(f["done_folds"], 1);
    let ids = [&a, &b].map(|r| r["result_factor_id"].as_i64().unwrap());
    assert_ne!(ids[0], ids[1]);
    let mut first = None;
    for id in ids {
        let detail = store
            .get_factor_detail_in_study(Some(1), &id.to_string())
            .unwrap();
        let spec = detail.lgbm_spec.unwrap();
        let ordered = spec
            .input_factors
            .iter()
            .map(|f| f.id.unwrap())
            .collect::<Vec<_>>();
        let active = members(&manager, &spec.model_blob_sha256, &ordered);
        assert_eq!(
            active,
            initial
                .iter()
                .map(|s| selected(&ordered, &s.factor_ids))
                .collect::<Vec<_>>()
        );
        if let Some((hash, blob)) = first.replace((
            detail.factor.expr_hash.clone(),
            spec.model_blob_sha256.clone(),
        )) {
            assert_ne!(hash, detail.factor.expr_hash);
            assert_eq!(blob, spec.model_blob_sha256);
        }
        accept(&router, id).await;
    }
    remove(&router, narrow).await;
    api(
        &router,
        Method::POST,
        "/api/studies/1/advance",
        Some(json!({})),
        StatusCode::OK,
    )
    .await;
    let task: i64 = manager
        .db_pool()
        .read()
        .query_row("SELECT task_id FROM study_segment_eval_tasks", [], |r| {
            r.get(0)
        })
        .unwrap();
    let done = terminal(&router, &manager, &format!("/api/tasks/{task}"), task).await;
    assert_eq!(done["status"], "completed", "{done}");
    for (id, width) in ids.into_iter().zip([10, 8]) {
        let model = store.get_segment_combine_model(id, 1, 2).unwrap().unwrap();
        let ordered = model
            .input_factors
            .iter()
            .map(|f| f.id.unwrap())
            .collect::<Vec<_>>();
        assert_eq!(ordered.len(), width);
        let active = members(&manager, &model.model_blob_sha256, &ordered);
        assert_eq!(active.len(), 12);
        let saved = store
            .combine_continuation_plan(&store.resolve_study(Some("1")).unwrap(), id, 3)
            .unwrap()
            .unwrap();
        assert_eq!(saved.slices.len(), 11);
        for (fold, cols) in model.folds.iter().zip(active) {
            assert_eq!(
                cols,
                selected(&ordered, &saved.slices[fold.slice_seq.unwrap()].factor_ids)
            );
        }
    }
    let latest = get(&router, &format!("{SETS}/{broad}/slices/10")).await;
    let detail = get(&router, &format!("{SETS}/{broad}")).await;
    assert_eq!(detail["slices"][10], latest["slice"]);
    assert_eq!(detail["factor_count"], 10);
    for item in latest["items"].as_array().unwrap() {
        assert!(detail["items"].as_array().unwrap().contains(item));
        assert_eq!(item["total_slices"], 11);
        assert!(item["ir"].is_number());
    }
}

fn task_count(manager: &JobManager) -> i64 {
    manager
        .db_pool()
        .read()
        .query_row("SELECT count(*) FROM tasks", [], |r| r.get(0))
        .unwrap()
}

#[tokio::test]
async fn retry_after_delete_preserves_the_source_and_rejects_ambiguous_legacy_task() {
    let (_dir, manager, router) = fixture(None);
    market(&router, &manager).await;
    let set = publish(&router, &manager, "31", "original").await;
    let store = manager.factor_service();
    let submit = || {
        store
            .create_study_combine_run(
                Some("1"),
                &serde_json::from_value(rolling(set, "retry")).unwrap(),
            )
            .unwrap()
    };
    let lost = submit();
    store
        .record_study_combine_run_failure(lost.id, "stopped", true)
        .unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_combine_runs SET training_plan_json=NULL WHERE task_id=?",
                [lost.id],
            )
        })
        .unwrap();
    let saved = submit();
    assert!(
        reject(&router, rolling(set, "other"))
            .await
            .contains("same combination")
    );
    store
        .record_study_combine_run_failure(saved.id, "stopped", true)
        .unwrap();
    remove(&router, set).await;
    let count = task_count(&manager);
    for (id, expected) in [(lost.id, StatusCode::CONFLICT), (saved.id, StatusCode::OK)] {
        let state = get(&router, &format!("/api/tasks/{id}")).await;
        let path = format!("/api/tasks/{id}/retry");
        let body = json!({"op_id":"retry_plan","expected_state_version":state["state_version"]});
        let r = api(&router, Method::POST, &path, Some(body.clone()), expected).await;
        if id == lost.id {
            let msg = r["error"]["message"].as_str().unwrap();
            assert!(
                msg.contains("原切片") && msg.contains("按原意") && msg.contains("固定列"),
                "{msg}"
            );
            assert_eq!(task_count(&manager), count);
            continue;
        }
        let child = r["task_id"].as_i64().unwrap();
        let again = api(&router, Method::POST, &path, Some(body), StatusCode::OK).await;
        assert_eq!(again["task_id"], child);
        let done = terminal(&router, &manager, &format!("{RUNS}/{child}"), child).await;
        assert_eq!(done["status"], "completed", "{done}");
        assert_eq!(done["done_folds"], 8);
        assert_eq!(task_count(&manager), count + 1);
    }
}

#[tokio::test]
async fn legacy_fee_reuses_only_proven_rules_and_missing_rules_stop_before_unlock() {
    let (_dir, manager, router) = fixture(None);
    market(&router, &manager).await;
    let set = publish(&router, &manager, "31", "original").await;
    let copy = publish(&router, &manager, "31", "same_rule").await;
    let initial = train(&router, rolling(set, "original_model")).await;
    let id = initial["result_factor_id"].as_i64().unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                "UPDATE factor_combine_specs SET training_plan_json=NULL;
         UPDATE study_combine_runs SET training_plan_json=NULL;
         UPDATE factors SET expr_hash=lower(hex(zeroblob(32))) WHERE kind='linear';
         UPDATE studies SET fee_bps=15;",
            )
        })
        .unwrap();
    let mut body = rolling(copy, "original_model");
    body["combine_config"]["train_window"] = json!(100);
    let reeval = train(&router, body).await;
    assert_eq!(reeval["result_factor_id"], id);
    let biz: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT biz_counters_json FROM task_stats WHERE task_id=?",
            [reeval["id"].as_i64().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    let stats: Value = serde_json::from_str(&biz).unwrap();
    assert_eq!(stats["compute"]["EvalCombine"]["attempts"], 1);
    assert_eq!(stats["compute"].as_object().unwrap().len(), 1);
    let detail = manager
        .factor_service()
        .get_factor_detail_in_study(Some(1), &id.to_string())
        .unwrap();
    assert_eq!(detail.evals.len(), 2);
    assert!(
        reject(&router, rolling(set, "different_name"))
            .await
            .contains("same combination")
    );
    remove(&router, set).await;
    accept(&router, id).await;
    let before = task_count(&manager);
    let msg = reject(&router, rolling(copy, "original_model")).await;
    assert!(msg.contains("换名新建") && msg.contains("续滚"), "{msg}");
    let err = api(
        &router,
        Method::POST,
        "/api/studies/1/advance",
        Some(json!({})),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("替换采纳")
    );
    assert_eq!(task_count(&manager), before);
    let study = manager.factor_service().resolve_study(Some("1")).unwrap();
    assert_eq!(study.current_segment_seq, 1);
    assert!(study.segment(2).unwrap().unlocked_at.is_none());
    let new = train(&router, rolling(copy, "replacement")).await;
    assert_ne!(new["result_factor_id"], id);
}

#[tokio::test]
async fn validation_boundary_skips_unused_slices_but_checks_actual_members() {
    let (_dir, manager, router) = fixture(None);
    market(&router, &manager).await;
    let set = publish(&router, &manager, "31", "regularized").await;
    let config = json!({"train_window":26,"valid_window":5,"label_horizon":5,
                      "retrain_every":20,"linear":{"method":"regularized"}});
    let body = json!({"factor_set_id":set,"combine_config":config});
    let first = train(&router, body.clone()).await;
    let store = manager.factor_service();
    let spec = store
        .get_factor_detail_in_study(Some(1), &first["result_factor_id"].to_string())
        .unwrap()
        .lgbm_spec
        .unwrap();
    let seq: Vec<_> = spec.folds.iter().map(|f| f.slice_seq.unwrap()).collect();
    assert_eq!(seq, [0, 2, 4]);
    let orig = store.load_factor_set_slices(set).unwrap();
    let change = |index: usize, ids: &[i64]| {
        manager.db_pool().write_tx(|tx|tx.execute(
            "UPDATE study_factor_set_slices SET factor_ids_json=?1 WHERE set_id=?2 AND slice_seq=?3",
            (json!(ids).to_string(),set,index),
        )).unwrap();
    };
    change(6, &orig[6].factor_ids[1..]);
    let mut active = orig[0].factor_ids.clone();
    active.reverse();
    change(0, &active);
    assert!(
        reject(&router, body.clone())
            .await
            .contains("same combination")
    );
    let ids: Vec<i64> = serde_json::from_value(first["input_factor_ids"].clone()).unwrap();
    active[0] = *ids.iter().find(|id| !active.contains(id)).unwrap();
    change(0, &active);
    let second = train(&router, body).await;
    assert_ne!(second["result_factor_id"], first["result_factor_id"]);
    let updated = store
        .get_factor_detail_in_study(Some(1), &second["result_factor_id"].to_string())
        .unwrap()
        .lgbm_spec
        .unwrap();
    let prev = members(&manager, &spec.model_blob_sha256, &ids);
    let next = members(&manager, &updated.model_blob_sha256, &ids);
    assert_eq!(prev[0].len(), next[0].len());
    assert_ne!(prev[0], next[0]);
    assert_eq!(prev[1..], next[1..]);
}

#[tokio::test]
async fn frozen_parent_exclusions_and_ignored_watermark_survive_source_changes() {
    let (_dir, manager, router) = fixture(None);
    market(&router, &manager).await;
    let parent = publish(&router, &manager, "31", "parent_set").await;
    let ids = get(&router, &format!("{SETS}/{parent}")).await["factor_ids"].clone();
    let excluded = api(
        &router,
        Method::POST,
        SETS,
        Some(json!({
            "name":"excluded","source_kind":"manual","factor_ids":[ids[0],ids[1]]
        })),
        StatusCode::CREATED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    let change = |value| {
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE studies SET ignore_discovery_watermark=? WHERE id=1",
                    [value],
                )
            })
            .unwrap()
    };
    change(true);
    let queued=api(&router,Method::POST,SETS,Some(json!({
        "name":"locked","source_kind":"derived",
        "spec":{"parent_set_id":parent,"exclude_set_ids":[excluded],
                "rolling":{"step_bars":10,"window_bars":40,"eval_horizon":5,"auto_import_global":false}}
    })),StatusCode::ACCEPTED).await;
    let set = queued["id"].as_i64().unwrap();
    let detail = terminal(
        &router,
        &manager,
        &format!("{SETS}/{set}"),
        queued["build_task_id"].as_i64().unwrap(),
    )
    .await;
    assert_eq!(detail["factor_count"], 6, "{detail}");
    let run = train(&router, rolling(set, "with_deps")).await;
    let id = run["result_factor_id"].as_i64().unwrap();
    for sid in [set, parent, excluded] {
        remove(&router, sid).await;
    }
    change(false);
    let store = manager.factor_service();
    let study = store.resolve_study(Some("1")).unwrap();
    let plan = store
        .combine_continuation_plan(&study, id, 2)
        .unwrap()
        .unwrap();
    assert_eq!(plan.parent_ids.as_ref().unwrap().len(), 8);
    assert_eq!(plan.spec.exclude_ids.len(), 2);
    let date = "2024-02-01".parse().unwrap();
    let scope = qsuite_factor_service::RollingSliceScope {
        study_id: 1,
        segment_seq: 1,
        build_segment_seq: 1,
        window_end: date,
        resolved_segment_end: date,
        holdout_unlocked_at: None,
    };
    assert!(
        store
            .rolling_slice_candidates(&scope, &plan.spec)
            .unwrap()
            .is_empty()
    );
    let kept = store
        .rolling_candidates_for_plan(&scope, &plan.spec, Some(&plan))
        .unwrap();
    assert_eq!(kept.len(), 6);
    for row in kept {
        assert!(
            detail["factor_ids"]
                .as_array()
                .unwrap()
                .contains(&json!(row.factor_id))
        );
    }
}
