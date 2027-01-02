use super::*;
use axum::{
    body::Body,
    http::{Request, header},
};
use qsuite_storage::tasks::TaskStatus;
use qsuited::{auth::AuthService, http::build_router_with_auth};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Duration};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};
use tower::ServiceExt as _;

async fn reader_get(manager: &JobManager, uri: &str) -> StatusCode {
    let cfg = toml::from_str(&format!(
        r#"
        [[api_tokens]]
        name = "reader"
        role = "readonly"
        token_hash = "sha256:{:x}"
        "#,
        Sha256::digest(b"reader")
    ))
    .unwrap();
    let home = &manager.layout().home_dir;
    let auth = AuthService::from_config(cfg, home).unwrap();
    let router = build_router_with_auth(manager.clone(), home.join("web"), auth);
    let req = Request::builder()
        .uri(uri)
        .header(header::AUTHORIZATION, "Bearer reader")
        .header(header::HOST, "console.test")
        .body(Body::empty())
        .unwrap();
    router.oneshot(req).await.unwrap().status()
}

// Queue first so the tests can assert duplicate submissions reuse tasks deterministically.
async fn execute(manager: &JobManager, ids: &[i64]) {
    let (stop, shutdown) = watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    let results = timeout(Duration::from_secs(90), async {
        for &id in ids {
            loop {
                let task = manager.task(id).unwrap();
                match task.status {
                    TaskStatus::Completed => break,
                    TaskStatus::Queued | TaskStatus::Running => {
                        sleep(Duration::from_millis(40)).await
                    }
                    _ => {
                        return Err(format!(
                            "task {id} ended {:?}: {:?}",
                            task.status, task.error_message
                        ));
                    }
                }
            }
        }
        Ok(())
    })
    .await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
    results.unwrap().unwrap();
}

async fn diagnostics(router: &Router, sid: i64, ids: &[i64]) -> BTreeMap<i64, Value> {
    let mut reports = BTreeMap::new();
    for &id in ids {
        let result = get(
            router,
            &format!("/api/studies/{sid}/factors/{id}/cne5?segment=1&ret_kind=c2c"),
        )
        .await;
        assert_eq!(result["status"], "completed");
        let m = &result["summary"];
        assert!(m[PURE].is_number(), "{id} {m}");
        reports.insert(
            id,
            json!({
                "r2_total_mean":m["r2_total_mean"],"r2_style_mean":m["r2_style_mean"],
                "pure_rank_ic_ann_ir_5d":m[PURE],"ic_retention_5d":m["ic_retention_5d"],
            }),
        );
    }
    reports
}

async fn check_pages(
    router: &Router,
    base: &str,
    reports: &BTreeMap<i64, Value>,
    coverage: &Value,
) -> Vec<i64> {
    let mut ids: Vec<_> = reports.keys().copied().collect();
    for (sort, field) in [
        ("r2_total", "r2_total_mean"),
        ("r2_style", "r2_style_mean"),
        ("ic_retention_5d", "ic_retention_5d"),
        (PURE, PURE),
    ] {
        ids.sort_by(|a, b| {
            reports[b][field]
                .as_f64()
                .unwrap()
                .total_cmp(&reports[a][field].as_f64().unwrap())
                .then(a.cmp(b))
        });
        for (offset, id) in ids.iter().enumerate() {
            let page = get(
                router,
                &format!("{base}&cne5_ret_kind=c2c&sort={sort}&order=desc&offset={offset}&limit=1"),
            )
            .await;
            assert_eq!(page["cne5_coverage"], *coverage);
            assert_eq!(page["total"], ids.len());
            assert_eq!(page["items"].as_array().unwrap().len(), 1);
            assert_eq!(page["items"][0]["factor"]["id"], *id, "{sort}");
            assert_eq!(page["items"][0]["cne5"], reports[id]);
        }
    }
    ids
}

async fn check_inclusions(router: &Router, sets: &str, ranked: &[i64], cutoff: &Value) {
    let mut rule = json!({"min_pure_rank_ic_ann_ir_5d":cutoff,"cne5_ret_kind":"c2c"});
    let err = api(
        router,
        Method::POST,
        sets,
        Some(json!({
            "name":"fixed","factor_ids":ranked,"spec":rule
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains(&ranked[1].to_string()),
        "{err}"
    );
    let fixed = api(
        router,
        Method::POST,
        sets,
        Some(json!({
            "name":"fixed","factor_ids":[ranked[0]],"spec":rule
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(fixed["items"][0]["cne5"][PURE], *cutoff);
    assert_eq!(fixed["cne5_coverage"]["candidate_count"], 1);

    // An eligible include keeps the existing exemption from scalar thresholds.
    rule["max_factors"] = json!(1);
    rule["include_ids"] = json!([ranked[1]]);
    let forced = api(
        router,
        Method::POST,
        sets,
        Some(json!({
            "name":"included","spec":rule
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(forced["factor_ids"], json!([ranked[1]]));
    assert_eq!(forced["cne5_coverage"]["candidate_count"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_diagnostics_backfill_once_and_static_sets_freeze_the_selected_metrics() {
    let (_dir, manager, router) = fixture(None);
    let (sid, ids) = seed(&manager, &router).await;
    let market = model::publish(&manager);
    let base = format!("/api/factors?study_id={sid}");
    let list = format!("{base}&sort={PURE}&cne5_ret_kind=c2c&limit=1");
    let sets = format!("/api/studies/{sid}/factor-sets");
    let preview = format!("{sets}/preview");
    let spec = json!({"cne5_ret_kind":"c2c","sort_by":PURE,"max_factors":1});
    let create = json!({"name":"ranked","spec":spec});
    assert_eq!(reader_get(&manager, &list).await, StatusCode::FORBIDDEN);
    for (method, uri, body) in [
        (Method::GET, &list, None),
        (Method::POST, &preview, Some(spec.clone())),
        (Method::POST, &sets, Some(create.clone())),
    ] {
        let result = api(&router, method, uri, body, StatusCode::ACCEPTED).await;
        assert_eq!(
            result,
            json!({"cne5_pending":{"study_id":sid,"segment":1,"ret_kind":"c2c","factor_ids":ids,"missing_count":2}})
        );
    }
    assert_eq!(get(&router, &sets).await, json!([]));
    assert_eq!(get(&router, "/api/tasks").await["total"], 0);
    let backfill = format!("/api/studies/{sid}/factors/cne5-backfill");
    let input = json!({"segment":1,"ret_kind":"c2c","factor_ids":ids,"apply":true});
    let batch = api(
        &router,
        Method::POST,
        &backfill,
        Some(input.clone()),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(batch["missing_ids"], json!(ids));
    let again = api(
        &router,
        Method::POST,
        &backfill,
        Some(input.clone()),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(again["tasks"], batch["tasks"]);
    let jobs: Vec<_> = batch["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| {
            assert_eq!(task["ret_kind"], "c2c");
            task["task_id"].as_i64().unwrap()
        })
        .collect();
    assert_eq!(jobs.len(), 2);
    execute(&manager, &jobs).await;
    assert_eq!(reader_get(&manager, &list).await, StatusCode::OK);
    let hit = api(
        &router,
        Method::POST,
        &backfill,
        Some(input),
        StatusCode::OK,
    )
    .await;
    assert_eq!(hit["tasks"], json!([]));
    assert_eq!(hit["cached"], 2);
    let missing = api(
        &router,
        Method::GET,
        &format!("{base}&sort=r2_style&status=evaluated"),
        None,
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(missing["cne5_pending"]["ret_kind"], "o2o");
    assert_eq!(missing["cne5_pending"]["factor_ids"], json!([ids[1]]));
    let reports = diagnostics(&router, sid, &ids).await;
    let coverage = json!({"candidate_count":2,"evaluated_count":2,"invalid_count":0,"missing_count":0,"ret_kind":"c2c"});
    let ranked = check_pages(&router, &base, &reports, &coverage).await;
    let first = ranked[0];
    let top = &reports[&first];
    assert!(top[PURE].as_f64().unwrap() > reports[&ranked[1]][PURE].as_f64().unwrap());
    let cutoff = top[PURE].to_string().replace('+', "%2B");
    let page = get(
        &router,
        &format!(
            "{base}&cne5_ret_kind=c2c&filter=%7B%22min_pure_rank_ic_ann_ir_5d%22%3A{cutoff}%7D"
        ),
    )
    .await;
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["factor"]["id"], first);
    assert_eq!(page["cne5_coverage"], coverage);
    let result = api(&router, Method::POST, &preview, Some(spec), StatusCode::OK).await;
    assert_eq!(result["cne5_coverage"], coverage);
    assert_eq!(result["items"][0]["factor_id"], first);
    assert_eq!(result["items"][0]["cne5"], *top);
    let saved = api(
        &router,
        Method::POST,
        &sets,
        Some(create),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(saved["factor_ids"], json!([first]));
    assert_eq!(saved["cne5_coverage"], coverage);
    assert_eq!(saved["items"][0]["cne5"], *top);
    assert_eq!(saved["cne5_summary"][PURE]["p50"], top[PURE]);
    check_inclusions(&router, &sets, &ranked, &top[PURE]).await;

    // A valid archive with an undefined metric is not a request to recompute.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factor_cne5_evals SET pure_rank_ic_ann_ir_5d=NULL WHERE factor_id=?",
                [first],
            )
        })
        .unwrap();
    let page = get(&router, &list).await;
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["factor"]["id"], ranked[1]);
    assert_eq!(page["cne5_coverage"]["invalid_count"], 1);
    let valid = get(&router, &format!("{base}&cne5_ret_kind=c2c&sort=r2_total")).await;
    assert_eq!(valid["total"], 2);

    // A new digest inside the visible window invalidates the list, not the saved snapshot.
    let mut manifest = market.read_manifest().unwrap();
    manifest
        .tables
        .cne5_digests
        .get_mut(&"2024-01-05".parse().unwrap())
        .unwrap()[1] = "e".repeat(64);
    market.begin_publish().unwrap().commit(manifest).unwrap();
    let stale = api(&router, Method::GET, &list, None, StatusCode::ACCEPTED).await;
    assert_eq!(stale["cne5_pending"]["factor_ids"], json!(ids));
    assert_eq!(
        get(&router, &format!("{sets}/{}", saved["id"])).await,
        saved
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_orthogonal_uses_frozen_cne5_ranking_after_archive_replacement() {
    let (_dir, manager, router) = fixture(None);
    let (sid, ids) = seed(&manager, &router).await;
    model::publish(&manager);
    let sets = format!("/api/studies/{sid}/factor-sets");
    let batch = api(
        &router,
        Method::POST,
        &format!("/api/studies/{sid}/factors/cne5-backfill"),
        Some(json!({"segment":1,"ret_kind":"c2c","factor_ids":ids,"apply":true})),
        StatusCode::ACCEPTED,
    )
    .await;
    let jobs: Vec<_> = batch["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["task_id"].as_i64().unwrap())
        .collect();
    execute(&manager, &jobs).await;
    let spec = json!({"cne5_ret_kind":"c2c","sort_by":PURE,"max_factors":1,"max_abs_rank_corr":0.9,"exact_orthogonal":true});
    let preview = api(
        &router,
        Method::POST,
        &format!("{sets}/preview"),
        Some(spec.clone()),
        StatusCode::OK,
    )
    .await;
    let top = &preview["items"][0];
    assert!(top["cne5"][PURE].is_number());
    let queued = api(
        &router,
        Method::POST,
        &sets,
        Some(json!({"name":"exact","spec":spec})),
        StatusCode::ACCEPTED,
    )
    .await;
    let task = queued["build_task_id"].as_i64().unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factor_cne5_evals SET pure_rank_ic_ann_ir_5d=NULL",
                [],
            )
        })
        .unwrap();
    execute(&manager, &[task]).await;
    let published = get(&router, &format!("{sets}/{}", queued["id"])).await;
    assert_eq!(published["factor_ids"], json!([top["factor_id"]]));
    assert_eq!(published["items"][0]["cne5"], top["cne5"]);
    assert_eq!(published["cne5_summary"][PURE]["p50"], top["cne5"][PURE]);
    assert_eq!(published["cne5_coverage"], preview["cne5_coverage"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dated_request_only_needs_digests_through_its_own_end() {
    let (_dir, manager, router) = fixture(None);
    let (sid, _) = seed(&manager, &router).await;
    let sets = format!("/api/studies/{sid}/factor-sets");
    let spec = json!({"eval_start":"2024-01-02","eval_end":"2024-01-21","cne5_ret_kind":"c2c","sort_by":PURE});
    // Static preview must continue to reject PIT even on a snapshot without risk tables.
    let err = api(
        &router,
        Method::POST,
        &format!("{sets}/preview"),
        Some(spec.clone()),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("point-in-time")
    );
    let input = json!({"name":"historical","spec":spec});
    api(
        &router,
        Method::POST,
        &sets,
        Some(input.clone()),
        StatusCode::CONFLICT,
    )
    .await;
    let market = model::publish(&manager);
    let mut m = market.read_manifest().unwrap();
    assert!(
        m.tables
            .cne5_input_digests
            .remove(&"2024-01-23".parse().unwrap())
            .is_some()
    );
    market.begin_publish().unwrap().commit(m).unwrap();
    api(
        &router,
        Method::GET,
        &format!("/api/factors?study_id={sid}&sort={PURE}"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
    let queued = api(
        &router,
        Method::POST,
        &sets,
        Some(input),
        StatusCode::ACCEPTED,
    )
    .await;
    execute(&manager, &[queued["build_task_id"].as_i64().unwrap()]).await;
    let saved = get(&router, &format!("{sets}/{}", queued["id"])).await;
    assert_eq!(saved["status"], "ready");
    assert_eq!(saved["cne5_coverage"]["candidate_count"], 2);
    assert!(saved["items"][0]["cne5"][PURE].is_number());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dated_and_rolling_sets_compute_window_diagnostics_without_segment_archives() {
    let (_dir, manager, router) = fixture(None);
    let (sid, _) = seed(&manager, &router).await;
    model::publish(&manager);
    let sets = format!("/api/studies/{sid}/factor-sets");
    let mut details = Vec::new();
    let mut tasks = Vec::new();
    for (name, mut spec) in [
        (
            "dated",
            json!({"eval_start":"2024-01-02","eval_end":"2024-01-21"}),
        ),
        (
            "rolling",
            json!({"rolling":{"step_bars":1,"window_bars":20,"eval_horizon":1,"auto_import_global":false}}),
        ),
    ] {
        spec["max_r2_style"] = json!(1);
        spec["cne5_ret_kind"] = json!("c2c");
        spec["sort_by"] = json!(PURE);
        spec["max_factors"] = json!(1);
        let queued = api(
            &router,
            Method::POST,
            &sets,
            Some(json!({"name":name,"spec":spec})),
            StatusCode::ACCEPTED,
        )
        .await;
        tasks.push(
            queued["build_task_id"]
                .as_i64()
                .unwrap_or_else(|| panic!("{queued}")),
        );
        details.push(format!("{sets}/{}", queued["id"]));
    }
    execute(&manager, &tasks).await;
    let dated = get(&router, &details[0]).await;
    assert_eq!(dated["status"], "ready");
    assert_eq!(dated["factor_count"], 1);
    assert_eq!(dated["cne5_coverage"]["ret_kind"], "c2c");
    assert!(dated["items"][0]["cne5"][PURE].is_number());
    let rolling = get(&router, &details[1]).await;
    assert_eq!(rolling["status"], "ready");
    let slices = rolling["slices"].as_array().unwrap();
    assert!(slices.len() > 1, "{rolling}");
    for slice in slices {
        let detail = get(
            &router,
            &format!("{}/slices/{}", details[1], slice["slice_seq"]),
        )
        .await;
        let item = &detail["items"][0];
        let cne5 = &slice["cne5"];
        assert_eq!(cne5["coverage"]["ret_kind"], "c2c");
        assert!(item["cne5"][PURE].is_number());
        assert_eq!(cne5["members"][item["factor_id"].to_string()], item["cne5"]);
        assert_eq!(cne5["summary"][PURE]["mean"], item["cne5"][PURE]);
    }
    let cold = api(
        &router,
        Method::GET,
        &format!("/api/factors?study_id={sid}&cne5_ret_kind=c2c&sort={PURE}"),
        None,
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(cold["cne5_pending"]["missing_count"], 2);
}
