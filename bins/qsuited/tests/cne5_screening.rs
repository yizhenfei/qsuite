mod common;
#[path = "cne5_screening/model.rs"]
mod model;
#[path = "cne5_screening/worker.rs"]
mod worker;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, fixture, get};
use qsuite_jobs::JobManager;
use serde_json::{Value, json};

const PURE: &str = "pure_rank_ic_ann_ir_5d";

async fn study(router: &Router, universe: &str) -> i64 {
    let mut body = json!({
        "name":format!("stock_{}", universe.replace('-', "_")), "universe":universe,
        "benchmark":"000300.SH", "min_list_days":0, "neutralize":"none",
        "segments":[{"name":"train","start_date":"2024-01-02","end_date":"2024-01-24"},
                    {"name":"locked","start_date":"2024-01-25","end_date":"2024-02-29"}],
        "phases":[{"phase_kind":"factor_screening","segment_seq":1},
                  {"phase_kind":"holdout_audit","segment_seq":2}]
    });
    if universe == "crypto" {
        body["market"] = json!("crypto");
        body["universe"] = json!("BTCUSDT-PERP.BINANCE");
        body["benchmark"] = json!("BTCUSDT.BINANCE");
        body["bar_interval"] = json!("1h");
    }
    api(
        router,
        Method::POST,
        "/api/studies",
        Some(body),
        StatusCode::CREATED,
    )
    .await["id"]
        .as_i64()
        .unwrap()
}

async fn seed(manager: &JobManager, router: &Router) -> (i64, Vec<i64>) {
    manager.disable_auto_dispatch();
    let sid = study(router, "all-stock").await;
    let mut ids = Vec::new();
    for (name, signal) in [
        ("volume_alpha", "volume"),
        ("change_alpha", "ts_delta(volume, 1)"),
    ] {
        let factor = api(
            router, Method::POST, "/api/factors",
            Some(json!({"study":sid.to_string(),"name":name,"toml":format!("[steps]\noutput = '{signal}'"),"watermark":"2024-01-01"})),
            StatusCode::CREATED,
        ).await;
        ids.push(factor["id"].as_i64().unwrap());
    }
    manager.db_pool().write_tx(|tx| tx.execute(
        "UPDATE study_factors SET status=CASE WHEN factor_id=? THEN 'accepted' ELSE 'evaluated' END WHERE study_id=?",
        [ids[0],sid],
    )).unwrap();
    (sid, ids)
}

#[tokio::test]
async fn disabled_screen_needs_no_tables_and_new_fields_are_omitted() {
    let (_dir, manager, router) = fixture(None);
    let (sid, ids) = seed(&manager, &router).await;
    let list = format!("/api/factors?study_id={sid}");
    let sets = format!("/api/studies/{sid}/factor-sets");
    let page = get(&router, &list).await;
    assert_eq!(page["total"], ids.len());
    let preview = api(
        &router,
        Method::POST,
        &format!("{sets}/preview"),
        Some(json!({})),
        StatusCode::OK,
    )
    .await;
    let created = api(
        &router,
        Method::POST,
        &sets,
        Some(json!({"name":"plain","spec":{}})),
        StatusCode::CREATED,
    )
    .await;
    for response in [&page, &preview, &created] {
        assert!(response.get("cne5_coverage").is_none());
        assert!(response.get("cne5_summary").is_none());
        assert_eq!(response["items"].as_array().unwrap().len(), ids.len());
        assert!(
            response["items"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item.get("cne5").is_none())
        );
    }
    for (uri, body) in [
        (format!("{list}&sort=r2_total"), None),
        (
            format!("{list}&filter=%7B%22max_r2_style%22%3A0.5%7D"),
            None,
        ),
        (format!("{sets}/preview"), Some(json!({"sort_by":PURE}))),
        (
            sets.clone(),
            Some(json!({"name":"cold","spec":{"max_r2_total":0.5}})),
        ),
    ] {
        let method = if body.is_none() {
            Method::GET
        } else {
            Method::POST
        };
        let err = api(&router, method, &uri, body, StatusCode::CONFLICT).await;
        assert!(
            err["error"]["message"].as_str().unwrap().contains("qdata"),
            "{err}"
        );
    }
    assert_eq!(get(&router, &sets).await.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn scopes_locks_and_invalid_thresholds_are_checked_before_loading_risk_data() {
    let (_dir, manager, router) = fixture(None);
    let (sid, _) = seed(&manager, &router).await;
    for query in [
        "market=cn_a&sort=ic_retention_5d".to_owned(),
        "filter=%7B%22max_r2_total%22%3A1%7D".to_owned(),
        format!("study_id={sid}&cne5_ret_kind=c2c"),
        format!("study_id={sid}&sort=r2_total&cne5_ret_kind=x"),
        format!("study_id={sid}&filter=%7B%22max_r2_total%22%3A1.1%7D"),
        format!("study_id={sid}&filter=%7B%22max_r2_style%22%3A-1%7D"),
        format!("study_id={sid}&filter=%7B%22min_abs_pure_rank_ic_ann_ir_5d%22%3A-0.1%7D"),
    ] {
        api(
            &router,
            Method::GET,
            &format!("/api/factors?{query}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    for spec in [
        json!({"max_r2_total":1.1}),
        json!({"max_r2_style":-1}),
        json!({"min_abs_pure_rank_ic_ann_ir_5d":-0.01}),
        json!({"cne5_ret_kind":"c2c"}),
    ] {
        api(
            &router,
            Method::POST,
            &format!("/api/studies/{sid}/factor-sets/preview"),
            Some(spec.clone()),
            StatusCode::BAD_REQUEST,
        )
        .await;
        api(
            &router,
            Method::POST,
            &format!("/api/studies/{sid}/factor-sets"),
            Some(json!({"name":"invalid","spec":spec})),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let locked = api(
        &router,
        Method::GET,
        &format!("/api/factors?study_id={sid}&segment_seq=2&sort={PURE}"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
    assert!(
        locked["error"]["message"].as_str().unwrap().contains('2'),
        "{locked}"
    );
    for universe in ["all-etf", "crypto"] {
        let other = study(&router, universe).await;
        api(
            &router,
            Method::GET,
            &format!("/api/factors?study_id={other}&sort={PURE}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
        api(
            &router,
            Method::POST,
            &format!("/api/studies/{other}/factor-sets/preview"),
            Some(json!({"max_r2_style":0.5})),
            StatusCode::BAD_REQUEST,
        )
        .await;
        api(
            &router,
            Method::POST,
            &format!("/api/studies/{other}/factor-sets"),
            Some(json!({"name":"invalid","spec":{"sort_by":PURE}})),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    assert_eq!(get(&router, "/api/tasks").await["total"], 0);
}

#[tokio::test]
async fn pending_page_limits_backfill_ids_without_losing_the_full_candidate_count() {
    let (_dir, manager, router) = fixture(None);
    let (sid, ids) = seed(&manager, &router).await;
    let market = model::publish(&manager);
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                r#"
            WITH RECURSIVE extra(n) AS (SELECT 101 UNION ALL SELECT n+1 FROM extra WHERE n<201)
            INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,
                source,field_groups_json,created_at,updated_at)
            SELECT n,'expr','[steps]
output="high + '||n||'"','x'||n,'x'||n,'x'||n,'manual','["ohlcv"]','d','d' FROM extra;
        "#,
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
            SELECT ?,id,'evaluated','manual','d','d' FROM factors WHERE id >= 101",
                [sid],
            )
        })
        .unwrap();
    let uri = format!("/api/factors?study_id={sid}&segment_seq=1&sort=r2_style&limit=1&offset=99");
    let result = api(&router, Method::GET, &uri, None, StatusCode::ACCEPTED).await;
    let page = &result["cne5_pending"];
    assert_eq!(page["missing_count"], 103);
    let expected: Vec<_> = ids.into_iter().chain(101..199).collect();
    assert_eq!(page["factor_ids"], json!(expected));
    assert_eq!(page["ret_kind"], "o2o");

    let backfill = format!("/api/studies/{sid}/factors/cne5-backfill");
    let preview = api(
        &router,
        Method::POST,
        &backfill,
        Some(json!({"segment":1,"factor_ids":expected,"apply":false})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["missing_ids"], page["factor_ids"]);
    assert_eq!(preview["scanned"], 100);
    let too_many: Vec<_> = expected.into_iter().chain([199]).collect();
    api(
        &router,
        Method::POST,
        &backfill,
        Some(json!({"segment":1,"factor_ids":too_many,"apply":true})),
        StatusCode::BAD_REQUEST,
    )
    .await;

    let mut manifest = market.read_manifest().unwrap();
    manifest.tables.cne5_input_source = None;
    market.begin_publish().unwrap().commit(manifest).unwrap();
    let stale = api(&router, Method::GET, &uri, None, StatusCode::CONFLICT).await;
    assert!(
        stale["error"]["message"]
            .as_str()
            .unwrap()
            .contains("qdata"),
        "{stale}"
    );
    assert_eq!(get(&router, "/api/tasks").await["total"], 0);
}

#[tokio::test]
async fn explicit_backfill_rejects_ambiguous_or_invisible_candidates_before_enqueue() {
    let (_dir, manager, router) = fixture(None);
    let (sid, ids) = seed(&manager, &router).await;
    model::publish(&manager);
    let other = study(&router, "all-etf").await;
    let foreign = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({"study":other.to_string(),"name":"foreign","toml":"[steps]\noutput = 'high'"})),
        StatusCode::CREATED,
    )
    .await;
    let backfill = format!("/api/studies/{sid}/factors/cne5-backfill");
    for mut body in [
        json!({"factor_ids":ids,"scope":"accepted"}),
        json!({"factor_ids":ids,"after":0}),
        json!({"factor_ids":ids,"limit":2}),
        json!({"factor_ids":[]}),
        json!({"factor_ids":[ids[0],ids[0]]}),
        json!({"factor_ids":[ids[1],0]}),
        json!({"factor_ids":[-1]}),
        json!({"factor_ids":[ids[0],foreign["id"]]}),
        json!({"factor_ids":[ids[1],999999]}),
    ] {
        body["segment"] = json!(1);
        body["apply"] = json!(true);
        let err = api(
            &router,
            Method::POST,
            &backfill,
            Some(body),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(err["error"]["code"], "invalid_request");
    }
    assert_eq!(get(&router, "/api/tasks").await["total"], 0);
}
