mod common;
#[expect(dead_code, reason = "reuse the offline market without building a CLI")]
#[path = "support/workbench.rs"]
mod workbench;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, fixture};
use qsuite_jobs::JobManager;
use serde_json::{Value, json};

const INDEX: &str = "000300.SH";

async fn study(router: &Router, market: &str, universe: &str) -> i64 {
    let record = api(
        router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name":format!("study-{universe}"), "market": market, "universe": universe,
            "min_list_days":0, "neutralize":"none",
            "segments":[{"name":"train","start_date":"2024-01-04","end_date":"2024-05-31"}],
            "phases":[{"phase_kind":"factor_screening","segment_seq":1},
                      {"phase_kind":"factor_combine","segment_seq":1}]
        })),
        StatusCode::CREATED,
    )
    .await;
    record["id"].as_i64().unwrap()
}

fn counts(manager: &JobManager) -> (i64, i64) {
    manager
        .db_pool()
        .read()
        .query_row(
            "SELECT (SELECT count(*) FROM tasks), (SELECT count(*) FROM study_factor_sets)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

async fn rejected(router: &Router, url: &str, body: Value) -> String {
    let err = api(
        router,
        Method::POST,
        url,
        Some(body),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(err["error"]["code"], "invalid_request");
    let message = err["error"]["message"].as_str().unwrap();
    assert!(message.contains("scope_universe"), "{url}: {message}");
    message.to_owned()
}

fn gru_search(scope: &str) -> Value {
    json!({"mode":"mine","mine_config":{
        "walk_forward":{
            "window_mode":"rolling","train_window":240,"valid_window":40,"retrain_every":20,
            "label_mode":"cs_rank","preprocess":"cs_zscore","scope_universe":scope,"predict_scope":"all"
        },
        "search":{
            "strategy":"random","max_trials":1,"max_accepted":1,"search_seed":42,"device":"cpu",
            "feature_sets":["price_volume_std"],"seq_lens":[20],"hidden_sizes":[32],"num_layers":[1],
            "dropouts":[0.1],"losses":["ic_loss"],"label_horizons":[5],"learning_rates":[0.001],
            "epochs":2,"early_stopping_patience":1,"days_per_batch":4,"seeds_groups":[[42]]
        }
    }})
}

async fn rejects_everywhere(router: &Router, id: i64, scope: &str, reason: &str) {
    let root = format!("/api/studies/{id}");
    let message = rejected(
        router, &format!("{root}/factor-sets"),
        json!({"name":"invalid","source_kind":"derived","spec":{"scope_universe":scope,"eval_start":"2024-01-05"}}),
    ).await;
    assert!(message.contains(reason), "{scope}: {message}");
    for path in ["combine-runs/dry-run", "combine-runs?wait=false"] {
        let err = rejected(
            router,
            &format!("{root}/{path}"),
            json!({"combine_config":{"scope_universe":scope}}),
        )
        .await;
        assert_eq!(err, message);
    }
    for request in [
        json!({"mode":"train","gru_config":{"scope_universe":scope}}),
        gru_search(scope),
    ] {
        let err = rejected(router, &format!("{root}/gru-combines"), request).await;
        assert_eq!(err, message);
    }
}

#[tokio::test]
async fn malformed_unpublished_and_cross_market_scopes_never_enqueue() {
    let (_dir, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    workbench::market_fixture(manager.layout(), 12, true);
    let id = study(&router, "cn_a", "all-stock").await;
    let before = counts(&manager);
    for scope in ["", "all-stock", "all-etf", "600001.SH", "000001.SH"] {
        rejects_everywhere(&router, id, scope, "scope_universe").await;
    }
    rejects_everywhere(&router, id, "H00300.CSI", "not a stock universe index").await;
    rejects_everywhere(&router, id, "000852.SH", "no published constituent history").await;
    for (market, universe) in [
        ("cn_a", "all-etf"),
        ("cn_a", INDEX),
        ("crypto", "BTCUSDT-PERP.BINANCE"),
    ] {
        let unsupported = study(&router, market, universe).await;
        rejects_everywhere(&router, unsupported, INDEX, "all-stock cn_a").await;
    }
    let err = rejected(
        &router,
        "/api/mining-arenas/1/gru-runs",
        json!({"mode":"train","gru_config":{"scope_universe":INDEX}}),
    )
    .await;
    assert!(err.contains("study GRU combines"), "{err}");
    assert_eq!(counts(&manager), before);
}

#[tokio::test]
async fn valid_scope_requires_async_rolling_or_windowed_selection() {
    let (_dir, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    workbench::market_fixture(manager.layout(), 12, true);
    let id = study(&router, "cn_a", "all-stock").await;
    let before = counts(&manager);
    let url = format!("/api/studies/{id}/factor-sets");
    let spec = json!({"scope_universe":INDEX,"eval_start":"2024-01-05"});
    let err = rejected(&router, &format!("{url}/preview"), spec.clone()).await;
    assert!(err.contains("synchronous preview"), "{err}");
    let err = rejected(
        &router,
        &url,
        json!({"name":"no_window","source_kind":"derived","spec":{"scope_universe":INDEX}}),
    )
    .await;
    assert!(err.contains("eval_start"), "{err}");
    let err = rejected(
        &router,
        &url,
        json!({"name":"fixed","source_kind":"manual","factor_ids":[1],"spec":spec}),
    )
    .await;
    assert!(err.contains("factor_ids"), "{err}");
    assert_eq!(counts(&manager), before);

    let queued = api(&router, Method::POST, &url, Some(json!({
        "name":"rolling","source_kind":"derived","spec":{
            "scope_universe":INDEX,"rolling":{"window_bars":40,"step_bars":10,"eval_horizon":5,"auto_import_global":true}
        }
    })), StatusCode::ACCEPTED).await;
    assert_eq!(queued["spec"]["scope_universe"], INDEX);
    assert!(queued["build_task_id"].is_i64());
    let after = (before.0 + 1, before.1 + 1);
    assert_eq!(counts(&manager), after);
    for (path, mut request) in [
        (
            "combine-runs/dry-run",
            json!({"combine_config":{"scope_universe":"000852.SH"}}),
        ),
        (
            "combine-runs",
            json!({"combine_config":{"scope_universe":"000852.SH"}}),
        ),
        ("gru-combines", gru_search("000852.SH")),
    ] {
        request["factor_set_id"] = queued["id"].clone();
        let err = rejected(&router, &format!("/api/studies/{id}/{path}"), request).await;
        assert!(err.contains(INDEX) && err.contains("000852.SH"), "{err}");
    }
    assert_eq!(counts(&manager), after);
}

#[tokio::test]
async fn dry_run_resolves_unfiltered_and_filtered_prediction_without_writes() {
    let (_dir, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    workbench::market_fixture(manager.layout(), 12, true);
    let id = study(&router, "cn_a", "all-stock").await;
    for expr in ["open", "close"] {
        api(
            &router,
            Method::POST,
            "/api/factors",
            Some(json!({
                "study":id.to_string(),"watermark":"2024-01-03",
                "toml":format!("[steps]\noutput = '{expr}'")
            })),
            StatusCode::CREATED,
        )
        .await;
    }
    let updated = manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factors SET status='accepted' WHERE study_id=?",
                [id],
            )
        })
        .unwrap();
    assert_eq!(updated, 2);
    let before = counts(&manager);
    let url = format!("/api/studies/{id}/combine-runs/dry-run");
    let mut legacy = None;
    for (scope, prediction) in [
        (json!({}), "all-stock"),
        (json!({"scope_universe":null}), "all-stock"),
        (json!({"scope_universe":INDEX}), INDEX),
        (
            json!({"scope_universe":INDEX,"predict_scope":"all"}),
            "all-stock",
        ),
    ] {
        let mut config = json!({"linear":{"method":"equal_rank"},"train_window":0,"valid_window":0,"retrain_every":20,"label_horizon":1,"preprocess":"none"});
        config
            .as_object_mut()
            .unwrap()
            .extend(scope.as_object().unwrap().clone());
        let dry = api(
            &router,
            Method::POST,
            &url,
            Some(json!({"combine_config":config})),
            StatusCode::OK,
        )
        .await;
        assert_eq!(dry["valid"], true);
        assert_eq!(dry["selection_universe"], "all-stock");
        assert_eq!(dry["predict_universe"], prediction);
        if scope["scope_universe"].is_null() {
            assert_eq!(dry["train_universe"], "all-stock");
            assert!(dry["resolved_config"].get("scope_universe").is_none());
            assert_eq!(legacy.get_or_insert_with(|| dry.clone()), &dry);
        } else {
            assert_eq!(dry["train_universe"], INDEX);
            assert_eq!(dry["resolved_config"]["scope_universe"], INDEX);
            assert_eq!(
                dry["resolved_config"]["predict_scope"],
                if prediction == INDEX {
                    "filtered"
                } else {
                    "all"
                }
            );
        }
    }
    assert_eq!(counts(&manager), before);
}
