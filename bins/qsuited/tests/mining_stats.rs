mod common;
#[path = "../../../crates/qsuite-jobs/tests/common/market.rs"]
mod market;

use axum::{
    Json, Router,
    extract::Request,
    http::{Method, StatusCode, header},
    middleware::map_request,
    routing::post,
};
use common::{api, get};
use qsuite_jobs::{JobManager, JobStatus, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::{
    net::TcpListener,
    sync::watch,
    time::{Duration, sleep, timeout},
};

fn as_user(app: &Router, token: &'static str) -> Router {
    app.clone()
        .layer(map_request(move |mut req: Request| async move {
            req.headers_mut().insert(
                header::AUTHORIZATION,
                format!("Bearer {token}").parse().unwrap(),
            );
            req
        }))
}

async fn completion() -> Json<serde_json::Value> {
    let candidates = (1..=4)
        .map(|n| {
            json!({
                "name": format!("ret_{n}"), "hypothesis": "momentum",
                "expr_toml": format!("[steps]\noutput = 'ts_ret(close, {n})'"), "parent_refs": []
            })
        })
        .collect::<Vec<_>>();
    Json(json!({
        "choices": [{"message": {"content": json!({"candidates": candidates}).to_string()}}],
        "usage": {"prompt_tokens": 11004, "prompt_cache_hit_tokens": 1024,
                  "prompt_cache_miss_tokens": 9980, "completion_tokens": 820, "cost": "1.25"}
    }))
}

#[tokio::test]
async fn approved_mining_round_reports_usage_to_admin_tasks_only() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    market::fixture(&layout.market_dir(), 10);
    let mut cfg = JobsConfig::new(layout);
    cfg.qworker_bin = common::worker::binary();
    cfg.worker.local_enabled = true;
    cfg.worker.compute_threads = Some(2);
    cfg.llm_api_keys
        .insert("deepseek".into(), "local-test".into());
    let manager = JobManager::new(cfg).unwrap();
    manager.disable_auto_dispatch();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut provider = manager.store().get_provider("deepseek").unwrap().input;
    provider.endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    manager
        .store()
        .update_provider("deepseek", &provider)
        .unwrap();
    let mock = Router::new().route("/v1/chat/completions", post(completion));
    let model = tokio::spawn(axum::serve(listener, mock).into_future());

    let api_tokens = [
        ("owner", ApiTokenRole::Research),
        ("viewer", ApiTokenRole::ReadOnly),
        ("admin", ApiTokenRole::Admin),
    ]
    .into_iter()
    .map(|(name, role)| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    })
    .collect();
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens,
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let app = build_router_with_auth(manager.clone(), dir.path().join("web"), auth);
    let owner = as_user(&app, "owner");
    let admin = as_user(&app, "admin");
    let arena = api(
        &owner,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "name":"usage", "universe":"all-stock", "benchmark":"000300.SH",
            "start_date":"2024-01-05", "end_date":"2024-01-24", "neutralize":"none", "ic_horizon":5
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(arena["ic_horizon"], 5);
    let proposal = api(
        &owner,
        Method::POST,
        "/api/mining-arenas/usage/llm-proposals",
        Some(json!({
            "topic": "momentum", "requested_model_id": 1,
            "max_candidates": 4, "max_rounds": 1, "batch_size": 4
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(proposal["status"], "pending");
    let approved = api(
        &admin,
        Method::POST,
        &format!("/api/llm-proposals/{}/approve", proposal["id"]),
        Some(json!({})),
        StatusCode::OK,
    )
    .await;
    let id = approved["job_id"].as_i64().unwrap();
    let (stop, rx) = watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(rx).await }
    });
    let job = timeout(Duration::from_secs(30), async {
        loop {
            let job = manager.store().get_job(id).unwrap();
            if !matches!(job.status, JobStatus::Running | JobStatus::Queued) {
                break job;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    stop.send_replace(true);
    timeout(Duration::from_secs(15), scheduler)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    model.abort();
    let job = job.expect("mining job stalled");
    assert_eq!(job.total_cost.to_string(), "1.25");
    assert_eq!(job.status, JobStatus::Completed, "{:?}", job.error_message);
    assert_eq!((job.total_generated, job.total_output_tokens), (4, 820));
    let metrics = get(&admin, &format!("/api/jobs/{id}/metrics")).await;
    assert_eq!(metrics.as_array().unwrap().len(), 1);
    assert_eq!(metrics[0]["input_cache_hit_tokens"], 1024);
    assert_eq!(metrics[0]["input_cache_miss_tokens"], 9980);
    assert_eq!(metrics[0]["output_tokens"], 820);
    assert_eq!(metrics[0]["rejected_syntax"], 0);
    assert_eq!(metrics[0]["round_cost"], "1.25");

    let list = "/api/tasks?kind=mining";
    let detail = format!("/api/tasks/{id}");
    let page = get(&admin, list).await;
    let task = get(&admin, &detail).await;
    let stored: (i64, i64, String) = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT llm_input_tokens, llm_output_tokens, llm_cost_usd
             FROM task_stats WHERE task_id=?1 AND is_finalized=1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(stored, (11004, 820, "0.18712575".into()));
    for item in [&page["items"][0], &task] {
        assert_eq!(item["task_id"], id);
        assert_eq!(item["llm_input_tokens"], 11004);
        assert_eq!(item["llm_output_tokens"], 820);
        assert_eq!(item["llm_cost"], "1.25");
        assert_eq!(item["llm_cost_usd"], stored.2);
        assert_eq!(item["llm_currency"], "CNY");
    }
    for reader in [owner, as_user(&app, "viewer")] {
        assert_eq!(get(&reader, list).await["total"], 0);
        api(&reader, Method::GET, &detail, None, StatusCode::NOT_FOUND).await;
    }
}
