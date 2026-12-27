use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_factor_service::CreateMiningArenaInput;
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::tempdir;
use tower::ServiceExt;

async fn send(
    router: &axum::Router,
    method: Method,
    uri: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    let req = match body {
        Some(val) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(val.to_string()))
            .unwrap(),
        None => {
            builder = builder.header(header::ACCEPT, "application/json");
            builder.body(Body::empty()).unwrap()
        }
    };
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

#[tokio::test]
async fn llm_proposals_http_rbac_matrix_and_sanitization() {
    let tmp = tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let manager = JobManager::new(cfg).unwrap();
    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "r2023",
            description: "arena",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2019-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();

    let mk_token = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                mk_token("research-a", ApiTokenRole::Research),
                mk_token("research-b", ApiTokenRole::Research),
                mk_token("readonly-key", ApiTokenRole::ReadOnly),
                mk_token("admin-key", ApiTokenRole::Admin),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), tmp.path().join("web"), auth);

    // Existing admin-only endpoints remain strictly 403 for research
    for (method, path, payload) in [
        (Method::POST, "/api/jobs", Some(json!({}))),
        (Method::GET, "/api/llm/models", None),
        (Method::GET, "/api/llm/providers", None),
        (Method::GET, "/api/settings/mining", None),
    ] {
        let (st, body) = send(&router, method, path, "research-a", payload).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{path} must remain AdminOnly");
        assert_eq!(body["error"]["code"], "forbidden_role");
    }

    // ReadOnly cannot create proposal
    let (st, _) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/r2023/llm-proposals",
        "readonly-key",
        Some(json!({ "topic": "test" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Unknown field rejected with 422
    let (st, _) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/r2023/llm-proposals",
        "research-a",
        Some(json!({ "topic": "test", "bogus_field": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);

    // Research-A creates two proposals
    let (st, p1) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/r2023/llm-proposals",
        "research-a",
        Some(json!({
            "title": "低换手成长",
            "topic": "低换手盈利成长与业绩超预期",
            "preferred_field_groups": ["fundamental", "event"],
            "guidance_notes": "关注业绩超预期后的稳健漂移",
            "max_two_sided_turnover": 0.6,
            "max_ast_nodes": 36,
            "max_ast_depth": 6,
            "max_candidates": 40,
            "requested_model_id": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let p1_id = p1["id"].as_i64().unwrap();
    assert_eq!(p1["status"], "pending");
    assert_eq!(p1["max_candidates"], 40);
    assert!(p1.get("submitted_by").is_none());

    let (st, p2) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/r2023/llm-proposals",
        "research-a",
        Some(json!({ "topic": "第二条定向主题", "requested_model_id": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let p2_id = p2["id"].as_i64().unwrap();
    assert_eq!(p2["max_candidates"], 48);

    // Research-A can list & view own proposals
    let (st, list_a) = send(
        &router,
        Method::GET,
        "/api/llm-proposals",
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list_a.as_array().unwrap().len(), 2);

    // Research-B cannot see or cancel Research-A's proposals
    let (st, list_b) = send(
        &router,
        Method::GET,
        "/api/llm-proposals",
        "research-b",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list_b.as_array().unwrap().len(), 0);
    let (st, _) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{p1_id}"),
        "research-b",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p1_id}/cancel"),
        "research-b",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Research-A cannot approve or reject
    for action in ["approve", "reject"] {
        let (st, body) = send(
            &router,
            Method::POST,
            &format!("/api/llm-proposals/{p1_id}/{action}"),
            "research-a",
            Some(json!({})),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        assert_eq!(body["error"]["code"], "forbidden_role");
    }

    // Admin approves p1 -> sanitized job_progress visible to research-a, no secrets/endpoints leaked
    let (st, approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p1_id}/approve"),
        "admin-key",
        Some(json!({ "review_note": "ok" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(approved["status"], "approved");
    assert_eq!(approved["max_candidates"], 40);
    assert!(approved["job_id"].as_i64().is_some());
    assert_eq!(approved["job_progress"]["job_status"], "queued");
    let raw_json = approved.to_string();
    assert!(!raw_json.contains("api_key"));
    assert!(!raw_json.contains("endpoint"));
    assert!(!raw_json.contains("config_toml"));

    // Duplicate approve returns 409 Conflict
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p1_id}/approve"),
        "admin-key",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Admin rejects p2 -> approve after reject returns 409 Conflict
    let (st, rejected) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p2_id}/reject"),
        "admin-key",
        Some(json!({ "review_note": "too broad" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rejected["status"], "rejected");
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p2_id}/approve"),
        "admin-key",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Research-A cancels approved p1 -> cascades to linked job
    let (st, cancelled) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p1_id}/cancel"),
        "research-a",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(cancelled["job_progress"]["job_status"], "cancelled");

    // ReadOnly can read approved/cancelled proposal details
    let (st, ro_detail) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{p1_id}"),
        "readonly-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ro_detail["id"], p1_id);

    // Crypto arena (BTCUSDT.BINANCE benchmark) + exact Decimal string cost roundtrip via HTTP
    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_2023",
            description: "crypto perp arena",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();
    let (st, cp) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/crypto_2023/llm-proposals",
        "research-a",
        Some(json!({
            "topic": "BTC 永续资金费率均值回归",
            "preferred_field_groups": ["crypto_perp"],
            "max_candidates": 16,
            "max_total_cost": "12.34567890",
            "requested_model_id": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{cp}");
    assert_eq!(cp["max_total_cost"], "12.34567890");
    let cp_id = cp["id"].as_i64().unwrap();
    let (st, cp_approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{cp_id}/approve"),
        "admin-key",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{cp_approved}");
    assert_eq!(cp_approved["status"], "approved");
    assert_eq!(cp_approved["max_total_cost"], "12.34567890");

    // Budget decimal HTTP boundary checks: empty string, 29-decimal precision loss,
    // sub-cent CNY underflow (0.00000001 USD), and Decimal::MAX overflow all return 400.
    for bad in ["", "   ", "1.00000000000000000000000000001"] {
        let (st, _) = send(
            &router,
            Method::POST,
            "/api/mining-arenas/r2023/llm-proposals",
            "research-a",
            Some(json!({ "topic": "bad cost", "max_total_cost": bad, "requested_model_id": 1 })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "expected 400 for {bad:?}");
    }
    for bad_fx in ["0.00000001", "79228162514264337593543950335"] {
        let (st, p_fx) = send(
            &router,
            Method::POST,
            "/api/mining-arenas/r2023/llm-proposals",
            "research-a",
            Some(
                json!({ "topic": "fx bounds", "max_total_cost": bad_fx, "requested_model_id": 1 }),
            ),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let p_fx_id = p_fx["id"].as_i64().unwrap();
        let (st, _) = send(
            &router,
            Method::POST,
            &format!("/api/llm-proposals/{p_fx_id}/approve"),
            "admin-key",
            Some(json!({})),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 on approve for {bad_fx:?}"
        );
    }
}
