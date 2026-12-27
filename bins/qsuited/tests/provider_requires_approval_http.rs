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
async fn provider_requires_approval_http_e2e_and_rbac_boundaries() {
    let tmp = tempdir().unwrap();
    let config_path = tmp.path().join("qsuited.toml");
    std::fs::write(
        &config_path,
        "[llm.api_keys]\ndeepseek = \"http-test-deepseek-key\"\n",
    )
    .unwrap();
    let mut layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.config_path = Some(config_path.clone());
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout)).unwrap();
    let arena = manager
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

    // 1. Admin GET /api/llm/providers exposes requires_approval (codex=false, others=true); research gets 403
    let (st, providers) = send(
        &router,
        Method::GET,
        "/api/llm/providers",
        "admin-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let providers_arr = providers.as_array().unwrap();
    let codex_p = providers_arr.iter().find(|p| p["id"] == "codex").unwrap();
    let deepseek_p = providers_arr
        .iter()
        .find(|p| p["id"] == "deepseek")
        .unwrap();
    assert_eq!(codex_p["requires_approval"], false);
    assert_eq!(deepseek_p["requires_approval"], true);

    let (st, _) = send(
        &router,
        Method::GET,
        "/api/llm/providers",
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Admin POST/PUT /api/llm/providers handles default=true and explicit toggle
    let (st, created_p) = send(
        &router,
        Method::POST,
        "/api/llm/providers",
        "admin-key",
        Some(json!({
            "id": "custom-cli",
            "name": "Custom CLI",
            "protocol": "codex_cli",
            "endpoint": "codex",
            "sort_order": 5
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(created_p["requires_approval"], true);

    let (st, updated_p) = send(
        &router,
        Method::PUT,
        "/api/llm/providers/custom-cli",
        "admin-key",
        Some(json!({
            "id": "custom-cli",
            "name": "Custom CLI Exempt",
            "protocol": "codex_cli",
            "endpoint": "codex",
            "sort_order": 5,
            "requires_approval": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(updated_p["requires_approval"], false);

    let fake_codex = tmp.path().join("fake-codex.sh");
    std::fs::write(&fake_codex, "#!/bin/sh\necho \"Logged in\"\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_codex, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mut codex_prov = manager.store().get_provider("codex").unwrap().input;
    codex_prov.endpoint = fake_codex.display().to_string();
    manager.update_provider("codex", &codex_prov).unwrap();

    // 3. Create a model under seeded codex (exempt) and look up seeded deepseek (requires_approval=true)
    let (st, created_codex_model) = send(
        &router,
        Method::POST,
        "/api/llm/models",
        "admin-key",
        Some(json!({
            "provider_id": "codex",
            "api_model": "gpt-5-codex",
            "display_name": "GPT-5 Codex",
            "sort_order": 5,
            "supports_temperature": false,
            "supports_json_object": true,
            "reasoning_efforts": ["low", "medium", "high"],
            "default_reasoning_effort": "medium",
            "default_temperature": null,
            "default_max_tokens": 4096,
            "default_batch_size": 8,
            "timeout_secs": 120,
            "max_retries": 1,
            "pricing_source_id": null,
            "schedule": {
                "model": "gpt-5-codex",
                "currency": "USD",
                "timezone_offset_minutes": 0,
                "default_tier_name": "standard",
                "default_tier": {
                    "input_cache_hit_per_1m": "0",
                    "input_cache_miss_per_1m": "0",
                    "output_per_1m": "0"
                },
                "override_rules": []
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let codex_model_id = created_codex_model["id"].as_i64().unwrap();

    let (st, models) = send(&router, Method::GET, "/api/llm/models", "admin-key", None).await;
    assert_eq!(st, StatusCode::OK);
    let models_arr = models.as_array().unwrap();
    let deepseek_model_id = models_arr
        .iter()
        .find(|m| m["provider_id"] == "deepseek")
        .unwrap()["id"]
        .as_i64()
        .unwrap();

    // 3b. GET /api/capabilities exposes requires_approval bool for available models without leaking host paths.
    let (st, caps) = send(
        &router,
        Method::GET,
        "/api/capabilities",
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let cap_models = caps["llm_mining"]["models"].as_array().unwrap();
    let cap_codex = cap_models
        .iter()
        .find(|m| m["id"] == codex_model_id)
        .expect("logged-in codex model visible in capabilities");
    let cap_deepseek = cap_models
        .iter()
        .find(|m| m["id"] == deepseek_model_id)
        .expect("configured deepseek model visible in capabilities");
    assert_eq!(cap_codex["requires_approval"], false);
    assert_eq!(cap_deepseek["requires_approval"], true);
    let llm_caps_str = caps["llm_mining"].to_string();
    assert!(
        !llm_caps_str.contains(&fake_codex.display().to_string()),
        "capabilities must not leak codex endpoint path: {llm_caps_str}"
    );
    assert!(!llm_caps_str.contains("http-test-deepseek-key"));
    assert!(!llm_caps_str.contains("codex_cli"));

    // 4. research-a submits proposal on exempt provider with explicit reasoning_effort + batch_size
    //    -> 201 with immediate status=approved + job_id and persisted params in jobs.config_toml.
    let (st, p_auto) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/r2023/llm-proposals",
        "research-a",
        Some(json!({
            "topic": "intraday reversal exempt",
            "requested_model_id": codex_model_id,
            "reasoning_effort": "high",
            "batch_size": 4,
            "max_candidates": 16
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(p_auto["status"], "approved");
    assert_eq!(p_auto["reviewer_subject"], "auto");
    assert_eq!(p_auto["review_note"], "auto-approved");
    assert_eq!(p_auto["approved_model_id"], codex_model_id);
    assert_eq!(p_auto["effective_reasoning_effort"], "high");
    assert_eq!(p_auto["effective_batch_size"], 4);
    let auto_proposal_id = p_auto["id"].as_i64().unwrap();
    for token in ["research-a", "readonly-key", "admin-key"] {
        let (st, shown) = send(
            &router,
            Method::GET,
            &format!("/api/llm-proposals/{auto_proposal_id}"),
            token,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let note = shown["review_note"].as_str().unwrap_or_default();
        assert_eq!(note, "auto-approved");
        for forbidden in ["codex", "deepseek", "provider", "requires_approval"] {
            assert!(
                !note.contains(forbidden),
                "review_note for {token} must not expose {forbidden}: {note}"
            );
        }
    }
    let auto_job_id = p_auto["job_id"].as_i64().unwrap();
    assert_eq!(p_auto["task_id"], auto_job_id.to_string());

    // 5. research-a submits proposal on requires_approval=true provider -> stays pending, admin approves
    let (st, p_gated) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/r2023/llm-proposals",
        "research-a",
        Some(json!({
            "topic": "gated deepseek exploration",
            "requested_model_id": deepseek_model_id,
            "max_candidates": 16
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(p_gated["status"], "pending");
    let gated_proposal_id = p_gated["id"].as_i64().unwrap();
    let (st, p_gated_approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{gated_proposal_id}/approve"),
        "admin-key",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let gated_job_id = p_gated_approved["job_id"].as_i64().unwrap();

    // 6. Admin directly submits a job on the exempt codex provider
    let (st, admin_job) = send(
        &router,
        Method::POST,
        "/api/jobs",
        "admin-key",
        Some(json!({
            "mining_arena_id": arena.id,
            "model_id": codex_model_id,
            "title": "admin direct job",
            "config_toml": "[llm]\n"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let admin_job_id = admin_job["id"].as_i64().unwrap();

    // 7. Unified tasks API visibility & sanitization for research-a vs research-b vs readonly
    let (st, list_a) = send(
        &router,
        Method::GET,
        "/api/tasks?kind=mining",
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list_a["total"], 1);
    assert_eq!(list_a["items"][0]["task_id"], auto_job_id);
    assert_eq!(list_a["items"][0]["allowed_actions"], json!(["cancel"]));
    assert!(list_a["items"][0].get("llm_cost").is_none());
    assert!(list_a["items"][0].get("llm_input_tokens").is_none());

    let (st, view_a) = send(
        &router,
        Method::GET,
        &format!("/api/tasks/{auto_job_id}"),
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let auto_state_version = view_a["state_version"].as_i64().unwrap();

    let (st, _) = send(
        &router,
        Method::GET,
        &format!("/api/tasks/{auto_job_id}/events"),
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 24-way concurrent GET /api/tasks/{id}/events must never deadlock read pool,
    // and subsequent serial GET /api/tasks must succeed immediately.
    let mut futs = Vec::new();
    for _ in 0..24 {
        let r = router.clone();
        let uri = format!("/api/tasks/{auto_job_id}/events");
        futs.push(tokio::spawn(async move {
            send(&r, Method::GET, &uri, "research-a", None).await
        }));
    }
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        for f in futs {
            let (st, _) = f.await.unwrap();
            assert_eq!(st, StatusCode::OK);
        }
    })
    .await
    .expect("24 concurrent HTTP event reads must not time out");
    let (st, _) = send(
        &router,
        Method::GET,
        "/api/tasks?kind=mining",
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Other research, readonly, gated job, and admin job are all 404 on /api/tasks/{id}
    for (token, tid) in [
        ("research-b", auto_job_id),
        ("readonly-key", auto_job_id),
        ("research-a", gated_job_id),
        ("research-a", admin_job_id),
    ] {
        let (st, _) = send(
            &router,
            Method::GET,
            &format!("/api/tasks/{tid}"),
            token,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND, "token={token} tid={tid}");
    }

    // /api/jobs/* stays strictly 403 for research-a even on own auto-approved job
    for (method, path) in [
        (Method::GET, format!("/api/jobs/{auto_job_id}")),
        (Method::POST, format!("/api/jobs/{auto_job_id}/cancel")),
    ] {
        let (st, body) = send(&router, method, &path, "research-a", None).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{path} must stay AdminOnly");
        assert_eq!(body["error"]["code"], "forbidden_role");
    }

    // Non-cancel task action on own auto-approved task is 403 for research-a
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/tasks/{auto_job_id}/pause"),
        "research-a",
        Some(json!({"expected_state_version": auto_state_version})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Cancel own auto-approved mining task via POST /api/tasks/{id}/cancel succeeds
    let (st, cancelled_task) = send(
        &router,
        Method::POST,
        &format!("/api/tasks/{auto_job_id}/cancel"),
        "research-a",
        Some(json!({"expected_state_version": auto_state_version})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cancelled_task["status"], "cancelled");
    assert_eq!(cancelled_task["stop_reason"], "user_stopped");

    // Cancel own manually-approved proposal via POST /api/llm-proposals/{id}/cancel still works
    let (st, cancelled_gated) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{gated_proposal_id}/cancel"),
        "research-a",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cancelled_gated["status"], "cancelled");
    assert_eq!(cancelled_gated["job_progress"]["job_status"], "cancelled");

    // Clearing API key in qsuited.toml rejects exempt propose with 400 and leaves zero proposals.
    let (st, _) = send(
        &router,
        Method::PUT,
        "/api/llm/providers/deepseek",
        "admin-key",
        Some(json!({
            "id": "deepseek",
            "name": "DeepSeek 官方",
            "protocol": "openai_compat",
            "endpoint": "https://api.deepseek.com/v1",
            "sort_order": 0,
            "requires_approval": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    std::fs::write(&config_path, "[llm.api_keys]\ndeepseek = \"\"\n").unwrap();
    let (st, err_body) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/r2023/llm-proposals",
        "research-a",
        Some(json!({
            "topic": "should fail missing key",
            "requested_model_id": deepseek_model_id,
            "max_candidates": 16
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{err_body}");
}
