use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_factor_service::CreateMiningArenaInput;
use qsuite_jobs::{JobManager, JobsConfig, LlmModelInput};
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
) -> (StatusCode, String, Value) {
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
    let bytes = to_bytes(resp.into_body(), 2 * 1024 * 1024).await.unwrap();
    let raw = String::from_utf8(bytes.to_vec()).unwrap();
    let parsed = serde_json::from_str(&raw).unwrap_or(Value::Null);
    (status, raw, parsed)
}

fn setup_router_and_manager(
    home_dir: &std::path::Path,
    configure_deepseek_key: bool,
) -> (JobManager, axum::Router) {
    let layout = StorageLayout::new(home_dir.to_path_buf(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    if configure_deepseek_key {
        cfg.llm_api_keys
            .insert("deepseek".into(), "sk-super-secret-deepseek-9999".into());
    }
    let manager = JobManager::new(cfg).unwrap();
    let mk_token = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                mk_token("research-token", ApiTokenRole::Research),
                mk_token("readonly-token", ApiTokenRole::ReadOnly),
                mk_token("admin-token", ApiTokenRole::Admin),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), home_dir.join("web"), auth);
    (manager, router)
}

#[tokio::test]
async fn capabilities_exposes_sanitized_available_models_and_oneclick_approval_flow() {
    let tmp = tempdir().unwrap();
    let home = tmp.path().join("home");
    let (manager, router) = setup_router_and_manager(&home, true);

    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "oneclick_arena",
            description: "arena for oneclick proposal tests",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();

    // Add two custom deepseek models:
    // 1) reasoning model with supports_temperature = false and reasoning_efforts = ["low", "high"]
    // 2) chat model with supports_temperature = true and reasoning_efforts = []
    let base_schedule = manager.store().list_models().unwrap()[0].schedule.clone();
    let reasoning_model = manager
        .store()
        .create_model(&LlmModelInput {
            provider_id: "deepseek".into(),
            api_model: "deepseek-r1-strict".into(),
            display_name: "DeepSeek R1 Strict".into(),
            schedule: base_schedule.clone(),
            supports_temperature: false,
            supports_json_object: true,
            reasoning_efforts: vec!["low".into(), "high".into()],
            default_reasoning_effort: Some("low".into()),
            default_temperature: None,
            default_max_tokens: Some(16384),
            default_batch_size: Some(6),
            timeout_secs: Some(300),
            max_retries: Some(3),
            pricing_source_id: None,
            sort_order: 10,
        })
        .unwrap();
    let temp_model = manager
        .store()
        .create_model(&LlmModelInput {
            provider_id: "deepseek".into(),
            api_model: "deepseek-chat-custom".into(),
            display_name: "DeepSeek Chat Custom".into(),
            schedule: base_schedule,
            supports_temperature: true,
            supports_json_object: true,
            reasoning_efforts: vec![],
            default_reasoning_effort: None,
            default_temperature: Some(0.6),
            default_max_tokens: Some(8192),
            default_batch_size: Some(8),
            timeout_secs: Some(180),
            max_retries: Some(2),
            pricing_source_id: None,
            sort_order: 20,
        })
        .unwrap();

    // Identify an unconfigured provider model (e.g. kimi / volcengine seeded by migrations)
    let unconfigured_model = manager
        .store()
        .list_models()
        .unwrap()
        .into_iter()
        .find(|m| m.provider_id != "deepseek")
        .expect("seeded non-deepseek model must exist");

    // 1. GET /api/capabilities accessible to Research/ReadOnly/Admin; only configured models listed;
    //    strictly zero sensitive fields or secret values leaked.
    for tok in ["research-token", "readonly-token", "admin-token"] {
        let (st, raw, caps) = send(&router, Method::GET, "/api/capabilities", tok, None).await;
        assert_eq!(st, StatusCode::OK, "{tok}: {raw}");
        let models = caps["llm_mining"]["models"].as_array().unwrap();
        assert!(!models.is_empty());
        assert!(
            models.iter().all(|m| m["provider_id"] == "deepseek"),
            "unconfigured providers must be hidden: {models:?}"
        );
        assert!(
            models.iter().any(|m| m["id"] == reasoning_model.id),
            "configured reasoning model must be listed"
        );
        assert!(
            models.iter().filter(|m| m["is_default"] == true).count() == 1,
            "exactly one available model should be marked is_default"
        );
        // Whitelist & zero-secret check on llm_mining section
        let llm_section = caps["llm_mining"].to_string();
        for forbidden in [
            "api_key",
            "api_key_masked",
            "sk-super-secret",
            "9999",
            "endpoint",
            "api.deepseek.com",
            "protocol",
            "openai_compat",
            "pricing_source_id",
            &home.display().to_string(),
        ] {
            assert!(
                !llm_section.contains(forbidden),
                "capabilities.llm_mining leaked {forbidden:?}: {llm_section}"
            );
        }
        let first = &models[0];
        assert_eq!(first["requires_approval"], true);
        assert!(first["reference_rates"]["input_cache_hit_per_1m"].is_string());
        assert!(first["reference_rates"]["input_cache_miss_per_1m"].is_string());
        assert!(first["reference_rates"]["output_per_1m"].is_string());
    }

    // 2. Propose validation matrix:
    //    - missing requested_model_id -> 400
    let (st, _, err) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/oneclick_arena/llm-proposals",
        "research-token",
        Some(json!({ "topic": "missing model" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{err}");

    //    - nonexistent or unconfigured provider model_id -> uniform sanitized 400
    for bad_id in [999_999_i64, unconfigured_model.id] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            "/api/mining-arenas/oneclick_arena/llm-proposals",
            "research-token",
            Some(json!({ "topic": "unavailable model", "requested_model_id": bad_id })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "model {bad_id}: {raw}");
        assert!(raw.contains("/api/capabilities"), "{raw}");
        assert!(
            !raw.contains("endpoint") && !raw.contains("api_key"),
            "{raw}"
        );
    }

    //    - unsupported reasoning_effort on model without efforts or unknown effort -> 400
    for (mid, bad_effort) in [(temp_model.id, "high"), (reasoning_model.id, "ultra")] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            "/api/mining-arenas/oneclick_arena/llm-proposals",
            "research-token",
            Some(json!({
                "topic": "bad effort",
                "requested_model_id": mid,
                "reasoning_effort": bad_effort
            })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{mid}/{bad_effort}: {raw}");
    }

    //    - temperature on supports_temperature=false model or out-of-range -> 400
    for (mid, bad_temp) in [
        (reasoning_model.id, 0.5),
        (temp_model.id, -0.01),
        (temp_model.id, 2.01),
    ] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            "/api/mining-arenas/oneclick_arena/llm-proposals",
            "research-token",
            Some(json!({
                "topic": "bad temp",
                "requested_model_id": mid,
                "temperature": bad_temp
            })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{mid}/{bad_temp}: {raw}");
    }

    //    - batch_size out of range -> 400
    for bad_bs in [0, 129] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            "/api/mining-arenas/oneclick_arena/llm-proposals",
            "research-token",
            Some(json!({
                "topic": "bad batch",
                "requested_model_id": temp_model.id,
                "batch_size": bad_bs
            })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_bs}: {raw}");
    }

    // 3. Valid proposal with explicit reasoning_effort + batch_size propagates cleanly to MineConfig.
    let (st, _, p_reason) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/oneclick_arena/llm-proposals",
        "research-token",
        Some(json!({
            "title": "高推理定向挖掘",
            "topic": "低换手盈利成长因子",
            "requested_model_id": reasoning_model.id,
            "reasoning_effort": "high",
            "batch_size": 5,
            "max_candidates": 25,
            "max_rounds": 4,
            "max_total_cost": "4.50",
            "max_total_output_tokens": 90000
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{p_reason}");
    let p_reason_id = p_reason["id"].as_i64().unwrap();
    assert_eq!(
        p_reason["requested_model_display_name"],
        "DeepSeek R1 Strict"
    );
    assert_eq!(p_reason["requested_provider_name"], "DeepSeek 官方");
    assert_eq!(p_reason["requested_model_api_name"], "deepseek-r1-strict");
    assert_eq!(p_reason["reasoning_effort"], "high");
    assert_eq!(p_reason["effective_reasoning_effort"], "high");
    assert!(p_reason["effective_temperature"].is_null());
    assert_eq!(p_reason["batch_size"], 5);
    assert_eq!(p_reason["effective_batch_size"], 5);

    // 4. Attempting ANY override field in approve must be rejected with 422!
    for override_payload in [
        json!({ "model_id": temp_model.id }),
        json!({ "batch_size": 4 }),
        json!({ "max_candidates": 10 }),
        json!({ "max_rounds": 2 }),
        json!({ "max_total_cost": "1.00" }),
        json!({ "max_total_output_tokens": 5000 }),
        json!({ "reasoning_effort": "low" }),
        json!({ "temperature": 0.2 }),
    ] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            &format!("/api/llm-proposals/{p_reason_id}/approve"),
            "admin-token",
            Some(override_payload.clone()),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::UNPROCESSABLE_ENTITY,
            "override {override_payload} must be rejected: {raw}"
        );
    }

    // 5. One-click approve with {} launches job with exact locked proposal parameters.
    let (st, _, approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_reason_id}/approve"),
        "admin-token",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{approved}");
    assert_eq!(approved["status"], "approved");
    assert_eq!(approved["approved_model_id"], reasoning_model.id);
    assert_eq!(
        approved["approved_model_display_name"],
        "DeepSeek R1 Strict"
    );
    let job_id = approved["job_id"].as_i64().unwrap();
    let job = manager.store().get_job(job_id).unwrap();
    assert_eq!(job.model_id, reasoning_model.id);
    assert_eq!(job.reasoning_effort.as_deref(), Some("high"));
    let cfg = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
    assert_eq!(cfg.llm.reasoning_effort.as_deref(), Some("high"));
    assert_eq!(cfg.llm.batch_size, 5);
    assert_eq!(cfg.budget.max_candidates, Some(25));
    assert_eq!(cfg.budget.max_rounds, 4);

    // 6. Explicit temperature proposal propagates cleanly to MineConfig.
    let (st, _, p_temp) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/oneclick_arena/llm-proposals",
        "research-token",
        Some(json!({
            "topic": "温度透传验证",
            "requested_model_id": temp_model.id,
            "temperature": 0.25,
            "max_candidates": 12
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{p_temp}");
    assert_eq!(p_temp["temperature"], 0.25);
    assert_eq!(p_temp["effective_temperature"], 0.25);
    assert_eq!(p_temp["effective_batch_size"], 8);
    let p_temp_id = p_temp["id"].as_i64().unwrap();
    let (st, _, app_temp) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_temp_id}/approve"),
        "admin-token",
        Some(json!({ "review_note": "lgtm" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{app_temp}");
    let temp_job = manager
        .store()
        .get_job(app_temp["job_id"].as_i64().unwrap())
        .unwrap();
    let temp_cfg = qsuite_mining::MineConfig::deserialize_toml(&temp_job.config_toml).unwrap();
    assert_eq!(temp_cfg.llm.temperature, Some(0.25));
    assert_eq!(temp_cfg.llm.batch_size, 8);

    // 7. Model deleted between propose and approve -> clear 400 error (NEVER silent fallback!).
    let ephemeral_model = manager
        .store()
        .create_model(&LlmModelInput {
            provider_id: "deepseek".into(),
            api_model: "deepseek-ephemeral".into(),
            display_name: "DeepSeek Ephemeral".into(),
            schedule: manager.store().list_models().unwrap()[0].schedule.clone(),
            supports_temperature: true,
            supports_json_object: true,
            reasoning_efforts: vec![],
            default_reasoning_effort: None,
            default_temperature: None,
            default_max_tokens: None,
            default_batch_size: None,
            timeout_secs: None,
            max_retries: None,
            pricing_source_id: None,
            sort_order: 30,
        })
        .unwrap();
    let (st, _, p_del) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/oneclick_arena/llm-proposals",
        "research-token",
        Some(json!({
            "topic": "deleted before approval",
            "requested_model_id": ephemeral_model.id
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{p_del}");
    let p_del_id = p_del["id"].as_i64().unwrap();
    manager.store().delete_model(ephemeral_model.id).unwrap();

    // Detail echoes requested_model_display_name = null (never silently substitutes default!)
    let (st, _, p_del_detail) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{p_del_id}"),
        "admin-token",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(p_del_detail["requested_model_display_name"].is_null());

    // Approving after model deletion must fail cleanly with 400
    let (st, raw, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_del_id}/approve"),
        "admin-token",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{raw}");
    assert!(raw.contains("no longer exists"), "{raw}");

    // 8. Provider key cleared between propose and approve -> clear 400 error.
    let (st, _, p_nokey) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/oneclick_arena/llm-proposals",
        "research-token",
        Some(json!({
            "topic": "key removed before approval",
            "requested_model_id": temp_model.id
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{p_nokey}");
    let p_nokey_id = p_nokey["id"].as_i64().unwrap();

    // Reopen router against the same home_dir WITHOUT deepseek API key
    drop(router);
    drop(manager);
    let (_mgr_nokey, router_nokey) = setup_router_and_manager(&home, false);
    // Detail must report model_available = false with sanitized reason (no host paths)
    let (st, raw_detail, detail_nokey) = send(
        &router_nokey,
        Method::GET,
        &format!("/api/llm-proposals/{p_nokey_id}"),
        "admin-token",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{raw_detail}");
    assert_eq!(detail_nokey["model_available"], false);
    assert!(
        detail_nokey["model_unavailable_reason"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "{detail_nokey}"
    );
    assert!(
        !raw_detail.contains(&home.display().to_string()) && !raw_detail.contains("/data/"),
        "must not leak host paths: {raw_detail}"
    );

    let (st, raw, _) = send(
        &router_nokey,
        Method::POST,
        &format!("/api/llm-proposals/{p_nokey_id}/approve"),
        "admin-token",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{raw}");
    assert!(raw.contains("unavailable"), "{raw}");
}

async fn send_raw(
    router: &axum::Router,
    method: Method,
    uri: &str,
    token: &str,
    raw_body: &str,
) -> (StatusCode, String, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(raw_body.to_owned()))
        .unwrap();
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 2 * 1024 * 1024).await.unwrap();
    let raw = String::from_utf8(bytes.to_vec()).unwrap();
    let parsed = serde_json::from_str(&raw).unwrap_or(Value::Null);
    (status, raw, parsed)
}

#[tokio::test]
async fn qa_regressions_strict_json_toctou_key_clear_config_hash_and_approved_echo() {
    let tmp = tempdir().unwrap();
    let cfg_path = tmp.path().join("qsuited.toml");
    let write_cfg = |key: &str| {
        let body = if key.is_empty() {
            "[paths]\nhome_dir = 'home'\nbackup_dir = 'backups'\nmarket_dir = 'shared'\nmarket_read_only = true\n".to_owned()
        } else {
            format!(
                "[paths]\nhome_dir = 'home'\nbackup_dir = 'backups'\nmarket_dir = 'shared'\nmarket_read_only = true\n[llm.api_keys]\ndeepseek = '{key}'\n"
            )
        };
        std::fs::write(&cfg_path, body).unwrap();
    };
    write_cfg("sk-qa-secret-12345");
    let layout = qsuite_storage::config::resolve(Some(cfg_path.clone())).unwrap();
    let manager = JobManager::new(JobsConfig::new(layout)).unwrap();
    let mk_token = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                mk_token("research-token", ApiTokenRole::Research),
                mk_token("admin-token", ApiTokenRole::Admin),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), tmp.path().join("web"), auth);

    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "qa_arena",
            description: "qa regression arena",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();

    let count_jobs = || -> i64 {
        manager
            .db_pool()
            .read()
            .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
            .unwrap()
    };

    // 1. Strict JSON object parsing: arrays, primitives, trailing JSON/garbage, bad field types -> 422, zero jobs.
    let (st, _, p1) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/qa_arena/llm-proposals",
        "research-token",
        Some(json!({ "topic": "strict json test", "requested_model_id": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{p1}");
    let p1_id = p1["id"].as_i64().unwrap();
    assert_eq!(p1["model_available"], true);
    assert!(
        p1["effective_config_hash"]
            .as_str()
            .is_some_and(|h| h.len() == 64)
    );

    for bad_body in [
        r#"["array-note"]"#,
        r#"[]"#,
        r#""just-a-string""#,
        r#"123"#,
        r#"true"#,
        r#"null"#,
        r#"{}{"extra":1}"#,
        r#"{} garbage"#,
        r#"{"review_note":"ok"} trailing"#,
        r#"{"review_note": 123}"#,
        r#"{"expected_config_hash": 456}"#,
        r#"{"model_id": 1}"#,
    ] {
        for ep in ["approve", "reject", "cancel"] {
            let (st, raw, _) = send_raw(
                &router,
                Method::POST,
                &format!("/api/llm-proposals/{p1_id}/{ep}"),
                "admin-token",
                bad_body,
            )
            .await;
            assert_eq!(
                st,
                StatusCode::UNPROCESSABLE_ENTITY,
                "{ep} body={bad_body} got {st}: {raw}"
            );
        }
    }
    assert_eq!(
        count_jobs(),
        0,
        "rejected malformed payloads must create zero jobs"
    );

    // 2. TOCTOU race: clearing provider key in qsuited.toml while approval waits on SQLite write lock -> 400, zero jobs.
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let m_approve = manager.clone();
    let b_approve = barrier.clone();
    let handle = std::thread::spawn(move || {
        b_approve.wait();
        m_approve.approve_llm_mining_proposal(
            &qsuite_jobs::TaskActor::Admin,
            "admin",
            p1_id,
            qsuite_jobs::ApproveLlmMiningProposalInput::default(),
        )
    });
    manager
        .db_pool()
        .write_tx(|_tx| {
            barrier.wait();
            std::thread::sleep(std::time::Duration::from_millis(60));
            // Clear API key while holding the SQLite write lock.
            write_cfg("");
            Ok::<_, qsuite_jobs::JobsError>(())
        })
        .unwrap();
    let race_res = handle.join().unwrap();
    assert!(
        matches!(race_res, Err(qsuite_jobs::JobsError::Invalid(_))),
        "approval waiting on write lock must fail 400 after key cleared, got {race_res:?}"
    );
    assert_eq!(count_jobs(), 0, "TOCTOU failure must create zero jobs");
    let (st, _, p1_after_clear) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{p1_id}"),
        "admin-token",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(p1_after_clear["status"], "pending");
    assert_eq!(p1_after_clear["model_available"], false);
    assert!(p1_after_clear["model_unavailable_reason"].is_string());

    // Restore key for remaining tests.
    write_cfg("sk-qa-secret-12345");

    // 3. New proposal freezes effective batch_size/max_rounds on creation; later default mutation does NOT drift it.
    let (st, _, p_frozen) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/qa_arena/llm-proposals",
        "research-token",
        Some(json!({
            "topic": "frozen defaults proposal",
            "requested_model_id": 1,
            "max_candidates": 48
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{p_frozen}");
    let p_frozen_id = p_frozen["id"].as_i64().unwrap();
    let frozen_batch = p_frozen["effective_batch_size"].as_u64().unwrap();
    let frozen_rounds = p_frozen["max_rounds"].as_u64().unwrap();
    let frozen_hash = p_frozen["effective_config_hash"]
        .as_str()
        .unwrap()
        .to_owned();

    // Mutate model default_batch_size to 128 after proposal creation.
    let mut m1_input = manager.store().get_model(1).unwrap().input;
    m1_input.default_batch_size = Some(128);
    manager.store().update_model(1, &m1_input).unwrap();

    // Frozen proposal keeps exact original batch_size & max_rounds and approves cleanly with original hash.
    let (st, _, p_frozen_approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_frozen_id}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": frozen_hash })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{p_frozen_approved}");
    assert_eq!(p_frozen_approved["effective_batch_size"], frozen_batch);
    assert_eq!(p_frozen_approved["max_rounds"], frozen_rounds);
    let approved_job_id = p_frozen_approved["job_id"].as_i64().unwrap();
    let approved_job = manager.store().get_job(approved_job_id).unwrap();
    let approved_cfg =
        qsuite_mining::MineConfig::deserialize_toml(&approved_job.config_toml).unwrap();
    assert_eq!(approved_cfg.llm.batch_size as u64, frozen_batch);
    assert_eq!(approved_cfg.budget.max_rounds as u64, frozen_rounds);

    // 4. Finding #5: Mutating model & site defaults AFTER approval must NOT drift approved proposal's echo.
    let mut m1_mut = manager.store().get_model(1).unwrap().input;
    m1_mut.default_batch_size = Some(32);
    m1_mut.default_temperature = Some(1.9);
    manager.store().update_model(1, &m1_mut).unwrap();

    let (st, _, p_approved_recheck) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{p_frozen_id}"),
        "admin-token",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(p_approved_recheck["effective_batch_size"], frozen_batch);
    assert_eq!(p_approved_recheck["max_rounds"], frozen_rounds);
    assert_eq!(
        p_approved_recheck["effective_temperature"],
        p_frozen_approved["effective_temperature"]
    );

    // 5. Finding #2: Legacy pending proposal with NULL batch_size/max_rounds + stale expected_config_hash -> 409 Conflict!
    let legacy_id: i64 = manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO llm_mining_proposals(
                    mining_arena_id, status, submitted_by, submitted_by_subject,
                    topic, max_candidates, requested_model_id, model_explicit, created_at, updated_at
                 ) VALUES (1, 'pending', 'pid-leg', 'legacy', 'legacy drift test', 48, NULL, 0, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
                [],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(tx.last_insert_rowid())
        })
        .unwrap();
    let (st, _, legacy_before) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{legacy_id}"),
        "admin-token",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let stale_hash = legacy_before["effective_config_hash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(legacy_before["effective_batch_size"], 32);

    // Mutate default_batch_size from 32 -> 128 while admin has the old modal open.
    let mut m1_drift = manager.store().get_model(1).unwrap().input;
    m1_drift.default_batch_size = Some(128);
    manager.store().update_model(1, &m1_drift).unwrap();

    let jobs_before_conflict = count_jobs();
    let (st, raw_conflict, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{legacy_id}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": stale_hash })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{raw_conflict}");
    assert_eq!(
        count_jobs(),
        jobs_before_conflict,
        "409 must create zero jobs"
    );

    // Re-fetching shows updated batch_size=128 and new hash; approving with fresh hash succeeds.
    let (st, _, legacy_refreshed) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{legacy_id}"),
        "admin-token",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(legacy_refreshed["effective_batch_size"], 128);
    let fresh_hash = legacy_refreshed["effective_config_hash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(fresh_hash, stale_hash);
    let (st, _, legacy_approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{legacy_id}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": fresh_hash })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{legacy_approved}");
    assert_eq!(legacy_approved["status"], "approved");

    // Empty body "" on approve works cleanly as {}.
    let (st, raw_empty, _) = send_raw(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p1_id}/approve"),
        "admin-token",
        "",
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{raw_empty}");

    // 6. Finding #5a & Round-2/3 Item #2/#3: sanitize_public_text fully redacts multi-space host paths
    //    (including `market with spaces`) across capabilities and task errors with zero residue.
    for (input, expected) in [
        (
            "failed reading /data/home/yizhenfei/qsuited.toml and ~/.codex/auth.json",
            "failed reading [REDACTED_PATH] and [REDACTED_PATH]",
        ),
        ("/Users/foo bar/baz", "[REDACTED_PATH]"),
        ("/data/my dir/file.toml", "[REDACTED_PATH]"),
        ("~/my dir/auth.json", "[REDACTED_PATH]"),
        (
            "/tmp/market with spaces/sub dir/manifest.json",
            "[REDACTED_PATH]",
        ),
        ("/data/market with spaces/cn_a", "[REDACTED_PATH]"),
        ("~/market with spaces/auth.json", "[REDACTED_PATH]"),
        (
            "failed to open /data/market with spaces/store: No such file or directory",
            "failed to open [REDACTED_PATH]: No such file or directory",
        ),
        (
            "open \"/tmp/market with spaces/sub dir/manifest.json\" failed",
            "open \"[REDACTED_PATH]\" failed",
        ),
        (
            "open '/data/market with spaces/cn_a' (os error 2)",
            "open '[REDACTED_PATH]' (os error 2)",
        ),
        (
            "failed reading /data/market with spaces/my file.toml and ~/market with spaces/auth.json: permission denied",
            "failed reading [REDACTED_PATH] and [REDACTED_PATH]: permission denied",
        ),
        (
            "C:\\Users\\market with spaces\\My Docs\\secret.toml: access denied",
            "[REDACTED_PATH]: access denied",
        ),
    ] {
        let out = qsuite_jobs::sanitize_public_text(input);
        assert_eq!(out, expected, "sanitize_public_text mismatch for {input:?}");
        for leaked in [
            "market",
            "with",
            "spaces",
            "manifest.json",
            "auth.json",
            "secret.toml",
        ] {
            assert!(
                !out.contains(leaked),
                "sanitize_public_text leaked {leaked:?} in {out:?} from {input:?}"
            );
        }
    }

    // Real GET /api/capabilities with a `market with spaces` market_dir must leak zero path segments.
    let spaced_tmp = tempdir().unwrap();
    let spaced_cfg = spaced_tmp.path().join("qsuited.toml");
    let spaced_market_dir = spaced_tmp
        .path()
        .join("market with spaces")
        .join("sub dir")
        .join("cn_a store");
    std::fs::write(
        &spaced_cfg,
        format!(
            "[paths]\nhome_dir = 'home'\nbackup_dir = 'backups'\nmarket_dir = '{}'\nmarket_read_only = true\n",
            spaced_market_dir.display()
        ),
    )
    .unwrap();
    let spaced_layout = qsuite_storage::config::resolve(Some(spaced_cfg)).unwrap();
    let spaced_mgr = JobManager::new(JobsConfig::new(spaced_layout)).unwrap();
    let spaced_auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![mk_token("research-token", ApiTokenRole::Research)],
            ..Default::default()
        },
        &spaced_mgr.layout().home_dir,
    )
    .unwrap();
    let spaced_router = build_router_with_auth(
        spaced_mgr.clone(),
        spaced_tmp.path().join("web"),
        spaced_auth,
    );
    let (st, spaced_caps_raw, spaced_caps) = send(
        &spaced_router,
        Method::GET,
        "/api/capabilities",
        "research-token",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{spaced_caps_raw}");
    assert!(
        spaced_caps["data_store"]["error"].is_string()
            || spaced_caps["crypto_data_store"]["error"].is_string(),
        "expected unavailable data store error in capabilities: {spaced_caps_raw}"
    );
    for leaked in ["market with spaces", "sub dir", "cn_a store", "spaces"] {
        assert!(
            !spaced_caps_raw.contains(leaked),
            "GET /api/capabilities leaked {leaked:?}: {spaced_caps_raw}"
        );
    }

    // Real GET /api/tasks and GET /api/tasks/{id} with a failed task error containing `market with spaces`
    // must completely redact all spaced host path segments for Research role.
    let research_pid: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT submitted_by FROM llm_mining_proposals WHERE id = ?1",
            [p1_id],
            |r| r.get(0),
        )
        .unwrap();
    let leaked_task_id: i64 = manager
        .db_pool()
        .write_tx(|tx| {
            let tid = qsuite_storage::tasks::TaskStore::create_task_with_submitter_in(
                tx,
                qsuite_storage::tasks::TaskKind::FactorEval,
                "spaced path error test",
                None,
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                Some(research_pid.as_str()),
                "2026-01-01T00:00:00Z",
            )?;
            tx.execute(
                "UPDATE tasks SET status = 'failed', error_message = ?1 WHERE task_id = ?2",
                rusqlite::params![
                    "failed reading /data/market with spaces/sub dir/manifest.json: No such file; fallback ~/market with spaces/auth.json",
                    tid
                ],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(tid)
        })
        .unwrap();
    for task_uri in [
        "/api/tasks".to_owned(),
        format!("/api/tasks/{leaked_task_id}"),
    ] {
        let (st, raw_task, _) = send(&router, Method::GET, &task_uri, "research-token", None).await;
        assert_eq!(st, StatusCode::OK, "{task_uri}: {raw_task}");
        assert!(
            raw_task.contains("[REDACTED_PATH]"),
            "{task_uri}: {raw_task}"
        );
        for leaked in [
            "market",
            "with",
            "spaces",
            "sub dir",
            "manifest.json",
            "auth.json",
        ] {
            assert!(
                !raw_task.contains(leaked),
                "{task_uri} leaked {leaked:?}: {raw_task}"
            );
        }
    }

    let (st, caps_raw, _) = send(
        &router,
        Method::GET,
        "/api/capabilities",
        "research-token",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !caps_raw.contains(&tmp.path().display().to_string()) && !caps_raw.contains("/data/"),
        "capabilities leaked host path: {caps_raw}"
    );

    // 7. Round-2 Item #1 & #2 regressions:
    //    - Modifying arena end_date, model default_max_tokens, or empty reasoning_effort -> 409 Conflict
    //    - Effective AST node limit (site clamped 32 -> 14) matches execution 100%
    //    - Clearing credentials while passing stale expected_config_hash returns 400 (400 strictly before 409!)
    let mut m_r2_input = manager.store().get_model(1).unwrap().input;
    m_r2_input.api_model = "deepseek-r2-hash".into();
    m_r2_input.display_name = "DeepSeek R2 Hash".into();
    m_r2_input.reasoning_efforts = vec!["low".into(), "high".into()];
    m_r2_input.default_reasoning_effort = None;
    m_r2_input.default_max_tokens = Some(16_384);
    m_r2_input.default_batch_size = Some(8);
    let m_r2 = manager.store().create_model(&m_r2_input).unwrap();

    // Tighten site MiningDefaults max_ast_nodes to 14
    manager
        .db_pool()
        .write_tx(|tx| {
            let mut cur: qsuite_jobs::MiningDefaults = tx.query_row(
                "SELECT value_json FROM settings WHERE key='mining_defaults'",
                [],
                |row| {
                    let raw: String = row.get(0)?;
                    serde_json::from_str(&raw).map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(e),
                        )
                    })
                },
            )?;
            let mut tbl: toml::Table = toml::from_str(&cur.config_toml).unwrap();
            tbl.entry("complexity_gate")
                .or_insert_with(|| toml::Value::Table(toml::Table::new()))
                .as_table_mut()
                .unwrap()
                .insert("max_ast_nodes".into(), toml::Value::Integer(14));
            cur.config_toml = toml::to_string(&tbl).unwrap();
            tx.execute(
                "UPDATE settings SET value_json=?1 WHERE key='mining_defaults'",
                [serde_json::to_string(&cur)?],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(())
        })
        .unwrap();

    let (st, _, p_r2) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/qa_arena/llm-proposals",
        "research-token",
        Some(json!({
            "topic": "hash coverage and ast clamp alignment",
            "requested_model_id": m_r2.id,
            "max_ast_nodes": 32,
            "max_candidates": 24
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{p_r2}");
    let p_r2_id = p_r2["id"].as_i64().unwrap();
    // Proposal echo MUST reflect the real clamped AST bound (14, NOT 32!)
    assert_eq!(p_r2["max_ast_nodes"], 32);
    assert_eq!(p_r2["effective_max_ast_nodes"], 14);
    assert!(p_r2["effective_reasoning_effort"].is_null());
    let h_initial = p_r2["effective_config_hash"].as_str().unwrap().to_owned();

    // 7a. Modifying arena end_date changes effective_config_hash -> old hash returns 409
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE mining_arenas SET end_date = '2022-12-31' WHERE name = 'qa_arena'",
                [],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(())
        })
        .unwrap();
    let jobs_before = count_jobs();
    let (st, raw, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_r2_id}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": h_initial })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "arena end_date change must trigger 409: {raw}"
    );
    assert_eq!(count_jobs(), jobs_before);
    let (_, _, p_after_arena) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{p_r2_id}"),
        "admin-token",
        None,
    )
    .await;
    let h_after_arena = p_after_arena["effective_config_hash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(h_after_arena, h_initial);

    // 7b. Modifying model default_max_tokens changes effective_config_hash -> old hash returns 409
    let mut m_r2_tok = manager.store().get_model(m_r2.id).unwrap().input;
    m_r2_tok.default_max_tokens = Some(4096);
    manager.store().update_model(m_r2.id, &m_r2_tok).unwrap();
    let (st, raw, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_r2_id}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": h_after_arena })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "model default_max_tokens change must trigger 409: {raw}"
    );
    assert_eq!(count_jobs(), jobs_before);
    let (_, _, p_after_tok) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{p_r2_id}"),
        "admin-token",
        None,
    )
    .await;
    let h_after_tok = p_after_tok["effective_config_hash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(h_after_tok, h_after_arena);

    // 7c. Empty reasoning_effort drift (None -> default_reasoning_effort = "low") -> old hash returns 409
    let mut m_r2_eff = manager.store().get_model(m_r2.id).unwrap().input;
    m_r2_eff.default_reasoning_effort = Some("low".into());
    manager.store().update_model(m_r2.id, &m_r2_eff).unwrap();
    let (st, raw, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_r2_id}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": h_after_tok })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "empty reasoning_effort drift must trigger 409: {raw}"
    );
    assert_eq!(count_jobs(), jobs_before);
    let (_, _, p_after_eff) = send(
        &router,
        Method::GET,
        &format!("/api/llm-proposals/{p_r2_id}"),
        "admin-token",
        None,
    )
    .await;
    assert_eq!(p_after_eff["effective_reasoning_effort"], "low");
    let h_after_eff = p_after_eff["effective_config_hash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(h_after_eff, h_after_tok);

    // 7d. 400 strictly before 409: clear API key AND send stale hash -> must return 400 (NOT 409!)
    write_cfg("");
    let (st, raw, _) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_r2_id}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": h_initial })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "cleared credentials must return 400 before 409 even with stale hash: {raw}"
    );
    assert_eq!(count_jobs(), jobs_before);

    // Restore key and approve with latest hash -> succeeds and executes with AST nodes = 14!
    write_cfg("sk-qa-secret-12345");
    let (st, _, p_r2_approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{p_r2_id}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": h_after_eff })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{p_r2_approved}");
    assert_eq!(p_r2_approved["effective_max_ast_nodes"], 14);
    let r2_job = manager
        .store()
        .get_job(p_r2_approved["job_id"].as_i64().unwrap())
        .unwrap();
    let r2_cfg = qsuite_mining::MineConfig::deserialize_toml(&r2_job.config_toml).unwrap();
    assert_eq!(r2_cfg.complexity_gate.max_ast_nodes, 14);
    assert_eq!(r2_cfg.eval.end_date.as_deref(), Some("2022-12-31"));
    assert_eq!(r2_cfg.llm.max_tokens, Some(4096));
    assert_eq!(r2_cfg.llm.reasoning_effort.as_deref(), Some("low"));
}
