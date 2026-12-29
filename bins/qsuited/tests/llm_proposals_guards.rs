#[path = "llm_proposals_guards/style_limits.rs"]
mod style_limits;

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

fn setup(home: &std::path::Path) -> (JobManager, axum::Router) {
    let layout = StorageLayout::new(home.to_path_buf(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "sk-super-secret-guards-7777".into());
    let manager = JobManager::new(cfg).unwrap();
    let mk = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                mk("research-token", ApiTokenRole::Research),
                mk("readonly-token", ApiTokenRole::ReadOnly),
                mk("admin-token", ApiTokenRole::Admin),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), home.join("web"), auth);
    (manager, router)
}

#[tokio::test]
async fn http_llm_proposals_guards_capabilities_rbac_and_approval_roundtrip() {
    let tmp = tempdir().unwrap();
    let (manager, router) = setup(&tmp.path().join("home"));

    for (name, market, universe, neut, exec, bar_interval) in [
        ("cn_stock", "cn_a", "all-stock", "industry", "open", "1d"),
        ("cn_etf", "cn_a", "all-etf", "none", "open", "1d"),
        (
            "btc_perp",
            "crypto",
            "BTCUSDT.BINANCE",
            "none",
            "open",
            "1h",
        ),
    ] {
        let (benchmark, min_list_days) = if market == "crypto" {
            ("BTCUSDT.BINANCE", 0)
        } else {
            ("000300.SH", 60)
        };
        manager
            .factor_service()
            .create_mining_arena(CreateMiningArenaInput {
                market,
                bar_interval,
                fee_bps: 0.0,
                name,
                description: "",
                universe,
                benchmark,
                min_list_days,
                neutralize: neut,
                exec_price: exec,
                start_date: "2022-01-01",
                end_date: "2023-12-31",
                ..Default::default()
            })
            .unwrap();
    }

    // 1. Capabilities exposes canonical_field_groups across all roles without secret leaks.
    let mut model_id = 0_i64;
    for tok in ["research-token", "readonly-token", "admin-token"] {
        let (st, raw, caps) = send(&router, Method::GET, "/api/capabilities", tok, None).await;
        assert_eq!(st, StatusCode::OK, "{tok}: {raw}");
        let groups = caps["llm_mining"]["canonical_field_groups"]
            .as_array()
            .expect("canonical_field_groups array");
        assert_eq!(groups.len(), qsuite_mining::canonical_field_groups().len());
        assert!(groups.contains(&json!("fundamental")));
        assert!(groups.contains(&json!("ownership")));
        let llm_str = caps["llm_mining"].to_string();
        assert!(!llm_str.contains("sk-super-secret"));
        model_id = caps["llm_mining"]["models"][0]["id"].as_i64().unwrap();
    }

    // 2. ReadOnly cannot create guarded proposals (403).
    let (st, _, _) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/cn_stock/llm-proposals",
        "readonly-token",
        Some(json!({
            "topic": "readonly forbidden",
            "requested_model_id": model_id,
            "excluded_field_groups": ["fundamental"],
            "auto_flip_sign": false,
            "min_corr_vol": -0.1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. Unknown field returns 422.
    let (st, _, _) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/cn_stock/llm-proposals",
        "research-token",
        Some(json!({
            "topic": "typo field",
            "requested_model_id": model_id,
            "min_corr_volatility": -0.1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);

    // 4. Overlap & cross-market & ETF validation return 400.
    for (arena, payload, expected_sub) in [
        (
            "cn_stock",
            json!({
                "topic": "overlap",
                "requested_model_id": model_id,
                "preferred_field_groups": ["fundamental"],
                "excluded_field_groups": ["fundamental"]
            }),
            "overlap",
        ),
        (
            "btc_perp",
            json!({
                "topic": "crypto style invalid",
                "requested_model_id": model_id,
                "min_corr_vol": -0.1
            }),
            "min_corr_vol",
        ),
        (
            "cn_etf",
            json!({
                "topic": "etf size invalid",
                "requested_model_id": model_id,
                "min_corr_size": -0.2
            }),
            "min_corr_size",
        ),
    ] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            &format!("/api/mining-arenas/{arena}/llm-proposals"),
            "research-token",
            Some(payload),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{arena}: {raw}");
        assert!(raw.contains(expected_sub), "{arena}: {raw}");
    }

    // 5. Research submits valid guarded proposal -> 201 -> Admin approves -> 200.
    let (st, raw, created) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/cn_stock/llm-proposals",
        "research-token",
        Some(json!({
            "topic": "纯价量正向低波因子",
            "requested_model_id": model_id,
            "preferred_field_groups": ["ohlcv"],
            "excluded_field_groups": ["fundamental", "ownership"],
            "auto_flip_sign": false,
            "min_corr_vol": -0.15,
            "min_corr_size": -0.25,
            "max_candidates": 16
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{raw}");
    assert_eq!(
        created["excluded_field_groups"],
        json!(["fundamental", "ownership"])
    );
    assert_eq!(created["auto_flip_sign"], false);
    assert_eq!(created["effective_auto_flip_sign"], false);
    assert_eq!(created["min_corr_vol"], -0.15);
    assert_eq!(created["effective_min_corr_vol"], -0.15);
    assert_eq!(created["min_corr_size"], -0.25);
    assert_eq!(created["effective_min_corr_size"], -0.25);

    let pid = created["id"].as_i64().unwrap();
    let hash = created["effective_config_hash"].as_str().unwrap();

    let (st, raw, approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{pid}/approve"),
        "admin-token",
        Some(json!({ "expected_config_hash": hash })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{raw}");
    assert_eq!(approved["status"], "approved");
    assert_eq!(approved["effective_auto_flip_sign"], false);
    assert_eq!(approved["effective_min_corr_vol"], -0.15);
    assert_eq!(approved["effective_min_corr_size"], -0.25);
    assert_eq!(
        approved["excluded_field_groups"],
        json!(["fundamental", "ownership"])
    );

    // 6. Research can also submit all-etf proposal with min_corr_vol (no min_corr_size) -> 201.
    let (st, raw, etf_created) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/cn_etf/llm-proposals",
        "research-token",
        Some(json!({
            "topic": "ETF 正向趋势",
            "requested_model_id": model_id,
            "excluded_field_groups": ["etf"],
            "auto_flip_sign": false,
            "min_corr_vol": -0.1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{raw}");
    assert_eq!(etf_created["effective_min_corr_vol"], -0.1);
    assert!(etf_created["effective_min_corr_size"].is_null());

    // 7. HTTP rejects blank entries in excluded_field_groups / preferred_field_groups with 400
    //    and writes zero proposals.
    let before_count = manager
        .list_llm_mining_proposals(&qsuite_jobs::TaskActor::Admin, Default::default())
        .unwrap()
        .len();
    for bad_payload in [
        json!({
            "topic": "blank exclude entry",
            "requested_model_id": model_id,
            "excluded_field_groups": [" "]
        }),
        json!({
            "topic": "empty string exclude entry",
            "requested_model_id": model_id,
            "excluded_field_groups": ["fundamental", ""]
        }),
        json!({
            "topic": "blank prefer entry",
            "requested_model_id": model_id,
            "preferred_field_groups": ["  "]
        }),
    ] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            "/api/mining-arenas/cn_stock/llm-proposals",
            "research-token",
            Some(bad_payload),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{raw}");
        assert!(raw.contains("blank"), "{raw}");
    }

    // 8. When site MiningDefaults carries a style_gate incompatible with all-etf or crypto,
    //    manual-approval POST fails immediately with 400 and persists ZERO proposals.
    let mut defaults = manager.store().mining_defaults().unwrap();
    defaults
        .config_toml
        .push_str("\n[style_gate]\nmin_corr_vol = -0.1\nmin_corr_size = -0.2\n");
    manager.update_mining_defaults(defaults).unwrap();
    for arena in ["cn_etf", "btc_perp"] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            &format!("/api/mining-arenas/{arena}/llm-proposals"),
            "research-token",
            Some(json!({
                "topic": "manual proposal with incompatible site style_gate",
                "requested_model_id": model_id
            })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{arena}: {raw}");
    }
    let after_count = manager
        .list_llm_mining_proposals(&qsuite_jobs::TaskActor::Admin, Default::default())
        .unwrap()
        .len();
    assert_eq!(
        before_count, after_count,
        "400 rejections must persist zero proposals"
    );
}
