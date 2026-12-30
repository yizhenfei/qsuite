use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_factor_service::CreateMiningArenaInput;
use qsuite_factor_types::gp::{GpFieldGroup, GpMineConfig};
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
    let manager = JobManager::new(JobsConfig::new(layout)).unwrap();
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
async fn gp_field_groups_accept_canonical_and_legacy_names_reject_unsupported_with_400_and_expose_capabilities()
 {
    let tmp = tempdir().unwrap();
    let (manager, router) = setup(&tmp.path().join("home"));
    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp_fg_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2022-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();

    // 1. GET /api/capabilities exposes gp_mining field_groups contract across all roles.
    for tok in ["research-token", "readonly-token", "admin-token"] {
        let (st, raw, caps) = send(&router, Method::GET, "/api/capabilities", tok, None).await;
        assert_eq!(st, StatusCode::OK, "{tok}: {raw}");
        let gp = &caps["gp_mining"];
        let supported = gp["supported_field_groups"]
            .as_array()
            .expect("supported_field_groups");
        for expected in [
            "ohlcv",
            "cap_valuation",
            "flow_margin",
            "fundamental",
            "event",
            "intraday",
            "ownership",
        ] {
            assert!(
                supported.contains(&json!(expected)),
                "missing canonical group {expected} in {gp}"
            );
        }
        let legacy = gp["legacy_field_group_aliases"]
            .as_array()
            .expect("legacy_field_group_aliases");
        for expected in [
            "price_volume",
            "daily_basic",
            "money_flow",
            "margin_trading",
            "financial_report",
            "events",
            "intraday",
            "ownership",
        ] {
            assert!(
                legacy.contains(&json!(expected)),
                "missing legacy alias {expected} in {gp}"
            );
        }
        assert!(gp["field_group_mapping"].as_array().unwrap().len() >= 7);
        // Merge conflict verification: `mining_arenas` 5d admission capabilities must coexist
        // alongside `gp_mining` on GET /api/capabilities for all roles.
        let ma = &caps["mining_arenas"];
        assert_eq!(ma["supported_ic_horizons"], json!([1, 5]));
        assert_eq!(ma["default_ic_horizon"], json!(1));
        assert!(
            ma["admission_gate_fields"]
                .as_array()
                .unwrap()
                .contains(&json!("ic_horizon")),
            "missing ic_horizon in mining_arenas capabilities: {ma}"
        );
    }

    // 2. Canonical names (including fundamental, ohlcv, flow_margin, cap_valuation, event)
    //    succeed with 202 and resolve to exact concrete GpFieldGroup variants.
    let (st, raw, created) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/gp_fg_arena/gp-runs",
        "research-token",
        Some(json!({
            "name": "gp-canonical",
            "config": {
                "space": {
                    "field_groups": [
                        "ohlcv",
                        "cap_valuation",
                        "flow_margin",
                        "fundamental",
                        "event",
                        "intraday",
                        "ownership"
                    ]
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{raw}");
    let parsed_cfg: GpMineConfig =
        serde_json::from_str(created["config_json"].as_str().unwrap()).unwrap();
    assert_eq!(
        parsed_cfg.space.field_groups,
        vec![
            GpFieldGroup::PriceVolume,
            GpFieldGroup::DailyBasic,
            GpFieldGroup::MoneyFlow,
            GpFieldGroup::MarginTrading,
            GpFieldGroup::FinancialReport,
            GpFieldGroup::Events,
            GpFieldGroup::Intraday,
            GpFieldGroup::Ownership,
        ]
    );

    // 3. Legacy aliases remain 100% backward compatible.
    let (st, raw, legacy_created) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/gp_fg_arena/gp-runs",
        "research-token",
        Some(json!({
            "name": "gp-legacy",
            "config": {
                "space": {
                    "field_groups": [
                        "price_volume",
                        "daily_basic",
                        "money_flow",
                        "margin_trading",
                        "financial_report",
                        "events"
                    ]
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{raw}");
    let legacy_cfg: GpMineConfig =
        serde_json::from_str(legacy_created["config_json"].as_str().unwrap()).unwrap();
    assert_eq!(
        legacy_cfg.space.field_groups,
        vec![
            GpFieldGroup::PriceVolume,
            GpFieldGroup::DailyBasic,
            GpFieldGroup::MoneyFlow,
            GpFieldGroup::MarginTrading,
            GpFieldGroup::FinancialReport,
            GpFieldGroup::Events,
        ]
    );

    // 4. Unsupported canonical FieldGroups (benchmark, industry, etf, crypto_orderflow)
    //    and blank group entries return clear HTTP 400 Bad Request (NOT 422).
    for bad_group in ["benchmark", "industry", "etf", "crypto_orderflow", " "] {
        let (st, raw, _) = send(
            &router,
            Method::POST,
            "/api/mining-arenas/gp_fg_arena/gp-runs",
            "research-token",
            Some(json!({
                "name": format!("gp-bad-{}", bad_group.trim()),
                "config": {
                    "space": {
                        "field_groups": ["ohlcv", bad_group]
                    }
                }
            })),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 for {bad_group:?}, got {st}: {raw}"
        );
        assert!(raw.contains("fundamental"), "{raw}");
        assert!(raw.contains("financial_report"), "{raw}");
    }

    // Verify single-enum canonical parsing & Display round-trip directly.
    assert_eq!(
        "fundamental".parse::<GpFieldGroup>().unwrap(),
        GpFieldGroup::FinancialReport
    );
    assert_eq!(
        "ohlcv".parse::<GpFieldGroup>().unwrap(),
        GpFieldGroup::PriceVolume
    );
    assert_eq!(
        "cap_valuation".parse::<GpFieldGroup>().unwrap(),
        GpFieldGroup::DailyBasic
    );
    assert_eq!(
        "event".parse::<GpFieldGroup>().unwrap(),
        GpFieldGroup::Events
    );
    assert_eq!(
        GpFieldGroup::FinancialReport.to_string(),
        "financial_report"
    );
    assert!("benchmark".parse::<GpFieldGroup>().is_err());

    // 5. 5d primary admission inheritance + RBAC guard on canonical GP submission:
    //    Creating a 5d arena with explicit min_rank_ic / min_rank_ic_ann_ir floors and submitting
    //    a GP run with canonical `field_groups` must inherit 5d period scaling (40) & floors,
    //    while ReadOnly remains blocked with 403 Forbidden.
    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp_fg_arena_5d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2022-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(5),
            min_rank_ic: Some(0.03),
            min_rank_ic_ann_ir: Some(1.5),
            ..Default::default()
        })
        .unwrap();

    let (st_ro, _, _) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/gp_fg_arena_5d/gp-runs",
        "readonly-token",
        Some(json!({
            "name": "gp-5d-readonly-denied",
            "config": { "space": { "field_groups": ["ohlcv", "fundamental"] } }
        })),
    )
    .await;
    assert_eq!(st_ro, StatusCode::FORBIDDEN);

    let (st_5d, raw_5d, created_5d) = send(
        &router,
        Method::POST,
        "/api/mining-arenas/gp_fg_arena_5d/gp-runs",
        "research-token",
        Some(json!({
            "name": "gp-5d-canonical",
            "config": {
                "space": {
                    "field_groups": ["ohlcv", "fundamental"]
                }
            }
        })),
    )
    .await;
    assert_eq!(st_5d, StatusCode::ACCEPTED, "{raw_5d}");
    let cfg_5d: GpMineConfig =
        serde_json::from_str(created_5d["config_json"].as_str().unwrap()).unwrap();
    assert_eq!(
        cfg_5d.space.field_groups,
        vec![GpFieldGroup::PriceVolume, GpFieldGroup::FinancialReport]
    );
    assert_eq!(cfg_5d.quality_gate.min_ic_periods, Some(40));
    assert!((cfg_5d.quality_gate.min_rank_ic_mean - 0.03).abs() < 1e-12);
    assert!((cfg_5d.quality_gate.min_rank_ic_ann_ir - 1.5).abs() < 1e-12);
}
