use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateMiningArenaInput, CreateStudyInput,
    DuplicatePolicy, FactorCreateOrigin, FactorDefinition, FactorRecord, FactorStatus,
    HoldoutCombinePolicy, PhaseKind, StudyFactorOrigin, StudyPhaseBinding, StudySegmentInput,
    UpdateFactorInput,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, ResearchMetrics, YearlyMetrics,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use rusqlite::{Connection, params};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tempfile::tempdir;
use tower::ServiceExt;

async fn get_json(router: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(header::AUTHORIZATION, "Bearer admin-key")
        .header(header::ACCEPT, "application/json")
        .body(Body::empty())
        .unwrap();
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

fn setup() -> (tempfile::TempDir, JobManager, axum::Router) {
    let tmp = tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    let manager = JobManager::new(cfg).unwrap();
    manager.disable_auto_dispatch();
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![ApiTokenConfig {
                name: "admin-key".into(),
                role: ApiTokenRole::Admin,
                enabled: true,
                token_hash: format!("sha256:{:x}", Sha256::digest("admin-key")),
            }],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), tmp.path().join("web"), auth);
    (tmp, manager, router)
}

fn make_eval_report(factor: &FactorRecord, hash: &str, fee_bps: f64) -> FactorEvalReport {
    FactorEvalReport {
        scope_coverage: None,
        expr_hash: factor.expr_hash.clone(),
        eval_config_hash: hash.to_owned(),
        param_overrides_json: "{}".to_owned(),
        config: EvalSummaryConfig {
            data_latest_date: "2024-12-31".parse::<TradeDate>().unwrap(),
            start_date: "2020-01-02".parse::<TradeDate>().unwrap(),
            end_date: "2023-12-31".parse::<TradeDate>().unwrap(),
            trading_days: 200,
            warmup_days: 5,
            universe: "all-stock".to_owned(),
            benchmark: "000300.SH".to_owned(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Industry,
            exec_price: ExecPriceMode::Open,
            fee_bps,
            truncation: 0.08,
            decay: 0,
            booksize: 1.0,
            ic_horizon: 1,
            quantiles: false,
        },
        ic: IcSummary {
            periods: 100,
            mean: Some(0.03),
            std: Some(0.05),
            ir: Some(0.6),
            annualized_ir: Some(9.0),
            t_stat: Some(6.0),
            win_rate: Some(0.6),
        },
        rank_ic: IcSummary {
            periods: 100,
            mean: Some(0.04),
            std: Some(0.05),
            ir: Some(0.8),
            annualized_ir: Some(12.0),
            t_stat: Some(8.0),
            win_rate: Some(0.65),
        },
        portfolio: PortfolioMetrics {
            excess_pnl: 0.1,
            total_excess_return: 0.12,
            ann_excess_return: 0.11,
            ann_raw_return: 0.14,
            ann_excess_vol: Some(0.06),
            ir: Some(1.8),
            max_drawdown: -0.04,
            max_dd_days: 10,
            calmar: Some(2.7),
            win_days_ratio: 0.55,
            fitness: Some(2.0),
            avg_long_count: 50.0,
            avg_pool_count: 1000.0,
            one_sided_turnover: Some(0.15),
            two_sided_turnover: Some(0.30),
            margin_bps: Some(10.0),
        },
        constraints: ConstraintStats::default(),
        research: Some(ResearchMetrics {
            rank_ic_5d: Some(0.045),
            ..Default::default()
        }),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::<YearlyMetrics>::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

fn assert_http_status_parity(body: &Value, status_key: &str, uri: &str) {
    let sc = &body["status_counts"];
    let total = body["total"].as_u64().unwrap();
    let items_len = body["items"].as_array().unwrap().len() as u64;
    let expected = sc[status_key].as_u64().unwrap();
    let sum = sc["draft"].as_u64().unwrap()
        + sc["evaluated"].as_u64().unwrap()
        + sc["accepted"].as_u64().unwrap()
        + sc["rejected"].as_u64().unwrap();
    assert_eq!(sum, sc["total"].as_u64().unwrap(), "{uri}: sum != total");
    assert_eq!(
        total, expected,
        "{uri}: total ({total}) != status_counts.{status_key} ({expected})"
    );
    assert_eq!(items_len, total, "{uri}: items.len() != total");
    if status_key != "total" {
        for item in body["items"].as_array().unwrap() {
            assert_eq!(
                item["factor"]["status"].as_str(),
                Some(status_key),
                "{uri}: unexpected item status {item}"
            );
        }
    }
}

#[tokio::test]
async fn http_factors_status_filter_matches_status_counts_in_global_arena_and_study() {
    let (_tmp, manager, router) = setup();
    let svc = manager.factor_service();
    let db = Connection::open(svc.path()).unwrap();

    let mk = |market: MarketDomain, name: &str, expr_out: &str| {
        let toml = format!("[steps]\noutput = \"{expr_out}\"\n");
        let checked = qsuite_factor::compile_expr(market, &toml).unwrap();
        match svc
            .create_factor(CreateFactorCmd {
                market,
                name: Some(name),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        {
            CreateFactorOutcome::Created { factor } => factor,
            CreateFactorOutcome::ReusedExisting { .. } => panic!("duplicate {name}"),
        }
    };

    let f_draft = mk(MarketDomain::CnA, "http_draft", "close");
    let f_acc = mk(MarketDomain::CnA, "http_acc", "open");
    let f_rej = mk(MarketDomain::CnA, "http_rej", "high");
    let _f_crypto = mk(MarketDomain::Crypto, "http_crypto", "close");

    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "http_arena",
            description: "arena for http status test",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-12-31",
            max_two_sided_turnover: None,
            min_margin_bps: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap();
    let (_, eval_acc) = svc
        .save_factor_eval_in_arena(
            arena.id,
            &f_acc.id.to_string(),
            &make_eval_report(&f_acc, "http_acc_e0", 0.0),
        )
        .unwrap();
    let (_, eval_rej) = svc
        .save_factor_eval_in_arena(
            arena.id,
            &f_rej.id.to_string(),
            &make_eval_report(&f_rej, "http_rej_e0", 0.0),
        )
        .unwrap();
    db.execute(
        "INSERT INTO mining_arena_factors(arena_id,factor_id,eval_id,status,origin,added_at,updated_at)
         VALUES(?1,?2,?3,'accepted','llm','2024-06-01T00:00:00Z','2024-06-01T00:00:00Z'),
               (?1,?4,?5,'rejected','llm','2024-06-01T00:00:00Z','2024-06-01T00:00:00Z')",
        params![arena.id, f_acc.id, eval_acc, f_rej.id, eval_rej],
    )
    .unwrap();

    let study = svc
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "http_study",
            description: "study for http status test",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2020-01-02".into(),
                end_date: Some("2023-12-31".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();
    for id in [f_draft.id, f_acc.id, f_rej.id] {
        svc.attach_factor_to_study(study.id, id, StudyFactorOrigin::Manual)
            .unwrap();
    }
    svc.save_factor_eval_in_study(
        study.id,
        Some(1),
        &f_acc.id.to_string(),
        &make_eval_report(&f_acc, "http_study_acc", 15.0),
    )
    .unwrap();
    svc.update_factor_in_study(
        study.id,
        UpdateFactorInput {
            target: &f_acc.id.to_string(),
            status: Some(FactorStatus::Accepted),
            name: None,
            description: None,
            status_note: None,
        },
    )
    .unwrap();
    svc.update_factor_in_study(
        study.id,
        UpdateFactorInput {
            target: &f_rej.id.to_string(),
            status: Some(FactorStatus::Rejected),
            name: None,
            description: None,
            status_note: None,
        },
    )
    .unwrap();

    // 1. Exact Item 67 regression: GET /api/factors?market=cn_a&status=draft
    let (st, body) = get_json(&router, "/api/factors?market=cn_a&status=draft&limit=200").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["total"], 3);
    assert_http_status_parity(&body, "draft", "/api/factors?market=cn_a&status=draft");

    // 2. All statuses across global, global+kinds, arena, mismatched-market arena, and study.
    let scopes = [
        "/api/factors?market=cn_a&limit=200".to_owned(),
        "/api/factors?market=cn_a&kinds=expr,gru&limit=200".to_owned(),
        "/api/factors?market=crypto&limit=200".to_owned(),
        format!("/api/factors?market=cn_a&arena={}&limit=200", arena.id),
        format!(
            "/api/factors?market=cn_a&arena={}&kind=expr&limit=200",
            arena.id
        ),
        format!("/api/factors?market=crypto&arena={}&limit=200", arena.id),
        format!("/api/factors?study_id={}&limit=200", study.id),
        format!(
            "/api/factors?study_id={}&segment_seq=1&kinds=expr,gru&limit=200",
            study.id
        ),
    ];
    for base in scopes {
        for (param, key) in [
            ("", "total"),
            ("&status=draft", "draft"),
            ("&status=evaluated", "evaluated"),
            ("&status=accepted", "accepted"),
            ("&status=rejected", "rejected"),
        ] {
            let uri = format!("{base}{param}");
            let (st, body) = get_json(&router, &uri).await;
            assert_eq!(st, StatusCode::OK, "{uri}");
            assert_http_status_parity(&body, key, &uri);
        }
    }

    // 3. Unknown status values remain cleanly rejected with 400.
    for bad in [
        "/api/factors?market=cn_a&status=candidate",
        "/api/factors?market=cn_a&status=archived",
    ] {
        let (st, _) = get_json(&router, bad).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{bad}");
    }
}
