use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    AdmitImportedFactorCmd, CreateFactorCmd, CreateFactorOutcome, CreateMiningArenaInput,
    DuplicatePolicy, FactorCreateOrigin, FactorDefinition,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, ResearchMetrics,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
    tasks::TaskStatus,
};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::{TempDir, tempdir};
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

fn control_plane_manager(tmp: &TempDir) -> JobManager {
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout)).unwrap();
    manager.disable_auto_dispatch();
    manager
}

fn mk_token(name: &str, role: ApiTokenRole) -> ApiTokenConfig {
    ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    }
}

fn sample_report(expr_hash: &str, eval_hash: &str, rank_ic: f64, ir: f64) -> FactorEvalReport {
    let start: TradeDate = "2020-01-01".parse().unwrap();
    let end: TradeDate = "2023-12-31".parse().unwrap();
    let ic = IcSummary {
        periods: 220,
        mean: Some(rank_ic),
        std: Some(0.05),
        ir: Some(0.25),
        annualized_ir: Some(ir),
        t_stat: Some(3.0),
        win_rate: Some(0.6),
    };
    FactorEvalReport {
        scope_coverage: None,
        research: Some(ResearchMetrics {
            rank_ic_1d: Some(rank_ic),
            rank_ic_5d: Some(rank_ic),
            rank_ic_ir_ann_5d: Some(ir),
            rank_autocorr_1d: Some(0.8),
            ..Default::default()
        }),
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: eval_hash.to_owned(),
        param_overrides_json: "{}".to_owned(),
        config: EvalSummaryConfig {
            start_date: start,
            end_date: end,
            data_latest_date: end,
            trading_days: 220,
            warmup_days: 10,
            universe: "all-stock".to_owned(),
            benchmark: "000300.SH".to_owned(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Sector,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: true,
        },
        ic: ic.clone(),
        rank_ic: ic,
        portfolio: PortfolioMetrics {
            excess_pnl: 1.0,
            total_excess_return: 0.12,
            ann_excess_return: 0.12,
            ann_raw_return: 0.15,
            ann_excess_vol: Some(0.08),
            ir: Some(1.5),
            max_drawdown: 0.04,
            max_dd_days: 6,
            calmar: Some(3.0),
            win_days_ratio: 0.6,
            fitness: Some(2.2),
            avg_long_count: 50.0,
            avg_pool_count: 100.0,
            one_sided_turnover: Some(0.15),
            two_sided_turnover: Some(0.30),
            margin_bps: Some(12.0),
        },
        constraints: ConstraintStats::default(),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: vec![],
        ic_series: vec![],
    }
}

fn outcome_factor(outcome: CreateFactorOutcome) -> (i64, String) {
    match outcome {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => (factor.id, factor.expr_hash),
    }
}

#[tokio::test]
async fn arena_import_http_lifecycle_rbac_validation_and_model_stats_isolation() {
    let tmp = tempdir().unwrap();
    let manager = control_plane_manager(&tmp);
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                mk_token("research-a", ApiTokenRole::Research),
                mk_token("research-b", ApiTokenRole::Research),
                mk_token("readonly-k", ApiTokenRole::ReadOnly),
                mk_token("admin-k", ApiTokenRole::Admin),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), tmp.path().join("web"), auth);

    let fs_svc = manager.factor_service();
    let arena = fs_svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "http-imp-cn",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(1),
            min_rank_ic: Some(0.01),
            min_rank_ic_ann_ir: Some(0.3),
            min_margin_bps: Some(5.0),
            max_two_sided_turnover: Some(0.8),
            min_rank_autocorr_1d: Some(0.5),
            ..Default::default()
        })
        .unwrap();
    let crypto_arena = fs_svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "4h",
            fee_bps: 5.0,
            name: "http-imp-crypto",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT-PERP.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(1),
            min_rank_ic: None,
            min_rank_ic_ann_ir: None,
            min_margin_bps: None,
            max_two_sided_turnover: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap();

    // Seed candidate factors (one valid, one future-watermarked).
    let checked_valid =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(close)'\n").unwrap();
    let (valid_id, valid_hash) = outcome_factor(
        fs_svc
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("valid_http"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked_valid,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual {
                    watermark: Some("2022-12-31".parse().unwrap()),
                },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap(),
    );
    let checked_future =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(open)'\n").unwrap();
    let (future_id, _) = outcome_factor(
        fs_svc
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("future_http"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked_future,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual {
                    watermark: Some("2025-01-01".parse().unwrap()),
                },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap(),
    );
    let eval_rep = sample_report(&valid_hash, "eval-http-1", 0.03, 1.5);
    let (_, eval_id) = fs_svc
        .save_factor_eval_in_arena(arena.id, &valid_id.to_string(), &eval_rep)
        .unwrap();

    // Validation errors (400 / 422).
    let (st, resp) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "research-a",
        Some(json!({"kinds": ["gru"]})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{resp}");

    let (st, resp) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "research-a",
        Some(json!({"max_discovery_end_date": "2024-06-01"})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{resp}");

    let (st, resp) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", crypto_arena.id),
        "research-a",
        Some(json!({"max_abs_rank_corr": 0.55})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{resp}");

    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "research-a",
        Some(json!({"bogus_field": 123})),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);

    // Dry-run returns 200 OK, zero writes, draft arena stays unlocked.
    let (st, preview) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "research-a",
        Some(json!({
            "dry_run": true,
            "factor_ids": [valid_id, future_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{preview}");
    assert_eq!(preview["dry_run"], true);
    assert_eq!(preview["total_candidates"], 2);
    assert_eq!(preview["firewall_blocked_count"], 1);
    assert!(
        !fs_svc
            .get_mining_arena(&arena.id.to_string())
            .unwrap()
            .is_locked
    );

    // ReadOnly cannot POST import.
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "readonly-k",
        Some(json!({"dry_run": true})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Research-A starts async import -> 202 Accepted, locks arena.
    let (st, created) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "research-a",
        Some(json!({"factor_ids": [valid_id, future_id]})),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{created}");
    let run_id = created["run_id"].as_i64().unwrap();
    assert!(
        fs_svc
            .get_mining_arena(&arena.id.to_string())
            .unwrap()
            .is_locked
    );

    // Concurrent second active import -> 409 Conflict.
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "admin-k",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // ReadOnly GET list/detail succeed.
    let (st, page) = send(
        &router,
        Method::GET,
        &format!("/api/mining-arenas/{}/imports?limit=10&offset=0", arena.id),
        "readonly-k",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{page}");
    assert_eq!(page["total"], 1);

    let (st, detail) = send(
        &router,
        Method::GET,
        &format!(
            "/api/mining-arenas/{}/imports/{run_id}?items_limit=10&items_offset=0",
            arena.id
        ),
        "readonly-k",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{detail}");
    assert_eq!(detail["run"]["run_id"], run_id);

    // Task center projection exposes arena_import with routes & allowed_actions.
    let (st, tasks) = send(
        &router,
        Method::GET,
        &format!("/api/tasks?mining_arena_id={}&kind=arena_import", arena.id),
        "admin-k",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{tasks}");
    assert_eq!(tasks["items"].as_array().unwrap().len(), 1);
    assert_eq!(tasks["items"][0]["task_id"], run_id);
    assert_eq!(tasks["items"][0]["kind"], "arena_import");
    assert_eq!(
        tasks["items"][0]["detail_route"],
        format!("/api/mining-arenas/{}/imports/{run_id}", arena.id)
    );
    assert_eq!(
        tasks["items"][0]["ui_route"],
        format!("/factor-library/arenas/{}", arena.id)
    );

    // RBAC on cancel: readonly -> 403, research-b (not owner) -> 403, research-a (owner) -> 200.
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports/{run_id}/cancel", arena.id),
        "readonly-k",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports/{run_id}/cancel", arena.id),
        "research-b",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, cancelled) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports/{run_id}/cancel", arena.id),
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{cancelled}");
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(manager.task(run_id).unwrap().status, TaskStatus::Cancelled);

    // Admin can cancel research-a's queued run.
    let (st, r2) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "research-a",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let r2_id = r2["run_id"].as_i64().unwrap();
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports/{r2_id}/cancel", arena.id),
        "admin-k",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // model-stats must be bit-identical before and after admitting an origin='import' factor.
    let (st, stats_before) = send(
        &router,
        Method::GET,
        &format!("/api/mining-arenas/{}/model-stats", arena.id),
        "readonly-k",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{stats_before}");

    let r3 = fs_svc
        .create_arena_import_run(&arena.id.to_string(), &Default::default())
        .unwrap();
    fs_svc.mark_arena_import_run_running(r3.run_id).unwrap();
    let sel = fs_svc
        .select_arena_import_candidates(
            arena.id,
            &qsuite_factor_service::ArenaImportOptions {
                factor_ids: Some(vec![valid_id]),
                ..Default::default()
            },
        )
        .unwrap();
    fs_svc.init_arena_import_items(r3.run_id, &sel).unwrap();
    fs_svc
        .admit_imported_factor(AdmitImportedFactorCmd {
            run_id: r3.run_id,
            arena_id: arena.id,
            factor_id: valid_id,
            eval_id,
            eval_cache_hit: true,
            watermark_cutoff: "2023-12-31",
            expected_generation: None,
            rank_ic_mean: Some(0.03),
            rank_ic_ann_ir: Some(1.5),
            fingerprint: None,
            detail_json: None,
        })
        .unwrap();
    fs_svc.complete_arena_import_run(r3.run_id).unwrap();

    let (st, stats_after) = send(
        &router,
        Method::GET,
        &format!("/api/mining-arenas/{}/model-stats", arena.id),
        "readonly-k",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{stats_after}");
    assert_eq!(stats_before, stats_after);

    // Check wrong-arena cancel returns 404.
    let (st, _) = send(
        &router,
        Method::POST,
        &format!(
            "/api/mining-arenas/{}/imports/{r2_id}/cancel",
            crypto_arena.id
        ),
        "admin-k",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Archiving arena blocks new imports with 409 Conflict.
    let (st, resp) = send(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{}", arena.id),
        "admin-k",
        Some(json!({"status": "archived"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{resp}");
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "admin-k",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
}

#[tokio::test]
async fn arena_import_executor_dispatches_and_completes_empty_run_and_task_api() {
    let tmp = tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout)).unwrap();
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![mk_token("admin-exec", ApiTokenRole::Admin)],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), tmp.path().join("web"), auth);
    let arena = manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "exec_cn_empty",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(1),
            min_rank_ic: Some(0.01),
            min_rank_ic_ann_ir: Some(0.3),
            min_margin_bps: Some(5.0),
            max_two_sided_turnover: Some(0.8),
            min_rank_autocorr_1d: Some(0.5),
            ..Default::default()
        })
        .unwrap();

    // Start scheduler loop and submit an empty-selection import run via HTTP.
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let owner = manager.clone();
    let handle = tokio::spawn(async move {
        owner
            .run_scheduler_with_ready(shutdown_rx, Some(ready_tx))
            .await
    });
    ready_rx.await.unwrap();

    let (st, created) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "admin-exec",
        Some(json!({"factor_ids": []})),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{created}");
    let run_id = created["run_id"].as_i64().unwrap();

    // Poll until executor completes the task via arena_import_attempt.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let final_status = loop {
        let task = manager.task(run_id).unwrap();
        if matches!(
            task.status,
            TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Cancelled
        ) {
            break task.status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "arena_import run #{run_id} did not finish in time (status={:?})",
            task.status
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(final_status, TaskStatus::Completed);

    let (st, detail) = send(
        &router,
        Method::GET,
        &format!("/api/mining-arenas/{}/imports/{run_id}", arena.id),
        "admin-exec",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{detail}");
    assert_eq!(detail["run"]["status"], "completed");
    assert_eq!(detail["run"]["total_candidates"], 0);

    // Task detail endpoint includes arena_import allowed_actions & routes.
    let (st, task_json) = send(
        &router,
        Method::GET,
        &format!("/api/tasks/{run_id}"),
        "admin-exec",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{task_json}");
    assert_eq!(task_json["kind"], "arena_import");
    assert_eq!(task_json["status"], "completed");

    // Submit a cn_a run with 1 eligible factor when no market data is configured -> fails cleanly via arena_import_attempt.
    let c_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(close)'\n").unwrap();
    let (fid, _) = outcome_factor(
        manager
            .factor_service()
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("exec_fail_factor"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &c_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual {
                    watermark: Some("2022-06-30".parse().unwrap()),
                },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap(),
    );
    let (st, fail_created) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/imports", arena.id),
        "admin-exec",
        Some(json!({"factor_ids": [fid]})),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{fail_created}");
    let fail_run_id = fail_created["run_id"].as_i64().unwrap();
    let fail_status = loop {
        let task = manager.task(fail_run_id).unwrap();
        if matches!(
            task.status,
            TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Cancelled
        ) {
            break task.status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "arena_import failure run #{fail_run_id} did not finish in time (status={:?})",
            task.status
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(fail_status, TaskStatus::Failed);

    // Shut down scheduler cleanly.
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), handle).await;
}
