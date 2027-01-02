use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_core::TradeDate;
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateLgbmFactorInput, CreateMiningArenaInput,
    CreateStudyInput, DuplicatePolicy, FactorCreateOrigin, FactorDefinition, FactorRecord,
    FactorService, HoldoutCombinePolicy, LgbmInputFactorSnapshot, PhaseKind, StudyFactorOrigin,
    StudyPhaseBinding, StudySegmentInput,
};
use qsuite_factor_types::combine::{
    CombineConfig, CombineFactorMeta, CombineReport, FeatureImportanceRow, FoldSummary,
    LinearMethod, LinearTrainParams,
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

fn create_expr_factor(store: &FactorService, name: &str, expr: &str) -> FactorRecord {
    let toml = format!("[steps]\noutput = '{expr}'");
    let checked = qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, &toml).unwrap();
    match store
        .create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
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
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    }
}

fn make_eval(
    expr_hash: &str,
    eval_config_hash: &str,
    fee_bps: f64,
    excess_5d: f64,
    excess_10d: f64,
) -> FactorEvalReport {
    let d1: TradeDate = "2020-01-02".parse().unwrap();
    let d2: TradeDate = "2023-12-29".parse().unwrap();
    FactorEvalReport {
        scope_coverage: None,
        expr_hash: expr_hash.into(),
        eval_config_hash: eval_config_hash.into(),
        param_overrides_json: "{}".into(),
        config: EvalSummaryConfig {
            start_date: d1,
            end_date: d2,
            data_latest_date: d2,
            trading_days: 240,
            warmup_days: 5,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Industry,
            exec_price: ExecPriceMode::Open,
            fee_bps,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: false,
        },
        ic: IcSummary {
            periods: 200,
            mean: Some(0.03),
            std: Some(0.05),
            ir: Some(0.6),
            annualized_ir: Some(0.2),
            t_stat: Some(2.5),
            win_rate: Some(0.55),
        },
        rank_ic: IcSummary {
            periods: 200,
            mean: Some(0.04),
            std: Some(0.05),
            ir: Some(0.8),
            annualized_ir: Some(0.3),
            t_stat: Some(3.0),
            win_rate: Some(0.6),
        },
        portfolio: PortfolioMetrics {
            excess_pnl: 100_000.0,
            total_excess_return: 0.25,
            ann_excess_return: 0.12,
            ann_raw_return: 0.14,
            ann_excess_vol: Some(0.08),
            ir: Some(1.5),
            max_drawdown: -0.05,
            max_dd_days: 15,
            calmar: Some(2.0),
            win_days_ratio: 0.55,
            fitness: Some(1.5),
            avg_long_count: 100.0,
            avg_pool_count: 500.0,
            one_sided_turnover: Some(0.15),
            two_sided_turnover: Some(0.30),
            margin_bps: Some(12.0),
        },
        constraints: ConstraintStats::default(),
        quantiles: None,
        research: Some(ResearchMetrics {
            top5_ann_excess_5d: Some(excess_5d),
            top5_ir_5d: Some(1.5),
            top5_one_sided_turnover_5d: Some(0.10),
            top5_ann_excess_10d: Some(excess_10d),
            top5_ir_10d: Some(1.7),
            top5_one_sided_turnover_10d: Some(0.08),
            rank_ic_20d: Some(0.03),
            ..Default::default()
        }),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: vec![YearlyMetrics {
            year: 2023,
            trading_days: 240,
            metrics: PortfolioMetrics {
                excess_pnl: 100_000.0,
                total_excess_return: 0.25,
                ann_excess_return: 0.12,
                ann_raw_return: 0.14,
                ann_excess_vol: Some(0.08),
                ir: Some(1.5),
                max_drawdown: -0.05,
                max_dd_days: 15,
                calmar: Some(2.0),
                win_days_ratio: 0.55,
                fitness: Some(1.5),
                avg_long_count: 100.0,
                avg_pool_count: 500.0,
                one_sided_turnover: Some(0.15),
                two_sided_turnover: Some(0.30),
                margin_bps: Some(12.0),
            },
        }],
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

#[tokio::test]
async fn three_way_factor_list_and_preview_accept_canonical_and_legacy_net_top5_sort() {
    let (_tmp, manager, router) = setup();
    let store = manager.factor_service();

    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "sort_study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2020-01-02".into(),
                end_date: Some("2023-12-29".into()),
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

    let arena = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "sort_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-12-29",
            ..Default::default()
        })
        .unwrap();

    // f_high5d wins 5d net excess; f_high10d wins 10d net excess.
    let f_high5d = create_expr_factor(&store, "high_5d", "close");
    let f_high10d = create_expr_factor(&store, "high_10d", "open");
    for (f, e5, e10, tag) in [
        (&f_high5d, 0.30, 0.10, "h5"),
        (&f_high10d, 0.10, 0.35, "h10"),
    ] {
        store
            .attach_factor_to_study(study.id, f.id, StudyFactorOrigin::Manual)
            .unwrap();
        let rep = make_eval(&f.expr_hash, &format!("eval_{tag}"), 15.0, e5, e10);
        store
            .save_factor_eval_in_study(study.id, Some(1), &f.id.to_string(), &rep)
            .unwrap();
        let (_, eval_id) = store
            .save_factor_eval_in_arena(arena.id, &f.id.to_string(), &rep)
            .unwrap();
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO mining_arena_factors(arena_id, factor_id, eval_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, ?3, 'accepted', 'llm', '2024-01-01', '2024-01-01')",
                    rusqlite::params![arena.id, f.id, eval_id],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
    }

    let expected_5d = vec![f_high5d.id, f_high10d.id];
    let expected_10d = vec![f_high10d.id, f_high5d.id];

    // 1. Study list, global list, and arena list accept both canonical & legacy sort names.
    for (sort, expected) in [
        ("net_top5_excess_5d", &expected_5d),
        ("net_top5_excess5d", &expected_5d),
        ("net_top5_excess_10d", &expected_10d),
        ("net_top5_excess10d", &expected_10d),
    ] {
        for uri in [
            format!("/api/factors?study_id={}&sort={sort}", study.id),
            format!("/api/factors?market=cn_a&sort={sort}"),
            format!("/api/mining-arenas/{}/factors?sort={sort}", arena.id),
        ] {
            let (st, body) = send(&router, Method::GET, &uri, "admin-key", None).await;
            assert_eq!(st, StatusCode::OK, "GET {uri} failed: {body}");
            let ids: Vec<i64> = body["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| {
                    i["factor"]["id"]
                        .as_i64()
                        .or_else(|| i["factor_id"].as_i64())
                        .unwrap_or_else(|| panic!("missing factor id in item: {i}"))
                })
                .collect();
            assert_eq!(&ids, expected, "unexpected order for {uri}");
        }
    }

    // Invalid sort names return 400 Bad Request across all three list endpoints.
    for uri in [
        format!(
            "/api/factors?study_id={}&sort=net_top5_excess_20d",
            study.id
        ),
        "/api/factors?market=cn_a&sort=net_top5_excess_20d".to_string(),
        format!(
            "/api/mining-arenas/{}/factors?sort=net_top5_excess_20d",
            arena.id
        ),
    ] {
        let (st, _) = send(&router, Method::GET, &uri, "admin-key", None).await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "invalid sort on {uri} must return 400"
        );
    }

    // 2. Factor-set preview accepts canonical & legacy forms for both `sort_by` and `priority`.
    let preview_uri = format!("/api/studies/{}/factor-sets/preview", study.id);
    for (field, value, expected) in [
        ("sort_by", "net_top5_excess_5d", &expected_5d),
        ("sort_by", "net_top5_excess5d", &expected_5d),
        ("sort_by", "net_top5_excess_10d", &expected_10d),
        ("sort_by", "net_top5_excess10d", &expected_10d),
        ("priority", "net_top5_excess_5d", &expected_5d),
        ("priority", "net_top5_excess5d", &expected_5d),
        ("priority", "net_top5_excess_10d", &expected_10d),
        ("priority", "net_top5_excess10d", &expected_10d),
    ] {
        let (st, body) = send(
            &router,
            Method::POST,
            &preview_uri,
            "admin-key",
            Some(json!({ field: value })),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::OK,
            "POST {preview_uri} {field}={value} failed: {body}"
        );
        let ids: Vec<i64> = body["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["factor_id"].as_i64().unwrap())
            .collect();
        assert_eq!(
            &ids, expected,
            "unexpected preview order for {field}={value}"
        );
    }

    // Invalid factor-set preview sort returns 422 Unprocessable Entity.
    let (st, _) = send(
        &router,
        Method::POST,
        &preview_uri,
        "admin-key",
        Some(json!({ "sort_by": "net_top5_excess_20d" })),
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn http_eval_backfill_and_combine_run_fee_bps_followup() {
    let (_tmp, manager, router) = setup();
    let store = manager.factor_service();

    let mk_study = |name: &str, fee_bps: f64| {
        store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps,
                name,
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "industry",
                exec_price: "open",
                segments: &[StudySegmentInput {
                    name: "Train".into(),
                    start_date: "2020-01-02".into(),
                    end_date: Some("2023-12-29".into()),
                }],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                ],
                ignore_discovery_watermark: true,
                holdout_policy: HoldoutCombinePolicy::default(),
                set_default: false,
            })
            .unwrap()
    };

    let study_fee = mk_study("http_fee15", 15.0);
    let study_zero = mk_study("http_zero", 0.0);
    let fa = create_expr_factor(&store, "http_fa", "high");
    let fb = create_expr_factor(&store, "http_fb", "low");
    let lin_cfg = CombineConfig {
        linear: Some(LinearTrainParams::default()),
        ..Default::default()
    };
    let model_sha = "e".repeat(64);
    let d1: TradeDate = "2020-01-02".parse().unwrap();

    for (sid, tag) in [(study_fee.id, "fee"), (study_zero.id, "zero")] {
        for f in [&fa, &fb] {
            store
                .attach_factor_to_study(sid, f.id, StudyFactorOrigin::Manual)
                .unwrap();
            let rep = make_eval(
                &f.expr_hash,
                &format!("expr_0bps_{tag}_{}", f.id),
                0.0,
                0.15,
                0.18,
            );
            store
                .save_factor_eval_in_study(sid, Some(1), &f.id.to_string(), &rep)
                .unwrap();
        }
        let snaps = vec![
            LgbmInputFactorSnapshot {
                id: Some(fa.id),
                name: "http_fa".into(),
                expr_hash: fa.expr_hash.clone(),
                warmup_days: 5,
                expr_toml: fa.expr_toml.clone().unwrap_or_default(),
            },
            LgbmInputFactorSnapshot {
                id: Some(fb.id),
                name: "http_fb".into(),
                expr_hash: fb.expr_hash.clone(),
                warmup_days: 5,
                expr_toml: fb.expr_toml.clone().unwrap_or_default(),
            },
        ];
        let chash = if tag == "fee" {
            "f".repeat(64)
        } else {
            "9".repeat(64)
        };
        let report = CombineReport {
            combo_hash: chash.clone(),
            factors: vec![
                CombineFactorMeta {
                    id: Some(fa.id),
                    name: "http_fa".into(),
                    expr_hash: fa.expr_hash.clone(),
                    warmup_days: 5,
                },
                CombineFactorMeta {
                    id: Some(fb.id),
                    name: "http_fb".into(),
                    expr_hash: fb.expr_hash.clone(),
                    warmup_days: 5,
                },
            ],
            extra_factors: Vec::new(),
            combine_config: lin_cfg.clone(),
            eval: make_eval(&chash, &format!("lin_0bps_{tag}"), 0.0, 0.22, 0.24),
            folds: vec![FoldSummary {
                feature_neutralize: None,
                pool: None,
                fold_index: 0,
                slice_seq: None,
                train_start: d1,
                train_end: d1,
                valid_start: Some(d1),
                valid_end: Some(d1),
                pred_start: d1,
                pred_end: d1,
                train_samples: 20,
                valid_samples: 10,
                pred_samples: 10,
                iterations_run: 5,
                best_iteration: 3,
                best_valid_loss: Some(0.2),
                neutralize_fallbacks: 0,
                member_best_iterations: Vec::new(),
                selected_alpha: None,
                active_features: None,
            }],
            feature_importance: vec![FeatureImportanceRow {
                active_folds: 1,
                total_folds: 1,
                factor_id: Some(fa.id),
                name: "http_fa".into(),
                expr_hash: fa.expr_hash.clone(),
                gain: 1.0,
                gain_share: 1.0,
                split: 1.0,
                split_share: 1.0,
                mean_coef: Some(0.5),
                coef_std: Some(0.1),
                is_extra: false,
            }],
            fold_models: Vec::new(),
            oos_predicted_cells: 10,
        };
        store
            .create_lgbm_factor_in_study(
                sid,
                CreateLgbmFactorInput {
                    name: Some(&format!("lin_{tag}")),
                    description: None,
                    base_factor_id: None,
                    factor_set_id: None,
                    parent_ids: &[fa.id, fb.id],
                    train_min_list_days: 60,
                    input_factors: &snaps,
                    extra_factors: &[],
                    model_blob_sha256: &model_sha,
                    report: &report,
                },
            )
            .unwrap();
    }

    // Zero-fee study: missing_research_after returns 0 (zero regression).
    let (st, zero_body) = send(
        &router,
        Method::GET,
        &format!(
            "/api/factors?study_id={}&segment_seq=1&sort=id&order=asc&missing_research_after=0&limit=10",
            study_zero.id
        ),
        "admin-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(zero_body["total"], 0);

    // Fee-15 study: detects all 3 legacy 0.0 items (2 expr + 1 linear) with bounded paging.
    let (st, fee_page) = send(
        &router,
        Method::GET,
        &format!(
            "/api/factors?study_id={}&segment_seq=1&sort=id&order=asc&missing_research_after=0&limit=2",
            study_fee.id
        ),
        "admin-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(fee_page["total"], 3);
    assert_eq!(fee_page["items"].as_array().unwrap().len(), 2);

    // Explicit --kind linear detects the legacy 0.0 linear model and allows backfill POST (202).
    let (st, lin_page) = send(
        &router,
        Method::GET,
        &format!(
            "/api/factors?study_id={}&segment_seq=1&kind=linear&sort=id&order=asc&missing_research_after=0&limit=5",
            study_fee.id
        ),
        "admin-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(lin_page["total"], 1);
    let lin_item = &lin_page["items"][0];
    let lin_id = lin_item["factor"]["id"].as_i64().unwrap();
    let (st, bf_body) = send(
        &router,
        Method::POST,
        &format!("/api/studies/{}/factor-evals", study_fee.id),
        "admin-key",
        Some(json!({
            "factor": lin_id.to_string(),
            "segment_seq": 1,
            "backfill": {
                "eval_id": lin_item["eval"]["id"],
                "eval_config_hash": lin_item["eval"]["eval_config_hash"],
                "evaluated_at": lin_item["eval"]["evaluated_at"],
            }
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::ACCEPTED,
        "linear backfill failed: {bf_body}"
    );

    // Combine run on study_zero returns 409 Conflict (zero regression).
    let combine_payload = json!({
        "input_factor_ids": [fa.id, fb.id],
        "combine_config": lin_cfg,
    });
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs", study_zero.id),
        "admin-key",
        Some(combine_payload.clone()),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Combine run on study_fee with explicit SAME name of legacy 0.0 linear model ("lin_fee") succeeds (202 Accepted)!
    let same_name_payload = json!({
        "target_name": "lin_fee",
        "input_factor_ids": [fa.id, fb.id],
        "combine_config": lin_cfg,
    });
    let (st, run_body) = send(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs", study_fee.id),
        "admin-key",
        Some(same_name_payload),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "combine run failed: {run_body}");

    // Second concurrent identical combine run returns 409 Conflict.
    let (st, _) = send(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs", study_fee.id),
        "admin-key",
        Some(combine_payload),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // EqualRank with irrelevant train_window=123 returns 409 Conflict BEFORE enqueueing when an
    // identical EqualRank model already exists at the study's fee_bps.
    let eq_cfg = CombineConfig {
        linear: Some(LinearTrainParams {
            method: LinearMethod::EqualRank,
            ..Default::default()
        }),
        ..Default::default()
    };
    let eq_hash = "8".repeat(64);
    let eq_snaps = vec![
        LgbmInputFactorSnapshot {
            id: Some(fa.id),
            name: "http_fa".into(),
            expr_hash: fa.expr_hash.clone(),
            warmup_days: 5,
            expr_toml: fa.expr_toml.clone().unwrap_or_default(),
        },
        LgbmInputFactorSnapshot {
            id: Some(fb.id),
            name: "http_fb".into(),
            expr_hash: fb.expr_hash.clone(),
            warmup_days: 5,
            expr_toml: fb.expr_toml.clone().unwrap_or_default(),
        },
    ];
    let eq_report = CombineReport {
        combo_hash: eq_hash.clone(),
        factors: vec![
            CombineFactorMeta {
                id: Some(fa.id),
                name: "http_fa".into(),
                expr_hash: fa.expr_hash.clone(),
                warmup_days: 5,
            },
            CombineFactorMeta {
                id: Some(fb.id),
                name: "http_fb".into(),
                expr_hash: fb.expr_hash.clone(),
                warmup_days: 5,
            },
        ],
        extra_factors: Vec::new(),
        combine_config: eq_cfg.clone(),
        eval: make_eval(&eq_hash, "eq_15bps_http", 15.0, 0.21, 0.23),
        folds: vec![FoldSummary {
            feature_neutralize: None,
            pool: None,
            fold_index: 0,
            slice_seq: None,
            train_start: d1,
            train_end: d1,
            valid_start: Some(d1),
            valid_end: Some(d1),
            pred_start: d1,
            pred_end: d1,
            train_samples: 20,
            valid_samples: 10,
            pred_samples: 10,
            iterations_run: 5,
            best_iteration: 3,
            best_valid_loss: Some(0.2),
            neutralize_fallbacks: 0,
            member_best_iterations: Vec::new(),
            selected_alpha: None,
            active_features: None,
        }],
        feature_importance: vec![FeatureImportanceRow {
            active_folds: 1,
            total_folds: 1,
            factor_id: Some(fa.id),
            name: "http_fa".into(),
            expr_hash: fa.expr_hash.clone(),
            gain: 1.0,
            gain_share: 1.0,
            split: 1.0,
            split_share: 1.0,
            mean_coef: Some(0.5),
            coef_std: Some(0.1),
            is_extra: false,
        }],
        fold_models: Vec::new(),
        oos_predicted_cells: 10,
    };
    store
        .create_lgbm_factor_in_study(
            study_fee.id,
            CreateLgbmFactorInput {
                name: Some("http_eqrank_v1"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &eq_snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &eq_report,
            },
        )
        .unwrap();
    let mut eq_cfg_tw123 = eq_cfg;
    eq_cfg_tw123.train_window = 123;
    let (st, eq_dup_body) = send(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs", study_fee.id),
        "admin-key",
        Some(json!({
            "input_factor_ids": [fa.id, fb.id],
            "combine_config": eq_cfg_tw123,
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "equal_rank + train_window=123 must return 409 before enqueueing: {eq_dup_body}"
    );

    // Cross-study same-market name collision: study_zero already owns "lin_zero" in cn_a.
    // Resubmitting study_fee's stale equal_rank (or linear) using "lin_zero" MUST return 409 BEFORE enqueueing!
    let fc = create_expr_factor(&store, "http_fc", "close");
    store
        .attach_factor_to_study(study_fee.id, fc.id, StudyFactorOrigin::Manual)
        .unwrap();
    store
        .save_factor_eval_in_study(
            study_fee.id,
            Some(1),
            &fc.id.to_string(),
            &make_eval(&fc.expr_hash, "expr_15bps_fc", 15.0, 0.16, 0.19),
        )
        .unwrap();
    let stale_eq_hash = "7".repeat(64);
    let stale_eq_snaps = vec![
        LgbmInputFactorSnapshot {
            id: Some(fa.id),
            name: "http_fa".into(),
            expr_hash: fa.expr_hash.clone(),
            warmup_days: 5,
            expr_toml: fa.expr_toml.clone().unwrap_or_default(),
        },
        LgbmInputFactorSnapshot {
            id: Some(fc.id),
            name: "http_fc".into(),
            expr_hash: fc.expr_hash.clone(),
            warmup_days: 5,
            expr_toml: fc.expr_toml.clone().unwrap_or_default(),
        },
    ];
    let stale_eq_report = CombineReport {
        combo_hash: stale_eq_hash.clone(),
        factors: vec![
            CombineFactorMeta {
                id: Some(fa.id),
                name: "http_fa".into(),
                expr_hash: fa.expr_hash.clone(),
                warmup_days: 5,
            },
            CombineFactorMeta {
                id: Some(fc.id),
                name: "http_fc".into(),
                expr_hash: fc.expr_hash.clone(),
                warmup_days: 5,
            },
        ],
        extra_factors: Vec::new(),
        combine_config: CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::EqualRank,
                ..Default::default()
            }),
            ..Default::default()
        },
        eval: make_eval(&stale_eq_hash, "stale_eq_0bps_http", 0.0, 0.19, 0.20),
        folds: vec![FoldSummary {
            feature_neutralize: None,
            pool: None,
            fold_index: 0,
            slice_seq: None,
            train_start: d1,
            train_end: d1,
            valid_start: Some(d1),
            valid_end: Some(d1),
            pred_start: d1,
            pred_end: d1,
            train_samples: 20,
            valid_samples: 10,
            pred_samples: 10,
            iterations_run: 5,
            best_iteration: 3,
            best_valid_loss: Some(0.2),
            neutralize_fallbacks: 0,
            member_best_iterations: Vec::new(),
            selected_alpha: None,
            active_features: None,
        }],
        feature_importance: vec![FeatureImportanceRow {
            active_folds: 1,
            total_folds: 1,
            factor_id: Some(fa.id),
            name: "http_fa".into(),
            expr_hash: fa.expr_hash.clone(),
            gain: 1.0,
            gain_share: 1.0,
            split: 1.0,
            split_share: 1.0,
            mean_coef: Some(0.5),
            coef_std: Some(0.1),
            is_extra: false,
        }],
        fold_models: Vec::new(),
        oos_predicted_cells: 10,
    };
    let (stale_eq_model, stale_eq_eval_id) = store
        .create_lgbm_factor_in_study(
            study_fee.id,
            CreateLgbmFactorInput {
                name: Some("http_eq_stale"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fc.id],
                train_min_list_days: 60,
                input_factors: &stale_eq_snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &stale_eq_report,
            },
        )
        .unwrap();
    let (st, cross_body) = send(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs", study_fee.id),
        "admin-key",
        Some(json!({
            "target_name": "lin_zero",
            "input_factor_ids": [fa.id, fc.id],
            "combine_config": eq_cfg_tw123,
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "cross-study taken name must return 409 before enqueueing: {cross_body}"
    );
    let detail = store
        .get_factor_detail_in_study(Some(study_fee.id), &stale_eq_model.id.to_string())
        .unwrap();
    assert_eq!(detail.evals.len(), 1);
    assert_eq!(detail.evals[0].id, stale_eq_eval_id);
}
