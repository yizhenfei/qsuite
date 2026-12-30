use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    ArenaRejectReason, ArenaRejectionOrigin, CreateFactorCmd, CreateGruFactorInput,
    CreateMiningArenaInput, CreateStudyInput, DuplicatePolicy, EvalReportPayload,
    FactorCreateOrigin, FactorDefinition, FactorSource, FactorStatus, HoldoutCombinePolicy,
    MinedFactorSource, MiningArenaFactorStatus, PhaseKind, SaveArenaRejectionCmd,
    SaveMinedFactorCmd, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, ResearchMetrics,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use rusqlite::params;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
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

fn eval_report(expr_hash: &str, ir: f64) -> FactorEvalReport {
    let d1: TradeDate = "2019-01-01".parse().unwrap();
    let d2: TradeDate = "2023-12-31".parse().unwrap();
    FactorEvalReport {
        scope_coverage: None,
        expr_hash: expr_hash.into(),
        eval_config_hash: format!("cfg_{expr_hash}"),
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
            fee_bps: 0.0,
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
            ir: Some(ir),
            max_drawdown: -0.05,
            max_dd_days: 15,
            calmar: Some(2.0),
            win_days_ratio: 0.55,
            fitness: Some(ir),
            avg_long_count: 100.0,
            avg_pool_count: 500.0,
            one_sided_turnover: Some(0.15),
            two_sided_turnover: Some(0.30),
            margin_bps: Some(15.0),
        },
        constraints: ConstraintStats::default(),
        quantiles: None,
        research: Some(ResearchMetrics {
            top5_ann_excess_5d: Some(0.18),
            top5_ir_5d: Some(1.6),
            top5_one_sided_turnover_5d: Some(0.10),
            top5_ann_excess_10d: Some(0.20),
            top5_ir_10d: Some(1.8),
            top5_one_sided_turnover_10d: Some(0.08),
            rank_ic_20d: Some(0.03),
            ..Default::default()
        }),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

fn seed_admin_mining_job(manager: &JobManager, arena_id: i64, task_id: i64) {
    let stamp = "2026-01-01T00:00:00Z";
    manager
        .db_pool()
        .write_tx(|tx| -> qsuite_jobs::Result<()> {
            tx.execute(
                "INSERT INTO tasks(task_id, kind, title, status, priority, state_version,
                    submitted_by, enqueued_at, created_at, updated_at)
                 VALUES(?1, 'mining', ?2, 'completed', 0, 1, NULL, ?3, ?3, ?3)",
                params![task_id, format!("mine-{task_id}"), stamp],
            )?;
            tx.execute(
                "INSERT INTO jobs(task_id, kind, mining_arena_id, pricing_model, currency,
                    max_cost_per_factor, window_secs, config_toml)
                 VALUES(?1, 'factor_mine', ?2, 'deepseek-chat', 'USD', '1.0', 3600, '')",
                params![task_id, arena_id],
            )?;
            Ok(())
        })
        .unwrap();
}

fn seed_gp_and_gru_runs(manager: &JobManager, arena_id: i64, gp_task_id: i64, gru_task_id: i64) {
    let stamp = "2026-01-01T00:00:00Z";
    manager
        .db_pool()
        .write_tx(|tx| -> qsuite_jobs::Result<()> {
            tx.execute(
                "INSERT INTO tasks(task_id, kind, title, status, priority, state_version,
                    submitted_by, enqueued_at, created_at, updated_at)
                 VALUES(?1, 'gp', 'gp-run', 'completed', 0, 1, NULL, ?2, ?2, ?2)",
                params![gp_task_id, stamp],
            )?;
            tx.execute(
                "INSERT INTO gp_mining_runs(
                    task_id, mining_arena_id, config_hash, config_json, seed_mode, rng_seed,
                    generations_total, population_size, created_at, updated_at
                 ) VALUES(?1, ?2, 'h', '{}', 'random', 7, 1, 10, ?3, ?3)",
                params![gp_task_id, arena_id, stamp],
            )?;
            tx.execute(
                "INSERT INTO tasks(task_id, kind, title, status, priority, state_version,
                    submitted_by, enqueued_at, created_at, updated_at)
                 VALUES(?1, 'gru', 'gru-run', 'completed', 0, 1, NULL, ?2, ?2, ?2)",
                params![gru_task_id, stamp],
            )?;
            tx.execute(
                "INSERT INTO gru_mining_runs(
                    task_id, mining_arena_id, config_hash, config_toml, trials_total
                 ) VALUES(?1, ?2, 'h', '', 1)",
                params![gru_task_id, arena_id],
            )?;
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn mining_lineage_http_rbac_matrix_and_zero_oracle() {
    let tmp = tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let manager = JobManager::new(cfg).unwrap();

    // Verify jobs v26 partial index on llm_mining_proposals(job_id) exists.
    let has_prop_idx: bool = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_llm_mining_proposals_job_id')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        has_prop_idx,
        "jobs v26 must create idx_llm_mining_proposals_job_id"
    );

    let arena = manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "lineage_arena",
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
    let study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "lineage_study",
            description: "lineage study",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2019-01-01".into(),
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

    // Submit & approve real proposals for Research-A and Research-B (real AuthService principal IDs):
    let (st, prop_a_resp) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/llm-proposals", arena.id),
        "research-a",
        Some(json!({ "topic": "research-a topic", "requested_model_id": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{prop_a_resp}");
    let prop_a_id = prop_a_resp["id"].as_i64().unwrap();
    let (st, prop_a_app) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{prop_a_id}/approve"),
        "admin-key",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{prop_a_app}");
    let job_a_id = prop_a_app["job_id"].as_i64().unwrap();

    let (st, prop_b_resp) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/llm-proposals", arena.id),
        "research-b",
        Some(json!({ "topic": "research-b topic", "requested_model_id": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{prop_b_resp}");
    let prop_b_id = prop_b_resp["id"].as_i64().unwrap();
    let (st, prop_b_app) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{prop_b_id}/approve"),
        "admin-key",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{prop_b_app}");
    let job_b_id = prop_b_app["job_id"].as_i64().unwrap();

    // Admin-direct LLM job #1003 (no proposal) + real GP task #706 & GRU task #707
    let job_admin_id = 1003i64;
    seed_admin_mining_job(&manager, arena.id, job_admin_id);
    let real_gp_task_id = 706i64;
    let real_gru_task_id = 707i64;
    seed_gp_and_gru_runs(&manager, arena.id, real_gp_task_id, real_gru_task_id);

    let save_expr_factor =
        |expr: &str, source: MinedFactorSource, job_id: Option<i64>, ir: f64| -> i64 {
            let checked = compile_expr(MarketDomain::CnA, expr).unwrap();
            let report = eval_report(&checked.expr_hash, ir);
            manager
                .factor_service()
                .save_mined_factor(SaveMinedFactorCmd {
                    arena_id: arena.id,
                    job_id,
                    factor: CreateFactorCmd {
                        market: MarketDomain::CnA,
                        name: None,
                        description: Some("lineage test"),
                        definition: FactorDefinition::Expr {
                            checked: &checked,
                            parents: &[],
                        },
                        origin: FactorCreateOrigin::Mined {
                            source,
                            source_model: Some("test-model"),
                            arena_id: arena.id,
                        },
                        on_duplicate: DuplicatePolicy::ReuseOriented,
                    },
                    eval: EvalReportPayload::CrossSectional(&report),
                    fingerprint: None,
                    status: MiningArenaFactorStatus::Accepted,
                    status_note: None,
                })
                .unwrap()
                .factor
                .id
        };

    let f_a = save_expr_factor(
        "[steps]\noutput = 'cs_rank(close)'",
        MinedFactorSource::Llm,
        Some(job_a_id),
        1.5,
    );
    let f_b = save_expr_factor(
        "[steps]\noutput = 'cs_rank(ts_mean(close, 5))'",
        MinedFactorSource::Llm,
        Some(job_b_id),
        1.6,
    );
    let f_admin = save_expr_factor(
        "[steps]\noutput = 'cs_rank(ts_mean(close, 10))'",
        MinedFactorSource::Llm,
        Some(job_admin_id),
        1.7,
    );
    let f_gp = save_expr_factor(
        "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'",
        MinedFactorSource::Gp,
        Some(2001),
        1.8,
    );
    let gru_report = eval_report("gru_http_rbac_3001", 1.9);
    let (f_gru_rec, _) = manager
        .factor_service()
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_http_rbac"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena.id),
            job_id: Some(3001),
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &"a".repeat(64),
            factor_set_id: None,
            gru_config: &Default::default(),
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &gru_report,
            fingerprint: None,
        })
        .unwrap();
    let f_gru = f_gru_rec.id;

    // Cross-origin adversarial fixtures (Forward):
    // GP-origin factors & rejections whose initially NULL job_id is later backfilled with
    // (a) Research-B's LLM proposal job_b_id and (b) Admin-direct LLM job_admin_id.
    // Research-A MUST NOT see or filter these job_ids despite origin='gp'!
    let f_gp_cross_b = save_expr_factor(
        "[steps]\noutput = 'cs_rank(ts_mean(open, 5))'",
        MinedFactorSource::Gp,
        Some(job_b_id),
        1.4,
    );
    let f_gp_cross_admin = save_expr_factor(
        "[steps]\noutput = 'cs_rank(ts_mean(open, 10))'",
        MinedFactorSource::Gp,
        Some(job_admin_id),
        1.3,
    );

    // Reverse cross-origin adversarial fixtures:
    // Legacy LLM-origin factors (`origin='llm'`, `job_id=NULL`) conflict-backfilled with
    // authoritative GP task #706 and GRU task #707. All roles (including Research-A & Research-B)
    // MUST see `(706, null)` / `(707, null)` and match `?job=706` / `?job=707`!
    let f_llm_rev_gp = save_expr_factor(
        "[steps]\noutput = 'cs_rank(ts_mean(low, 5))'",
        MinedFactorSource::Llm,
        None,
        1.25,
    );
    assert_eq!(
        save_expr_factor(
            "[steps]\noutput = 'cs_rank(ts_mean(low, 5))'",
            MinedFactorSource::Gp,
            Some(real_gp_task_id),
            1.25,
        ),
        f_llm_rev_gp
    );
    let f_llm_rev_gru = save_expr_factor(
        "[steps]\noutput = 'cs_rank(ts_mean(low, 10))'",
        MinedFactorSource::Llm,
        None,
        1.20,
    );
    assert_eq!(
        save_expr_factor(
            "[steps]\noutput = 'cs_rank(ts_mean(low, 10))'",
            MinedFactorSource::Gp,
            Some(real_gru_task_id),
            1.20,
        ),
        f_llm_rev_gru
    );

    let save_rej = |expr: &str, origin: ArenaRejectionOrigin, job_id: Option<i64>| -> i64 {
        let checked = compile_expr(MarketDomain::CnA, expr).unwrap();
        manager
            .factor_service()
            .save_rejected_candidate(SaveArenaRejectionCmd {
                arena_id: arena.id,
                job_id,
                checked: &checked,
                origin,
                source_model: Some("test-model"),
                hypothesis: Some("hyp"),
                reason: ArenaRejectReason::QualityFailed,
                summary_json: "{}",
            })
            .unwrap()
    };

    let r_a = save_rej(
        "[steps]\noutput = 'cs_rank(volume)'",
        ArenaRejectionOrigin::Llm,
        Some(job_a_id),
    );
    let r_b = save_rej(
        "[steps]\noutput = 'cs_rank(ts_mean(volume, 5))'",
        ArenaRejectionOrigin::Llm,
        Some(job_b_id),
    );
    let r_admin = save_rej(
        "[steps]\noutput = 'cs_rank(ts_mean(volume, 10))'",
        ArenaRejectionOrigin::Llm,
        Some(job_admin_id),
    );
    let r_gp = save_rej(
        "[steps]\noutput = 'cs_rank(ts_mean(volume, 20))'",
        ArenaRejectionOrigin::Gp,
        Some(2001),
    );
    // GP-origin rejections initially written with job_id=None, then backfilled via conflict with
    // Research-B's LLM job and Admin-direct LLM job:
    let r_gp_cross_b = save_rej(
        "[steps]\noutput = 'cs_rank(ts_mean(high, 5))'",
        ArenaRejectionOrigin::Gp,
        None,
    );
    assert_eq!(
        save_rej(
            "[steps]\noutput = 'cs_rank(ts_mean(high, 5))'",
            ArenaRejectionOrigin::Gp,
            Some(job_b_id),
        ),
        r_gp_cross_b
    );
    let r_gp_cross_admin = save_rej(
        "[steps]\noutput = 'cs_rank(ts_mean(high, 10))'",
        ArenaRejectionOrigin::Gp,
        None,
    );
    assert_eq!(
        save_rej(
            "[steps]\noutput = 'cs_rank(ts_mean(high, 10))'",
            ArenaRejectionOrigin::Gp,
            Some(job_admin_id),
        ),
        r_gp_cross_admin
    );
    // Reverse cross-origin rejection: legacy `origin='llm', job_id=NULL` backfilled with GP task #706.
    let r_llm_rev_gp = save_rej(
        "[steps]\noutput = 'cs_rank(ts_mean(amount, 5))'",
        ArenaRejectionOrigin::Llm,
        None,
    );
    assert_eq!(
        save_rej(
            "[steps]\noutput = 'cs_rank(ts_mean(amount, 5))'",
            ArenaRejectionOrigin::Gp,
            Some(real_gp_task_id),
        ),
        r_llm_rev_gp
    );

    // 1. study_id + proposal_id / job_id must return 400 Bad Request.
    for q in [
        format!("/api/factors?study_id={}&proposal_id={prop_a_id}", study.id),
        format!("/api/factors?study_id={}&job_id={job_a_id}", study.id),
    ] {
        let (st, _) = send(&router, Method::GET, &q, "admin-key", None).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{q} must return 400");
    }

    // 2. Admin & ReadOnly see full lineage across all 3 endpoints.
    for tok in ["admin-key", "readonly-key"] {
        let (st, af) = send(
            &router,
            Method::GET,
            &format!("/api/mining-arenas/{}/factors", arena.id),
            tok,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(af["total"], 9);
        let by_fid: BTreeMap<i64, (Option<i64>, Option<i64>)> = af["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|it| {
                (
                    it["factor_id"].as_i64().unwrap(),
                    (it["job_id"].as_i64(), it["proposal_id"].as_i64()),
                )
            })
            .collect();
        assert_eq!(by_fid[&f_a], (Some(job_a_id), Some(prop_a_id)));
        assert_eq!(by_fid[&f_b], (Some(job_b_id), Some(prop_b_id)));
        assert_eq!(by_fid[&f_admin], (Some(job_admin_id), None));
        assert_eq!(by_fid[&f_gp], (Some(2001), None));
        assert_eq!(by_fid[&f_gru], (Some(3001), None));
        assert_eq!(by_fid[&f_gp_cross_b], (Some(job_b_id), Some(prop_b_id)));
        assert_eq!(by_fid[&f_gp_cross_admin], (Some(job_admin_id), None));
        assert_eq!(by_fid[&f_llm_rev_gp], (Some(real_gp_task_id), None));
        assert_eq!(by_fid[&f_llm_rev_gru], (Some(real_gru_task_id), None));

        // GET /api/factors?arena=...
        let (st, gf) = send(
            &router,
            Method::GET,
            &format!("/api/factors?arena={}", arena.id),
            tok,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(gf["total"], 9);
        let by_fid_g: BTreeMap<i64, (Option<i64>, Option<i64>)> = gf["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|it| {
                (
                    it["factor"]["id"].as_i64().unwrap(),
                    (it["job_id"].as_i64(), it["proposal_id"].as_i64()),
                )
            })
            .collect();
        assert_eq!(by_fid_g[&f_a], (Some(job_a_id), Some(prop_a_id)));
        assert_eq!(by_fid_g[&f_b], (Some(job_b_id), Some(prop_b_id)));
        assert_eq!(by_fid_g[&f_admin], (Some(job_admin_id), None));
        assert_eq!(by_fid_g[&f_gp], (Some(2001), None));
        assert_eq!(by_fid_g[&f_gru], (Some(3001), None));
        assert_eq!(by_fid_g[&f_gp_cross_b], (Some(job_b_id), Some(prop_b_id)));
        assert_eq!(by_fid_g[&f_gp_cross_admin], (Some(job_admin_id), None));
        assert_eq!(by_fid_g[&f_llm_rev_gp], (Some(real_gp_task_id), None));
        assert_eq!(by_fid_g[&f_llm_rev_gru], (Some(real_gru_task_id), None));

        // GET /api/factors (global unfiltered: NO arena/job/proposal) must ALSO populate lineage!
        let (st, gf_global) = send(&router, Method::GET, "/api/factors", tok, None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(gf_global["total"], 9);
        let by_fid_global: BTreeMap<i64, (Option<i64>, Option<i64>)> = gf_global["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|it| {
                (
                    it["factor"]["id"].as_i64().unwrap(),
                    (it["job_id"].as_i64(), it["proposal_id"].as_i64()),
                )
            })
            .collect();
        assert_eq!(by_fid_global[&f_a], (Some(job_a_id), Some(prop_a_id)));
        assert_eq!(by_fid_global[&f_b], (Some(job_b_id), Some(prop_b_id)));
        assert_eq!(by_fid_global[&f_admin], (Some(job_admin_id), None));
        assert_eq!(by_fid_global[&f_gp], (Some(2001), None));
        assert_eq!(by_fid_global[&f_gru], (Some(3001), None));
        assert_eq!(by_fid_global[&f_llm_rev_gp], (Some(real_gp_task_id), None));
        assert_eq!(
            by_fid_global[&f_llm_rev_gru],
            (Some(real_gru_task_id), None)
        );

        // GET /api/mining-arenas/{target}/rejections
        let (st, rejs) = send(
            &router,
            Method::GET,
            &format!("/api/mining-arenas/{}/rejections", arena.id),
            tok,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(rejs["total"], 7);
        let by_cid: BTreeMap<i64, (Option<i64>, Option<i64>)> = rejs["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|it| {
                (
                    it["candidate_id"].as_i64().unwrap(),
                    (it["job_id"].as_i64(), it["proposal_id"].as_i64()),
                )
            })
            .collect();
        assert_eq!(by_cid[&r_a], (Some(job_a_id), Some(prop_a_id)));
        assert_eq!(by_cid[&r_b], (Some(job_b_id), Some(prop_b_id)));
        assert_eq!(by_cid[&r_admin], (Some(job_admin_id), None));
        assert_eq!(by_cid[&r_gp], (Some(2001), None));
        assert_eq!(by_cid[&r_gp_cross_b], (Some(job_b_id), Some(prop_b_id)));
        assert_eq!(by_cid[&r_gp_cross_admin], (Some(job_admin_id), None));
        assert_eq!(by_cid[&r_llm_rev_gp], (Some(real_gp_task_id), None));
    }

    // 3. Cross-arena GET /api/factors?proposal=... (without arena) + rank_once with research filter.
    let (st, cross) = send(
        &router,
        Method::GET,
        &format!(
            "/api/factors?proposal={prop_a_id}&sort=ir&filter=%7B%22min_margin_bps%22%3A10%7D"
        ),
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cross["total"], 1);
    assert_eq!(cross["items"][0]["factor"]["id"], f_a);
    assert_eq!(cross["items"][0]["job_id"], job_a_id);
    assert_eq!(cross["items"][0]["proposal_id"], prop_a_id);

    // 4. Research-A visibility & redaction on unfiltered lists (assets ReadAll, lineage redacted,
    // including cross-origin GP rows backfilled with Research-B / Admin-direct LLM job_ids).
    let (st, af_a) = send(
        &router,
        Method::GET,
        &format!("/api/mining-arenas/{}/factors", arena.id),
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(af_a["total"], 9);
    let by_fid_a: BTreeMap<i64, (Option<i64>, Option<i64>)> = af_a["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| {
            (
                it["factor_id"].as_i64().unwrap(),
                (it["job_id"].as_i64(), it["proposal_id"].as_i64()),
            )
        })
        .collect();
    assert_eq!(by_fid_a[&f_a], (Some(job_a_id), Some(prop_a_id)));
    assert_eq!(
        by_fid_a[&f_b],
        (None, None),
        "other research proposal must be redacted"
    );
    assert_eq!(
        by_fid_a[&f_admin],
        (None, None),
        "admin-direct LLM job must be redacted"
    );
    assert_eq!(
        by_fid_a[&f_gp],
        (Some(2001), None),
        "GP job_id stays visible"
    );
    assert_eq!(
        by_fid_a[&f_gru],
        (Some(3001), None),
        "GRU job_id stays visible"
    );
    assert_eq!(
        by_fid_a[&f_gp_cross_b],
        (None, None),
        "GP-origin row carrying other research LLM job_id must be redacted"
    );
    assert_eq!(
        by_fid_a[&f_gp_cross_admin],
        (None, None),
        "GP-origin row carrying admin-direct LLM job_id must be redacted"
    );
    assert_eq!(
        by_fid_a[&f_llm_rev_gp],
        (Some(real_gp_task_id), None),
        "legacy LLM row backfilled with real GP task #706 must be visible to Research"
    );
    assert_eq!(
        by_fid_a[&f_llm_rev_gru],
        (Some(real_gru_task_id), None),
        "legacy LLM row backfilled with real GRU task #707 must be visible to Research"
    );

    // Global unfiltered GET /api/factors for Research-A: own/GP/GRU visible, others & cross-origin redacted.
    let (st, gf_a_global) = send(&router, Method::GET, "/api/factors", "research-a", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(gf_a_global["total"], 9);
    let by_fid_a_global: BTreeMap<i64, (Option<i64>, Option<i64>)> = gf_a_global["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| {
            (
                it["factor"]["id"].as_i64().unwrap(),
                (it["job_id"].as_i64(), it["proposal_id"].as_i64()),
            )
        })
        .collect();
    assert_eq!(by_fid_a_global[&f_a], (Some(job_a_id), Some(prop_a_id)));
    assert_eq!(by_fid_a_global[&f_b], (None, None));
    assert_eq!(by_fid_a_global[&f_admin], (None, None));
    assert_eq!(by_fid_a_global[&f_gp], (Some(2001), None));
    assert_eq!(by_fid_a_global[&f_gru], (Some(3001), None));
    assert_eq!(by_fid_a_global[&f_gp_cross_b], (None, None));
    assert_eq!(by_fid_a_global[&f_gp_cross_admin], (None, None));
    assert_eq!(
        by_fid_a_global[&f_llm_rev_gp],
        (Some(real_gp_task_id), None)
    );
    assert_eq!(
        by_fid_a_global[&f_llm_rev_gru],
        (Some(real_gru_task_id), None)
    );

    let (st, rejs_a) = send(
        &router,
        Method::GET,
        &format!("/api/mining-arenas/{}/rejections", arena.id),
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rejs_a["total"], 7);
    let by_cid_a: BTreeMap<i64, (Option<i64>, Option<i64>)> = rejs_a["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| {
            (
                it["candidate_id"].as_i64().unwrap(),
                (it["job_id"].as_i64(), it["proposal_id"].as_i64()),
            )
        })
        .collect();
    assert_eq!(by_cid_a[&r_a], (Some(job_a_id), Some(prop_a_id)));
    assert_eq!(by_cid_a[&r_b], (None, None));
    assert_eq!(by_cid_a[&r_admin], (None, None));
    assert_eq!(by_cid_a[&r_gp], (Some(2001), None));
    assert_eq!(by_cid_a[&r_gp_cross_b], (None, None));
    assert_eq!(by_cid_a[&r_gp_cross_admin], (None, None));
    assert_eq!(by_cid_a[&r_llm_rev_gp], (Some(real_gp_task_id), None));

    // 5. Zero existence oracle: Research-A filtering by Research-B's proposal/job or Admin-direct job
    // returns empty set identical to nonexistent IDs across all 3 endpoints.
    for endpoint_pair in [
        (
            format!("/api/factors?arena={}&proposal={prop_b_id}", arena.id),
            format!("/api/factors?arena={}&proposal=999999", arena.id),
        ),
        (
            format!("/api/factors?arena={}&job={job_b_id}", arena.id),
            format!("/api/factors?arena={}&job=999999", arena.id),
        ),
        (
            format!("/api/factors?arena={}&job={job_admin_id}", arena.id),
            format!("/api/factors?arena={}&job=999999", arena.id),
        ),
        (
            format!("/api/factors?proposal={prop_b_id}"),
            "/api/factors?proposal=999999".to_owned(),
        ),
        (
            format!("/api/factors?job={job_b_id}"),
            "/api/factors?job=999999".to_owned(),
        ),
        (
            format!("/api/factors?job={job_admin_id}"),
            "/api/factors?job=999999".to_owned(),
        ),
        (
            format!(
                "/api/mining-arenas/{}/factors?proposal={prop_b_id}",
                arena.id
            ),
            format!("/api/mining-arenas/{}/factors?proposal=999999", arena.id),
        ),
        (
            format!("/api/mining-arenas/{}/factors?job={job_b_id}", arena.id),
            format!("/api/mining-arenas/{}/factors?job=999999", arena.id),
        ),
        (
            format!("/api/mining-arenas/{}/factors?job={job_admin_id}", arena.id),
            format!("/api/mining-arenas/{}/factors?job=999999", arena.id),
        ),
        (
            format!(
                "/api/mining-arenas/{}/rejections?proposal={prop_b_id}",
                arena.id
            ),
            format!("/api/mining-arenas/{}/rejections?proposal=999999", arena.id),
        ),
        (
            format!("/api/mining-arenas/{}/rejections?job={job_b_id}", arena.id),
            format!("/api/mining-arenas/{}/rejections?job=999999", arena.id),
        ),
        (
            format!(
                "/api/mining-arenas/{}/rejections?job={job_admin_id}",
                arena.id
            ),
            format!("/api/mining-arenas/{}/rejections?job=999999", arena.id),
        ),
    ] {
        let (st_hidden, body_hidden) =
            send(&router, Method::GET, &endpoint_pair.0, "research-a", None).await;
        let (st_missing, body_missing) =
            send(&router, Method::GET, &endpoint_pair.1, "research-a", None).await;
        assert_eq!(st_hidden, StatusCode::OK);
        assert_eq!(st_missing, StatusCode::OK);
        assert_eq!(body_hidden["total"], 0, "{}", endpoint_pair.0);
        assert_eq!(body_hidden["items"].as_array().unwrap().len(), 0);
        assert_eq!(body_hidden, body_missing, "must not leak existence oracle");
    }

    // 6. Research-A CAN filter own proposal/job and GP/GRU jobs; Research-B sees own proposal.
    let (st, own_rejs) = send(
        &router,
        Method::GET,
        &format!(
            "/api/mining-arenas/{}/rejections?proposal={prop_a_id}",
            arena.id
        ),
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(own_rejs["total"], 1);
    assert_eq!(own_rejs["items"][0]["candidate_id"], r_a);

    let (st, gp_factors) = send(
        &router,
        Method::GET,
        &format!("/api/mining-arenas/{}/factors?job=2001", arena.id),
        "research-a",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(gp_factors["total"], 1);
    assert_eq!(gp_factors["items"][0]["factor_id"], f_gp);

    let (st, b_factors) = send(
        &router,
        Method::GET,
        &format!("/api/factors?arena={}&proposal={prop_b_id}", arena.id),
        "research-b",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(b_factors["total"], 2);
    let b_fids: Vec<i64> = b_factors["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["factor"]["id"].as_i64().unwrap())
        .collect();
    assert!(b_fids.contains(&f_b) && b_fids.contains(&f_gp_cross_b));

    // 7. Reverse cross-origin GP/GRU filter parity across ALL 4 roles & all 3 endpoints!
    for tok in ["admin-key", "readonly-key", "research-a", "research-b"] {
        for (url, expected_id_key, expected_id, expected_job) in [
            (
                format!("/api/factors?arena={}&job={real_gp_task_id}", arena.id),
                "factor",
                f_llm_rev_gp,
                real_gp_task_id,
            ),
            (
                format!("/api/factors?job={real_gru_task_id}"),
                "factor",
                f_llm_rev_gru,
                real_gru_task_id,
            ),
            (
                format!(
                    "/api/mining-arenas/{}/factors?job={real_gp_task_id}",
                    arena.id
                ),
                "factor_id",
                f_llm_rev_gp,
                real_gp_task_id,
            ),
            (
                format!(
                    "/api/mining-arenas/{}/factors?job={real_gru_task_id}",
                    arena.id
                ),
                "factor_id",
                f_llm_rev_gru,
                real_gru_task_id,
            ),
            (
                format!(
                    "/api/mining-arenas/{}/rejections?job={real_gp_task_id}",
                    arena.id
                ),
                "candidate_id",
                r_llm_rev_gp,
                real_gp_task_id,
            ),
        ] {
            let (st, resp) = send(&router, Method::GET, &url, tok, None).await;
            assert_eq!(st, StatusCode::OK, "{tok} {url}");
            assert_eq!(resp["total"], 1, "{tok} {url}: {resp}");
            let item = &resp["items"][0];
            let actual_id = if expected_id_key == "factor" {
                item["factor"]["id"].as_i64().unwrap()
            } else {
                item[expected_id_key].as_i64().unwrap()
            };
            assert_eq!(actual_id, expected_id, "{tok} {url}");
            assert_eq!(item["job_id"], expected_job, "{tok} {url}");
            assert!(item["proposal_id"].is_null(), "{tok} {url}");
        }
    }
}

#[test]
fn jobs_v24_to_v25_to_v26_sequential_upgrade_preserves_guards_and_creates_job_id_index() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("jobs_v24_v25_v26.db");

    // 1. Open at jobs v24: neither v25 guard columns nor v26 job_id index should exist.
    {
        let conn = qsuite_jobs::store::Store::open_at_version(&db_path, 24).unwrap();
        let has_v25_col: bool = conn
            .prepare(
                "SELECT 1 FROM pragma_table_info('llm_mining_proposals') WHERE name = 'min_corr_vol'",
            )
            .unwrap()
            .exists([])
            .unwrap();
        let has_v26_idx: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_llm_mining_proposals_job_id')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!has_v25_col, "v24 must not yet have v25 guard columns");
        assert!(!has_v26_idx, "v24 must not yet have v26 job_id index");
    }

    // 2. Step-upgrade v24 -> v25: v25 guard columns exist, v26 job_id index still absent.
    {
        let conn = qsuite_jobs::store::Store::open_at_version(&db_path, 25).unwrap();
        let has_v25_col: bool = conn
            .prepare(
                "SELECT 1 FROM pragma_table_info('llm_mining_proposals') WHERE name = 'min_corr_vol'",
            )
            .unwrap()
            .exists([])
            .unwrap();
        let has_v26_idx: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_llm_mining_proposals_job_id')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(has_v25_col, "v25 must create guard columns");
        assert!(!has_v26_idx, "v25 must not yet have v26 job_id index");
    }

    // 3. Step-upgrade v25 -> v26: both v25 guard columns and v26 partial index exist.
    {
        let conn = qsuite_jobs::store::Store::open_at_version(&db_path, 26).unwrap();
        let has_v25_col: bool = conn
            .prepare(
                "SELECT 1 FROM pragma_table_info('llm_mining_proposals') WHERE name = 'min_corr_vol'",
            )
            .unwrap()
            .exists([])
            .unwrap();
        let has_v26_idx: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_llm_mining_proposals_job_id')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let jobs_ver: i64 = conn
            .query_row(
                "SELECT MAX(version) FROM schema_migrations WHERE namespace = 'jobs'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(has_v25_col, "v26 must preserve v25 guard columns");
        assert!(
            has_v26_idx,
            "v26 must create idx_llm_mining_proposals_job_id"
        );
        assert_eq!(jobs_ver, 26);
    }
}
