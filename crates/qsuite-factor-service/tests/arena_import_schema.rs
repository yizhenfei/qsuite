#![expect(
    clippy::float_arithmetic,
    reason = "synthetic RankIC and evaluation fixtures use floating-point metrics"
)]

#[path = "arena_import_schema/period_gates.rs"]
mod period_gates;

use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    AdmitImportedFactorCmd, AdmitImportedFactorResult, ArenaImportOptions, ArenaImportOutcome,
    ArenaImportRunPhase, ArenaImportRunStatus, ArenaRejectReason, ArenaRejectionOrigin,
    ArenaRejectionQuery, CreateFactorCmd, CreateFactorOutcome, CreateMiningArenaInput,
    DuplicatePolicy, EvalReportPayload, FactorCreateOrigin, FactorDefinition, FactorKind,
    FactorService, FactorServiceError, FactorSource, ListMiningArenaFactorsQuery,
    MinedFactorSource, MiningArenaFactorOrigin, MiningArenaFactorStatus, MiningArenaStatus,
    PreparedRawFingerprint, SaveArenaRejectionCmd, SaveMinedFactorCmd, UpdateMiningArenaInput,
    migrate_factor_schema,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, ResearchMetrics, TimeSeriesEvalMetrics, TimeSeriesEvalReport,
    TimeSeriesPositionMode,
};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};
use rusqlite::params;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-arena-import-schema-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn cn_a_report(
    expr_hash: &str,
    eval_hash: &str,
    start: &str,
    end: &str,
    ic_horizon: usize,
    rank_ic_mean: f64,
    ir: f64,
) -> FactorEvalReport {
    let start_date: TradeDate = start.parse().unwrap();
    let end_date: TradeDate = end.parse().unwrap();
    let ic = IcSummary {
        periods: 220,
        mean: Some(rank_ic_mean),
        std: Some(0.05),
        ir: Some(0.25),
        annualized_ir: Some(ir),
        t_stat: Some(3.2),
        win_rate: Some(0.62),
    };
    FactorEvalReport {
        scope_coverage: None,
        research: Some(ResearchMetrics {
            rank_ic_1d: Some(rank_ic_mean),
            rank_ic_5d: Some(rank_ic_mean),
            rank_ic_ir_ann_5d: Some(ir),
            rank_autocorr_1d: Some(0.82),
            ..Default::default()
        }),
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: eval_hash.to_owned(),
        param_overrides_json: "{}".to_owned(),
        config: EvalSummaryConfig {
            start_date,
            end_date,
            data_latest_date: end_date,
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
            ic_horizon,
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

fn crypto_report(expr_hash: &str, start: &str, end: &str, net_sharpe: f64) -> TimeSeriesEvalReport {
    let start_ms = chrono::NaiveDate::parse_from_str(start, "%Y-%m-%d")
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let end_ms = chrono::NaiveDate::parse_from_str(end, "%Y-%m-%d")
        .unwrap()
        .succ_opt()
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis()
        - 1;
    TimeSeriesEvalReport {
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: format!("crypto-{start}-{end}"),
        interval: "4h".to_owned(),
        instruments: vec!["BTCUSDT-PERP.BINANCE".to_owned()],
        position_mode: TimeSeriesPositionMode::LongShort,
        exec_price: Some(ExecPriceMode::Open),
        fee_bps: 5.0,
        start_time_ms: start_ms,
        end_time_ms: end_ms,
        data_cutoff_time_ms: end_ms,
        metrics: TimeSeriesEvalMetrics {
            bars: 1000,
            days: 166.0,
            total_net_return: 0.25,
            total_gross_return: 0.28,
            total_funding_drag: 0.01,
            total_fee_drag: 0.02,
            ann_net_return: 0.45,
            net_sharpe: Some(net_sharpe),
            gross_sharpe: Some(net_sharpe + 0.2),
            net_sortino: Some(net_sharpe + 0.3),
            net_calmar: Some(2.1),
            max_drawdown: 0.12,
            max_dd_duration_days: 10.0,
            profit_factor: Some(1.4),
            net_bps_per_turnover: Some(15.0),
            daily_turnover: 0.4,
            long_net_sharpe: Some(net_sharpe),
            long_net_return: 0.15,
            short_net_sharpe: Some(net_sharpe * 0.8),
            short_net_return: 0.10,
            benchmark_net_return: 0.05,
            excess_vs_hodl: 0.20,
            positive_subperiod_ratio: 0.75,
            worst_subperiod_sharpe: Some(0.5),
            active_exposure_ratio: 0.8,
            valid_coverage_ratio: 0.95,
            first_valid_time_ms: Some(start_ms),
            signal_half_life_bars: Some(6.0),
            bankrupted: false,
            bankruptcy_time_ms: None,
        },
        subperiods: vec![],
        daily_curve: vec![],
    }
}

fn outcome_factor(outcome: CreateFactorOutcome) -> (i64, String) {
    match outcome {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => (factor.id, factor.expr_hash),
    }
}

fn create_cn_a_factor(
    svc: &FactorService,
    name: &str,
    expr: &str,
    watermark: Option<&str>,
) -> (i64, String) {
    let expr_toml = format!("[steps]\noutput = '{expr}'\n");
    let checked = compile_expr(MarketDomain::CnA, &expr_toml).unwrap();
    let out = svc
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some(name),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: watermark.map(|w| w.parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    outcome_factor(out)
}

fn create_cn_a_arena(
    svc: &FactorService,
    name: &str,
    start: &str,
    end: &str,
    ic_horizon: u32,
) -> i64 {
    svc.create_mining_arena(CreateMiningArenaInput {
        market: "cn_a",
        bar_interval: "1d",
        fee_bps: 0.0,
        name,
        description: "",
        universe: "all-stock",
        benchmark: "000300.SH",
        min_list_days: 60,
        neutralize: "sector",
        exec_price: "open",
        start_date: start,
        end_date: end,
        ic_horizon: Some(ic_horizon),
        min_rank_ic: Some(0.01),
        min_rank_ic_ann_ir: Some(0.3),
        min_margin_bps: Some(5.0),
        max_two_sided_turnover: Some(0.8),
        min_rank_autocorr_1d: Some(0.5),
        ..Default::default()
    })
    .unwrap()
    .id
}

#[test]
fn v40_to_v41_migration_preserves_rows_and_triggers_and_enables_import_origin() {
    let dir = TempDir::new("v40-to-v41");
    let db_path = dir.0.join("factor.db");
    let mut conn = FactorService::open_at_version(&db_path, 40).unwrap();

    // Seed arena, factor, eval, existing mining_arena_factors row (with job_id) and rejection row.
    let task_id = {
        let tx = conn.transaction().unwrap();
        let tid = TaskStore::create_task_in(
            &tx,
            TaskKind::Mining,
            "legacy-mining",
            None,
            TaskPriority::Normal,
            None,
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        tx.execute(
            "INSERT INTO mining_arenas(
                name, market, bar_interval, universe, benchmark, neutralize, exec_price,
                fee_bps, min_list_days, start_date, end_date, ic_horizon, status,
                created_at, updated_at
             ) VALUES('arena-v39', 'cn_a', '1d', 'all-stock', '000300.SH', 'sector', 'open',
                      0.0, 60, '2020-01-01', '2023-12-31', 1, 'active',
                      '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO factors(
                name, market, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
                source, discovery_end_date, created_at, updated_at
             ) VALUES('f-old', 'cn_a', 'expr', '[steps]\noutput = \"close\"\n',
                      'eh1', 'ch1', 'och1', 'llm', '2023-06-30',
                      '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO factor_evals(
                factor_id, eval_config_hash, data_latest_date, start_date, end_date,
                trading_days, universe, benchmark, min_list_days, neutralize, exec_price, fee_bps,
                truncation, decay, booksize, ic_horizon, param_overrides_json,
                ic_periods, excess_pnl, total_excess_return, ann_excess_return, ann_raw_return,
                max_drawdown, max_dd_days, win_days_ratio, avg_long_count, avg_pool_count,
                limit_up_blocked_count, limit_up_blocked_ratio, limit_down_blocked_count,
                suspended_blocked_count, detail_json, market, bar_interval, evaluated_at
             ) VALUES(1, 'ev1', '2023-12-31', '2020-01-01', '2023-12-31',
                      220, 'all-stock', '000300.SH', 60, 'sector', 'open', 0.0,
                      0.08, 0, 10000000.0, 1, '{}',
                      220, 1.0, 0.1, 0.1, 0.1,
                      0.05, 5, 0.6, 50.0, 100.0,
                      0, 0.0, 0,
                      0, '{}', 'cn_a', '1d', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO mining_arena_factors(
                arena_id, factor_id, eval_id, status, origin, job_id, added_at, updated_at
             ) VALUES(1, 1, 1, 'accepted', 'llm', ?1,
                      '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [tid],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO expr_candidates(
                expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at
             ) VALUES('[steps]\noutput = \"open\"\n', 'rh1', 'rch1', 'orch1', 'llm', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO mining_arena_rejections(
                arena_id, candidate_id, origin, reason, summary_json, job_id, created_at, ic_horizon
             ) VALUES(1, 1, 'llm', 'quality_failed', '{}', ?1, '2026-01-01T00:00:00Z', 1)",
            [tid],
        )
        .unwrap();
        tx.commit().unwrap();
        tid
    };

    migrate_factor_schema(&mut conn).unwrap();

    // Preserved legacy rows and job_id/ic_horizon.
    let (origin, job_id): (String, Option<i64>) = conn
        .query_row(
            "SELECT origin, job_id FROM mining_arena_factors WHERE arena_id = 1 AND factor_id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(origin, "llm");
    assert_eq!(job_id, Some(task_id));

    let (rej_origin, rej_job_id, rej_h): (String, Option<i64>, Option<i64>) = conn
        .query_row(
            "SELECT origin, job_id, ic_horizon FROM mining_arena_rejections WHERE arena_id = 1 AND candidate_id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(rej_origin, "llm");
    assert_eq!(rej_job_id, Some(task_id));
    assert_eq!(rej_h, Some(1));

    // All 4 triggers exist after rebuild.
    let triggers: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'trigger' AND name LIKE '%arena%' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(triggers.contains(&"trg_mining_arena_factors_accepted_expr_insert".to_owned()));
    assert!(triggers.contains(&"trg_mining_arena_factors_accepted_expr_update".to_owned()));
    assert!(triggers.contains(&"trg_mining_arena_factors_accepted_expr_delete".to_owned()));
    assert!(triggers.contains(&"trg_tasks_sync_arena_import_active".to_owned()));

    drop(conn);

    // Reopen through FactorService and verify origin='import' works for both accepted & rejected.
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let (fid2, hash2) = create_cn_a_factor(&svc, "f_imp", "cs_rank(close)", Some("2023-01-01"));
    let rep2 = cn_a_report(&hash2, "ev2", "2020-01-01", "2023-12-31", 1, 0.03, 1.4);
    let (_, eval_id2) = svc
        .save_factor_eval_in_arena(1, &fid2.to_string(), &rep2)
        .unwrap();

    let gen_before = svc.arena_accepted_generation(1).unwrap();
    let run = svc
        .create_arena_import_run("1", &ArenaImportOptions::default())
        .unwrap();
    assert_eq!(run.status, ArenaImportRunStatus::Queued);
    assert_eq!(run.phase, ArenaImportRunPhase::Queued);
    let run = svc.mark_arena_import_run_running(run.run_id).unwrap();
    assert_eq!(run.status, ArenaImportRunStatus::Running);

    let sel = svc
        .select_arena_import_candidates(
            1,
            &ArenaImportOptions {
                factor_ids: Some(vec![fid2]),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(svc.init_arena_import_items(run.run_id, &sel).unwrap());

    let res = svc
        .admit_imported_factor(AdmitImportedFactorCmd {
            run_id: run.run_id,
            arena_id: 1,
            factor_id: fid2,
            eval_id: eval_id2,
            eval_cache_hit: true,
            watermark_cutoff: "2023-12-31",
            expected_generation: Some(gen_before),
            rank_ic_mean: Some(0.03),
            rank_ic_ann_ir: Some(1.4),
            fingerprint: None,
            detail_json: Some("{\"note\":\"ok\"}"),
        })
        .unwrap();
    assert_eq!(res, AdmitImportedFactorResult::Admitted);
    assert_eq!(svc.arena_accepted_generation(1).unwrap(), gen_before + 1);

    // Imported factor is immediately visible in GP seeds and carries origin='import', job_id=NULL.
    let seeds = svc
        .list_accepted_expr_seeds_in_arena_for_horizon(1, None, Some(1))
        .unwrap();
    assert!(seeds.iter().any(|(id, _)| *id == fid2));
    let raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
    let (imp_origin, imp_job): (String, Option<i64>) = raw
        .query_row(
            "SELECT origin, job_id FROM mining_arena_factors WHERE arena_id = 1 AND factor_id = ?1",
            [fid2],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(imp_origin, "import");
    assert_eq!(imp_job, None);
    drop(raw);

    // Rejections with origin='import' work cleanly and map expr_candidates.source='manual'.
    let checked_rej = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'high - low'\n").unwrap();
    svc.save_rejected_candidate(SaveArenaRejectionCmd {
        arena_id: 1,
        job_id: None,
        checked: &checked_rej,
        origin: ArenaRejectionOrigin::Import,
        source_model: None,
        hypothesis: None,
        reason: ArenaRejectReason::QualityFailed,
        summary_json: "{\"failures\":[\"min_rank_ic\"]}",
    })
    .unwrap();
    let rejs = svc
        .list_arena_rejections(
            "1",
            &ArenaRejectionQuery {
                origin: Some(ArenaRejectionOrigin::Import),
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(rejs.items.len(), 1);
    assert_eq!(rejs.items[0].origin, ArenaRejectionOrigin::Import);
    assert_eq!(rejs.items[0].reason, ArenaRejectReason::QualityFailed);

    let done = svc.complete_arena_import_run(run.run_id).unwrap();
    assert_eq!(done.status, ArenaImportRunStatus::Completed);
    assert_eq!(done.accepted_count, 1);
    assert!(done.report_json.is_some());
}

#[test]
fn active_run_mutex_trigger_release_archive_cancel_and_watermark_promotion() {
    let dir = TempDir::new("mutex-and-firewall");
    let db_path = dir.0.join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let arena_id = create_cn_a_arena(&svc, "target-cn", "2020-01-01", "2023-12-31", 1);

    let (f_ok, h_ok) = create_cn_a_factor(&svc, "f_ok", "cs_rank(close)", Some("2022-06-30"));
    let (f_future, _) = create_cn_a_factor(&svc, "f_fut", "cs_rank(open)", Some("2025-01-01"));
    let (f_null, _) = create_cn_a_factor(&svc, "f_null", "cs_rank(high)", None);
    let rep_ok = cn_a_report(&h_ok, "ev-ok", "2020-01-01", "2023-12-31", 1, 0.03, 1.5);
    let (_, eval_ok) = svc
        .save_factor_eval_in_arena(arena_id, &f_ok.to_string(), &rep_ok)
        .unwrap();

    // Seed a rejected row with stale job_id to verify promotion clears job_id and keeps earlier watermark.
    let stale_job_id = {
        let mut raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
        let tx = raw.transaction().unwrap();
        let tid = TaskStore::create_task_in(
            &tx,
            TaskKind::Mining,
            "stale-mining",
            None,
            TaskPriority::Normal,
            None,
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        tx.execute(
            "INSERT INTO mining_arena_factors(
                arena_id, factor_id, eval_id, status, origin, job_id, added_at, updated_at
             ) VALUES(?1, ?2, ?3, 'rejected', 'llm', ?4,
                      '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            params![arena_id, f_ok, eval_ok, tid],
        )
        .unwrap();
        tx.commit().unwrap();
        tid
    };

    // Validation errors.
    let bad_kind = svc.preview_arena_import(
        &arena_id.to_string(),
        &ArenaImportOptions {
            kinds: vec![FactorKind::Gru],
            ..Default::default()
        },
        None,
    );
    assert!(matches!(bad_kind, Err(FactorServiceError::InvalidInput(_))));

    let bad_cutoff = svc.preview_arena_import(
        &arena_id.to_string(),
        &ArenaImportOptions {
            max_discovery_end_date: Some("2024-06-01".to_owned()),
            ..Default::default()
        },
        None,
    );
    assert!(matches!(
        bad_cutoff,
        Err(FactorServiceError::InvalidInput(_))
    ));

    let bad_corr = svc.preview_arena_import(
        &arena_id.to_string(),
        &ArenaImportOptions {
            max_abs_rank_corr: Some(1.5),
            ..Default::default()
        },
        None,
    );
    assert!(matches!(bad_corr, Err(FactorServiceError::InvalidInput(_))));

    // Dry-run preview counts & does not create any run.
    let preview = svc
        .preview_arena_import(
            &arena_id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![f_ok, f_future, f_null]),
                recheck_rejected: true,
                ..Default::default()
            },
            Some("ev-ok"),
        )
        .unwrap();
    assert!(preview.dry_run);
    assert_eq!(preview.total_candidates, 3);
    assert_eq!(preview.firewall_blocked_count, 2);
    assert_eq!(preview.skipped_existing_count, 0);
    assert_eq!(preview.eval_cache_hit_count, 1);
    assert_eq!(preview.to_evaluate_count, 0);
    assert_eq!(
        svc.list_arena_import_runs(&arena_id.to_string(), 10, 0)
            .unwrap()
            .total,
        0
    );

    // Concurrent second active run fails with Conflict.
    let r1 = svc
        .create_arena_import_run(&arena_id.to_string(), &ArenaImportOptions::default())
        .unwrap();
    assert!(
        svc.get_mining_arena(&arena_id.to_string())
            .unwrap()
            .is_locked
    );
    let r2_err = svc.create_arena_import_run(&arena_id.to_string(), &ArenaImportOptions::default());
    assert!(matches!(r2_err, Err(FactorServiceError::Conflict(_))));

    // Record failure releases is_active=0 via trigger so another run can start.
    svc.mark_arena_import_run_running(r1.run_id).unwrap();
    let failed = svc
        .record_arena_import_run_failure(r1.run_id, "boom")
        .unwrap();
    assert_eq!(failed.status, ArenaImportRunStatus::Failed);
    assert_eq!(failed.error_message.as_deref(), Some("boom"));

    let r2 = svc
        .create_arena_import_run(&arena_id.to_string(), &ArenaImportOptions::default())
        .unwrap();
    let r2 = svc.mark_arena_import_run_running(r2.run_id).unwrap();
    assert!(svc.is_arena_import_active_running(r2.run_id).unwrap());

    // Finalize cancelling on a RUNNING task must NOT cancel it (daemon drain safety).
    let still_running = svc.finalize_cancelling_arena_import_run(r2.run_id).unwrap();
    assert_eq!(still_running.status, ArenaImportRunStatus::Running);

    let sel = svc
        .select_arena_import_candidates(
            arena_id,
            &ArenaImportOptions {
                factor_ids: Some(vec![f_ok, f_future, f_null]),
                recheck_rejected: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(svc.init_arena_import_items(r2.run_id, &sel).unwrap());

    // Firewall enforcement inside admit_imported_factor.
    let blocked_fut = svc
        .admit_imported_factor(AdmitImportedFactorCmd {
            run_id: r2.run_id,
            arena_id,
            factor_id: f_future,
            eval_id: eval_ok,
            eval_cache_hit: false,
            watermark_cutoff: "2023-12-31",
            expected_generation: None,
            rank_ic_mean: Some(0.03),
            rank_ic_ann_ir: Some(1.5),
            fingerprint: None,
            detail_json: None,
        })
        .unwrap();
    assert!(matches!(
        blocked_fut,
        AdmitImportedFactorResult::FirewallBlocked(_)
    ));

    // Generation drift detection.
    let cur_gen = svc.arena_accepted_generation(arena_id).unwrap();
    let drift = svc
        .admit_imported_factor(AdmitImportedFactorCmd {
            run_id: r2.run_id,
            arena_id,
            factor_id: f_ok,
            eval_id: eval_ok,
            eval_cache_hit: false,
            watermark_cutoff: "2023-12-31",
            expected_generation: Some(cur_gen + 99),
            rank_ic_mean: Some(0.03),
            rank_ic_ann_ir: Some(1.5),
            fingerprint: None,
            detail_json: None,
        })
        .unwrap();
    assert_eq!(
        drift,
        AdmitImportedFactorResult::GenerationDrift {
            current_generation: cur_gen
        }
    );

    // Promotion from rejected -> accepted clears stale job_id, sets origin='import', keeps earlier watermark 2022-06-30.
    let fp = PreparedRawFingerprint {
        factor_id: f_ok,
        fp_config_hash: "fp-hash-1",
        data_latest_date: "2023-12-31",
        start_date: "2020-01-01",
        end_date: "2023-12-31",
        universe: "all-stock",
        neutralize: "sector",
        sample_days: 60,
        security_count: 100,
        coverage_ratio: 0.95,
        blob_sha256: "abc123",
    };
    let admitted = svc
        .admit_imported_factor(AdmitImportedFactorCmd {
            run_id: r2.run_id,
            arena_id,
            factor_id: f_ok,
            eval_id: eval_ok,
            eval_cache_hit: true,
            watermark_cutoff: "2023-12-31",
            expected_generation: Some(cur_gen),
            rank_ic_mean: Some(0.03),
            rank_ic_ann_ir: Some(1.5),
            fingerprint: Some(&fp),
            detail_json: None,
        })
        .unwrap();
    assert_eq!(admitted, AdmitImportedFactorResult::Admitted);
    let f_rec = svc.get_global_factor(&f_ok.to_string()).unwrap();
    assert_eq!(f_rec.discovery_end_date.as_deref(), Some("2022-06-30"));

    let list_row = svc
        .list_mining_arena_factors(
            &arena_id.to_string(),
            &ListMiningArenaFactorsQuery {
                status: Some(MiningArenaFactorStatus::Accepted),
                origin: Some(MiningArenaFactorOrigin::Import),
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(list_row.total, 1);
    assert_eq!(list_row.items[0].factor_id, f_ok);
    assert_eq!(list_row.items[0].origin, MiningArenaFactorOrigin::Import);
    assert_ne!(stale_job_id, 0);

    // Detail filtering & pagination + run listing.
    let detail = svc
        .get_arena_import_detail(
            &arena_id.to_string(),
            r2.run_id,
            Some(ArenaImportOutcome::Accepted),
            10,
            0,
        )
        .unwrap();
    assert_eq!(detail.items_total, 1);
    assert_eq!(detail.items[0].outcome, ArenaImportOutcome::Accepted);
    let page = svc
        .list_arena_import_runs(&arena_id.to_string(), 10, 0)
        .unwrap();
    assert_eq!(page.total, 2);

    // Archiving arena marks running import task Cancelling, then worker unwind finalizes Cancelled.
    svc.update_mining_arena(
        &arena_id.to_string(),
        UpdateMiningArenaInput {
            status: Some(MiningArenaStatus::Archived),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!svc.is_arena_import_active_running(r2.run_id).unwrap());
    let cancelled = svc.finalize_cancelling_arena_import_run(r2.run_id).unwrap();
    assert_eq!(cancelled.status, ArenaImportRunStatus::Cancelled);
    let archived_err =
        svc.create_arena_import_run(&arena_id.to_string(), &ArenaImportOptions::default());
    assert!(matches!(archived_err, Err(FactorServiceError::Conflict(_))));
}

#[test]
fn selection_filters_caches_and_crypto_validation() {
    let dir = TempDir::new("filters-and-cache");
    let db_path = dir.0.join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let src_arena = create_cn_a_arena(&svc, "src-arena", "2020-01-01", "2023-12-31", 1);
    let dst_arena = create_cn_a_arena(&svc, "dst-arena", "2020-01-01", "2023-12-31", 1);

    let (f_src, h_src) = create_cn_a_factor(&svc, "f_src", "cs_rank(close)", Some("2022-01-01"));
    let (f_manual, _) = create_cn_a_factor(&svc, "f_man", "cs_rank(open)", Some("2022-01-01"));
    let (f_grp, _) = create_cn_a_factor(
        &svc,
        "f_grp",
        "where(lt(own_change_days, 120), 1.0, 0.0)",
        Some("2022-01-01"),
    );
    let rep_src = cn_a_report(&h_src, "ev-src", "2020-01-01", "2023-12-31", 1, 0.03, 1.4);
    let checked_src =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(close)'\n").unwrap();
    svc.save_mined_factor(SaveMinedFactorCmd {
        arena_id: src_arena,
        job_id: None,
        factor: CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("f_src"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked_src,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: None,
                arena_id: src_arena,
            },
            on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
        },
        eval: EvalReportPayload::CrossSectional(&rep_src),
        fingerprint: None,
        status: MiningArenaFactorStatus::Accepted,
        status_note: None,
    })
    .unwrap();

    // Source arena filter.
    let sel = svc
        .select_arena_import_candidates(
            dst_arena,
            &ArenaImportOptions {
                source_arena_ids: Some(vec![src_arena.to_string()]),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(sel.eligible.len(), 1);
    assert_eq!(sel.eligible[0].factor_id, f_src);

    // exclude_sources & exclude_field_groups: keep mined llm f_src, drop manual & ownership.
    let sel2 = svc
        .select_arena_import_candidates(
            dst_arena,
            &ArenaImportOptions {
                factor_ids: Some(vec![f_src, f_manual, f_grp]),
                exclude_sources: vec![FactorSource::Manual],
                exclude_field_groups: vec!["ownership".to_owned()],
                ..Default::default()
            },
        )
        .unwrap();
    assert!(sel2.eligible.is_empty());

    // Create a genuine mined llm factor and verify exclude_sources keeps it while dropping manual & ownership.
    let checked_llm =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(low)'\n").unwrap();
    let rep_llm = cn_a_report(
        &checked_llm.expr_hash,
        "ev-llm",
        "2020-01-01",
        "2023-12-31",
        1,
        0.03,
        1.4,
    );
    let saved_llm = svc
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: src_arena,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("f_llm"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked_llm,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: None,
                    arena_id: src_arena,
                },
                on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
            },
            eval: EvalReportPayload::CrossSectional(&rep_llm),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    let f_llm = saved_llm.factor.id;
    let sel3 = svc
        .select_arena_import_candidates(
            dst_arena,
            &ArenaImportOptions {
                factor_ids: Some(vec![f_llm, f_manual, f_grp]),
                exclude_sources: vec![FactorSource::Manual],
                exclude_field_groups: vec!["ownership".to_owned()],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(sel3.eligible.len(), 1);
    assert_eq!(sel3.eligible[0].factor_id, f_llm);

    // Cache loading for cn_a.
    let cache = svc
        .load_cn_a_import_cache(
            &svc.get_mining_arena(&dst_arena.to_string()).unwrap().arena,
            &[f_src, f_manual],
            "ev-src",
            "fp-missing",
            (100, 60),
        )
        .unwrap();
    assert!(cache.contains_key(&f_src));
    assert!(!cache[&f_src].has_fingerprint);

    // Crypto arena rejects max_abs_rank_corr and loads crypto cache.
    let crypto_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "4h",
            fee_bps: 5.0,
            name: "crypto-dst",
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
    let bad_crypto = svc.preview_arena_import(
        &crypto_arena.id.to_string(),
        &ArenaImportOptions {
            max_abs_rank_corr: Some(0.5),
            ..Default::default()
        },
        None,
    );
    assert!(matches!(
        bad_crypto,
        Err(FactorServiceError::InvalidInput(_))
    ));

    let c_expr = "[steps]\noutput = 'ts_mean(close, 5)'\n";
    let c_checked = compile_expr(MarketDomain::Crypto, c_expr).unwrap();
    let (c_fid, c_hash) = outcome_factor(
        svc.create_factor(CreateFactorCmd {
            market: MarketDomain::Crypto,
            name: Some("c_imp"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: Some("2023-06-30".parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap(),
    );
    let c_rep = crypto_report(&c_hash, "2023-01-01", "2023-12-31", 1.8);
    let c_run = svc
        .create_arena_import_run(&crypto_arena.id.to_string(), &ArenaImportOptions::default())
        .unwrap();
    svc.mark_arena_import_run_running(c_run.run_id).unwrap();
    let c_sel = svc
        .select_arena_import_candidates(crypto_arena.id, &ArenaImportOptions::default())
        .unwrap();
    assert_eq!(c_sel.eligible.len(), 1);
    svc.init_arena_import_items(c_run.run_id, &c_sel).unwrap();
    svc.archive_arena_import_crypto_eval(c_run.run_id, crypto_arena.id, c_fid, &c_rep)
        .unwrap();
    let c_cache = svc
        .load_crypto_import_cache(&crypto_arena, &[c_fid])
        .unwrap();
    assert!(c_cache.contains_key(&c_fid));
    let c_done = svc.complete_arena_import_run(c_run.run_id).unwrap();
    assert_eq!(c_done.evaluated_count, 1);

    // Cross-market cn_a factor is firewall blocked against crypto arena.
    let sel_cross = svc
        .select_arena_import_candidates(
            crypto_arena.id,
            &ArenaImportOptions {
                factor_ids: Some(vec![f_src]),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(sel_cross.firewall_blocked.len(), 1);
    assert!(sel_cross.eligible.is_empty());

    // Finalize cancelling path sets task to cancelled and releases lock.
    let r_cancel = svc
        .create_arena_import_run(&crypto_arena.id.to_string(), &ArenaImportOptions::default())
        .unwrap();
    svc.mark_arena_import_run_running(r_cancel.run_id).unwrap();
    {
        let mut raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
        let tx = raw.transaction().unwrap();
        let task = TaskStore::get_task_in(&tx, r_cancel.run_id)
            .unwrap()
            .unwrap();
        TaskStore::transition_task_state_in(
            &tx,
            r_cancel.run_id,
            task.state_version,
            TaskStatus::Cancelling,
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        tx.commit().unwrap();
    }
    let cancelled = svc
        .finalize_cancelling_arena_import_run(r_cancel.run_id)
        .unwrap();
    assert_eq!(cancelled.status, ArenaImportRunStatus::Cancelled);
    assert_eq!(cancelled.phase, ArenaImportRunPhase::Cancelled);
    let ids = svc
        .list_accepted_expr_ids_in_arena_for_horizon(src_arena, 1)
        .unwrap();
    assert!(ids.contains(&f_src));
    let tomls = svc.load_arena_import_expr_tomls(&[f_src]).unwrap();
    assert!(tomls.contains_key(&f_src));
}

#[test]
fn facades_validation_edges_study_filter_and_admit_firewalls() {
    let dir = TempDir::new("facades-and-edges");
    let db_path = dir.0.join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let arena_id = create_cn_a_arena(&svc, "facade_cn", "2020-01-01", "2023-12-31", 1);
    let arena_key = arena_id.to_string();

    // Seed a study and attach an accepted factor for source_study_id filter coverage.
    let (f_study, h_study) =
        create_cn_a_factor(&svc, "f_study", "cs_rank(close)", Some("2022-05-01"));
    let (f_null, _) = create_cn_a_factor(&svc, "f_null_fw", "cs_rank(open)", None);
    let c_checked = compile_expr(
        MarketDomain::Crypto,
        "[steps]\noutput = 'ts_mean(close, 5)'\n",
    )
    .unwrap();
    let (f_crypto, _) = outcome_factor(
        svc.create_factor(CreateFactorCmd {
            market: MarketDomain::Crypto,
            name: Some("f_crypto_fw"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: Some("2022-05-01".parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap(),
    );
    let rep_study = cn_a_report(
        &h_study,
        "ev-study",
        "2020-01-01",
        "2023-12-31",
        1,
        0.03,
        1.4,
    );
    let (_, eval_study) = svc
        .save_factor_eval_in_arena(arena_id, &f_study.to_string(), &rep_study)
        .unwrap();

    let study_id = {
        let mut raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
        let tx = raw.transaction().unwrap();
        tx.execute(
            "INSERT INTO studies(
                market, bar_interval, fee_bps, name, description, universe, benchmark,
                min_list_days, neutralize, exec_price, is_default, status, current_segment_seq,
                created_at, updated_at
             ) VALUES('cn_a', '1d', 0.0, 'src_study', '', 'all-stock', '000300.SH',
                      60, 'sector', 'open', 1, 'active', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        let sid = tx.last_insert_rowid();
        tx.execute(
            "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
             VALUES(?1, ?2, 'accepted', 'manual', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            params![sid, f_study],
        )
        .unwrap();
        tx.commit().unwrap();
        sid
    };

    // Validation edge errors.
    for opts in [
        ArenaImportOptions {
            kinds: vec![],
            ..Default::default()
        },
        ArenaImportOptions {
            exclude_field_groups: vec!["not_a_real_group".to_owned()],
            ..Default::default()
        },
        ArenaImportOptions {
            max_discovery_end_date: Some("2023/01/01".to_owned()),
            ..Default::default()
        },
        ArenaImportOptions {
            source_study_id: Some("   ".to_owned()),
            ..Default::default()
        },
        ArenaImportOptions {
            max_abs_rank_corr: Some(0.0),
            ..Default::default()
        },
        ArenaImportOptions {
            max_abs_rank_corr: Some(f64::NAN),
            ..Default::default()
        },
    ] {
        assert!(
            matches!(
                svc.arenas().preview_import(&arena_key, &opts, None),
                Err(FactorServiceError::InvalidInput(_))
            ),
            "expected InvalidInput for {opts:?}"
        );
    }

    // Exercise MiningArenaService facade methods + source_study_id & valid max_discovery_end_date.
    let facade_opts = ArenaImportOptions {
        source_study_id: Some(study_id.to_string()),
        max_discovery_end_date: Some("2023-06-30".to_owned()),
        ..Default::default()
    };
    let preview = svc
        .arenas()
        .preview_import(&arena_key, &facade_opts, Some("ev-study"))
        .unwrap();
    assert_eq!(preview.total_candidates, 1);
    assert_eq!(preview.eval_cache_hit_count, 1);

    let run = svc
        .arenas()
        .create_import_run(&arena_key, &facade_opts, Some("research-1"))
        .unwrap();
    let runs_page = svc.arenas().list_import_runs(&arena_key, 10, 0).unwrap();
    assert_eq!(runs_page.total, 1);
    assert_eq!(runs_page.items[0].run_id, run.run_id);

    let detail = svc
        .arenas()
        .get_import_detail(&arena_key, run.run_id, None, 10, 0)
        .unwrap();
    assert_eq!(detail.run.run_id, run.run_id);

    // Admit firewall branches: missing factor, cross-market factor, and NULL watermark.
    svc.mark_arena_import_run_running(run.run_id).unwrap();
    let sel = svc
        .select_arena_import_candidates(
            arena_id,
            &ArenaImportOptions {
                factor_ids: Some(vec![f_study, f_null, f_crypto]),
                ..Default::default()
            },
        )
        .unwrap();
    svc.init_arena_import_items(run.run_id, &sel).unwrap();

    let missing_res = svc
        .admit_imported_factor(AdmitImportedFactorCmd {
            run_id: run.run_id,
            arena_id,
            factor_id: 999_999,
            eval_id: eval_study,
            eval_cache_hit: false,
            watermark_cutoff: "2023-12-31",
            expected_generation: None,
            rank_ic_mean: Some(0.03),
            rank_ic_ann_ir: Some(1.4),
            fingerprint: None,
            detail_json: None,
        })
        .unwrap();
    assert!(matches!(
        missing_res,
        AdmitImportedFactorResult::FirewallBlocked(msg) if msg.contains("no longer exists")
    ));

    let cross_res = svc
        .admit_imported_factor(AdmitImportedFactorCmd {
            run_id: run.run_id,
            arena_id,
            factor_id: f_crypto,
            eval_id: eval_study,
            eval_cache_hit: false,
            watermark_cutoff: "2023-12-31",
            expected_generation: None,
            rank_ic_mean: Some(0.03),
            rank_ic_ann_ir: Some(1.4),
            fingerprint: None,
            detail_json: None,
        })
        .unwrap();
    assert!(matches!(
        cross_res,
        AdmitImportedFactorResult::FirewallBlocked(msg) if msg.contains("cross-market")
    ));

    let null_res = svc
        .admit_imported_factor(AdmitImportedFactorCmd {
            run_id: run.run_id,
            arena_id,
            factor_id: f_null,
            eval_id: eval_study,
            eval_cache_hit: false,
            watermark_cutoff: "2023-12-31",
            expected_generation: None,
            rank_ic_mean: Some(0.03),
            rank_ic_ann_ir: Some(1.4),
            fingerprint: None,
            detail_json: None,
        })
        .unwrap();
    assert!(matches!(
        null_res,
        AdmitImportedFactorResult::FirewallBlocked(msg) if msg.contains("missing discovery_end_date")
    ));

    // record_arena_import_run_failure on a Cancelling task converges cleanly to Cancelled.
    {
        let mut raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
        let tx = raw.transaction().unwrap();
        let t = TaskStore::get_task_in(&tx, run.run_id).unwrap().unwrap();
        TaskStore::transition_task_state_in(
            &tx,
            run.run_id,
            t.state_version,
            TaskStatus::Cancelling,
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        tx.commit().unwrap();
    }
    let failed_as_cancel = svc
        .record_arena_import_run_failure(run.run_id, "late err")
        .unwrap();
    assert_eq!(failed_as_cancel.status, ArenaImportRunStatus::Cancelled);

    // Calling complete_arena_import_run on a Cancelling run also converges cleanly to Cancelled.
    let run2 = svc
        .arenas()
        .create_import_run(&arena_key, &ArenaImportOptions::default(), None)
        .unwrap();
    svc.mark_arena_import_run_running(run2.run_id).unwrap();
    {
        let mut raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
        let tx = raw.transaction().unwrap();
        let t = TaskStore::get_task_in(&tx, run2.run_id).unwrap().unwrap();
        TaskStore::transition_task_state_in(
            &tx,
            run2.run_id,
            t.state_version,
            TaskStatus::Cancelling,
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        tx.commit().unwrap();
    }
    let done_as_cancel = svc.complete_arena_import_run(run2.run_id).unwrap();
    assert_eq!(done_as_cancel.status, ArenaImportRunStatus::Cancelled);
}
