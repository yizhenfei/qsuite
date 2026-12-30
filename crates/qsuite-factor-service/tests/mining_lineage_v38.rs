use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    ArenaRejectReason, ArenaRejectionOrigin, ArenaRejectionQuery, CURRENT_DB_VERSION,
    CreateFactorCmd, CreateGruFactorInput, CreateMiningArenaInput, CreateStudyInput,
    DuplicatePolicy, EvalReportPayload, FactorCreateOrigin, FactorDefinition, FactorService,
    FactorServiceError, FactorSource, FactorStatus, HoldoutCombinePolicy, LineageVisibility,
    ListFactorsQuery, ListMiningArenaFactorsQuery, MinedFactorSource, MiningArenaFactorStatus,
    PhaseKind, SaveArenaRejectionCmd, SaveMinedFactorCmd, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics,
};
use rusqlite::{Connection, params};
use std::{collections::BTreeMap, path::PathBuf};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "qsuite-lineage-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make_report(expr_hash: &str) -> FactorEvalReport {
    let d1: TradeDate = "2020-01-02".parse().unwrap();
    let d2: TradeDate = "2024-12-31".parse().unwrap();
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
            margin_bps: Some(15.0),
        },
        constraints: ConstraintStats::default(),
        quantiles: None,
        research: None,
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

#[test]
fn upgrade_v37_to_v38_backfills_llm_gp_gru_factors_and_llm_rejections() {
    let dir = TempDir::new("v37-upgrade");
    let db_path = dir.path().join("v37_upgrade.db");

    // Open at v37 (before mining_lineage_attribution v38).
    let _svc_v37 = FactorService::open_at_version(&db_path, 37).unwrap();
    drop(_svc_v37);

    // Seed pre-v38 tables including sibling jobs/mining_round_metrics tables so v38 backfill runs.
    {
        let conn = Connection::open(&db_path).unwrap();
        let stamp = "2026-01-01T00:00:00Z";
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS jobs (
                 task_id INTEGER PRIMARY KEY,
                 current_run_id INTEGER
             );
             CREATE TABLE IF NOT EXISTS mining_round_metrics (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 job_id INTEGER NOT NULL,
                 run_id INTEGER NOT NULL
             );
             INSERT INTO schema_migrations(namespace, version, name, checksum_sha256, applied_at)
             VALUES('jobs', 16, 'test_converged', '0', '2026-01-01T00:00:00Z');",
        )
        .unwrap();

        conn.execute(
            "INSERT INTO mining_arenas(
                id, market, bar_interval, fee_bps, name, description, universe, benchmark,
                min_list_days, neutralize, exec_price, start_date, end_date, status,
                created_at, updated_at
             ) VALUES(1, 'cn_a', '1d', 0.0, 'a1', '', 'all-stock', '000300.SH',
                60, 'industry', 'open', '2020-01-02', '2024-12-31', 'active', ?1, ?1)",
            params![stamp],
        )
        .unwrap();

        // Seed tasks + GP run (#201), GRU run (#301), LLM runs (run 11 -> job 101 via round_metrics;
        // run 12 -> job 102 via jobs.current_run_id; run 13 -> orphan with no job mapping).
        for (tid, kind) in [
            (101i64, "mining"),
            (102, "mining"),
            (201, "gp_mining"),
            (301, "gru_mining"),
        ] {
            conn.execute(
                "INSERT INTO tasks(task_id, kind, title, status, priority, state_version, enqueued_at, created_at, updated_at)
                 VALUES(?1, ?2, 't', 'completed', 0, 1, ?3, ?3, ?3)",
                params![tid, kind, stamp],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO gp_mining_runs(task_id, mining_arena_id, config_hash, config_json, seed_mode, rng_seed, generations_total, population_size, created_at, updated_at)
             VALUES(201, 1, 'h', '{}', 'random', 42, 1, 10, ?1, ?1)",
            params![stamp],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO gru_mining_runs(task_id, mining_arena_id, config_hash, config_toml, trials_total)
             VALUES(301, 1, 'h', '', 1)",
            [],
        )
        .unwrap();
        for run_id in [11i64, 12, 13] {
            conn.execute(
                "INSERT INTO mining_runs(id, mining_arena_id, model, endpoint, config_hash, config_toml, status, started_at, updated_at)
                 VALUES(?1, 1, 'm', 'e', 'h', '', 'completed', ?2, ?2)",
                params![run_id, stamp],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO jobs(task_id, current_run_id) VALUES(101, NULL), (102, 12)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mining_round_metrics(job_id, run_id) VALUES(101, 11)",
            [],
        )
        .unwrap();

        // Insert 5 factors + evals + mining_arena_factors (without job_id, since we're on v37):
        // 1: llm via round_metrics (job 101)
        // 2: llm via jobs.current_run_id (job 102)
        // 3: llm orphan (stays NULL)
        // 4: gp via gp_mining_elites (job 201)
        // 5: gru via gru_mining_attempts (job 301)
        let rows = [
            (1i64, "expr", "llm", "expr = \"rank(close)\"", "eh1"),
            (2, "expr", "llm", "expr = \"rank(open)\"", "eh2"),
            (3, "expr", "llm", "expr = \"rank(high)\"", "eh3"),
            (4, "expr", "gp", "expr = \"rank(low)\"", "eh4"),
            (5, "gru", "gru", "", "eh5"),
        ];
        for (fid, kind, src, expr_toml, eh) in rows {
            if kind == "expr" {
                conn.execute(
                    "INSERT INTO factors(id, market, kind, source, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'expr', ?2, ?3, ?4, ?4, ?4, ?5, ?5)",
                    params![fid, src, expr_toml, eh, stamp],
                )
                .unwrap();
            } else {
                conn.execute(
                    "INSERT INTO factors(id, market, kind, source, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'gru', 'gru', NULL, ?2, NULL, NULL, ?3, ?3)",
                    params![fid, eh, stamp],
                )
                .unwrap();
            }
            conn.execute(
                "INSERT INTO factor_evals(
                    id, factor_id, eval_config_hash, market, bar_interval, fee_bps,
                    data_latest_date, start_date, end_date, trading_days, universe, benchmark,
                    min_list_days, neutralize, exec_price, truncation, decay, booksize, ic_horizon,
                    param_overrides_json, ic_periods, excess_pnl, total_excess_return, ann_excess_return,
                    ann_raw_return, ir, max_drawdown, max_dd_days, calmar, win_days_ratio,
                    avg_long_count, avg_pool_count, limit_up_blocked_count, limit_up_blocked_ratio,
                    limit_down_blocked_count, suspended_blocked_count, detail_json, evaluated_at
                 ) VALUES(?1, ?1, ?2, 'cn_a', '1d', 0.0, '2024-12-31', '2020-01-02', '2024-12-31',
                    240, 'all-stock', '000300.SH', 60, 'industry', 'open', 0.08, 0, 1.0, 1, '{}',
                    200, 1.0, 0.1, 0.1, 0.1, 1.0, -0.05, 10, 2.0, 0.5, 50.0, 100.0, 0, 0.0, 0, 0, '{}', ?3)",
                params![fid, format!("cfg_{fid}"), stamp],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO mining_arena_factors(arena_id, factor_id, eval_id, status, origin, added_at, updated_at)
                 VALUES(1, ?1, ?1, 'accepted', ?2, ?3, ?3)",
                params![fid, src, stamp],
            )
            .unwrap();
        }

        // Seed provenance source rows for backfill:
        // - Factor 1: Job 101 (run 11) accepted, THEN Job 102 (run 12) hit hash_dup -> must attribute to 101!
        // - Factor 6: BOTH Job 101 and Job 102 recorded accepted (ambiguous) -> must stay NULL!
        // - Rej 1 (rej_llm_h): Job 101 quality_failed, THEN Job 102 hash_dup -> must attribute to 101!
        // - Rej 4 (rej_ambig_h): BOTH Job 101 and Job 102 quality_failed (ambiguous) -> must stay NULL!
        conn.execute(
            "INSERT INTO factors(id, market, kind, source, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, created_at, updated_at)
             VALUES(6, 'cn_a', 'expr', 'llm', 'expr = \"cs_rank(vwap)\"', 'eh6', 'eh6', 'eh6', ?1, ?1)",
            params![stamp],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO factor_evals(
                id, factor_id, eval_config_hash, market, bar_interval, fee_bps,
                data_latest_date, start_date, end_date, trading_days, universe, benchmark,
                min_list_days, neutralize, exec_price, truncation, decay, booksize, ic_horizon,
                param_overrides_json, ic_periods, excess_pnl, total_excess_return, ann_excess_return,
                ann_raw_return, ir, max_drawdown, max_dd_days, calmar, win_days_ratio,
                avg_long_count, avg_pool_count, limit_up_blocked_count, limit_up_blocked_ratio,
                limit_down_blocked_count, suspended_blocked_count, detail_json, evaluated_at
             ) VALUES(6, 6, 'cfg_6', 'cn_a', '1d', 0.0, '2024-12-31', '2020-01-02', '2024-12-31',
                240, 'all-stock', '000300.SH', 60, 'industry', 'open', 0.08, 0, 1.0, 1, '{}',
                200, 1.0, 0.1, 0.1, 0.1, 1.0, -0.05, 10, 2.0, 0.5, 50.0, 100.0, 0, 0.0, 0, 0, '{}', ?1)",
            params![stamp],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mining_arena_factors(arena_id, factor_id, eval_id, status, origin, added_at, updated_at)
             VALUES(1, 6, 6, 'accepted', 'llm', ?1, ?1)",
            params![stamp],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mining_attempts(run_id, round_no, candidate_index, factor_id, expr_hash, raw_expr_toml, outcome, diagnostic_json, created_at)
             VALUES
               (11, 1, 0, 1, 'eh1', 'expr = \"rank(close)\"', 'accepted', '{}', ?1),
               (12, 1, 9, 1, 'eh1', 'expr = \"rank(close)\"', 'hash_dup', '{}', ?1),
               (12, 1, 0, 2, 'eh2', 'expr = \"rank(open)\"', 'accepted', '{}', ?1),
               (13, 1, 0, 3, 'eh3', 'expr = \"rank(high)\"', 'accepted', '{}', ?1),
               (11, 2, 0, 6, 'eh6', 'expr = \"cs_rank(vwap)\"', 'accepted', '{}', ?1),
               (12, 2, 0, 6, 'eh6', 'expr = \"cs_rank(vwap)\"', 'accepted', '{}', ?1),
               (11, 1, 1, NULL, 'rej_llm_h', 'expr = \"rank(volume)\"', 'quality_failed', '{}', ?1),
               (12, 1, 2, NULL, 'rej_llm_h', 'expr = \"rank(volume)\"', 'hash_dup', '{}', ?1),
               (11, 2, 1, NULL, 'rej_ambig_h', 'expr = \"rank(turnover)\"', 'quality_failed', '{}', ?1),
               (12, 2, 1, NULL, 'rej_ambig_h', 'expr = \"rank(turnover)\"', 'quality_failed', '{}', ?1)",
            params![stamp],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO gp_mining_elites(run_id, elite_index, generation_found, factor_id, expr_hash, expr_toml, parent_factor_ids_json, ast_nodes, ast_depth, outcome, diagnostic_json, created_at)
             VALUES
               (201, 0, 1, 4, 'eh4', 'expr = \"rank(low)\"', '[]', 2, 2, 'accepted', '{}', ?1),
               (201, 1, 1, NULL, 'rej_gp_h', 'expr = \"rank(amount)\"', '[]', 2, 2, 'gate1_failed', '{}', ?1)",
            params![stamp],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO gru_mining_attempts(run_id, trial_index, factor_id, spec_hash, candidate_json, outcome, diagnostic_json, elapsed_ms, created_at)
             VALUES(301, 0, 5, 'eh5', '{}', 'accepted', '{}', 100, ?1)",
            params![stamp],
        )
        .unwrap();

        // Seed 4 arena rejections:
        // 1: LLM matchable to job 101 (despite later job 102 hash_dup)
        // 2: GP matchable to job 201 via gp_mining_elites(gate1_failed)
        // 3: GP with no matching elite -> stays NULL
        // 4: LLM with two distinct quality_failed jobs (ambiguous) -> stays NULL
        conn.execute(
            "INSERT INTO expr_candidates(id, market, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at)
             VALUES
               (1, 'cn_a', 'expr = \"rank(volume)\"', 'rej_llm_h', 'rej_llm_h', 'rej_llm_h', 'llm', ?1),
               (2, 'cn_a', 'expr = \"rank(amount)\"', 'rej_gp_h', 'rej_gp_h', 'rej_gp_h', 'gp', ?1),
               (3, 'cn_a', 'expr = \"rank(open)\"', 'rej_gp_orphan_h', 'rej_gp_orphan_h', 'rej_gp_orphan_h', 'gp', ?1),
               (4, 'cn_a', 'expr = \"rank(turnover)\"', 'rej_ambig_h', 'rej_ambig_h', 'rej_ambig_h', 'llm', ?1)",
            params![stamp],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mining_arena_rejections(arena_id, candidate_id, origin, reason, summary_json, created_at)
             VALUES
               (1, 1, 'llm', 'quality_failed', '{}', ?1),
               (1, 2, 'gp', 'quality_failed', '{}', ?1),
               (1, 3, 'gp', 'quality_failed', '{}', ?1),
               (1, 4, 'llm', 'quality_failed', '{}', ?1)",
            params![stamp],
        )
        .unwrap();
    }

    // Upgrade to latest (v38) and verify backfilled job_ids + indexes.
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let conn = Connection::open(&db_path).unwrap();
    let ver: i32 = conn
        .query_row(
            "SELECT MAX(version) FROM schema_migrations WHERE namespace = 'factor'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ver, CURRENT_DB_VERSION);

    for idx_name in [
        "idx_mining_arena_factors_arena_job",
        "idx_mining_arena_rejections_arena_job",
    ] {
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?1)",
                [idx_name],
                |r| r.get(0),
            )
            .unwrap();
        assert!(exists, "missing index {idx_name}");
    }

    let af = svc
        .list_mining_arena_factors("1", &ListMiningArenaFactorsQuery::default())
        .unwrap();
    let by_fid: BTreeMap<i64, Option<i64>> = af
        .items
        .into_iter()
        .map(|it| (it.factor_id, it.job_id))
        .collect();
    assert_eq!(
        by_fid[&1],
        Some(101),
        "LLM factor must stay on job 101 despite later job 102 hash_dup"
    );
    assert_eq!(by_fid[&2], Some(102), "LLM factor via jobs.current_run_id");
    assert_eq!(by_fid[&3], None, "unmatched orphan LLM factor stays NULL");
    assert_eq!(by_fid[&4], Some(201), "GP factor via gp_mining_elites");
    assert_eq!(by_fid[&5], Some(301), "GRU factor via gru_mining_attempts");
    assert_eq!(
        by_fid[&6], None,
        "ambiguous multi-job accepted factor must stay NULL"
    );

    let rejs = svc
        .list_arena_rejections(
            "1",
            &ArenaRejectionQuery {
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    let by_cid: BTreeMap<i64, Option<i64>> = rejs
        .items
        .into_iter()
        .map(|it| (it.candidate_id, it.job_id))
        .collect();
    assert_eq!(
        by_cid[&1],
        Some(101),
        "LLM rejection backfilled to job 101 despite later hash_dup"
    );
    assert_eq!(
        by_cid[&2],
        Some(201),
        "GP rejection backfilled via gp_mining_elites(gate1_failed)"
    );
    assert_eq!(by_cid[&3], None, "unmatched GP rejection stays NULL");
    assert_eq!(
        by_cid[&4], None,
        "ambiguous multi-job LLM rejection must stay NULL"
    );
}

#[test]
fn save_preserves_job_id_on_conflict_and_standalone_db_visibility_works() {
    let dir = TempDir::new("standalone");
    let svc = FactorService::open_pool_default(dir.path().join("standalone.db")).unwrap();

    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "standalone_arena",
            description: "arena",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let study = svc
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "s1",
            description: "lineage study",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2020-01-02".into(),
                end_date: Some("2024-12-31".into()),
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

    // 1. Save LLM factor with job_id=101, then re-save same factor in same arena with job_id=None:
    // COALESCE must preserve original job_id=101.
    let c_llm = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(close)'").unwrap();
    let r_llm = make_report(&c_llm.expr_hash);
    let saved_llm = svc
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: Some(101),
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &c_llm,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m"),
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&r_llm),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    svc.save_mined_factor(SaveMinedFactorCmd {
        arena_id: arena.id,
        job_id: None,
        factor: CreateFactorCmd {
            market: MarketDomain::CnA,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_llm,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: Some("m"),
                arena_id: arena.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        },
        eval: EvalReportPayload::CrossSectional(&r_llm),
        fingerprint: None,
        status: MiningArenaFactorStatus::Accepted,
        status_note: Some("re-evaluated"),
    })
    .unwrap();

    // 2. Save GP factor with job_id=202 and GRU factor with job_id=303.
    let c_gp = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(open)'").unwrap();
    let r_gp = make_report(&c_gp.expr_hash);
    let saved_gp = svc
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: Some(202),
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &c_gp,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Gp,
                    source_model: Some("stgp"),
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&r_gp),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();

    let gru_report = make_report("gru_spec_hash_303");
    let (saved_gru, _) = svc
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_lineage_f"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena.id),
            job_id: Some(303),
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

    // 3. Save LLM & GP rejections with job_ids, plus verify NULL->Some backfill and non-NULL preservation on conflict.
    let c_rej_llm = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(volume)'").unwrap();
    // First insert with job_id: None, then conflict-backfill to Some(101), then attempt overwrite with Some(999) & None.
    let cid_llm = svc
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: arena.id,
            job_id: None,
            checked: &c_rej_llm,
            origin: ArenaRejectionOrigin::Llm,
            source_model: Some("m"),
            hypothesis: None,
            reason: ArenaRejectReason::QualityFailed,
            summary_json: "{}",
        })
        .unwrap();
    let cid_llm_filled = svc
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: arena.id,
            job_id: Some(101),
            checked: &c_rej_llm,
            origin: ArenaRejectionOrigin::Llm,
            source_model: Some("m"),
            hypothesis: None,
            reason: ArenaRejectReason::QualityFailed,
            summary_json: "{}",
        })
        .unwrap();
    assert_eq!(cid_llm, cid_llm_filled);
    svc.save_rejected_candidate(SaveArenaRejectionCmd {
        arena_id: arena.id,
        job_id: Some(999),
        checked: &c_rej_llm,
        origin: ArenaRejectionOrigin::Llm,
        source_model: Some("m"),
        hypothesis: None,
        reason: ArenaRejectReason::QualityFailed,
        summary_json: "{}",
    })
    .unwrap();
    svc.save_rejected_candidate(SaveArenaRejectionCmd {
        arena_id: arena.id,
        job_id: None,
        checked: &c_rej_llm,
        origin: ArenaRejectionOrigin::Llm,
        source_model: Some("m"),
        hypothesis: None,
        reason: ArenaRejectReason::QualityFailed,
        summary_json: "{}",
    })
    .unwrap();
    let c_rej_gp = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(amount)'").unwrap();
    let cid_gp = svc
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: arena.id,
            job_id: Some(202),
            checked: &c_rej_gp,
            origin: ArenaRejectionOrigin::Gp,
            source_model: Some("stgp"),
            hypothesis: None,
            reason: ArenaRejectReason::TooCorrelated,
            summary_json: "{}",
        })
        .unwrap();

    // Admin/All visibility on standalone DB (no llm_mining_proposals table):
    let all_af = svc
        .list_mining_arena_factors(
            &arena.id.to_string(),
            &ListMiningArenaFactorsQuery::default(),
        )
        .unwrap();
    let by_fid: BTreeMap<i64, (Option<i64>, Option<i64>)> = all_af
        .items
        .iter()
        .map(|it| (it.factor_id, (it.job_id, it.proposal_id)))
        .collect();
    assert_eq!(by_fid[&saved_llm.factor.id], (Some(101), None));
    assert_eq!(by_fid[&saved_gp.factor.id], (Some(202), None));
    assert_eq!(by_fid[&saved_gru.id], (Some(303), None));

    // Research visibility on standalone DB: GP/GRU job_id visible, LLM job_id redacted to None.
    let res_af = svc
        .list_mining_arena_factors(
            &arena.id.to_string(),
            &ListMiningArenaFactorsQuery {
                lineage_visibility: LineageVisibility::Research {
                    principal_id: "alice".into(),
                },
                ..Default::default()
            },
        )
        .unwrap();
    let res_by_fid: BTreeMap<i64, Option<i64>> = res_af
        .items
        .iter()
        .map(|it| (it.factor_id, it.job_id))
        .collect();
    assert_eq!(res_by_fid[&saved_llm.factor.id], None);
    assert_eq!(res_by_fid[&saved_gp.factor.id], Some(202));
    assert_eq!(res_by_fid[&saved_gru.id], Some(303));

    // Rejections filter by job_id (GP visible to Research, LLM hidden).
    let res_rejs_gp = svc
        .list_arena_rejections(
            &arena.id.to_string(),
            &ArenaRejectionQuery {
                job_id: Some(202),
                lineage_visibility: LineageVisibility::Research {
                    principal_id: "alice".into(),
                },
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(res_rejs_gp.total, 1);
    assert_eq!(res_rejs_gp.items[0].candidate_id, cid_gp);
    assert_eq!(res_rejs_gp.items[0].job_id, Some(202));

    let res_rejs_llm = svc
        .list_arena_rejections(
            &arena.id.to_string(),
            &ArenaRejectionQuery {
                job_id: Some(101),
                lineage_visibility: LineageVisibility::Research {
                    principal_id: "alice".into(),
                },
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(res_rejs_llm.total, 0);
    let admin_rejs_llm = svc
        .list_arena_rejections(
            &arena.id.to_string(),
            &ArenaRejectionQuery {
                job_id: Some(101),
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(admin_rejs_llm.total, 1);
    assert_eq!(admin_rejs_llm.items[0].candidate_id, cid_llm);
    assert_eq!(admin_rejs_llm.items[0].job_id, Some(101));

    // Global unfiltered factor list populates earliest visible job_id for each mined factor.
    let global_all = svc
        .list_global_factors_page(&ListFactorsQuery::default())
        .unwrap();
    let global_by_fid: BTreeMap<i64, Option<i64>> = global_all
        .items
        .iter()
        .map(|it| (it.factor.id, it.job_id))
        .collect();
    assert_eq!(global_by_fid[&saved_llm.factor.id], Some(101));
    assert_eq!(global_by_fid[&saved_gp.factor.id], Some(202));
    assert_eq!(global_by_fid[&saved_gru.id], Some(303));

    // Cross-arena global factor query by job_id without arena_id:
    let by_job = svc
        .list_global_factors_page(&ListFactorsQuery {
            job_id: Some(303),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(by_job.total, 1);
    assert_eq!(by_job.items[0].factor.id, saved_gru.id);
    assert_eq!(by_job.items[0].job_id, Some(303));
    assert_eq!(by_job.items[0].proposal_id, None);

    // Study-scoped query rejects job_id / proposal_id.
    let err = svc
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            job_id: Some(101),
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(err, FactorServiceError::InvalidInput(_)));
}

#[test]
fn upgrade_v37_to_v38_same_run_multi_job_ambiguity_is_order_independent() {
    let run_case = |tag: &str,
                    reverse_metrics: bool|
     -> (BTreeMap<i64, Option<i64>>, BTreeMap<i64, Option<i64>>) {
        let dir = TempDir::new(tag);
        let db_path = dir.path().join("order_test.db");
        let _v37 = FactorService::open_at_version(&db_path, 37).unwrap();
        drop(_v37);
        {
            let conn = Connection::open(&db_path).unwrap();
            let stamp = "2026-01-01T00:00:00Z";
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS jobs (
                     task_id INTEGER PRIMARY KEY,
                     current_run_id INTEGER
                 );
                 CREATE TABLE IF NOT EXISTS mining_round_metrics (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     job_id INTEGER NOT NULL,
                     run_id INTEGER NOT NULL
                 );
                 INSERT INTO schema_migrations(namespace, version, name, checksum_sha256, applied_at)
                 VALUES('jobs', 16, 'test_converged', '0', '2026-01-01T00:00:00Z');",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO mining_arenas(
                    id, market, bar_interval, fee_bps, name, description, universe, benchmark,
                    min_list_days, neutralize, exec_price, start_date, end_date, status,
                    created_at, updated_at
                 ) VALUES(1, 'cn_a', '1d', 0.0, 'a1', '', 'all-stock', '000300.SH',
                    60, 'industry', 'open', '2020-01-02', '2024-12-31', 'active', ?1, ?1)",
                params![stamp],
            )
            .unwrap();
            for run_id in [11i64, 12, 13, 14] {
                conn.execute(
                    "INSERT INTO mining_runs(id, mining_arena_id, model, endpoint, config_hash, config_toml, status, started_at, updated_at)
                     VALUES(?1, 1, 'm', 'e', 'h', '', 'completed', ?2, ?2)",
                    params![run_id, stamp],
                )
                .unwrap();
            }
            // Jobs:
            // - run 11: unambiguous single job 101 (two metrics rows both pointing to 101)
            // - run 12: AMBIGUOUS same-run multi-job (metrics rows for BOTH job 101 and job 103)
            // - run 13: AMBIGUOUS cross-table same-run (metrics row for job 101 + jobs.current_run_id for job 104)
            // - run 14: unambiguous same job 105 in BOTH metrics and jobs.current_run_id
            conn.execute(
                "INSERT INTO jobs(task_id, current_run_id) VALUES(101, NULL), (103, NULL), (104, 13), (105, 14)",
                [],
            )
            .unwrap();
            let metrics_rows: Vec<(i64, i64)> = if reverse_metrics {
                vec![
                    (101, 11),
                    (101, 11),
                    (103, 12),
                    (101, 12),
                    (101, 13),
                    (105, 14),
                ]
            } else {
                vec![
                    (101, 11),
                    (101, 11),
                    (101, 12),
                    (103, 12),
                    (101, 13),
                    (105, 14),
                ]
            };
            for (job_id, run_id) in metrics_rows {
                conn.execute(
                    "INSERT INTO mining_round_metrics(job_id, run_id) VALUES(?1, ?2)",
                    params![job_id, run_id],
                )
                .unwrap();
            }

            for (idx, run_id) in [(1i64, 11i64), (2, 12), (3, 13), (4, 14)] {
                let eh = format!("eh_{idx}");
                let rej_h = format!("rej_{idx}");
                conn.execute(
                    "INSERT INTO factors(id, market, kind, source, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'expr', 'llm', '[steps]\noutput = ''cs_rank(close)''', ?2, ?2, ?2, ?3, ?3)",
                    params![idx, eh, stamp],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO factor_evals(
                        id, factor_id, eval_config_hash, market, bar_interval, fee_bps,
                        data_latest_date, start_date, end_date, trading_days, universe, benchmark,
                        min_list_days, neutralize, exec_price, truncation, decay, booksize, ic_horizon,
                        param_overrides_json, ic_periods, excess_pnl, total_excess_return, ann_excess_return,
                        ann_raw_return, ir, max_drawdown, max_dd_days, calmar, win_days_ratio,
                        avg_long_count, avg_pool_count, limit_up_blocked_count, limit_up_blocked_ratio,
                        limit_down_blocked_count, suspended_blocked_count, detail_json, evaluated_at
                     ) VALUES(?1, ?1, ?2, 'cn_a', '1d', 0.0, '2024-12-31', '2020-01-02', '2024-12-31',
                        240, 'all-stock', '000300.SH', 60, 'industry', 'open', 0.08, 0, 1.0, 1, '{}',
                        200, 1.0, 0.1, 0.1, 0.1, 1.0, -0.05, 10, 2.0, 0.5, 50.0, 100.0, 0, 0.0, 0, 0, '{}', ?3)",
                    params![idx, format!("cfg_{idx}"), stamp],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO mining_arena_factors(arena_id, factor_id, eval_id, status, origin, added_at, updated_at)
                     VALUES(1, ?1, ?1, 'accepted', 'llm', ?2, ?2)",
                    params![idx, stamp],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO expr_candidates(id, market, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at)
                     VALUES(?1, 'cn_a', '[steps]\noutput = ''cs_rank(volume)''', ?2, ?2, ?2, 'llm', ?3)",
                    params![idx, rej_h, stamp],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO mining_arena_rejections(arena_id, candidate_id, origin, reason, summary_json, created_at)
                     VALUES(1, ?1, 'llm', 'quality_failed', '{}', ?2)",
                    params![idx, stamp],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO mining_attempts(run_id, round_no, candidate_index, factor_id, expr_hash, raw_expr_toml, outcome, diagnostic_json, created_at)
                     VALUES
                       (?1, 1, 0, ?2, ?3, '[steps]\noutput = ''cs_rank(close)''', 'accepted', '{}', ?5),
                       (?1, 1, 1, NULL, ?4, '[steps]\noutput = ''cs_rank(volume)''', 'quality_failed', '{}', ?5)",
                    params![run_id, idx, eh, rej_h, stamp],
                )
                .unwrap();
            }
        }

        // Upgrade to v38, close, then reopen to verify persistence & idempotence.
        let svc1 = FactorService::open_pool_default(&db_path).unwrap();
        drop(svc1);
        let svc = FactorService::open_pool_default(&db_path).unwrap();
        let factors: BTreeMap<i64, Option<i64>> = svc
            .list_mining_arena_factors("1", &ListMiningArenaFactorsQuery::default())
            .unwrap()
            .items
            .into_iter()
            .map(|it| (it.factor_id, it.job_id))
            .collect();
        let rejs: BTreeMap<i64, Option<i64>> = svc
            .list_arena_rejections(
                "1",
                &ArenaRejectionQuery {
                    limit: 50,
                    ..Default::default()
                },
            )
            .unwrap()
            .items
            .into_iter()
            .map(|it| (it.candidate_id, it.job_id))
            .collect();
        (factors, rejs)
    };

    let (fwd_f, fwd_r) = run_case("order-fwd", false);
    let (rev_f, rev_r) = run_case("order-rev", true);

    assert_eq!(
        fwd_f, rev_f,
        "factor backfill must be insertion-order invariant"
    );
    assert_eq!(
        fwd_r, rev_r,
        "rejection backfill must be insertion-order invariant"
    );
    for map in [&fwd_f, &fwd_r, &rev_f, &rev_r] {
        assert_eq!(
            map[&1],
            Some(101),
            "single job across 2 metrics rows -> 101"
        );
        assert_eq!(map[&2], None, "same-run multi-job in metrics -> NULL");
        assert_eq!(
            map[&3], None,
            "same-run cross-table metrics vs current_run_id -> NULL"
        );
        assert_eq!(
            map[&4],
            Some(105),
            "same job in metrics and current_run_id -> 105"
        );
    }
}
