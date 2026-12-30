use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateMiningArenaInput, CreateStudyFactorSetInput,
    CreateStudyInput, DuplicatePolicy, EvalReportPayload, FactorCreateOrigin, FactorDefinition,
    FactorService, FactorSetFilterSpec, FactorSetRollingSpec, FactorSetSourceKind, FactorSource,
    HoldoutCombinePolicy, MinedFactorSource, MiningArenaFactorStatus, MiningArenaStatus, PhaseKind,
    RollingSliceScope, RollingWatermarkMode, SaveMinedFactorCmd, StudyPhaseBinding,
    StudySegmentInput, UpdateMiningArenaInput,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, ResearchMetrics,
};
use rusqlite::{Connection, params};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture {
    dir: PathBuf,
    store: FactorService,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(1);
        let seq = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-rolling-accepted-only-{tag}-{}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
        Self { dir, store }
    }

    fn conn(&self) -> Connection {
        Connection::open(self.store.path()).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn eval_report(expr_hash: &str, start: &str, end: &str) -> FactorEvalReport {
    let start_d: TradeDate = start.parse().unwrap();
    let end_d: TradeDate = end.parse().unwrap();
    let ic = IcSummary {
        periods: 100,
        mean: Some(0.05),
        std: Some(0.1),
        ir: Some(0.5),
        annualized_ir: Some(2.0),
        t_stat: Some(3.0),
        win_rate: Some(0.6),
    };
    FactorEvalReport {
        scope_coverage: None,
        expr_hash: expr_hash.into(),
        eval_config_hash: format!("arena-eval-{start}-{end}"),
        param_overrides_json: "{}".into(),
        config: EvalSummaryConfig {
            start_date: start_d,
            end_date: end_d,
            data_latest_date: end_d,
            trading_days: 100,
            warmup_days: 0,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Sector,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: false,
        },
        ic: ic.clone(),
        rank_ic: ic,
        portfolio: PortfolioMetrics {
            excess_pnl: 1.0,
            total_excess_return: 0.2,
            ann_excess_return: 0.2,
            ann_raw_return: 0.25,
            ann_excess_vol: Some(0.1),
            ir: Some(2.0),
            max_drawdown: 0.05,
            max_dd_days: 5,
            calmar: Some(4.0),
            win_days_ratio: 0.6,
            fitness: Some(2.5),
            avg_long_count: 50.0,
            avg_pool_count: 300.0,
            one_sided_turnover: Some(0.1),
            two_sided_turnover: Some(0.2),
            margin_bps: Some(15.0),
        },
        constraints: ConstraintStats::default(),
        research: Some(ResearchMetrics::default()),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

fn create_arena(store: &FactorService, name: &str, start: &str, end: &str) -> i64 {
    store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "test arena",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: start,
            end_date: end,
            max_two_sided_turnover: None,
            min_margin_bps: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap()
        .id
}

fn add_mined_factor(
    store: &FactorService,
    arena_id: i64,
    expr: &str,
    source: MinedFactorSource,
    watermark: &str,
    status: MiningArenaFactorStatus,
) -> i64 {
    let toml = format!("[steps]\noutput = '{expr}'");
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, &toml).unwrap();
    let report = eval_report(&checked.expr_hash, "2018-01-02", watermark);
    store
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    arena_id,
                    source,
                    source_model: Some("test-model"),
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&report),
            fingerprint: None,
            status,
            status_note: None,
        })
        .unwrap()
        .factor
        .id
}

fn add_global_manual_factor(store: &FactorService, expr: &str, watermark: &str) -> i64 {
    let toml = format!("[steps]\noutput = '{expr}'");
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, &toml).unwrap();
    match store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: Some(watermark.parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor.id,
        CreateFactorOutcome::ReusedExisting { .. } => panic!("expected distinct expression"),
    }
}

fn attach_study_factor(conn: &Connection, study_id: i64, factor_id: i64, status: &str) {
    conn.execute(
        "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
         VALUES (?1, ?2, ?3, 'seeded', '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')
         ON CONFLICT(study_id, factor_id) DO UPDATE SET status = excluded.status",
        params![study_id, factor_id, status],
    )
    .unwrap();
}

fn rolling_spec(
    accepted_only: bool,
    auto_import_global: bool,
    watermark_mode: Option<RollingWatermarkMode>,
) -> FactorSetFilterSpec {
    FactorSetFilterSpec {
        accepted_only,
        rolling: Some(FactorSetRollingSpec {
            step_bars: 20,
            window_bars: 60,
            eval_horizon: 5,
            head_quantile: 0.05,
            max_replacements: Some(4),
            auto_import_global,
            watermark_mode,
        }),
        ..Default::default()
    }
}

#[test]
fn rolling_auto_import_global_enforces_accepted_only_across_arena_global_and_study_states() {
    let fx = Fixture::new("matrix");
    let store = &fx.store;
    let conn = fx.conn();

    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "study-24-repro",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "Train".into(),
                    start_date: "2018-01-02".into(),
                    end_date: Some("2024-12-31".into()),
                },
                StudySegmentInput {
                    name: "Holdout".into(),
                    start_date: "2025-01-02".into(),
                    end_date: Some("2025-12-31".into()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: false,
        })
        .unwrap();

    let arena_active = create_arena(store, "arena-4-active", "2018-01-02", "2024-12-31");
    let arena_other = create_arena(store, "arena-5-other", "2018-01-02", "2024-12-31");
    let arena_archived = create_arena(store, "arena-1-archived", "2018-01-02", "2024-12-31");
    let arena_future = create_arena(store, "arena-6-future", "2018-01-02", "2025-06-30");

    // 1. Arena Accepted (active arena, curation = NULL, not in study_factors) -> ADMITTED
    let f_arena_acc = add_mined_factor(
        store,
        arena_active,
        "close",
        MinedFactorSource::Llm,
        "2024-12-31",
        MiningArenaFactorStatus::Accepted,
    );
    // 2. Arena Accepted in arena_active AND Rejected in arena_other -> ADMITTED (has valid Accepted)
    let f_arena_acc_and_rej = add_mined_factor(
        store,
        arena_active,
        "open",
        MinedFactorSource::Gp,
        "2024-12-31",
        MiningArenaFactorStatus::Accepted,
    );
    let _ = add_mined_factor(
        store,
        arena_other,
        "open",
        MinedFactorSource::Gp,
        "2024-12-31",
        MiningArenaFactorStatus::Rejected,
    );
    // 3. Arena Accepted in an archived arena -> ADMITTED
    let f_arena_archived_acc = add_mined_factor(
        store,
        arena_archived,
        "high",
        MinedFactorSource::Llm,
        "2024-12-31",
        MiningArenaFactorStatus::Accepted,
    );
    store
        .update_mining_arena(
            &arena_archived.to_string(),
            UpdateMiningArenaInput {
                status: Some(MiningArenaStatus::Archived),
                ..Default::default()
            },
        )
        .unwrap();
    // 4. Arena Rejected ONLY (curation = NULL, not in study_factors) -> BLOCKED
    let f_arena_rej_only = add_mined_factor(
        store,
        arena_active,
        "low",
        MinedFactorSource::Llm,
        "2024-12-31",
        MiningArenaFactorStatus::Rejected,
    );
    // 5. Global draft (no mining_arena_factors row, curation = NULL, not in study) -> BLOCKED
    let f_global_draft = add_global_manual_factor(store, "volume", "2024-12-31");
    // 6. Study accepted (manual, no arena row) -> ADMITTED
    let f_study_acc_manual = add_global_manual_factor(store, "amount", "2024-12-31");
    attach_study_factor(&conn, study.id, f_study_acc_manual, "accepted");
    // 7. Study draft even though Arena Accepted -> BLOCKED
    let f_study_draft_arena_acc = add_mined_factor(
        store,
        arena_active,
        "vwap",
        MinedFactorSource::Llm,
        "2024-12-31",
        MiningArenaFactorStatus::Accepted,
    );
    attach_study_factor(&conn, study.id, f_study_draft_arena_acc, "draft");
    // 8. Study rejected even though Arena Accepted -> BLOCKED
    let f_study_rej_arena_acc = add_mined_factor(
        store,
        arena_active,
        "close - open",
        MinedFactorSource::Llm,
        "2024-12-31",
        MiningArenaFactorStatus::Accepted,
    );
    attach_study_factor(&conn, study.id, f_study_rej_arena_acc, "rejected");
    // 9. Study evaluated WITHOUT Arena Accepted (e.g. seeded from Arena Rejected) -> BLOCKED
    let f_study_eval_arena_rej = add_mined_factor(
        store,
        arena_active,
        "high - low",
        MinedFactorSource::Llm,
        "2024-12-31",
        MiningArenaFactorStatus::Rejected,
    );
    attach_study_factor(&conn, study.id, f_study_eval_arena_rej, "evaluated");
    // 10. Study evaluated WITH Arena Accepted (e.g. seeded or Segment-1 auto-imported) -> ADMITTED
    let f_study_eval_arena_acc = add_mined_factor(
        store,
        arena_active,
        "close + open",
        MinedFactorSource::Gp,
        "2024-12-31",
        MiningArenaFactorStatus::Accepted,
    );
    attach_study_factor(&conn, study.id, f_study_eval_arena_acc, "evaluated");
    // 11. Arena Accepted but curated as force_skip (not Study-accepted) -> BLOCKED
    let f_arena_acc_force_skip = add_mined_factor(
        store,
        arena_active,
        "high + low",
        MinedFactorSource::Llm,
        "2024-12-31",
        MiningArenaFactorStatus::Accepted,
    );
    conn.execute(
        "INSERT INTO factor_curations(
            factor_id, curation_version, verdict, manual_override,
            canonical_hash, oriented_canonical_hash, asset_scope, field_groups,
            has_outer_ind_neut, has_standard_windows, ast_nodes, ast_depth, warmup_days, curated_at
         ) VALUES (?1, 1, 'keep', 'force_skip', 'ch', 'och', 'universal', 'ohlcv', 0, 1, 2, 1, 0, '2024-01-01T00:00:00Z')",
        [f_arena_acc_force_skip],
    )
    .unwrap();
    // 12. Arena Accepted in future arena (watermark 2025-06-30) -> blocked in Seg 1 SegmentEnd, admitted in Seg 2
    let f_future_arena_acc = add_mined_factor(
        store,
        arena_future,
        "close * 2.0",
        MinedFactorSource::Llm,
        "2025-06-30",
        MiningArenaFactorStatus::Accepted,
    );

    let seg1_scope = RollingSliceScope {
        study_id: study.id,
        segment_seq: 1,
        build_segment_seq: 1,
        window_end: "2022-12-20".parse().unwrap(),
        resolved_segment_end: "2024-12-31".parse().unwrap(),
        holdout_unlocked_at: None,
    };

    let ids_of = |scope: &RollingSliceScope<'_>, spec: &FactorSetFilterSpec| -> Vec<i64> {
        store
            .rolling_slice_candidates(scope, spec)
            .unwrap()
            .into_iter()
            .map(|c| c.factor_id)
            .collect()
    };

    // A. auto_import_global = true + accepted_only = true + watermark_mode = SegmentEnd
    let spec_acc_global = rolling_spec(true, true, Some(RollingWatermarkMode::SegmentEnd));
    let got_acc_global = ids_of(&seg1_scope, &spec_acc_global);
    assert_eq!(
        got_acc_global,
        vec![
            f_arena_acc,
            f_arena_acc_and_rej,
            f_arena_archived_acc,
            f_study_acc_manual,
            f_study_eval_arena_acc,
        ]
    );
    // Explicitly verify every blocked factor is absent.
    for blocked in [
        f_arena_rej_only,
        f_global_draft,
        f_study_draft_arena_acc,
        f_study_rej_arena_acc,
        f_study_eval_arena_rej,
        f_arena_acc_force_skip,
        f_future_arena_acc,
    ] {
        assert!(
            !got_acc_global.contains(&blocked),
            "factor #{blocked} must be excluded under accepted_only=true + auto_import_global=true"
        );
    }

    // B. Source filter combination (sources = [Llm]) + accepted_only = true + SegmentEnd
    let mut spec_llm_only = spec_acc_global.clone();
    spec_llm_only.sources = vec![FactorSource::Llm];
    assert_eq!(
        ids_of(&seg1_scope, &spec_llm_only),
        vec![f_arena_acc, f_arena_archived_acc]
    );

    // C. Watermark SliceEnd (window_end = 2022-12-20 < 2024-12-31) -> empty (PR #256 watermark intact)
    let spec_slice_end = rolling_spec(true, true, Some(RollingWatermarkMode::SliceEnd));
    assert!(ids_of(&seg1_scope, &spec_slice_end).is_empty());

    // D. Holdout continuation (segment_seq = 2, window_end = 2025-07-01): admits f_future_arena_acc too, still blocks rejected/draft
    let seg2_scope = RollingSliceScope {
        study_id: study.id,
        segment_seq: 2,
        build_segment_seq: 1,
        window_end: "2025-07-01".parse().unwrap(),
        resolved_segment_end: "2025-12-31".parse().unwrap(),
        holdout_unlocked_at: Some("2025-01-02T00:00:00Z"),
    };
    assert_eq!(
        ids_of(&seg2_scope, &spec_acc_global),
        vec![
            f_arena_acc,
            f_arena_acc_and_rej,
            f_arena_archived_acc,
            f_study_acc_manual,
            f_study_eval_arena_acc,
            f_future_arena_acc,
        ]
    );

    // E. Control: auto_import_global = true + accepted_only = false keeps ALL legacy behavior (including draft & rejected)
    let spec_all_global = rolling_spec(false, true, Some(RollingWatermarkMode::SegmentEnd));
    let got_all_global = ids_of(&seg1_scope, &spec_all_global);
    for expected in [
        f_arena_acc,
        f_arena_acc_and_rej,
        f_arena_archived_acc,
        f_arena_rej_only,
        f_global_draft,
        f_study_acc_manual,
        f_study_draft_arena_acc,
        f_study_rej_arena_acc,
        f_study_eval_arena_rej,
        f_study_eval_arena_acc,
    ] {
        assert!(
            got_all_global.contains(&expected),
            "control accepted_only=false must still include factor #{expected}"
        );
    }
    assert!(!got_all_global.contains(&f_arena_acc_force_skip));
    assert!(!got_all_global.contains(&f_future_arena_acc));

    // F. Local study pool: auto_import_global = false + accepted_only = true -> ONLY sf.status='accepted'
    let spec_acc_local = rolling_spec(true, false, Some(RollingWatermarkMode::SegmentEnd));
    assert_eq!(
        ids_of(&seg1_scope, &spec_acc_local),
        vec![f_study_acc_manual]
    );

    // G. Control: auto_import_global = false + accepted_only = false -> Study accepted + Study evaluated (passing curation)
    let spec_all_local = rolling_spec(false, false, Some(RollingWatermarkMode::SegmentEnd));
    assert_eq!(
        ids_of(&seg1_scope, &spec_all_local),
        vec![
            f_study_acc_manual,
            f_study_eval_arena_rej,
            f_study_eval_arena_acc,
        ]
    );
}

#[test]
fn parent_set_id_enforces_accepted_only_across_rolling_static_preview_and_pit() {
    let fx = Fixture::new("parent-set-accepted-only");
    let store = &fx.store;
    let conn = fx.conn();

    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "parent-set-accepted-only",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "Train".into(),
                    start_date: "2018-01-02".into(),
                    end_date: Some("2024-12-31".into()),
                },
                StudySegmentInput {
                    name: "Holdout".into(),
                    start_date: "2025-01-02".into(),
                    end_date: Some("2025-12-31".into()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: false,
        })
        .unwrap();

    let arena_id = create_arena(store, "arena-parent", "2018-01-02", "2024-12-31");

    let f_acc = add_global_manual_factor(store, "close", "2024-12-31");
    let f_eval_arena_acc = add_mined_factor(
        store,
        arena_id,
        "open",
        MinedFactorSource::Llm,
        "2024-12-31",
        MiningArenaFactorStatus::Accepted,
    );
    let f_eval_plain = add_global_manual_factor(store, "high", "2024-12-31");
    let f_draft = add_global_manual_factor(store, "low", "2024-12-31");
    let f_rejected = add_global_manual_factor(store, "volume", "2024-12-31");
    let f_outside_acc = add_global_manual_factor(store, "amount", "2024-12-31");

    attach_study_factor(&conn, study.id, f_acc, "accepted");
    attach_study_factor(&conn, study.id, f_eval_arena_acc, "evaluated");
    attach_study_factor(&conn, study.id, f_eval_plain, "evaluated");
    attach_study_factor(&conn, study.id, f_draft, "evaluated");
    attach_study_factor(&conn, study.id, f_rejected, "evaluated");
    attach_study_factor(&conn, study.id, f_outside_acc, "accepted");

    // Create a manual parent set containing f_acc + f_eval_arena_acc + f_eval_plain + f_draft + f_rejected.
    // (f_outside_acc is accepted in study but NOT in parent set.)
    let parent_set = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "parent-mixed".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![
                    f_acc,
                    f_eval_arena_acc,
                    f_eval_plain,
                    f_draft,
                    f_rejected,
                ]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;

    // Demote f_draft -> 'draft' and f_rejected -> 'rejected' after parent set creation.
    attach_study_factor(&conn, study.id, f_draft, "draft");
    attach_study_factor(&conn, study.id, f_rejected, "rejected");

    let seg1_scope = RollingSliceScope {
        study_id: study.id,
        segment_seq: 1,
        build_segment_seq: 1,
        window_end: "2022-12-20".parse().unwrap(),
        resolved_segment_end: "2024-12-31".parse().unwrap(),
        holdout_unlocked_at: None,
    };
    let seg2_scope = RollingSliceScope {
        study_id: study.id,
        segment_seq: 2,
        build_segment_seq: 1,
        window_end: "2025-07-01".parse().unwrap(),
        resolved_segment_end: "2025-12-31".parse().unwrap(),
        holdout_unlocked_at: Some("2025-01-02T00:00:00Z"),
    };

    // 1. Rolling + parent_set_id + accepted_only=true -> ONLY f_acc (both Seg 1 and Seg 2)
    let mut spec_roll_acc = rolling_spec(true, false, Some(RollingWatermarkMode::SegmentEnd));
    spec_roll_acc.parent_set_id = Some(parent_set.id);
    let roll_acc_seg1: Vec<i64> = store
        .rolling_slice_candidates(&seg1_scope, &spec_roll_acc)
        .unwrap()
        .into_iter()
        .map(|c| c.factor_id)
        .collect();
    assert_eq!(roll_acc_seg1, vec![f_acc]);
    let roll_acc_seg2: Vec<i64> = store
        .rolling_slice_candidates(&seg2_scope, &spec_roll_acc)
        .unwrap()
        .into_iter()
        .map(|c| c.factor_id)
        .collect();
    assert_eq!(roll_acc_seg2, vec![f_acc]);

    // 2. Rolling + parent_set_id + accepted_only=false -> control preserves all parent items passing curation/watermark
    let mut spec_roll_all = rolling_spec(false, false, Some(RollingWatermarkMode::SegmentEnd));
    spec_roll_all.parent_set_id = Some(parent_set.id);
    let roll_all_seg1: Vec<i64> = store
        .rolling_slice_candidates(&seg1_scope, &spec_roll_all)
        .unwrap()
        .into_iter()
        .map(|c| c.factor_id)
        .collect();
    assert_eq!(
        roll_all_seg1,
        vec![f_acc, f_eval_arena_acc, f_eval_plain, f_draft, f_rejected]
    );

    // 3. Static preview + parent_set_id + accepted_only=true vs false
    let preview_acc = store
        .preview_study_factor_set(
            Some(&study.id.to_string()),
            &FactorSetFilterSpec {
                parent_set_id: Some(parent_set.id),
                accepted_only: true,
                ..Default::default()
            },
        )
        .unwrap();
    let preview_acc_ids: Vec<i64> = preview_acc.items.iter().map(|i| i.factor_id).collect();
    assert_eq!(preview_acc_ids, vec![f_acc]);

    let preview_all = store
        .preview_study_factor_set(
            Some(&study.id.to_string()),
            &FactorSetFilterSpec {
                parent_set_id: Some(parent_set.id),
                accepted_only: false,
                ..Default::default()
            },
        )
        .unwrap();
    let mut preview_all_ids: Vec<i64> = preview_all.items.iter().map(|i| i.factor_id).collect();
    preview_all_ids.sort_unstable();
    assert_eq!(preview_all_ids, vec![f_acc, f_eval_arena_acc, f_eval_plain]);

    // 4. Static derived create + parent_set_id + accepted_only=true -> ONLY f_acc
    let static_acc = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "static-from-parent-acc".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    accepted_only: true,
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    assert_eq!(static_acc.factor_ids, vec![f_acc]);

    // 5. PIT build + parent_set_id + accepted_only=true vs false
    let pit_acc = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "pit-from-parent-acc".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    eval_end: Some("2024-12-31".parse().unwrap()),
                    accepted_only: true,
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let pit_acc_plan = store
        .prepare_factor_set_build(pit_acc.set.build_task_id.unwrap())
        .unwrap();
    assert_eq!(
        pit_acc_plan
            .candidates
            .iter()
            .map(|c| c.factor_id)
            .collect::<Vec<_>>(),
        vec![f_acc]
    );

    let pit_all = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "pit-from-parent-all".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    eval_end: Some("2024-12-31".parse().unwrap()),
                    accepted_only: false,
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let pit_all_plan = store
        .prepare_factor_set_build(pit_all.set.build_task_id.unwrap())
        .unwrap();
    let mut pit_all_ids: Vec<i64> = pit_all_plan
        .candidates
        .iter()
        .map(|c| c.factor_id)
        .collect();
    pit_all_ids.sort_unstable();
    assert_eq!(pit_all_ids, vec![f_acc, f_eval_arena_acc, f_eval_plain]);
}

#[test]
fn parent_set_id_with_include_ids_enforces_accepted_only_consistently_across_rolling_preview_static_and_pit()
 {
    let fx = Fixture::new("parent-include-ids-accepted-only");
    let store = &fx.store;
    let conn = fx.conn();

    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "parent-include-ids",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2018-01-02".into(),
                end_date: Some("2024-12-31".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();

    // Parent set has #1 accepted + #2 evaluated; #3 is an outside evaluated factor.
    let f1_acc = add_global_manual_factor(store, "close", "2024-12-31");
    let f2_eval = add_global_manual_factor(store, "open", "2024-12-31");
    let f3_outside_eval = add_global_manual_factor(store, "high", "2024-12-31");
    attach_study_factor(&conn, study.id, f1_acc, "accepted");
    attach_study_factor(&conn, study.id, f2_eval, "evaluated");
    attach_study_factor(&conn, study.id, f3_outside_eval, "evaluated");

    let parent_set = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "parent-acc-eval".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f1_acc, f2_eval]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;

    let seg1_scope = RollingSliceScope {
        study_id: study.id,
        segment_seq: 1,
        build_segment_seq: 1,
        window_end: "2022-12-20".parse().unwrap(),
        resolved_segment_end: "2024-12-31".parse().unwrap(),
        holdout_unlocked_at: None,
    };

    // --- accepted_only = true + parent_set_id + include_ids = [f2_eval] ---
    // 1. Rolling candidates
    let mut roll_spec_acc = rolling_spec(true, false, Some(RollingWatermarkMode::SegmentEnd));
    roll_spec_acc.parent_set_id = Some(parent_set.id);
    roll_spec_acc.include_ids = vec![f2_eval];
    let roll_ids: Vec<i64> = store
        .rolling_slice_candidates(&seg1_scope, &roll_spec_acc)
        .unwrap()
        .into_iter()
        .map(|c| c.factor_id)
        .collect();
    assert_eq!(roll_ids, vec![f1_acc]);

    // 2. Preview: source_count == selected_count == 1, items == [f1_acc]
    let preview_acc = store
        .preview_study_factor_set(
            Some(&study.id.to_string()),
            &FactorSetFilterSpec {
                parent_set_id: Some(parent_set.id),
                accepted_only: true,
                include_ids: vec![f2_eval],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(preview_acc.source_count, 1);
    assert_eq!(preview_acc.selected_count, 1);
    assert_eq!(
        preview_acc
            .items
            .iter()
            .map(|i| i.factor_id)
            .collect::<Vec<_>>(),
        vec![f1_acc]
    );

    // 3. Static direct create (non-exact)
    let static_direct = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "static-direct-inc-acc".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    accepted_only: true,
                    include_ids: vec![f2_eval],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    assert_eq!(static_direct.factor_ids, vec![f1_acc]);

    // 4. Static async build (non-exact max_abs_rank_corr) -> prepare_factor_set_build
    let static_corr = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "static-corr-inc-acc".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    accepted_only: true,
                    include_ids: vec![f2_eval],
                    max_abs_rank_corr: Some(0.8),
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let static_corr_plan = store
        .prepare_factor_set_build(static_corr.set.build_task_id.unwrap())
        .unwrap();
    assert_eq!(
        static_corr_plan
            .candidates
            .iter()
            .map(|c| c.factor_id)
            .collect::<Vec<_>>(),
        vec![f1_acc]
    );
    assert!(static_corr_plan.valid_include_ids.is_empty());

    // 5. Static async build (exact_orthogonal=true) -> prepare_factor_set_build
    let static_exact = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "static-exact-inc-acc".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    accepted_only: true,
                    include_ids: vec![f2_eval],
                    exact_orthogonal: true,
                    max_abs_rank_corr: Some(0.8),
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let static_exact_plan = store
        .prepare_factor_set_build(static_exact.set.build_task_id.unwrap())
        .unwrap();
    assert_eq!(
        static_exact_plan
            .candidates
            .iter()
            .map(|c| c.factor_id)
            .collect::<Vec<_>>(),
        vec![f1_acc]
    );
    assert!(static_exact_plan.valid_include_ids.is_empty());

    // 6. PIT build -> prepare_factor_set_build
    let pit_acc = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "pit-inc-acc".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    eval_end: Some("2024-12-31".parse().unwrap()),
                    accepted_only: true,
                    include_ids: vec![f2_eval],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let pit_acc_plan = store
        .prepare_factor_set_build(pit_acc.set.build_task_id.unwrap())
        .unwrap();
    assert_eq!(
        pit_acc_plan
            .candidates
            .iter()
            .map(|c| c.factor_id)
            .collect::<Vec<_>>(),
        vec![f1_acc]
    );
    assert!(pit_acc_plan.valid_include_ids.is_empty());

    // --- Control: accepted_only = false + parent_set_id + include_ids = [f3_outside_eval] ---
    // Preserves legacy include_ids behavior across preview / static / PIT!
    let preview_ctrl = store
        .preview_study_factor_set(
            Some(&study.id.to_string()),
            &FactorSetFilterSpec {
                parent_set_id: Some(parent_set.id),
                accepted_only: false,
                include_ids: vec![f3_outside_eval],
                ..Default::default()
            },
        )
        .unwrap();
    let mut preview_ctrl_ids: Vec<i64> = preview_ctrl.items.iter().map(|i| i.factor_id).collect();
    preview_ctrl_ids.sort_unstable();
    assert_eq!(preview_ctrl_ids, vec![f1_acc, f2_eval, f3_outside_eval]);

    let static_ctrl = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "static-inc-ctrl".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    accepted_only: false,
                    include_ids: vec![f3_outside_eval],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let mut static_ctrl_ids = static_ctrl.factor_ids;
    static_ctrl_ids.sort_unstable();
    assert_eq!(static_ctrl_ids, vec![f1_acc, f2_eval, f3_outside_eval]);

    let pit_ctrl = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "pit-inc-ctrl".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    parent_set_id: Some(parent_set.id),
                    eval_end: Some("2024-12-31".parse().unwrap()),
                    accepted_only: false,
                    include_ids: vec![f3_outside_eval],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let pit_ctrl_plan = store
        .prepare_factor_set_build(pit_ctrl.set.build_task_id.unwrap())
        .unwrap();
    let mut pit_ctrl_ids: Vec<i64> = pit_ctrl_plan
        .candidates
        .iter()
        .map(|c| c.factor_id)
        .collect();
    pit_ctrl_ids.sort_unstable();
    assert_eq!(pit_ctrl_ids, vec![f1_acc, f2_eval, f3_outside_eval]);
    assert_eq!(pit_ctrl_plan.valid_include_ids, vec![f3_outside_eval]);
}
