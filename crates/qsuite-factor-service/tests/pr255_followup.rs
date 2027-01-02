use qsuite_core::TradeDate;
use qsuite_factor_service::{
    BackfillTarget, CreateFactorCmd, CreateFactorOutcome, CreateLgbmFactorInput,
    CreateStudyCombineRunInput, CreateStudyInput, DuplicatePolicy, FactorCreateOrigin,
    FactorDefinition, FactorKind, FactorRecord, FactorService, FactorServiceError,
    FactorSetFilterSpec, FactorSetPriority, FactorSortField, HoldoutCombinePolicy,
    LgbmInputFactorSnapshot, ListFactorsQuery, PhaseKind, StudyFactorOrigin, StudyPhaseBinding,
    StudyRecord, StudySegmentInput,
};
use qsuite_factor_types::combine::{
    CombineConfig, CombineFactorMeta, CombineReport, FeatureImportanceRow, FoldSummary,
    LinearMethod, LinearTrainParams, PostNeutralizeConfig, PostNeutralizeControls,
    PostNeutralizeStyle,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, ResearchMetrics, YearlyMetrics,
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
            "qsuite-pr255-followup-{tag}-{}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
        Self { dir, store }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn create_study(store: &FactorService, name: &str, fee_bps: f64) -> StudyRecord {
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps,
            name,
            description: "pr255 followup test study",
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
}

fn create_expr(store: &FactorService, study_id: i64, name: &str, expr: &str) -> FactorRecord {
    let toml = format!("[steps]\noutput = '{expr}'");
    let checked = qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, &toml).unwrap();
    let outcome = store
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
        .unwrap();
    let factor = match outcome {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    };
    store
        .attach_factor_to_study(study_id, factor.id, StudyFactorOrigin::Manual)
        .unwrap()
}

fn make_eval_report(
    expr_hash: &str,
    eval_config_hash: &str,
    fee_bps: f64,
    ir: f64,
) -> FactorEvalReport {
    let d1: TradeDate = "2020-01-02".parse().unwrap();
    let d2: TradeDate = "2024-12-31".parse().unwrap();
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
            margin_bps: Some(12.0),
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
        yearly_breakdown: vec![YearlyMetrics {
            year: 2024,
            trading_days: 240,
            metrics: PortfolioMetrics {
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
                margin_bps: Some(12.0),
            },
        }],
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

fn make_combine_report(
    combo_hash: &str,
    eval_config_hash: &str,
    fee_bps: f64,
    inputs: &[FactorRecord],
    combine_config: CombineConfig,
) -> CombineReport {
    let date: TradeDate = "2020-01-02".parse().unwrap();
    CombineReport {
        combo_hash: combo_hash.into(),
        factors: inputs
            .iter()
            .map(|f| CombineFactorMeta {
                id: Some(f.id),
                name: f.name.clone().unwrap_or_default(),
                expr_hash: f.expr_hash.clone(),
                warmup_days: 5,
            })
            .collect(),
        extra_factors: Vec::new(),
        combine_config,
        eval: make_eval_report(combo_hash, eval_config_hash, fee_bps, 1.5),
        folds: vec![FoldSummary {
            feature_neutralize: None,
            pool: None,
            fold_index: 0,
            slice_seq: None,
            train_start: date,
            train_end: date,
            valid_start: Some(date),
            valid_end: Some(date),
            pred_start: date,
            pred_end: date,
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
            factor_id: Some(inputs[0].id),
            name: inputs[0].name.clone().unwrap_or_default(),
            expr_hash: inputs[0].expr_hash.clone(),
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
    }
}

fn make_snapshots(inputs: &[FactorRecord]) -> Vec<LgbmInputFactorSnapshot> {
    inputs
        .iter()
        .map(|f| LgbmInputFactorSnapshot {
            id: Some(f.id),
            name: f.name.clone().unwrap_or_default(),
            expr_hash: f.expr_hash.clone(),
            warmup_days: 5,
            expr_toml: f.expr_toml.clone().unwrap_or_default(),
        })
        .collect()
}

#[test]
fn sort_and_priority_enums_support_canonical_and_legacy_aliases() {
    // Canonical serialization / Display uses `_5d` and `_10d`.
    assert_eq!(
        FactorSortField::NetTop5Excess5d.to_string(),
        "net_top5_excess_5d"
    );
    assert_eq!(
        FactorSortField::NetTop5Excess10d.to_string(),
        "net_top5_excess_10d"
    );
    assert_eq!(
        serde_json::to_value(FactorSetPriority::NetTop5Excess5d).unwrap(),
        serde_json::json!("net_top5_excess_5d")
    );
    assert_eq!(
        serde_json::to_value(FactorSetPriority::NetTop5Excess10d).unwrap(),
        serde_json::json!("net_top5_excess_10d")
    );

    // Both canonical (`_5d`/`_10d`) and legacy (`5d`/`10d`) forms parse cleanly.
    for (raw, expected_sort, expected_prio) in [
        (
            "net_top5_excess_5d",
            FactorSortField::NetTop5Excess5d,
            FactorSetPriority::NetTop5Excess5d,
        ),
        (
            "net_top5_excess5d",
            FactorSortField::NetTop5Excess5d,
            FactorSetPriority::NetTop5Excess5d,
        ),
        (
            "net_top5_excess_10d",
            FactorSortField::NetTop5Excess10d,
            FactorSetPriority::NetTop5Excess10d,
        ),
        (
            "net_top5_excess10d",
            FactorSortField::NetTop5Excess10d,
            FactorSetPriority::NetTop5Excess10d,
        ),
    ] {
        assert_eq!(raw.parse::<FactorSortField>().unwrap(), expected_sort);
        let spec_sort_by: FactorSetFilterSpec =
            serde_json::from_value(serde_json::json!({ "sort_by": raw })).unwrap();
        assert_eq!(spec_sort_by.sort_by, expected_prio);
        let spec_priority: FactorSetFilterSpec =
            serde_json::from_value(serde_json::json!({ "priority": raw })).unwrap();
        assert_eq!(spec_priority.sort_by, expected_prio);
    }

    // Invalid names are still rejected.
    assert!("net_top5_excess_20d".parse::<FactorSortField>().is_err());
    assert!(
        serde_json::from_value::<FactorSetFilterSpec>(serde_json::json!({
            "sort_by": "net_top5_excess_20d"
        }))
        .is_err()
    );
}

#[test]
fn eval_backfill_detects_and_upgrades_stale_fee_bps_across_all_kinds() {
    let f = Fixture::new("backfill");
    let store = &f.store;

    // 1. Legacy 0.0 study: zero regression for existing 0.0 / NULL fee_bps rows,
    //    while missing subkeys (top5_ir_10d / rank_ic_20d) can be backfilled in-place.
    let study_zero = create_study(store, "study_zero", 0.0);
    let z_ok = create_expr(store, study_zero.id, "z_ok", "close");
    let z_partial = create_expr(store, study_zero.id, "z_partial", "open");
    store
        .save_factor_eval_in_study(
            study_zero.id,
            Some(1),
            &z_ok.id.to_string(),
            &make_eval_report(&z_ok.expr_hash, "z_ok_0", 0.0, 1.2),
        )
        .unwrap();
    store
        .save_factor_eval_in_study(
            study_zero.id,
            Some(1),
            &z_partial.id.to_string(),
            &make_eval_report(&z_partial.expr_hash, "z_partial_0", 0.0, 1.3),
        )
        .unwrap();
    // Strip top5_ir_10d & rank_ic_20d from z_partial to verify same-fee partial research backfill.
    Connection::open(store.path())
        .unwrap()
        .execute(
            "UPDATE factor_evals
             SET detail_json = json_remove(detail_json, '$.research.top5_ir_10d', '$.research.rank_ic_20d')
             WHERE factor_id = ?1",
            [z_partial.id],
        )
        .unwrap();
    let zero_page = store
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study_zero.id),
            segment_seq: Some(1),
            missing_research_after: Some(0),
            sort: FactorSortField::Id,
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(zero_page.total, 1);
    assert_eq!(zero_page.items[0].factor.id, z_partial.id);
    let z_eval = zero_page.items[0].eval.as_ref().unwrap();
    let z_target = BackfillTarget {
        eval_id: z_eval.id,
        eval_config_hash: z_eval.eval_config_hash.clone(),
        evaluated_at: z_eval.evaluated_at.clone(),
    };
    assert_eq!(
        store
            .backfill_source(study_zero.id, 1, z_partial.id, &z_target)
            .unwrap()
            .id,
        z_eval.id
    );
    // Mismatched eval_config_hash on same-fee backfill is rejected.
    let bad_hash_report = make_eval_report(&z_partial.expr_hash, "wrong_hash", 0.0, 9.0);
    assert!(
        store
            .write_tx(|tx| FactorService::backfill_research_in(
                tx,
                study_zero.id,
                1,
                z_partial.id,
                &z_target,
                &bad_hash_report
            ))
            .is_err()
    );
    // Mismatched expr_hash is rejected.
    let bad_expr_report = make_eval_report("wrong_expr_hash", "z_partial_0", 0.0, 9.0);
    assert!(
        store
            .write_tx(|tx| FactorService::backfill_research_in(
                tx,
                study_zero.id,
                1,
                z_partial.id,
                &z_target,
                &bad_expr_report
            ))
            .is_err()
    );
    // Valid same-fee in-place backfill succeeds and preserves original IR.
    let ok_partial_report = make_eval_report(&z_partial.expr_hash, "z_partial_0", 0.0, 99.0);
    store
        .write_tx(|tx| {
            FactorService::backfill_research_in(
                tx,
                study_zero.id,
                1,
                z_partial.id,
                &z_target,
                &ok_partial_report,
            )
        })
        .unwrap();
    let after_zero = store
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study_zero.id),
            segment_seq: Some(1),
            missing_research_after: Some(0),
            sort: FactorSortField::Id,
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(after_zero.total, 0);
    assert_eq!(
        store
            .get_factor_detail_in_study(Some(study_zero.id), &z_partial.id.to_string())
            .unwrap()
            .evals[0]
            .ir,
        Some(1.3)
    );

    // 2. Non-zero fee study (15.0 bps) with legacy 0.0 evals across expr, linear, lgbm, and gru.
    let study_fee = create_study(store, "study_fee15", 15.0);
    let f_expr1 = create_expr(store, study_fee.id, "fee_expr_1", "high");
    let f_expr2 = create_expr(store, study_fee.id, "fee_expr_2", "low");
    store
        .save_factor_eval_in_study(
            study_fee.id,
            Some(1),
            &f_expr1.id.to_string(),
            &make_eval_report(&f_expr1.expr_hash, "e1_0bps", 0.0, 1.1),
        )
        .unwrap();
    store
        .save_factor_eval_in_study(
            study_fee.id,
            Some(1),
            &f_expr2.id.to_string(),
            &make_eval_report(&f_expr2.expr_hash, "e2_0bps", 0.0, 1.2),
        )
        .unwrap();

    let model_sha = "b".repeat(64);
    let parents = [f_expr1.id, f_expr2.id];
    let snaps = make_snapshots(&[f_expr1.clone(), f_expr2.clone()]);
    let linear_cfg = CombineConfig {
        linear: Some(LinearTrainParams::default()),
        ..Default::default()
    };
    let linear_report = make_combine_report(
        &"1".repeat(64),
        "lin_0bps",
        0.0,
        &[f_expr1.clone(), f_expr2.clone()],
        linear_cfg,
    );
    let (f_linear, _) = store
        .create_lgbm_factor_in_study(
            study_fee.id,
            CreateLgbmFactorInput {
                name: Some("legacy_linear"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &parents,
                train_min_list_days: 60,
                input_factors: &snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &linear_report,
            },
        )
        .unwrap();

    let lgbm_report = make_combine_report(
        &"2".repeat(64),
        "lgbm_0bps",
        0.0,
        &[f_expr1.clone(), f_expr2.clone()],
        CombineConfig::default(),
    );
    let (f_lgbm, _) = store
        .create_lgbm_factor_in_study(
            study_fee.id,
            CreateLgbmFactorInput {
                name: Some("legacy_lgbm"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &parents,
                train_min_list_days: 60,
                input_factors: &snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &lgbm_report,
            },
        )
        .unwrap();

    // Seed a legacy GRU factor with a 0.0 eval in segment 1 as well.
    let gru_hash = "3".repeat(64);
    let f_gru_id: i64 = {
        let conn = Connection::open(store.path()).unwrap();
        conn.execute(
            "INSERT INTO factors(market,name,description,expr_toml,expr_hash,kind,source,created_at,updated_at)
             VALUES('cn_a','legacy_gru','',NULL,?1,'gru','gru','2024-01-01','2024-01-01')",
            [&gru_hash],
        )
        .unwrap();
        let id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO factor_gru_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,gru_config_json,extra_factors_json,model_blob_sha256,folds_json,oos_predicted_cells,factor_set_id)
             VALUES(?1,'all-stock','000300.SH',60,'2020-01-02','2024-12-31','{}','[]',?2,'[]',10,NULL)",
            params![id, &model_sha],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
             VALUES(?1,?2,'evaluated','mined','2024-01-01','2024-01-01')",
            params![study_fee.id, id],
        )
        .unwrap();
        id
    };
    store
        .save_factor_eval_in_study(
            study_fee.id,
            Some(1),
            &f_gru_id.to_string(),
            &make_eval_report(&gru_hash, "gru_0bps", 0.0, 1.4),
        )
        .unwrap();

    // Missing query detects all 5 legacy 0.0 factors (2 expr, 1 linear, 1 lgbm, 1 gru).
    let page1 = store
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study_fee.id),
            segment_seq: Some(1),
            missing_research_after: Some(0),
            sort: FactorSortField::Id,
            limit: 2,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page1.total, 5);
    assert_eq!(page1.items.len(), 2);

    // Bounded pagination walks remaining items strictly after cursor.
    let cursor1 = page1.items.last().unwrap().factor.id;
    let page2 = store
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study_fee.id),
            segment_seq: Some(1),
            missing_research_after: Some(cursor1),
            sort: FactorSortField::Id,
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page2.total, 3);
    assert_eq!(page2.items.len(), 3);

    // Explicit kind filters detect linear / expr / lgbm / gru accurately.
    for (kind, expected_id) in [
        (FactorKind::Linear, f_linear.id),
        (FactorKind::Lgbm, f_lgbm.id),
        (FactorKind::Gru, f_gru_id),
    ] {
        let by_kind = store
            .list_factors_page(&ListFactorsQuery {
                study_id: Some(study_fee.id),
                segment_seq: Some(1),
                kind: Some(kind),
                missing_research_after: Some(0),
                sort: FactorSortField::Id,
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(by_kind.total, 1, "expected 1 missing for kind {kind}");
        assert_eq!(by_kind.items[0].factor.id, expected_id);
    }

    // Backfill each item with a 15.0 report; reject wrong fee_bps report first.
    let all_items: Vec<_> = page1.items.into_iter().chain(page2.items).collect();
    assert_eq!(all_items.len(), 5);
    let first = &all_items[0];
    let first_ev = first.eval.as_ref().unwrap();
    let first_target = BackfillTarget {
        eval_id: first_ev.id,
        eval_config_hash: first_ev.eval_config_hash.clone(),
        evaluated_at: first_ev.evaluated_at.clone(),
    };
    let wrong_fee_report = make_eval_report(&first.factor.expr_hash, "bad_fee_0", 0.0, 1.0);
    let err = store
        .write_tx(|tx| {
            FactorService::backfill_research_in(
                tx,
                study_fee.id,
                1,
                first.factor.id,
                &first_target,
                &wrong_fee_report,
            )
        })
        .unwrap_err();
    assert!(
        err.to_string().contains("fee_bps"),
        "expected fee_bps mismatch error, got {err}"
    );

    for (idx, item) in all_items.iter().enumerate() {
        let ev = item.eval.as_ref().unwrap();
        let target = BackfillTarget {
            eval_id: ev.id,
            eval_config_hash: ev.eval_config_hash.clone(),
            evaluated_at: ev.evaluated_at.clone(),
        };
        let src = store
            .backfill_source(study_fee.id, 1, item.factor.id, &target)
            .unwrap();
        assert_eq!(src.fee_bps, 0.0);

        let report_15 = make_eval_report(
            &item.factor.expr_hash,
            &format!("upgraded_15bps_{idx}"),
            15.0,
            2.1,
        );
        store
            .write_tx(|tx| {
                FactorService::backfill_research_in(
                    tx,
                    study_fee.id,
                    1,
                    item.factor.id,
                    &target,
                    &report_15,
                )
            })
            .unwrap();

        // Re-applying the stale target fails cleanly (CAS idempotency).
        assert!(
            store
                .write_tx(|tx| FactorService::backfill_research_in(
                    tx,
                    study_fee.id,
                    1,
                    item.factor.id,
                    &target,
                    &report_15
                ))
                .is_err()
        );
        // Old 0.0 row preserved alongside new 15.0 row.
        let detail = store
            .get_factor_detail_in_study(Some(study_fee.id), &item.factor.id.to_string())
            .unwrap();
        assert_eq!(detail.evals.len(), 2);
        assert!(detail.evals.iter().any(|e| e.fee_bps == 0.0));
        assert!(
            detail
                .evals
                .iter()
                .any(|e| (e.fee_bps - 15.0).abs() < 1e-12)
        );
    }

    // After all 5 are backfilled to 15.0, missing_before drops to 0 and is idempotent.
    let after_all = store
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study_fee.id),
            segment_seq: Some(1),
            missing_research_after: Some(0),
            sort: FactorSortField::Id,
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(after_all.total, 0);
    assert!(after_all.items.is_empty());
}

#[test]
fn combine_run_idempotency_respects_study_fee_bps_without_unique_collisions() {
    let f = Fixture::new("combine_fee");
    let store = &f.store;

    // 1. Legacy 0.0 study: same config continues to return Conflict (zero regression).
    let study_zero = create_study(store, "combine_zero", 0.0);
    let za = create_expr(store, study_zero.id, "za", "close");
    let zb = create_expr(store, study_zero.id, "zb", "open");
    for f in [&za, &zb] {
        store
            .save_factor_eval_in_study(
                study_zero.id,
                Some(1),
                &f.id.to_string(),
                &make_eval_report(&f.expr_hash, &format!("z_eval_{}", f.id), 0.0, 1.2),
            )
            .unwrap();
    }
    let z_snaps = make_snapshots(&[za.clone(), zb.clone()]);
    let lin_cfg = CombineConfig {
        linear: Some(LinearTrainParams::default()),
        ..Default::default()
    };
    let model_sha = "c".repeat(64);
    let z_report = make_combine_report(
        &"a".repeat(64),
        "z_lin_0bps",
        0.0,
        &[za.clone(), zb.clone()],
        lin_cfg.clone(),
    );
    let (z_model, _) = store
        .create_lgbm_factor_in_study(
            study_zero.id,
            CreateLgbmFactorInput {
                name: Some("z_lin_model"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[za.id, zb.id],
                train_min_list_days: 60,
                input_factors: &z_snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &z_report,
            },
        )
        .unwrap();
    let err = store
        .create_study_combine_run(
            Some(&study_zero.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![za.id, zb.id]),
                combine_config: lin_cfg.clone(),
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, FactorServiceError::Conflict(ref msg) if msg.contains(&format!("model #{}", z_model.id))),
        "expected Conflict for 0.0 duplicate model, got {err:?}"
    );

    // 2. Non-zero fee study (15.0 bps) holding legacy 0.0 linear model does NOT lock out re-run.
    let study_fee = create_study(store, "combine_fee15", 15.0);
    let fa = create_expr(store, study_fee.id, "fa", "high");
    let fb = create_expr(store, study_fee.id, "fb", "low");
    for f in [&fa, &fb] {
        store
            .save_factor_eval_in_study(
                study_fee.id,
                Some(1),
                &f.id.to_string(),
                &make_eval_report(&f.expr_hash, &format!("f_eval_{}", f.id), 0.0, 1.2),
            )
            .unwrap();
    }
    let f_snaps = make_snapshots(&[fa.clone(), fb.clone()]);
    let legacy_lin_hash = "d".repeat(64);
    let legacy_lin_report = make_combine_report(
        &legacy_lin_hash,
        "lin_0bps_hash",
        0.0,
        &[fa.clone(), fb.clone()],
        lin_cfg.clone(),
    );
    let (legacy_model, _) = store
        .create_lgbm_factor_in_study(
            study_fee.id,
            CreateLgbmFactorInput {
                name: Some("legacy_lin_v1"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &f_snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &legacy_lin_report,
            },
        )
        .unwrap();

    // Passing existing factor name for the SAME stale-fee model is now allowed (explicit same-name reuse);
    // passing ANOTHER factor's name (e.g. an expr factor or a different model) still returns DuplicateName cleanly.
    let dup_other_err = store
        .create_study_combine_run(
            Some(&study_fee.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("fa".into()),
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fb.id]),
                combine_config: lin_cfg.clone(),
            },
        )
        .unwrap_err();
    assert!(matches!(
        dup_other_err,
        FactorServiceError::DuplicateName { existing_id, .. } if existing_id == fa.id
    ));

    // Re-submitting identical config with auto-name SUCCEEDS!
    let run = store
        .create_study_combine_run(
            Some(&study_fee.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fb.id]),
                combine_config: lin_cfg.clone(),
            },
        )
        .unwrap();

    // Second concurrent identical combine run while first is queued returns Conflict.
    let active_err = store
        .create_study_combine_run(
            Some(&study_fee.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fb.id]),
                combine_config: lin_cfg.clone(),
            },
        )
        .unwrap_err();
    assert!(
        matches!(active_err, FactorServiceError::Conflict(ref msg) if msg.contains(&format!("combine run #{}", run.id))),
        "expected active run Conflict, got {active_err:?}"
    );

    // Retry preparation on a failed run succeeds while legacy_model still lacks a 15.0 eval.
    store
        .record_study_combine_run_failure(run.id, "transient error", true)
        .unwrap();
    store
        .write_tx(|tx| FactorService::prepare_combine_retry_in(tx, run.id, None))
        .unwrap();

    // Test reusable_combine guards directly:
    // (a) Mismatched report fee_bps (0.0 on 15.0 study) -> DuplicateExprHash.
    assert!(matches!(
        store.create_lgbm_factor_in_study(
            study_fee.id,
            CreateLgbmFactorInput {
                name: None,
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &f_snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &legacy_lin_report,
            },
        ),
        Err(FactorServiceError::DuplicateExprHash { existing_id, .. }) if existing_id == legacy_model.id
    ));
    // (b) Wrong kind collision (lgbm with linear's combo_hash) -> DuplicateExprHash.
    let wrong_kind_report = make_combine_report(
        &legacy_lin_hash,
        "wrong_kind_15bps",
        15.0,
        &[fa.clone(), fb.clone()],
        CombineConfig::default(),
    );
    assert!(matches!(
        store.create_lgbm_factor_in_study(
            study_fee.id,
            CreateLgbmFactorInput {
                name: None,
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &f_snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &wrong_kind_report,
            },
        ),
        Err(FactorServiceError::DuplicateExprHash { existing_id, .. }) if existing_id == legacy_model.id
    ));

    // Complete a new run with SAME combo_hash and 15.0 eval -> cleanly reuses legacy_model!
    let run2 = store
        .create_study_combine_run(
            Some(&study_fee.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fb.id]),
                combine_config: lin_cfg.clone(),
            },
        )
        .unwrap();
    store.mark_study_combine_run_running(run2.id).unwrap();
    let report_15 = make_combine_report(
        &legacy_lin_hash,
        "lin_15bps_hash",
        15.0,
        &[fa.clone(), fb.clone()],
        lin_cfg.clone(),
    );
    let completed = store
        .complete_study_combine_run(run2.id, &report_15, &f_snaps, &model_sha, None)
        .unwrap()
        .expect("run2 should complete");
    assert_eq!(completed.result_factor_id, Some(legacy_model.id));

    // Now legacy_model has both 0.0 and 15.0 evals, and re-submitting identical config returns 409!
    let detail = store
        .get_factor_detail_in_study(Some(study_fee.id), &legacy_model.id.to_string())
        .unwrap();
    assert_eq!(detail.evals.len(), 2);
    assert!(
        detail
            .evals
            .iter()
            .any(|e| (e.fee_bps - 15.0).abs() < 1e-12)
    );

    let locked_err = store
        .create_study_combine_run(
            Some(&study_fee.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fb.id]),
                combine_config: lin_cfg.clone(),
            },
        )
        .unwrap_err();
    assert!(
        matches!(locked_err, FactorServiceError::Conflict(ref msg) if msg.contains(&format!("model #{}", legacy_model.id))),
        "expected Conflict after 15.0 eval archived, got {locked_err:?}"
    );
    // Retrying old failed run also gets blocked by Conflict now.
    assert!(
        store
            .write_tx(|tx| FactorService::prepare_combine_retry_in(tx, run.id, None))
            .is_err()
    );

    // Cross-study reuse (!attached branch): attach legacy_model into another 15.0 study cleanly.
    let study_other = create_study(store, "combine_other15", 15.0);
    let (reused_other, _) = store
        .create_lgbm_factor_in_study(
            study_other.id,
            CreateLgbmFactorInput {
                name: Some("other_name_ignored_on_reuse"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &f_snaps,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &report_15,
            },
        )
        .unwrap();
    assert_eq!(reused_other.id, legacy_model.id);
}

#[test]
fn cross_fee_backfill_guards_market_watermark_and_config_invariance() {
    let f = Fixture::new("backfill_watermark");
    let store = &f.store;
    let study = create_study(store, "wm_study_15", 15.0);
    let expr = create_expr(store, study.id, "wm_expr", "close");

    let mut legacy = make_eval_report(&expr.expr_hash, "wm_0bps_1211", 0.0, 1.1);
    legacy.config.end_date = "2024-12-11".parse().unwrap();
    legacy.config.data_latest_date = "2024-12-11".parse().unwrap();
    let (_, old_eval_id) = store
        .save_factor_eval_in_study(study.id, Some(1), &expr.id.to_string(), &legacy)
        .unwrap();

    let page = store
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            segment_seq: Some(1),
            missing_research_after: Some(0),
            sort: FactorSortField::Id,
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.total, 1);
    let ev = page.items[0].eval.as_ref().unwrap();
    assert_eq!(ev.id, old_eval_id);
    let target = BackfillTarget {
        eval_id: ev.id,
        eval_config_hash: ev.eval_config_hash.clone(),
        evaluated_at: ev.evaluated_at.clone(),
    };

    // 1. Cross-day / market watermark drift (2024-12-11 -> 2024-12-12) MUST fail and keep old pointer!
    let mut drifted_wm = legacy.clone();
    drifted_wm.eval_config_hash = "wm_15bps_1212".into();
    drifted_wm.config.fee_bps = 15.0;
    drifted_wm.config.data_latest_date = "2024-12-12".parse().unwrap();
    let err = store
        .write_tx(|tx| {
            FactorService::backfill_research_in(tx, study.id, 1, expr.id, &target, &drifted_wm)
        })
        .unwrap_err();
    assert!(
        err.to_string().contains("watermark"),
        "expected watermark error, got {err}"
    );

    // 2. Non-fee_bps config drift (e.g. decay changed) MUST also fail and keep old pointer!
    let mut drifted_cfg = legacy.clone();
    drifted_cfg.eval_config_hash = "wm_15bps_decay2".into();
    drifted_cfg.config.fee_bps = 15.0;
    drifted_cfg.config.decay = 2;
    let err = store
        .write_tx(|tx| {
            FactorService::backfill_research_in(tx, study.id, 1, expr.id, &target, &drifted_cfg)
        })
        .unwrap_err();
    assert!(
        err.to_string().contains("watermark"),
        "expected config/watermark error, got {err}"
    );

    // Segment pointer MUST remain unchanged on old_eval_id (2024-12-11, 0.0 bps) and no new eval stored.
    let detail_before = store
        .get_factor_detail_in_study(Some(study.id), &expr.id.to_string())
        .unwrap();
    assert_eq!(detail_before.evals.len(), 1);
    assert_eq!(detail_before.evals[0].id, old_eval_id);
    assert_eq!(detail_before.evals[0].data_latest_date, "2024-12-11");

    // 3. Same watermark (2024-12-11) & same config with only fee_bps=15.0 SUCCEEDS!
    let mut same_wm_15 = legacy;
    same_wm_15.eval_config_hash = "wm_15bps_1211".into();
    same_wm_15.config.fee_bps = 15.0;
    store
        .write_tx(|tx| {
            FactorService::backfill_research_in(tx, study.id, 1, expr.id, &target, &same_wm_15)
        })
        .unwrap();

    let after = store
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            segment_seq: Some(1),
            missing_research_after: Some(0),
            sort: FactorSortField::Id,
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(after.total, 0);
    let detail_after = store
        .get_factor_detail_in_study(Some(study.id), &expr.id.to_string())
        .unwrap();
    assert_eq!(detail_after.evals.len(), 2);
    assert!(
        detail_after
            .evals
            .iter()
            .any(|e| (e.fee_bps - 15.0).abs() < 1e-12 && e.data_latest_date == "2024-12-11")
    );
}

#[test]
fn combine_dedup_normalizes_linear_configs_and_allows_explicit_same_name_reuse() {
    let f = Fixture::new("combine_norm_reuse");
    let store = &f.store;
    let study = create_study(store, "norm_study_15", 15.0);
    let fa = create_expr(store, study.id, "na", "close");
    let fb = create_expr(store, study.id, "nb", "open");
    let fc = create_expr(store, study.id, "nc", "high");
    for fac in [&fa, &fb, &fc] {
        store
            .save_factor_eval_in_study(
                study.id,
                Some(1),
                &fac.id.to_string(),
                &make_eval_report(&fac.expr_hash, &format!("n_eval_{}", fac.id), 15.0, 1.3),
            )
            .unwrap();
    }
    let snaps_ab = make_snapshots(&[fa.clone(), fb.clone()]);
    let model_sha = "7".repeat(64);

    // 1. equal_rank with irrelevant train_window=123 matches existing equal_rank at 15.0 bps BEFORE enqueueing!
    let eq_cfg_default = CombineConfig {
        linear: Some(LinearTrainParams {
            method: LinearMethod::EqualRank,
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut eq_cfg_tw123 = eq_cfg_default.clone();
    eq_cfg_tw123.train_window = 123;
    eq_cfg_tw123.valid_window = 45;
    eq_cfg_tw123.label_horizon = 20;
    eq_cfg_tw123.lgbm.num_leaves = 99;
    assert_eq!(
        eq_cfg_default.canonical_dedup_key().unwrap(),
        eq_cfg_tw123.canonical_dedup_key().unwrap()
    );
    let mut eq_with_pn = eq_cfg_default.clone();
    eq_with_pn.post_neutralize = Some(PostNeutralizeConfig {
        style: PostNeutralizeStyle::Vol,
        lookback_days: 60,
        strength: 0.5,
        controls: PostNeutralizeControls::SectorSize,
    });
    assert_ne!(
        eq_cfg_default.canonical_dedup_key().unwrap(),
        eq_with_pn.canonical_dedup_key().unwrap()
    );

    let eq_report = make_combine_report(
        &"4".repeat(64),
        "eq_15bps",
        15.0,
        &[fa.clone(), fb.clone()],
        eq_cfg_default.clone(),
    );
    let (eq_model, _) = store
        .create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("eqrank_f2_v1"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &snaps_ab,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &eq_report,
            },
        )
        .unwrap();

    // Resubmitting equal_rank with train_window=123 returns 409 Conflict immediately (zero task enqueued!).
    let err = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fb.id]),
                combine_config: eq_cfg_tw123,
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, FactorServiceError::Conflict(ref msg) if msg.contains(&format!("model #{}", eq_model.id))),
        "expected Conflict for equal_rank + train_window=123, got {err:?}"
    );
    assert!(
        store
            .list_study_combine_runs(study.id, None, 10)
            .unwrap()
            .is_empty(),
        "no combine task should be enqueued on duplicate equal_rank"
    );

    // Regularized linear with unused lgbm.num_leaves=99 also returns Conflict before enqueueing.
    let ridge_cfg = CombineConfig {
        linear: Some(LinearTrainParams::default()),
        ..Default::default()
    };
    let mut ridge_cfg_lgbm_diff = ridge_cfg.clone();
    ridge_cfg_lgbm_diff.lgbm.num_leaves = 99;
    assert_eq!(
        ridge_cfg.canonical_dedup_key().unwrap(),
        ridge_cfg_lgbm_diff.canonical_dedup_key().unwrap()
    );

    // 2. Explicit same-name reuse boundary:
    //    Seed legacy 0.0 bps ridge model "ridge_1d_f2_v1" AND another model "other_lgbm_v1".
    let ridge_hash = "5".repeat(64);
    let ridge_0_report = make_combine_report(
        &ridge_hash,
        "ridge_0bps",
        0.0,
        &[fa.clone(), fb.clone()],
        ridge_cfg.clone(),
    );
    let (ridge_model, _) = store
        .create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("ridge_1d_f2_v1"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &snaps_ab,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &ridge_0_report,
            },
        )
        .unwrap();

    let lgbm_report = make_combine_report(
        &"6".repeat(64),
        "other_lgbm_0bps",
        0.0,
        &[fa.clone(), fb.clone()],
        CombineConfig::default(),
    );
    let (other_model, _) = store
        .create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("other_lgbm_v1"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &snaps_ab,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &lgbm_report,
            },
        )
        .unwrap();

    // (a) Colliding with ANOTHER model's name ("other_lgbm_v1") returns DuplicateName (409)!
    let err_other_name = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("other_lgbm_v1".into()),
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fb.id]),
                combine_config: ridge_cfg.clone(),
            },
        )
        .unwrap_err();
    assert!(matches!(
        err_other_name,
        FactorServiceError::DuplicateName { existing_id, .. } if existing_id == other_model.id
    ));

    // (b) Same name as ridge_model but DIFFERENT inputs ([fa, fc]) returns DuplicateName (409)!
    let err_diff_inputs = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("ridge_1d_f2_v1".into()),
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fc.id]),
                combine_config: ridge_cfg.clone(),
            },
        )
        .unwrap_err();
    assert!(matches!(
        err_diff_inputs,
        FactorServiceError::DuplicateName { existing_id, .. } if existing_id == ridge_model.id
    ));

    // (c) Same name as ridge_model with DIFFERENT config (equal_rank vs ridge) returns DuplicateName!
    let err_diff_cfg = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("ridge_1d_f2_v1".into()),
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fb.id]),
                combine_config: eq_with_pn,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err_diff_cfg,
        FactorServiceError::DuplicateName { existing_id, .. } if existing_id == ridge_model.id
    ));

    // (d) Direct lgbm::register colliding with ANOTHER model's name returns DuplicateName!
    let ridge_15_report = make_combine_report(
        &ridge_hash,
        "ridge_15bps",
        15.0,
        &[fa.clone(), fb.clone()],
        ridge_cfg.clone(),
    );
    let err_reg_other = store
        .create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("other_lgbm_v1"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fb.id],
                train_min_list_days: 60,
                input_factors: &snaps_ab,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &ridge_15_report,
            },
        )
        .unwrap_err();
    assert!(matches!(
        err_reg_other,
        FactorServiceError::DuplicateName { existing_id, .. } if existing_id == other_model.id
    ));

    // (e) dry_run AND create_study_combine_run with explicit SAME name "ridge_1d_f2_v1" SUCCEED!
    let same_name_input = CreateStudyCombineRunInput {
        target_name: Some("ridge_1d_f2_v1".into()),
        description: None,
        tags: Vec::new(),
        base_factor_id: None,
        factor_set_id: None,
        input_factor_ids: Some(vec![fa.id, fb.id]),
        combine_config: ridge_cfg_lgbm_diff,
    };
    let dry = store
        .dry_run_study_combine(Some(&study.id.to_string()), &same_name_input)
        .unwrap();
    assert_eq!(dry["valid"], true);
    let run = store
        .create_study_combine_run(Some(&study.id.to_string()), &same_name_input)
        .unwrap();
    assert_eq!(run.target_name.as_deref(), Some("ridge_1d_f2_v1"));

    // Completing the run cleanly reuses ridge_model itself with explicit same name!
    store.mark_study_combine_run_running(run.id).unwrap();
    let done = store
        .complete_study_combine_run(run.id, &ridge_15_report, &snaps_ab, &model_sha, None)
        .unwrap()
        .expect("same-name stale-fee combine run should complete");
    assert_eq!(done.result_factor_id, Some(ridge_model.id));

    // (f) After ridge_model has 15.0 bps eval, re-submitting with explicit same name returns DuplicateName (409)!
    let err_after = store
        .create_study_combine_run(Some(&study.id.to_string()), &same_name_input)
        .unwrap_err();
    assert!(matches!(
        err_after,
        FactorServiceError::DuplicateName { existing_id, .. } if existing_id == ridge_model.id
    ));

    // 3. Cross-study same-market name collision:
    //    Study 3 owns model "taken_in_3"; Study 1 has a stale 0.0 bps equal_rank model "eq_stale_s1".
    //    Resubmitting Study 1's stale equal_rank (even with train_window=123) using "taken_in_3" MUST
    //    return DuplicateName (409) BEFORE enqueueing and NEVER overwrite eq_stale_s1's eval pointer!
    let study_3 = create_study(store, "other_same_market_study", 0.0);
    for fac in [&fa, &fc] {
        store
            .attach_factor_to_study(study_3.id, fac.id, StudyFactorOrigin::Manual)
            .unwrap();
        store
            .save_factor_eval_in_study(
                study_3.id,
                Some(1),
                &fac.id.to_string(),
                &make_eval_report(&fac.expr_hash, &format!("s3_eval_{}", fac.id), 0.0, 1.1),
            )
            .unwrap();
    }
    let snaps_ac = make_snapshots(&[fa.clone(), fc.clone()]);
    let s3_report = make_combine_report(
        &"9".repeat(64),
        "s3_taken_0bps",
        0.0,
        &[fa.clone(), fc.clone()],
        eq_cfg_default.clone(),
    );
    let (taken_in_3, _) = store
        .create_lgbm_factor_in_study(
            study_3.id,
            CreateLgbmFactorInput {
                name: Some("taken_in_3"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fc.id],
                train_min_list_days: 60,
                input_factors: &snaps_ac,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &s3_report,
            },
        )
        .unwrap();

    // Seed stale 0.0 bps equal_rank model on Study 1 (inputs [fa, fc]).
    let eq_stale_hash = "0".repeat(64);
    let eq_stale_0 = make_combine_report(
        &eq_stale_hash,
        "s1_eq_stale_0bps",
        0.0,
        &[fa.clone(), fc.clone()],
        eq_cfg_default.clone(),
    );
    let (eq_stale_s1, old_eq_eval_id) = store
        .create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("eq_stale_s1"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fc.id],
                train_min_list_days: 60,
                input_factors: &snaps_ac,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &eq_stale_0,
            },
        )
        .unwrap();

    let mut eq_tw123 = eq_cfg_default.clone();
    eq_tw123.train_window = 123;
    let cross_name_input = CreateStudyCombineRunInput {
        target_name: Some("taken_in_3".into()),
        description: None,
        tags: Vec::new(),
        base_factor_id: None,
        factor_set_id: None,
        input_factor_ids: Some(vec![fa.id, fc.id]),
        combine_config: eq_tw123.clone(),
    };
    let runs_before = store
        .list_study_combine_runs(study.id, None, 20)
        .unwrap()
        .len();
    assert!(matches!(
        store.dry_run_study_combine(Some(&study.id.to_string()), &cross_name_input),
        Err(FactorServiceError::DuplicateName { existing_id, .. }) if existing_id == taken_in_3.id
    ));
    assert!(matches!(
        store.create_study_combine_run(Some(&study.id.to_string()), &cross_name_input),
        Err(FactorServiceError::DuplicateName { existing_id, .. }) if existing_id == taken_in_3.id
    ));
    assert_eq!(
        store
            .list_study_combine_runs(study.id, None, 20)
            .unwrap()
            .len(),
        runs_before,
        "cross-study duplicate name must not enqueue a combine run"
    );

    // Direct lgbm::register with cross-study taken name MUST also reject and leave eval pointer intact!
    let eq_stale_15 = make_combine_report(
        &eq_stale_hash,
        "s1_eq_stale_15bps",
        15.0,
        &[fa.clone(), fc.clone()],
        eq_cfg_default,
    );
    assert!(matches!(
        store.create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("taken_in_3"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[fa.id, fc.id],
                train_min_list_days: 60,
                input_factors: &snaps_ac,
                extra_factors: &[],
                model_blob_sha256: &model_sha,
                report: &eq_stale_15,
            },
        ),
        Err(FactorServiceError::DuplicateName { existing_id, .. }) if existing_id == taken_in_3.id
    ));
    let eq_detail_unchanged = store
        .get_factor_detail_in_study(Some(study.id), &eq_stale_s1.id.to_string())
        .unwrap();
    assert_eq!(eq_detail_unchanged.evals.len(), 1);
    assert_eq!(eq_detail_unchanged.evals[0].id, old_eq_eval_id);

    // Resubmitting Study 1's stale equal_rank with ITS OWN name ("eq_stale_s1") and train_window=123 SUCCEEDS!
    let own_name_eq_run = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("eq_stale_s1".into()),
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fc.id]),
                combine_config: eq_tw123.clone(),
            },
        )
        .unwrap();
    store
        .mark_study_combine_run_running(own_name_eq_run.id)
        .unwrap();
    let done_eq = store
        .complete_study_combine_run(
            own_name_eq_run.id,
            &eq_stale_15,
            &snaps_ac,
            &model_sha,
            None,
        )
        .unwrap()
        .expect("own-name stale equal_rank run should complete");
    assert_eq!(done_eq.result_factor_id, Some(eq_stale_s1.id));

    // Same-fee duplicate after upgrade returns 409 Conflict!
    assert!(matches!(
        store.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                tags: Vec::new(),
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fa.id, fc.id]),
                combine_config: eq_tw123,
            },
        ),
        Err(FactorServiceError::Conflict(ref msg)) if msg.contains(&format!("model #{}", eq_stale_s1.id))
    ));
}

#[test]
fn holdout_eval_pending_queries_and_status_respect_study_fee_bps() {
    let f = Fixture::new("holdout_fee");
    let store = &f.store;

    let mk_holdout_study = |name: &str, fee_bps: f64| {
        store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps,
                name,
                description: "holdout fee test",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "industry",
                exec_price: "open",
                segments: &[
                    StudySegmentInput {
                        name: "Train".into(),
                        start_date: "2020-01-02".into(),
                        end_date: Some("2023-12-29".into()),
                    },
                    StudySegmentInput {
                        name: "Holdout".into(),
                        start_date: "2024-01-02".into(),
                        end_date: Some("2024-12-31".into()),
                    },
                ],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::HoldoutAudit,
                        segment_seq: 2,
                    },
                ],
                ignore_discovery_watermark: true,
                holdout_policy: HoldoutCombinePolicy::default(),
                set_default: false,
            })
            .unwrap()
    };

    let model_sha = "8".repeat(64);
    let study_fee = mk_holdout_study("ho_fee15", 15.0);
    let fa = create_expr(store, study_fee.id, "ho_expr_a", "close");
    let fb = create_expr(store, study_fee.id, "ho_expr_b", "open");

    // Advance study_fee to holdout segment 2 after attaching factors in segment 1.
    let conn = Connection::open(store.path()).unwrap();
    conn.execute(
        "UPDATE studies SET current_segment_seq = 2 WHERE id = ?1",
        [study_fee.id],
    )
    .unwrap();
    // Seed accepted expr + accepted linear + accepted gru with ONLY stale 0.0 bps evals in segment 2.
    conn.execute(
        "UPDATE study_factors SET status = 'accepted' WHERE study_id = ?1 AND factor_id = ?2",
        params![study_fee.id, fa.id],
    )
    .unwrap();
    let lin_hash = "1".repeat(64);
    conn.execute(
        "INSERT INTO factors(market,name,description,expr_toml,expr_hash,kind,source,created_at,updated_at)
         VALUES('cn_a','ho_lin','',NULL,?1,'linear','combine','2024-01-01','2024-01-01')",
        [&lin_hash],
    )
    .unwrap();
    let lin_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO factor_combine_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,combine_config_json,input_factors_json,extra_factors_json,model_blob_sha256,folds_json,feature_importance_json,oos_predicted_cells,base_factor_id,factor_set_id)
         VALUES(?1,'all-stock','000300.SH',60,'2020-01-02','2023-12-29',?2,'[]','[]',?3,'[]','[]',10,NULL,NULL)",
        params![
            lin_id,
            serde_json::to_string(&CombineConfig {
                linear: Some(LinearTrainParams::default()),
                ..Default::default()
            })
            .unwrap(),
            &model_sha,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
         VALUES(?1,?2,'accepted','combined','2024-01-01','2024-01-01')",
        params![study_fee.id, lin_id],
    )
    .unwrap();

    let gru_hash = "2".repeat(64);
    conn.execute(
        "INSERT INTO factors(market,name,description,expr_toml,expr_hash,kind,source,created_at,updated_at)
         VALUES('cn_a','ho_gru','',NULL,?1,'gru','gru','2024-01-01','2024-01-01')",
        [&gru_hash],
    )
    .unwrap();
    let gru_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO factor_gru_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,gru_config_json,extra_factors_json,model_blob_sha256,folds_json,oos_predicted_cells,factor_set_id)
         VALUES(?1,'all-stock','000300.SH',60,'2020-01-02','2023-12-29','{}','[]',?2,'[]',10,NULL)",
        params![gru_id, &model_sha],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
         VALUES(?1,?2,'accepted','mined','2024-01-01','2024-01-01')",
        params![study_fee.id, gru_id],
    )
    .unwrap();

    // Insert stale 0.0 bps segment-2 evals for fa, lin_id, gru_id.
    for (fid, tag) in [(fa.id, "fa0"), (lin_id, "lin0"), (gru_id, "gru0")] {
        conn.execute(
            "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
             VALUES(?1,?2,'cn_a','1d',0.0,'2024-12-31','2024-01-02','2024-12-31',200,'all-stock','000300.SH',60,'industry','open',0.08,0,10000000.0,1,'{}',200,0.0,0.0,0.0,0.0,0.0,0,0.5,100.0,500.0,0,0.0,0,0,'{}','2024-12-31T00:00:00Z')",
            params![fid, format!("stale_{tag}")],
        )
        .unwrap();
        let eid = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,2,?3)",
            params![study_fee.id, fid, eid],
        )
        .unwrap();
    }

    // All holdout pending queries + holdout_eval_status must treat stale 0.0 bps evals as MISSING!
    assert_eq!(
        store
            .pending_accepted_single_factors(study_fee.id, 2)
            .unwrap()
            .into_iter()
            .map(|f| f.id)
            .collect::<Vec<_>>(),
        vec![fa.id]
    );
    assert_eq!(
        store
            .pending_lgbm_evaluations(study_fee.id, 2)
            .unwrap()
            .1
            .into_iter()
            .map(|(f, _)| f.id)
            .collect::<Vec<_>>(),
        vec![lin_id]
    );
    assert_eq!(
        store
            .pending_gru_evaluations(study_fee.id, 2)
            .unwrap()
            .1
            .into_iter()
            .map(|(f, _)| f.id)
            .collect::<Vec<_>>(),
        vec![gru_id]
    );
    let detail_stale = store.get_study_detail(&study_fee.id.to_string()).unwrap();
    let ho_stale = detail_stale.holdout_eval_status.unwrap();
    assert_eq!(ho_stale.evaluated_factor_count, 0);
    assert_eq!(ho_stale.evaluated_model_count, 0);
    assert!(
        store
            .enqueue_study_segment_eval(study_fee.id, 2)
            .unwrap()
            .is_some()
    );

    // Upgrade segment-2 evals to 15.0 bps -> all pending queries become empty & counts reflect evaluated!
    for (fid, hash, tag) in [
        (fa.id, fa.expr_hash.as_str(), "fa15"),
        (lin_id, lin_hash.as_str(), "lin15"),
        (gru_id, gru_hash.as_str(), "gru15"),
    ] {
        let mut rep = make_eval_report(hash, &format!("ho_{tag}"), 15.0, 1.5);
        rep.config.start_date = "2024-01-02".parse().unwrap();
        rep.config.end_date = "2024-12-31".parse().unwrap();
        store
            .save_factor_eval_in_study(study_fee.id, Some(2), &fid.to_string(), &rep)
            .unwrap();
    }
    assert!(
        store
            .pending_accepted_single_factors(study_fee.id, 2)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .pending_lgbm_evaluations(study_fee.id, 2)
            .unwrap()
            .1
            .is_empty()
    );
    assert!(
        store
            .pending_gru_evaluations(study_fee.id, 2)
            .unwrap()
            .1
            .is_empty()
    );
    let detail_done = store.get_study_detail(&study_fee.id.to_string()).unwrap();
    let ho_done = detail_done.holdout_eval_status.unwrap();
    assert_eq!(ho_done.evaluated_factor_count, 1);
    assert_eq!(ho_done.evaluated_model_count, 2);

    // Zero-fee holdout study: 0.0 bps eval is immediately counted as evaluated (zero regression).
    let study_zero = mk_holdout_study("ho_zero", 0.0);
    store
        .attach_factor_to_study(study_zero.id, fb.id, StudyFactorOrigin::Manual)
        .unwrap();
    conn.execute(
        "UPDATE studies SET current_segment_seq = 2 WHERE id = ?1",
        [study_zero.id],
    )
    .unwrap();
    conn.execute(
        "UPDATE study_factors SET status = 'accepted' WHERE study_id = ?1 AND factor_id = ?2",
        params![study_zero.id, fb.id],
    )
    .unwrap();
    let mut rep0 = make_eval_report(&fb.expr_hash, "ho_fb0", 0.0, 1.2);
    rep0.config.start_date = "2024-01-02".parse().unwrap();
    rep0.config.end_date = "2024-12-31".parse().unwrap();
    store
        .save_factor_eval_in_study(study_zero.id, Some(2), &fb.id.to_string(), &rep0)
        .unwrap();
    assert!(
        store
            .pending_accepted_single_factors(study_zero.id, 2)
            .unwrap()
            .is_empty()
    );
    let ho_zero = store
        .get_study_detail(&study_zero.id.to_string())
        .unwrap()
        .holdout_eval_status
        .unwrap();
    assert_eq!(ho_zero.evaluated_factor_count, 1);
}
