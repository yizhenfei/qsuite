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
    LinearTrainParams,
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

    // Passing existing factor name still returns DuplicateName cleanly (never 500).
    let dup_name_err = store
        .create_study_combine_run(
            Some(&study_fee.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("legacy_lin_v1".into()),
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
        dup_name_err,
        FactorServiceError::DuplicateName { existing_id, .. } if existing_id == legacy_model.id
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
        .write_tx(|tx| FactorService::prepare_combine_retry_in(tx, run.id))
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
            .write_tx(|tx| FactorService::prepare_combine_retry_in(tx, run.id))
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
