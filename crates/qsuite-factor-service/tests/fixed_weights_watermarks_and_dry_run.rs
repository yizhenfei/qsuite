use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateGruFactorInput, CreateLgbmFactorInput,
    CreateStudyCombineRunInput, CreateStudyFactorSetInput, CreateStudyInput, DuplicatePolicy,
    FactorCreateOrigin, FactorDefinition, FactorKind, FactorRecord, FactorService,
    FactorServiceError, FactorSetFilterSpec, FactorSetSourceKind, FactorSource, FactorStatus,
    GruExtraFactorSnapshot, LgbmInputFactorSnapshot, PhaseKind, StudyFactorOrigin,
    StudyPhaseBinding, StudyRecord, StudySegmentInput,
};
use qsuite_factor_types::combine::{
    CombineConfig, CombineFactorMeta, CombineReport, FeaturePreprocess, FoldSummary, LinearMethod,
    LinearTrainParams, MissingLegPolicy,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, ResearchMetrics,
};
use qsuite_factor_types::gru::{GruFoldSummary, GruTrainConfig};
use std::collections::BTreeMap;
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
        let dir =
            std::env::temp_dir().join(format!("qsuite-fw-wm-{tag}-{}-{seq}", std::process::id()));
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

fn make_eval_report(expr_hash: &str, cfg_hash: &str, fee_bps: f64) -> FactorEvalReport {
    let d1: TradeDate = "2020-01-02".parse().unwrap();
    let d2: TradeDate = "2020-06-30".parse().unwrap();
    FactorEvalReport {
        scope_coverage: None,
        expr_hash: expr_hash.into(),
        eval_config_hash: cfg_hash.into(),
        param_overrides_json: "{}".into(),
        config: EvalSummaryConfig {
            start_date: d1,
            end_date: d2,
            data_latest_date: d2,
            trading_days: 100,
            warmup_days: 0,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 0,
            neutralize: NeutralizeMode::None,
            exec_price: ExecPriceMode::Open,
            fee_bps,
            truncation: 0.0,
            decay: 0,
            booksize: 1.0,
            ic_horizon: 1,
            quantiles: false,
        },
        ic: IcSummary {
            periods: 100,
            mean: Some(0.05),
            std: Some(0.1),
            ir: Some(0.5),
            annualized_ir: Some(0.2),
            t_stat: Some(2.0),
            win_rate: Some(0.6),
        },
        rank_ic: IcSummary {
            periods: 100,
            mean: Some(0.06),
            std: Some(0.1),
            ir: Some(0.6),
            annualized_ir: Some(0.3),
            t_stat: Some(2.5),
            win_rate: Some(0.65),
        },
        portfolio: PortfolioMetrics {
            excess_pnl: 100_000.0,
            total_excess_return: 0.08,
            ann_excess_return: 0.15,
            ann_raw_return: 0.16,
            ann_excess_vol: Some(0.1),
            ir: Some(1.5),
            max_drawdown: -0.05,
            max_dd_days: 10,
            calmar: Some(3.0),
            win_days_ratio: 0.55,
            fitness: Some(1.2),
            avg_long_count: 10.0,
            avg_pool_count: 20.0,
            one_sided_turnover: Some(0.1),
            two_sided_turnover: Some(0.2),
            margin_bps: Some(10.0),
        },
        constraints: ConstraintStats::default(),
        quantiles: None,
        research: Some(ResearchMetrics::default()),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

fn create_expr_with_wm(
    store: &FactorService,
    study_id: i64,
    name: &str,
    expr: &str,
    wm: Option<&str>,
) -> FactorRecord {
    let toml = format!("[steps]\noutput = '{expr}'");
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, &toml).unwrap();
    let wm_date = wm.map(|s| s.parse::<TradeDate>().unwrap());
    let f = match store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some(name),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: wm_date },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    };
    store
        .attach_factor_to_study(study_id, f.id, StudyFactorOrigin::Manual)
        .unwrap();
    store
        .save_factor_eval_in_study(
            study_id,
            Some(1),
            &f.id.to_string(),
            &make_eval_report(&f.expr_hash, &format!("eval_{}", f.id), 15.0),
        )
        .unwrap();
    f
}

fn setup_study(store: &FactorService) -> StudyRecord {
    let segs = [StudySegmentInput {
        name: "train".into(),
        start_date: "2020-01-02".into(),
        end_date: Some("2020-06-30".into()),
    }];
    let phases = [
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorScreening,
            segment_seq: 1,
        },
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorCombine,
            segment_seq: 1,
        },
    ];
    store
        .create_study(CreateStudyInput {
            name: "wm-dry-run-study",
            market: "cn_a",
            bar_interval: "1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 15.0,
            segments: &segs,
            phases: &phases,
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: Default::default(),
        })
        .unwrap()
}

#[test]
fn gru_and_meta_combine_inherit_parent_discovery_watermark() {
    let fx = Fixture::new("gru-wm");
    let store = &fx.store;
    let study = setup_study(store);

    let e1 = create_expr_with_wm(
        store,
        study.id,
        "e1",
        "close / open - 1",
        Some("2020-01-20"),
    );
    let e2 = create_expr_with_wm(
        store,
        study.id,
        "e2",
        "(high - low) / close",
        Some("2020-02-20"),
    );
    let e3 = create_expr_with_wm(store, study.id, "e3", "(close - low) / close", None);

    // 1. Newly registered GRU inherits max parent discovery_end_date = 2020-02-20.
    let fs = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "gru-set".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![e1.id, e2.id]),
            },
        )
        .unwrap();
    let gru_cfg = GruTrainConfig::default();
    let gru_sha = "1".repeat(64);
    let gru_report = make_eval_report(&"a".repeat(64), "gru_eval_1", 15.0);
    let extras = vec![
        GruExtraFactorSnapshot {
            id: Some(e1.id),
            name: "e1".into(),
            expr_hash: e1.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: e1.expr_toml.clone().unwrap(),
        },
        GruExtraFactorSnapshot {
            id: Some(e2.id),
            name: "e2".into(),
            expr_hash: e2.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: e2.expr_toml.clone().unwrap(),
        },
    ];
    let folds = vec![GruFoldSummary {
        feature_neutralize: None,
        fold_index: 0,
        train_start: "2020-01-02".parse().unwrap(),
        train_end: "2020-03-02".parse().unwrap(),
        valid_start: None,
        valid_end: None,
        pred_start: "2020-03-03".parse().unwrap(),
        pred_end: "2020-06-30".parse().unwrap(),
        train_samples: 100,
        valid_samples: 0,
        pred_samples: 100,
        pool: None,
        seeds: vec![],
        slice_seq: None,
    }];
    let (gru_rec, _) = store
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_wm"),
            description: None,
            status: FactorStatus::Evaluated,
            source: FactorSource::Combine,
            mining_arena_id: None,
            job_id: None,
            study_id: Some(study.id),
            segment_seq: Some(1),
            model_blob_sha256: &gru_sha,
            factor_set_id: Some(fs.set.id),
            gru_config: &gru_cfg,
            extra_factors: &extras,
            folds: &folds,
            oos_predicted_cells: 100,
            report: &gru_report,
            fingerprint: None,
        })
        .unwrap();
    assert_eq!(gru_rec.kind, FactorKind::Gru);
    assert_eq!(
        gru_rec.discovery_end_date.as_deref(),
        Some("2020-02-20"),
        "GRU must inherit max discovery_end_date from its extra_factors"
    );

    // 2. Simulate a legacy pre-existing GRU row whose factors.discovery_end_date is NULL,
    //    then build a fixed_weights meta-combine over (legacy GRU + NULL-watermark e3).
    //    Meta-combine must STILL resolve transitive max watermark 2020-02-20 via factor_parents!
    rusqlite::Connection::open(fx.dir.join("factors.db"))
        .unwrap()
        .execute(
            "UPDATE factors SET discovery_end_date = NULL WHERE id = ?1",
            [gru_rec.id],
        )
        .unwrap();

    let fw_cfg = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(gru_rec.id, 0.7), (e3.id, 0.3)])),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };
    let meta_hash = "b".repeat(64);
    let meta_report = CombineReport {
        combo_hash: meta_hash.clone(),
        factors: vec![
            CombineFactorMeta {
                id: Some(gru_rec.id),
                name: "gru_wm".into(),
                expr_hash: gru_rec.expr_hash.clone(),
                warmup_days: 0,
            },
            CombineFactorMeta {
                id: Some(e3.id),
                name: "e3".into(),
                expr_hash: e3.expr_hash.clone(),
                warmup_days: 0,
            },
        ],
        extra_factors: vec![],
        combine_config: fw_cfg,
        eval: make_eval_report(&meta_hash, "meta_eval_1", 15.0),
        folds: vec![FoldSummary {
            feature_neutralize: None,
            fold_index: 0,
            train_start: "2020-01-02".parse().unwrap(),
            train_end: "2020-01-02".parse().unwrap(),
            valid_start: None,
            valid_end: None,
            pred_start: "2020-01-02".parse().unwrap(),
            pred_end: "2020-06-30".parse().unwrap(),
            train_samples: 0,
            valid_samples: 0,
            pred_samples: 100,
            pool: None,
            iterations_run: 1,
            best_iteration: 1,
            best_valid_loss: None,
            neutralize_fallbacks: 0,
            member_best_iterations: vec![],
            selected_alpha: None,
            active_features: Some(2),
            slice_seq: None,
        }],
        fold_models: vec![],
        feature_importance: vec![],
        oos_predicted_cells: 100,
    };
    let snaps = vec![
        LgbmInputFactorSnapshot {
            id: Some(gru_rec.id),
            name: "gru_wm".into(),
            expr_hash: gru_rec.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: String::new(),
        },
        LgbmInputFactorSnapshot {
            id: Some(e3.id),
            name: "e3".into(),
            expr_hash: e3.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: e3.expr_toml.clone().unwrap(),
        },
    ];
    let (meta_rec, _) = store
        .create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("meta_over_gru"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[gru_rec.id, e3.id],
                train_min_list_days: 0,
                input_factors: &snaps,
                extra_factors: &[],
                model_blob_sha256: &"2".repeat(64),
                report: &meta_report,
            },
        )
        .unwrap();
    assert_eq!(
        meta_rec.discovery_end_date.as_deref(),
        Some("2020-02-20"),
        "meta-combine must transitively inherit parent GRU watermark even when GRU row had NULL"
    );
}

#[test]
fn dry_run_and_submit_align_on_scaled_duplicate_and_invalid_tags() {
    let fx = Fixture::new("dry-run-align");
    let store = &fx.store;
    let study = setup_study(store);
    let e1 = create_expr_with_wm(store, study.id, "e1", "close / open - 1", None);
    let e2 = create_expr_with_wm(store, study.id, "e2", "(high - low) / close", None);

    let cfg1 = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(e1.id, 0.7), (e2.id, 0.3)])),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };
    // Invalid tag "a b" must fail on BOTH dry_run and create with InvalidInput (400).
    let bad_tag_input = CreateStudyCombineRunInput {
        target_name: Some("fw_bad_tag".into()),
        description: None,
        tags: vec!["a b".into()],
        base_factor_id: None,
        factor_set_id: None,
        input_factor_ids: None,
        combine_config: cfg1.clone(),
    };
    assert!(matches!(
        store.dry_run_study_combine(Some(&study.id.to_string()), &bad_tag_input),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        store.create_study_combine_run(Some(&study.id.to_string()), &bad_tag_input),
        Err(FactorServiceError::InvalidInput(_))
    ));

    // Create valid run with {e1: 0.7, e2: 0.3}.
    let ok_input = CreateStudyCombineRunInput {
        target_name: Some("fw_orig".into()),
        description: None,
        tags: vec!["meta".into()],
        base_factor_id: None,
        factor_set_id: None,
        input_factor_ids: None,
        combine_config: cfg1,
    };
    assert!(
        store
            .dry_run_study_combine(Some(&study.id.to_string()), &ok_input)
            .is_ok()
    );
    let _run = store
        .create_study_combine_run(Some(&study.id.to_string()), &ok_input)
        .unwrap();

    // New name with scaled-equivalent weights {e1: 1.4, e2: 0.6} must return Conflict (409)
    // on BOTH dry_run and create!
    let scaled_dup_input = CreateStudyCombineRunInput {
        target_name: Some("fw_new_name_scaled_dup".into()),
        description: None,
        tags: vec![],
        base_factor_id: None,
        factor_set_id: None,
        input_factor_ids: None,
        combine_config: CombineConfig {
            preprocess: FeaturePreprocess::CsZscore,
            linear: Some(LinearTrainParams {
                method: LinearMethod::FixedWeights,
                weights: Some(BTreeMap::from([(e1.id, 1.4), (e2.id, 0.6)])),
                missing_policy: MissingLegPolicy::Renormalize,
                ..Default::default()
            }),
            ..Default::default()
        },
    };
    assert!(matches!(
        store.dry_run_study_combine(Some(&study.id.to_string()), &scaled_dup_input),
        Err(FactorServiceError::Conflict(_))
    ));
    assert!(matches!(
        store.create_study_combine_run(Some(&study.id.to_string()), &scaled_dup_input),
        Err(FactorServiceError::Conflict(_))
    ));
}

#[test]
fn fixed_weights_validated_inputs_crypto_cycle_and_error_branches() {
    let fx = Fixture::new("fw-errors");
    let store = &fx.store;
    let study = setup_study(store);
    let e1 = create_expr_with_wm(store, study.id, "e1", "close / open - 1", None);
    let e2 = create_expr_with_wm(store, study.id, "e2", "(high - low) / close", None);
    let e3 = create_expr_with_wm(store, study.id, "e3", "(close - low) / close", None);
    let fs = store
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "s1".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![e1.id, e2.id]),
            },
        )
        .unwrap();

    let fw_cfg = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(e1.id, 0.6), (e2.id, 0.4)])),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };

    // 1. factor_set_id disallowed with fixed_weights.
    let err_fs = store.dry_run_study_combine(
        Some(&study.id.to_string()),
        &CreateStudyCombineRunInput {
            target_name: Some("fw_fs".into()),
            description: None,
            tags: vec![],
            base_factor_id: None,
            factor_set_id: Some(fs.set.id),
            input_factor_ids: None,
            combine_config: fw_cfg.clone(),
        },
    );
    assert!(matches!(err_fs, Err(FactorServiceError::InvalidInput(_))));

    // 2. Duplicate input_factor_ids rejected.
    let err_dup = store.dry_run_study_combine(
        Some(&study.id.to_string()),
        &CreateStudyCombineRunInput {
            target_name: Some("fw_dup_in".into()),
            description: None,
            tags: vec![],
            base_factor_id: None,
            factor_set_id: None,
            input_factor_ids: Some(vec![e1.id, e1.id]),
            combine_config: fw_cfg.clone(),
        },
    );
    assert!(matches!(err_dup, Err(FactorServiceError::InvalidInput(_))));

    // 3. Mismatched input_factor_ids vs weights keys rejected.
    let err_mismatch = store.dry_run_study_combine(
        Some(&study.id.to_string()),
        &CreateStudyCombineRunInput {
            target_name: Some("fw_mismatch".into()),
            description: None,
            tags: vec![],
            base_factor_id: None,
            factor_set_id: None,
            input_factor_ids: Some(vec![e1.id, e3.id]),
            combine_config: fw_cfg.clone(),
        },
    );
    assert!(matches!(
        err_mismatch,
        Err(FactorServiceError::InvalidInput(_))
    ));

    // 4. Factor not in study rejected.
    let err_missing = store.dry_run_study_combine(
        Some(&study.id.to_string()),
        &CreateStudyCombineRunInput {
            target_name: Some("fw_missing".into()),
            description: None,
            tags: vec![],
            base_factor_id: None,
            factor_set_id: None,
            input_factor_ids: None,
            combine_config: CombineConfig {
                preprocess: FeaturePreprocess::CsZscore,
                linear: Some(LinearTrainParams {
                    method: LinearMethod::FixedWeights,
                    weights: Some(BTreeMap::from([(e1.id, 0.5), (999_999, 0.5)])),
                    ..Default::default()
                }),
                ..Default::default()
            },
        },
    );
    assert!(matches!(
        err_missing,
        Err(FactorServiceError::InvalidInput(_))
    ));

    // 5. Crypto market rejects fixed_weights on both dry_run and create.
    let crypto_segs = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-01".into(),
        end_date: Some("2024-06-30".into()),
    }];
    let crypto_phases = [
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorScreening,
            segment_seq: 1,
        },
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorCombine,
            segment_seq: 1,
        },
    ];
    let crypto_study = store
        .create_study(CreateStudyInput {
            name: "crypto-fw-blocked",
            market: "crypto",
            bar_interval: "1h",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 5.0,
            segments: &crypto_segs,
            phases: &crypto_phases,
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: Default::default(),
        })
        .unwrap();
    let crypto_req = CreateStudyCombineRunInput {
        target_name: Some("fw_crypto".into()),
        description: None,
        tags: vec![],
        base_factor_id: None,
        factor_set_id: None,
        input_factor_ids: None,
        combine_config: fw_cfg.clone(),
    };
    assert!(matches!(
        store.dry_run_study_combine(Some(&crypto_study.id.to_string()), &crypto_req),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        store.create_study_combine_run(Some(&crypto_study.id.to_string()), &crypto_req),
        Err(FactorServiceError::InvalidInput(_))
    ));

    // 6. Non-existent parent rejected by create_lgbm_factor_in_study;
    //    cycle injected into factor_combine_specs rejected by meta_combine_depth_in & load_factor_source_spec!
    let make_meta = |hash: &str, name: &str, p1: i64, p2: i64, cfg: CombineConfig| {
        let report = CombineReport {
            combo_hash: hash.into(),
            factors: vec![
                CombineFactorMeta {
                    id: Some(p1),
                    name: "p1".into(),
                    expr_hash: "h1".into(),
                    warmup_days: 0,
                },
                CombineFactorMeta {
                    id: Some(p2),
                    name: "p2".into(),
                    expr_hash: "h2".into(),
                    warmup_days: 0,
                },
            ],
            extra_factors: vec![],
            combine_config: cfg,
            eval: make_eval_report(hash, &format!("ev_{name}"), 15.0),
            folds: vec![FoldSummary {
                feature_neutralize: None,
                fold_index: 0,
                train_start: "2020-01-02".parse().unwrap(),
                train_end: "2020-01-02".parse().unwrap(),
                valid_start: None,
                valid_end: None,
                pred_start: "2020-01-02".parse().unwrap(),
                pred_end: "2020-06-30".parse().unwrap(),
                train_samples: 0,
                valid_samples: 0,
                pred_samples: 10,
                pool: None,
                iterations_run: 1,
                best_iteration: 1,
                best_valid_loss: None,
                neutralize_fallbacks: 0,
                member_best_iterations: vec![],
                selected_alpha: None,
                active_features: Some(2),
                slice_seq: None,
            }],
            fold_models: vec![],
            feature_importance: vec![],
            oos_predicted_cells: 10,
        };
        let snaps = vec![
            LgbmInputFactorSnapshot {
                id: Some(p1),
                name: "p1".into(),
                expr_hash: "h1".into(),
                warmup_days: 0,
                expr_toml: String::new(),
            },
            LgbmInputFactorSnapshot {
                id: Some(p2),
                name: "p2".into(),
                expr_hash: "h2".into(),
                warmup_days: 0,
                expr_toml: e2.expr_toml.clone().unwrap(),
            },
        ];
        (report, snaps)
    };
    let (bad_rep, bad_snaps) = make_meta(&"d".repeat(64), "bad_p", 888_888, e2.id, fw_cfg.clone());
    assert!(matches!(
        store.create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("bad_parent_meta"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[888_888, e2.id],
                train_min_list_days: 0,
                input_factors: &bad_snaps,
                extra_factors: &[],
                model_blob_sha256: &"3".repeat(64),
                report: &bad_rep,
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));

    // Register valid meta m1(e1, e2), then corrupt its input_factors_json to self-reference m1
    // to exercise circular dependency guards in both meta_combine_depth_in and load_factor_source_spec!
    let (m1_rep, m1_snaps) = make_meta(&"e".repeat(64), "m1", e1.id, e2.id, fw_cfg.clone());
    let (m1, _) = store
        .create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("m1_cycle"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[e1.id, e2.id],
                train_min_list_days: 0,
                input_factors: &m1_snaps,
                extra_factors: &[],
                model_blob_sha256: &"4".repeat(64),
                report: &m1_rep,
            },
        )
        .unwrap();
    let self_cycle_json = serde_json::to_string(&vec![
        LgbmInputFactorSnapshot {
            id: Some(m1.id),
            name: "m1_cycle".into(),
            expr_hash: m1.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: String::new(),
        },
        LgbmInputFactorSnapshot {
            id: Some(e2.id),
            name: "e2".into(),
            expr_hash: e2.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: e2.expr_toml.clone().unwrap(),
        },
    ])
    .unwrap();
    rusqlite::Connection::open(fx.dir.join("factors.db"))
        .unwrap()
        .execute(
            "UPDATE factor_combine_specs SET input_factors_json = ?1 WHERE factor_id = ?2",
            rusqlite::params![self_cycle_json, m1.id],
        )
        .unwrap();
    assert!(matches!(
        store.dry_run_study_combine(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("over_cycle".into()),
                description: None,
                tags: vec![],
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: CombineConfig {
                    preprocess: FeaturePreprocess::CsZscore,
                    linear: Some(LinearTrainParams {
                        method: LinearMethod::FixedWeights,
                        weights: Some(BTreeMap::from([(m1.id, 0.5), (e3.id, 0.5)])),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(
        store
            .get_factor_source_spec_for_study_segment(m1.id, study.id, 1)
            .is_err()
    );
}

#[test]
fn fixed_weights_retry_missing_leg_and_fee_update_boundaries() {
    let fx = Fixture::new("fw-retry-fee");
    let store = &fx.store;
    let study = setup_study(store);
    let e1 = create_expr_with_wm(store, study.id, "rf_e1", "close / open - 1", None);
    let e2 = create_expr_with_wm(store, study.id, "rf_e2", "(high - low) / close", None);
    let e3 = create_expr_with_wm(store, study.id, "rf_e3", "volume / 1000", None);

    // Create a linear child model m1 on segment 1 under initial study fee_bps (15.0).
    let m1_cfg = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(e1.id, 0.5), (e2.id, 0.5)])),
            ..Default::default()
        }),
        ..Default::default()
    };
    let m1_hash = "7".repeat(64);
    let m1_report = CombineReport {
        combo_hash: m1_hash.clone(),
        factors: vec![
            CombineFactorMeta {
                id: Some(e1.id),
                name: "rf_e1".into(),
                expr_hash: e1.expr_hash.clone(),
                warmup_days: 0,
            },
            CombineFactorMeta {
                id: Some(e2.id),
                name: "rf_e2".into(),
                expr_hash: e2.expr_hash.clone(),
                warmup_days: 0,
            },
        ],
        extra_factors: vec![],
        combine_config: m1_cfg,
        eval: make_eval_report(&m1_hash, "ev_rf_m1", 15.0),
        folds: vec![FoldSummary {
            feature_neutralize: None,
            fold_index: 0,
            train_start: "2020-01-02".parse().unwrap(),
            train_end: "2020-01-02".parse().unwrap(),
            valid_start: None,
            valid_end: None,
            pred_start: "2020-01-02".parse().unwrap(),
            pred_end: "2020-06-30".parse().unwrap(),
            train_samples: 0,
            valid_samples: 0,
            pred_samples: 10,
            pool: None,
            iterations_run: 1,
            best_iteration: 1,
            best_valid_loss: None,
            neutralize_fallbacks: 0,
            member_best_iterations: vec![],
            selected_alpha: None,
            active_features: Some(2),
            slice_seq: None,
        }],
        fold_models: vec![],
        feature_importance: vec![],
        oos_predicted_cells: 10,
    };
    let (m1, _) = store
        .create_lgbm_factor_in_study(
            study.id,
            CreateLgbmFactorInput {
                name: Some("rf_m1"),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                parent_ids: &[e1.id, e2.id],
                train_min_list_days: 0,
                input_factors: &[
                    LgbmInputFactorSnapshot {
                        id: Some(e1.id),
                        name: "rf_e1".into(),
                        expr_hash: e1.expr_hash.clone(),
                        warmup_days: 0,
                        expr_toml: e1.expr_toml.clone().unwrap(),
                    },
                    LgbmInputFactorSnapshot {
                        id: Some(e2.id),
                        name: "rf_e2".into(),
                        expr_hash: e2.expr_hash.clone(),
                        warmup_days: 0,
                        expr_toml: e2.expr_toml.clone().unwrap(),
                    },
                ],
                extra_factors: &[],
                model_blob_sha256: &"b".repeat(64),
                report: &m1_report,
            },
        )
        .unwrap();

    // First verify matching-fee (15.0) duplicate is rejected as Conflict (409).
    let dup_req = CreateStudyCombineRunInput {
        target_name: Some("rf_m1_new_fee".into()),
        description: None,
        tags: vec![],
        base_factor_id: None,
        factor_set_id: None,
        input_factor_ids: None,
        combine_config: CombineConfig {
            preprocess: FeaturePreprocess::CsZscore,
            linear: Some(LinearTrainParams {
                method: LinearMethod::FixedWeights,
                weights: Some(BTreeMap::from([(e1.id, 0.5), (e2.id, 0.5)])),
                ..Default::default()
            }),
            ..Default::default()
        },
    };
    assert!(
        matches!(
            store.dry_run_study_combine(Some(&study.id.to_string()), &dup_req),
            Err(FactorServiceError::Conflict(_))
        ),
        "matching-fee fixed_weights duplicate must return Conflict"
    );

    // Simulate legacy/stale-fee eval (0.0 bps vs study 15.0 bps): same fixed_weights combo must now pass dry-run.
    rusqlite::Connection::open(fx.dir.join("factors.db"))
        .unwrap()
        .execute(
            "UPDATE factor_evals SET fee_bps = 0.0 WHERE factor_id = ?1",
            [m1.id],
        )
        .unwrap();
    let dry_after_fee = store.dry_run_study_combine(Some(&study.id.to_string()), &dup_req);
    assert!(
        dry_after_fee.is_ok(),
        "stale-fee fixed_weights combo should pass dry-run when only 0.0 bps eval exists under 15.0 bps study: {dry_after_fee:?}"
    );

    // Enqueue a meta fixed_weights run referencing (m1, e3), mark it failed, then test prepare_combine_retry_in.
    let run = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("rf_meta".into()),
                description: None,
                tags: vec![],
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: CombineConfig {
                    preprocess: FeaturePreprocess::CsZscore,
                    linear: Some(LinearTrainParams {
                        method: LinearMethod::FixedWeights,
                        weights: Some(BTreeMap::from([(m1.id, 0.7), (e3.id, 0.3)])),
                        missing_policy: MissingLegPolicy::Renormalize,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    store
        .record_study_combine_run_failure(run.id, "simulated worker disconnect", true)
        .unwrap();

    // Retry check succeeds while m1 is healthy.
    let retry_ok = store
        .write_tx(|tx| FactorService::prepare_combine_retry_in(tx, run.id, None))
        .unwrap();
    assert_eq!(retry_ok.0.as_deref(), Some("rf_meta"));

    // Corrupt m1's spec into a self-cycle -> prepare_combine_retry_in must fail closed with Conflict.
    let cycle_json = serde_json::to_string(&vec![
        LgbmInputFactorSnapshot {
            id: Some(m1.id),
            name: "rf_m1".into(),
            expr_hash: m1.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: String::new(),
        },
        LgbmInputFactorSnapshot {
            id: Some(e2.id),
            name: "rf_e2".into(),
            expr_hash: e2.expr_hash.clone(),
            warmup_days: 0,
            expr_toml: e2.expr_toml.clone().unwrap(),
        },
    ])
    .unwrap();
    rusqlite::Connection::open(fx.dir.join("factors.db"))
        .unwrap()
        .execute(
            "UPDATE factor_combine_specs SET input_factors_json = ?1 WHERE factor_id = ?2",
            rusqlite::params![cycle_json, m1.id],
        )
        .unwrap();
    let retry_err = store.write_tx(|tx| FactorService::prepare_combine_retry_in(tx, run.id, None));
    assert!(
        matches!(retry_err, Err(FactorServiceError::Conflict(_))),
        "broken/cyclic fixed_weights leg must be rejected as Conflict at retry time, got {retry_err:?}"
    );

    // Scaled decimal dedup across stored (4, 43) vs incoming (0.4, 4.3), (8, 86), and reverse (0.59, 0.81) vs (59, 81).
    let run_4_43 = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("rf_scale_4_43".into()),
                description: None,
                tags: vec![],
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: CombineConfig {
                    preprocess: FeaturePreprocess::CsZscore,
                    linear: Some(LinearTrainParams {
                        method: LinearMethod::FixedWeights,
                        weights: Some(BTreeMap::from([(e1.id, 4.0), (e3.id, 43.0)])),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    for (w1, w3) in [(8.0, 86.0), (0.4, 4.3), (4e-2, 4.3e-1)] {
        let dup_req = CreateStudyCombineRunInput {
            target_name: Some("rf_scale_dup".into()),
            description: None,
            tags: vec![],
            base_factor_id: None,
            factor_set_id: None,
            input_factor_ids: None,
            combine_config: CombineConfig {
                preprocess: FeaturePreprocess::CsZscore,
                linear: Some(LinearTrainParams {
                    method: LinearMethod::FixedWeights,
                    weights: Some(BTreeMap::from([(e1.id, w1), (e3.id, w3)])),
                    ..Default::default()
                }),
                ..Default::default()
            },
        };
        assert!(matches!(
            store.dry_run_study_combine(Some(&study.id.to_string()), &dup_req),
            Err(FactorServiceError::Conflict(_))
        ));
        assert!(matches!(
            store.create_study_combine_run(Some(&study.id.to_string()), &dup_req),
            Err(FactorServiceError::Conflict(_))
        ));
    }
    // Fail a second scaled run (0.59, 0.81), create an active (59, 81), and verify retry sees Conflict!
    let failed_59 = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("rf_scale_59_a".into()),
                description: None,
                tags: vec![],
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: CombineConfig {
                    preprocess: FeaturePreprocess::CsZscore,
                    linear: Some(LinearTrainParams {
                        method: LinearMethod::FixedWeights,
                        weights: Some(BTreeMap::from([(e2.id, 0.59), (e3.id, 0.81)])),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    store
        .record_study_combine_run_failure(failed_59.id, "failed before retry", true)
        .unwrap();
    let _active_59 = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("rf_scale_59_b".into()),
                description: None,
                tags: vec![],
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: CombineConfig {
                    preprocess: FeaturePreprocess::CsZscore,
                    linear: Some(LinearTrainParams {
                        method: LinearMethod::FixedWeights,
                        weights: Some(BTreeMap::from([(e2.id, 59.0), (e3.id, 81.0)])),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let retry_dup =
        store.write_tx(|tx| FactorService::prepare_combine_retry_in(tx, failed_59.id, None));
    assert!(
        matches!(retry_dup, Err(FactorServiceError::Conflict(_))),
        "retrying failed (0.59, 0.81) while active (59, 81) exists must Conflict, got {retry_dup:?}"
    );
    let _ = run_4_43;
}
