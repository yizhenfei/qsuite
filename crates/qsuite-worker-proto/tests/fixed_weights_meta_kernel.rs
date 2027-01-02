use qsuite_core::{
    Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityId,
    SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_data_engine::SharedDataEngine;
use qsuite_eval::{ComputePool, DedupPanelCache, EvalConfig, NeutralizeMode, UniverseSpec};
use qsuite_factor_types::combine::{
    CombineConfig, CombineModelKind, FeaturePreprocess, LinearMethod, LinearTrainParams,
    MAX_COMBINE_DEPTH, MissingLegPolicy,
};
use qsuite_store::DataStore;
use qsuite_worker_proto::{
    BlobAttachmentBuilder, BlobRef, ComputeKernel, ComputeRequest, ComputeResponse,
    EvalCombineRequest, EvalGruRequest, EvalGruResponse, GruEvalTask, MasterToWorker,
    PROTOCOL_VERSION, ProtoError, RunCombineRequest, WireCombineInputFactor, WireCombineLeg,
    WireFactorSource,
};
#[cfg(feature = "backtest")]
use qsuite_worker_proto::{ExportFactorScoresRequest, ExportScoreFormat};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::AtomicBool},
};
use tempfile::TempDir;

fn synthetic_market() -> (TempDir, DataStore, Vec<TradeDate>) {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(2020, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<_> = (0..90)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i / 5) * 2).unwrap())
        .collect();
    let index: SecurityId = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Bench", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let p = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
        })
        .collect();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    for col in 0..8u32 {
        let id: SecurityId = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "S", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let open = 100 + col * 5 + (row as u32) * (col + 1) % 37;
            let close = open + (col % 4) + ((row as u32 + col) % 3);
            let volume = 1000 + (col + 1) * 50 + (row as u32) * 10;
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open.into(),
                high: (close + 1).into(),
                low: open.into(),
                close: close.into(),
                pre_close: open.into(),
                volume: i64::from(volume),
                amount: ((open + close) * volume / 2).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    let mut cal_dates = vec!["1990-12-19".parse::<TradeDate>().unwrap()];
    cal_dates.extend(dates.iter().copied());
    store
        .publish_trading_calendar(&TradingCalendar::new(cal_dates).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    (dir, store, dates)
}

#[test]
fn protocol_v51_heterogeneous_meta_combine_eval_export_corr_and_depth_guard() {
    assert_eq!(PROTOCOL_VERSION, 59);
    let (_dir, store, dates) = synthetic_market();
    #[cfg(feature = "backtest")]
    let manifest_id = qsuite_data_engine::DataEngine::new(store.clone())
        .verify_pinned_manifest()
        .unwrap()
        .as_str()
        .to_owned();
    let shared = Arc::new(SharedDataEngine::new(store));
    let kernel = ComputeKernel::new(
        shared,
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::new(0)),
    );
    let stop = AtomicBool::new(false);
    let bench: SecurityId = "000300.SH".parse().unwrap();
    let start = dates[20];
    let end = dates[75];
    let mut eval_template = EvalConfig::new(start);
    eval_template.end = Some(end);
    eval_template.universe = UniverseSpec::AllStock;
    eval_template.benchmark = Some(bench);
    eval_template.min_list_days = 0;
    eval_template.neutralize = Some(NeutralizeMode::None);
    eval_template.fee_bps = 15.0;

    let expr1 = "[steps]\noutput = 'close / open - 1'".to_string();
    let expr2 = "[steps]\noutput = 'volume / ts_mean(volume, 5) - 1'".to_string();
    let expr3 = "[steps]\noutput = '(high - low) / close'".to_string();

    // 1. Train base linear model (winsor_zscore) from expr1 + expr2.
    let base_cfg = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::WinsorZscore,
            ..Default::default()
        }),
        ..Default::default()
    };
    let base_req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: Some(end),
        eval_template: eval_template.clone(),
        combine_config: base_cfg,
        inputs: vec![
            WireCombineInputFactor {
                id: Some(1),
                name: "f1".into(),
                expr_toml: expr1.clone(),
            },
            WireCombineInputFactor {
                id: Some(2),
                name: "f2".into(),
                expr_toml: expr2.clone(),
            },
        ],
        extra_inputs: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        leg_sources: vec![],
        blobs: vec![],
    });
    let ComputeResponse::CombineCompleted(base_out) = kernel.execute(base_req, &stop).unwrap()
    else {
        panic!("expected CombineCompleted for base linear model");
    };
    let base_model_bytes = base_out.model_blob.bytes(&base_out.blobs).unwrap().to_vec();

    // 2. Build heterogeneous Level-1 meta-combine: base linear model (id=10) + expr3 (id=3).
    let mut meta1_builder = BlobAttachmentBuilder::new();
    let base_blob_ref = meta1_builder
        .attach_bytes(&base_out.model_sha256, &base_model_bytes)
        .unwrap();
    let base_wire_source = WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 0,
        input_exprs: vec![expr1.clone(), expr2.clone()],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![],
        model_sha256: base_out.model_sha256.clone(),
        model_blob: base_blob_ref,
    };
    let expr3_source = WireFactorSource::Expr {
        expr_toml: expr3.clone(),
    };
    let meta1_cfg = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(10, 0.65), (3, 0.35)])),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };
    let meta1_req = RunCombineRequest {
        segment_start: start,
        segment_end: Some(end),
        eval_template: eval_template.clone(),
        combine_config: meta1_cfg.clone(),
        inputs: vec![],
        extra_inputs: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        leg_sources: vec![
            WireCombineLeg {
                factor_id: 10,
                name: "base_linear".into(),
                expr_hash: base_out.report.combo_hash.clone(),
                warmup_days: 5,
                source: base_wire_source.clone(),
            },
            WireCombineLeg {
                factor_id: 3,
                name: "f3".into(),
                expr_hash: "3".repeat(64),
                warmup_days: 0,
                source: expr3_source.clone(),
            },
        ],
        blobs: meta1_builder.into_bytes(),
    };

    // Verify MasterToWorker binary frame round-trip preserves RunCombine blobs.
    let encoded_frame = MasterToWorker::Request {
        req_id: 42,
        manifest_id: None,
        estimated_core_secs: None,
        payload: ComputeRequest::RunCombine(meta1_req.clone()),
    }
    .encode()
    .unwrap();
    let MasterToWorker::Request {
        payload: ComputeRequest::RunCombine(decoded_req),
        ..
    } = MasterToWorker::decode(&encoded_frame).unwrap()
    else {
        panic!("expected decoded RunCombine");
    };
    assert_eq!(decoded_req.blobs.len(), meta1_req.blobs.len());
    assert!(!ComputeRequest::RunCombine(decoded_req.clone()).requires_lightgbm());

    // Execute Level-1 meta-combine on kernel.
    let ComputeResponse::CombineCompleted(meta1_out) = kernel
        .execute(ComputeRequest::RunCombine(decoded_req), &stop)
        .unwrap()
    else {
        panic!("expected CombineCompleted for meta1");
    };
    assert_eq!(meta1_out.report.eval.config.fee_bps, 15.0);
    assert!(meta1_out.report.oos_predicted_cells > 0);
    let meta1_model_bytes = meta1_out
        .model_blob
        .bytes(&meta1_out.blobs)
        .unwrap()
        .to_vec();

    // 3. EvalCombine on meta1 reproduces identical OOS evaluation metrics.
    let mut eval_builder = BlobAttachmentBuilder::new();
    let b_ref = eval_builder
        .attach_bytes(&base_out.model_sha256, &base_model_bytes)
        .unwrap();
    let m1_ref = eval_builder
        .attach_bytes(&meta1_out.model_sha256, &meta1_model_bytes)
        .unwrap();
    let mut leg0_rebased = base_wire_source.clone();
    if let WireFactorSource::Combine { model_blob, .. } = &mut leg0_rebased {
        *model_blob = b_ref;
    }
    let eval_req = ComputeRequest::EvalCombine(EvalCombineRequest {
        diagnose_cne5: false,
        scope_parent: None,
        segment_start: start,
        segment_end: Some(end),
        eval_template: eval_template.clone(),
        factor_expr_hash: meta1_out.report.combo_hash.clone(),
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![leg0_rebased.clone(), expr3_source.clone()],
        fold_count: Some(1),
        model_sha256: meta1_out.model_sha256.clone(),
        model_blob: m1_ref,
        blobs: eval_builder.into_bytes(),
    });
    let ComputeResponse::CombineEvaluated(eval_out) = kernel.execute(eval_req, &stop).unwrap()
    else {
        panic!("expected CombineEvaluated");
    };
    assert!(
        (eval_out.report.portfolio.ir.unwrap_or(0.0)
            - meta1_out.report.eval.portfolio.ir.unwrap_or(0.0))
        .abs()
            < 1e-10
    );

    // 4. ExportFactorScores directly consumes WireFactorSource::Combine with leg_sources.
    let mut exp_builder = BlobAttachmentBuilder::new();
    let exp_b_ref = exp_builder
        .attach_bytes(&base_out.model_sha256, &base_model_bytes)
        .unwrap();
    let exp_m1_ref = exp_builder
        .attach_bytes(&meta1_out.model_sha256, &meta1_model_bytes)
        .unwrap();
    let mut exp_leg0 = base_wire_source;
    if let WireFactorSource::Combine { model_blob, .. } = &mut exp_leg0 {
        *model_blob = exp_b_ref;
    }
    let meta1_wire_source = WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 0,
        input_exprs: vec![],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![exp_leg0, expr3_source.clone()],
        model_sha256: meta1_out.model_sha256.clone(),
        model_blob: exp_m1_ref,
    };
    let exp_blobs = exp_builder.into_bytes();
    #[cfg(feature = "backtest")]
    {
        let exp_req = ComputeRequest::ExportFactorScores(Box::new(ExportFactorScoresRequest {
            blobs: exp_blobs.clone(),
            market_manifest: manifest_id,
            window_start: start,
            window_end: end,
            export_start: dates[25],
            export_end: dates[35],
            study_universe: UniverseSpec::AllStock,
            study_benchmark: Some(bench),
            study_min_list_days: 0,
            source: meta1_wire_source.clone(),
            top_k: 4,
            bottom_k: 4,
            format: ExportScoreFormat::Csv,
        }));
        let ComputeResponse::FactorScoresExported(exp_out) =
            kernel.execute(exp_req, &stop).unwrap()
        else {
            panic!("expected FactorScoresExported");
        };
        assert!(exp_out.row_count > 0);
        assert!(exp_out.day_count > 0);
    }

    // 5. FactorCorr (EvalGru::CorrMatrix) directly consumes meta1 WireFactorSource.
    let corr_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval_template,
        fp: Default::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(100, meta1_wire_source.clone())],
            targets: vec![(3, expr3_source)],
        },
        blobs: exp_blobs,
    });
    let ComputeResponse::EvalGru(corr_out) = kernel.execute(corr_req, &stop).unwrap() else {
        panic!("expected EvalGru CorrMatrix response");
    };
    let EvalGruResponse::CorrPairs(pairs) = *corr_out else {
        panic!("expected CorrPairs");
    };
    assert_eq!(pairs.len(), 1);
    assert!(
        pairs[0]
            .mean_rank_corr
            .expect("finite correlation")
            .is_finite()
    );

    // 6. Nesting depth > MAX_COMBINE_DEPTH is strictly rejected by validate_combine_projection.
    let mut deep = meta1_wire_source;
    for _ in 0..MAX_COMBINE_DEPTH {
        deep = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsZscore,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: Some(3.0),
            train_universe: UniverseSpec::AllStock,
            train_benchmark: bench,
            train_min_list_days: 0,
            input_exprs: vec![],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![
                deep.clone(),
                WireFactorSource::Expr {
                    expr_toml: expr1.clone(),
                },
            ],
            model_sha256: "0".repeat(64),
            model_blob: BlobRef { offset: 0, len: 0 },
        };
    }
    assert!(deep.max_combine_depth() > MAX_COMBINE_DEPTH);
    assert!(matches!(
        deep.validate_combine_projection(),
        Err(ProtoError::Invalid(_))
    ));
}

#[test]
fn attach_dedup_blob_rejects_inconsistent_bytes_for_same_sha() {
    let mut blobs = Vec::new();
    let mut idx = std::collections::HashMap::new();
    let sha = "a".repeat(64);
    let r1 = qsuite_worker_proto::attach_dedup_blob(&mut blobs, &mut idx, &sha, b"model").unwrap();
    let r2 = qsuite_worker_proto::attach_dedup_blob(&mut blobs, &mut idx, &sha, b"model").unwrap();
    assert_eq!(r1, r2);
    let err =
        qsuite_worker_proto::attach_dedup_blob(&mut blobs, &mut idx, &sha, b"modex").unwrap_err();
    assert!(matches!(err, ProtoError::Invalid(_)));
}

#[test]
fn run_combine_vs_eval_combine_two_layer_ema_bit_exact_parity_and_warmup() {
    let (_dir, store, dates) = synthetic_market();
    let shared = Arc::new(SharedDataEngine::new(store));
    let kernel = ComputeKernel::new(
        shared,
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::default()),
    );
    let stop = AtomicBool::new(false);
    let bench: SecurityId = "000300.SH".parse().unwrap();
    let start = dates[15];
    let end = dates[75];
    let mut eval_template = EvalConfig::new(start);
    eval_template.end = Some(end);
    eval_template.universe = UniverseSpec::AllStock;
    eval_template.benchmark = Some(bench);
    eval_template.min_list_days = 0;
    eval_template.neutralize = Some(NeutralizeMode::None);
    eval_template.fee_bps = 15.0;

    let expr1 = "[steps]\noutput = 'close / open - 1'".to_string();
    let expr2 = "[steps]\noutput = 'volume / ts_mean(volume, 5) - 1'".to_string(); // warmup = 4
    let expr3 = "[steps]\noutput = '(high - low) / close'".to_string();

    // Layer 1: winsor_zscore with signal_ema_halflife = 2.0.
    let wz_cfg = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        signal_ema_halflife: Some(2.0),
        linear: Some(LinearTrainParams {
            method: LinearMethod::WinsorZscore,
            ..Default::default()
        }),
        ..Default::default()
    };
    let wz_req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: Some(end),
        eval_template: eval_template.clone(),
        combine_config: wz_cfg.clone(),
        inputs: vec![
            WireCombineInputFactor {
                id: Some(1),
                name: "f1".into(),
                expr_toml: expr1.clone(),
            },
            WireCombineInputFactor {
                id: Some(2),
                name: "f2".into(),
                expr_toml: expr2.clone(),
            },
        ],
        extra_inputs: vec![],
        leg_sources: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        blobs: vec![],
    });
    let ComputeResponse::CombineCompleted(wz_out) = kernel.execute(wz_req, &stop).unwrap() else {
        panic!("expected CombineCompleted");
    };

    // Layer 2: fixed_weights (0.65 / 0.35, renormalize) with signal_ema_halflife = 2.0.
    let mut b1 = BlobAttachmentBuilder::new();
    let wz_ref = b1
        .attach_bytes(&wz_out.model_sha256, &wz_out.blobs)
        .unwrap();
    let wz_source = WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: Some(2.0),
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 0,
        input_exprs: vec![expr1, expr2],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![],
        model_sha256: wz_out.model_sha256.clone(),
        model_blob: wz_ref,
    };
    let expr3_source = WireFactorSource::Expr { expr_toml: expr3 };
    let fw_cfg = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        signal_ema_halflife: Some(2.0),
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(10, 0.65), (3, 0.35)])),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };
    let run_req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: Some(end),
        eval_template: eval_template.clone(),
        combine_config: fw_cfg.clone(),
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![
            WireCombineLeg {
                factor_id: 10,
                name: "wz".into(),
                expr_hash: wz_out.report.combo_hash.clone(),
                warmup_days: 4,
                source: wz_source.clone(),
            },
            WireCombineLeg {
                factor_id: 3,
                name: "e3".into(),
                expr_hash: "e3_h".into(),
                warmup_days: 0,
                source: expr3_source.clone(),
            },
        ],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        blobs: b1.into_bytes(),
    });
    let ComputeResponse::CombineCompleted(run_out) = kernel.execute(run_req, &stop).unwrap() else {
        panic!("expected CombineCompleted");
    };

    // EvalCombine on the exact same eval_template must match RunCombine bit-for-bit on
    // warmup_days (=4) and all evaluation metrics (e.g. top5 IR / rank_ic / portfolio IR).
    let mut b2 = BlobAttachmentBuilder::new();
    let wz_ref2 = b2
        .attach_bytes(&wz_out.model_sha256, &wz_out.blobs)
        .unwrap();
    let fw_ref2 = b2
        .attach_bytes(&run_out.model_sha256, &run_out.blobs)
        .unwrap();
    let wz_source2 = match wz_source {
        WireFactorSource::Combine {
            model_kind,
            preprocess,
            sampling,
            signal_ema_halflife,
            post_neutralize,
            feature_neutralize,
            winsor_clip_sigma,
            train_universe,
            train_benchmark,
            train_min_list_days,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            leg_sources,
            model_sha256,
            ..
        } => WireFactorSource::Combine {
            model_kind,
            preprocess,
            sampling,
            signal_ema_halflife,
            post_neutralize,
            feature_neutralize,
            winsor_clip_sigma,
            train_universe,
            train_benchmark,
            train_min_list_days,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            leg_sources,
            model_sha256,
            model_blob: wz_ref2,
        },
        _ => unreachable!(),
    };
    let eval_req = ComputeRequest::EvalCombine(EvalCombineRequest {
        diagnose_cne5: false,
        scope_parent: None,
        segment_start: start,
        segment_end: Some(end),
        eval_template,
        factor_expr_hash: run_out.report.combo_hash.clone(),
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: Some(2.0),
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![wz_source2, expr3_source],
        fold_count: Some(1),
        model_sha256: run_out.model_sha256.clone(),
        model_blob: fw_ref2,
        blobs: b2.into_bytes(),
    });
    let ComputeResponse::CombineEvaluated(eval_out) = kernel.execute(eval_req, &stop).unwrap()
    else {
        panic!("expected CombineEvaluated");
    };
    assert!(run_out.report.eval.config.warmup_days >= 4);
    assert_eq!(
        run_out.report.eval.config.warmup_days,
        eval_out.report.config.warmup_days
    );
    assert_eq!(
        run_out.report.eval.portfolio.ir.map(f64::to_bits),
        eval_out.report.portfolio.ir.map(f64::to_bits),
        "RunCombine vs EvalCombine portfolio IR mismatch"
    );
    assert_eq!(
        run_out.report.eval.rank_ic.mean.map(f64::to_bits),
        eval_out.report.rank_ic.mean.map(f64::to_bits),
        "RunCombine vs EvalCombine rank_ic.mean mismatch"
    );
    assert_eq!(
        run_out
            .report
            .eval
            .research
            .as_ref()
            .and_then(|r| r.top5_ir_5d)
            .map(f64::to_bits),
        eval_out
            .report
            .research
            .as_ref()
            .and_then(|r| r.top5_ir_5d)
            .map(f64::to_bits),
        "RunCombine vs EvalCombine top5_ir_5d mismatch"
    );
}

#[test]
fn fixed_weights_memory_scales_with_leg_count_and_work_units_is_one() {
    let start: TradeDate = "2020-01-02".parse().unwrap();
    let end: TradeDate = "2020-06-30".parse().unwrap();
    let make_req = |n_legs: usize| {
        let mut weights = BTreeMap::new();
        let mut legs = Vec::with_capacity(n_legs);
        for i in 1..=n_legs {
            weights.insert(i as i64, 1.0);
            legs.push(WireCombineLeg {
                factor_id: i as i64,
                name: format!("f{i}"),
                expr_hash: format!("h{i}"),
                warmup_days: 0,
                source: WireFactorSource::Expr {
                    expr_toml: "[steps]\noutput = 'close / open - 1'".into(),
                },
            });
        }
        RunCombineRequest {
            segment_start: start,
            segment_end: Some(end),
            eval_template: EvalConfig::new(start),
            combine_config: CombineConfig {
                preprocess: FeaturePreprocess::CsZscore,
                linear: Some(LinearTrainParams {
                    method: LinearMethod::FixedWeights,
                    weights: Some(weights),
                    ..Default::default()
                }),
                ..Default::default()
            },
            inputs: vec![],
            extra_inputs: vec![],
            leg_sources: legs,
            factor_set_slices: vec![],
            fold_index_offset: 0,
            blobs: vec![],
        }
    };
    let req2 = make_req(2);
    let req256 = make_req(256);
    assert_eq!(
        ComputeRequest::RunCombine(req2.clone()).estimated_units(),
        1
    );
    assert_eq!(
        ComputeRequest::RunCombine(req256.clone()).estimated_units(),
        1
    );
    let safe_limit = 8 * 1024 * 1024 * 1024_u64;
    let est2 = req2.estimate_resources(1000, 5000, safe_limit);
    let est256 = req256.estimate_resources(1000, 5000, safe_limit);
    assert!(
        est256.private_bytes > est2.private_bytes * 50,
        "256-leg estimate ({}) must scale linearly above 2-leg estimate ({})",
        est256.private_bytes,
        est2.private_bytes
    );
}

#[test]
fn protocol_pack_affinity_rebase_verify_and_eval_memory_coverage() {
    use qsuite_factor_types::combine::{
        PostNeutralizeConfig, PostNeutralizeControls, PostNeutralizeStyle,
    };
    use qsuite_factor_types::{BlobSha256, FactorSourceSpec};

    let bench: SecurityId = "000300.SH".parse().unwrap();
    let start: TradeDate = "2020-01-02".parse().unwrap();
    let end: TradeDate = "2020-06-30".parse().unwrap();
    let mut builder = BlobAttachmentBuilder::new();
    let b_lgbm = b"lgbm-bytes";
    let b_gru = b"gru-bytes";
    let b_meta = b"meta-bytes";
    let sha_lgbm = qsuite_worker_proto::sha256_hex(b_lgbm);
    let sha_gru = qsuite_worker_proto::sha256_hex(b_gru);
    let sha_meta = qsuite_worker_proto::sha256_hex(b_meta);
    let ref_lgbm = builder.attach_bytes(&sha_lgbm, b_lgbm).unwrap();
    let ref_gru = builder.attach_bytes(&sha_gru, b_gru).unwrap();
    let ref_meta = builder.attach_bytes(&sha_meta, b_meta).unwrap();
    let src_blobs = builder.into_bytes();

    let lgbm_leg = WireFactorSource::Combine {
        model_kind: CombineModelKind::Lgbm,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: Some(2.0),
        feature_neutralize: None,
        post_neutralize: Some(PostNeutralizeConfig {
            style: PostNeutralizeStyle::Vol,
            lookback_days: 10,
            strength: 0.5,
            controls: PostNeutralizeControls::None,
        }),
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 0,
        input_exprs: vec!["[steps]\noutput = 'close / open - 1'".into()],
        extra_exprs: vec!["[steps]\noutput = '(high - low) / close'".into()],
        ts_norm_window: Some(20),
        ts_zscore_col_indices: vec![0],
        leg_sources: vec![],
        model_sha256: sha_lgbm.clone(),
        model_blob: ref_lgbm,
    };
    let gru_leg = WireFactorSource::Gru {
        spec_hash: "g_spec".into(),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 0,
        gru_config: Default::default(),
        extra_factors: vec![WireCombineInputFactor {
            id: Some(1),
            name: "e".into(),
            expr_toml: "[steps]\noutput = 'close / open - 1'".into(),
        }],
        model_sha256: sha_gru.clone(),
        model_blob: ref_gru,
    };
    let meta = WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: Some(2.0),
        feature_neutralize: None,
        post_neutralize: Some(PostNeutralizeConfig {
            style: PostNeutralizeStyle::Vol,
            lookback_days: 10,
            strength: 0.5,
            controls: PostNeutralizeControls::None,
        }),
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 0,
        input_exprs: vec![],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![
            lgbm_leg,
            gru_leg,
            WireFactorSource::Expr {
                expr_toml: "[steps]\noutput = '(high - low) / close'".into(),
            },
        ],
        model_sha256: sha_meta.clone(),
        model_blob: ref_meta,
    };

    // requires_lightgbm, has_gru, collect_model_blobs, rebase_blobs, verify_attachments
    assert!(meta.requires_lightgbm());
    assert!(meta.has_gru());
    meta.verify_attachments(&src_blobs).unwrap();
    let mut collected = Vec::new();
    meta.collect_model_blobs(&mut |sha, br| collected.push((sha.to_owned(), br)));
    assert_eq!(collected.len(), 3);

    let mut dst_blobs = Vec::new();
    let mut dst_index = std::collections::HashMap::new();
    let rebased = meta
        .rebase_blobs(&src_blobs, &mut dst_blobs, &mut dst_index)
        .unwrap();
    rebased.verify_attachments(&dst_blobs).unwrap();

    // ComputeRequest::requires_lightgbm + MasterToWorker::attachments for RunCombine & EvalCombine.
    let run_req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: Some(end),
        eval_template: EvalConfig::new(start),
        combine_config: CombineConfig {
            preprocess: FeaturePreprocess::CsZscore,
            linear: Some(LinearTrainParams {
                method: LinearMethod::FixedWeights,
                weights: Some(BTreeMap::from([(1, 0.5), (2, 0.5)])),
                ..Default::default()
            }),
            ..Default::default()
        },
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![WireCombineLeg {
            factor_id: 1,
            name: "m".into(),
            expr_hash: "h".into(),
            warmup_days: 0,
            source: rebased.clone(),
        }],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        blobs: dst_blobs.clone(),
    });
    assert!(run_req.requires_lightgbm());
    let msg = MasterToWorker::Request {
        req_id: 1,
        manifest_id: None,
        estimated_core_secs: None,
        payload: run_req,
    };
    let encoded = msg.encode().unwrap();
    let decoded = MasterToWorker::decode(&encoded).unwrap();
    let MasterToWorker::Request {
        payload: ComputeRequest::RunCombine(decoded_req),
        ..
    } = decoded
    else {
        panic!("expected decoded RunCombine");
    };
    assert_eq!(decoded_req.blobs, dst_blobs);

    let eval_req = ComputeRequest::EvalCombine(EvalCombineRequest {
        diagnose_cne5: false,
        scope_parent: None,
        segment_start: start,
        segment_end: Some(end),
        eval_template: EvalConfig::new(start),
        factor_expr_hash: "h".into(),
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![rebased.clone()],
        fold_count: Some(1),
        model_sha256: sha_meta,
        model_blob: ref_meta,
        blobs: dst_blobs.clone(),
    });
    assert!(eval_req.requires_lightgbm());

    // affinity_scope on ExportFactorScoresRequest & RunBacktestRequest with multi-leg Combine.
    let exp_req = qsuite_worker_proto::ExportFactorScoresRequest {
        blobs: vec![],
        market_manifest: "m1".into(),
        window_start: start,
        window_end: end,
        export_start: start,
        export_end: end,
        study_universe: UniverseSpec::AllStock,
        study_benchmark: Some(bench),
        study_min_list_days: 0,
        source: rebased.clone(),
        top_k: 5,
        bottom_k: 5,
        format: qsuite_worker_proto::ExportScoreFormat::Csv,
    };
    assert!(exp_req.affinity_scope().starts_with("bt:"));

    let bt_req = qsuite_worker_proto::RunBacktestRequest {
        plugin_sha256: "0".repeat(64),
        plugin_target_abi: Default::default(),
        plugin_blob: None,
        blobs: vec![],
        start_date: start,
        end_date: Some(end),
        lookback_days: 10,
        study_universe: UniverseSpec::AllStock,
        study_benchmark: Some(bench),
        study_min_list_days: 0,
        benchmark: Some(bench),
        stamp_duty: "0.001".into(),
        dividend_tax: "0".into(),
        initial_cash: Decimal::from(1_000_000),
        subportfolios: vec![],
        future_margin_rate: Decimal::ZERO,
        future_maintenance_margin_rate: Decimal::ZERO,
        future_open_commission_rate: Decimal::ZERO,
        future_close_yesterday_commission_rate: Decimal::ZERO,
        future_close_today_commission_rate: Decimal::ZERO,
        future_slippage_ticks: 0,
        future_product_overrides: BTreeMap::new(),
        commission_rate: Decimal::ZERO,
        min_commission: Decimal::ZERO,
        etf_min_commission: Decimal::ZERO,
        transfer_fee_rate: Decimal::ZERO,
        slippage_bps: Decimal::ZERO,
        slippage_ticks: 0,
        etf_slippage_bps: None,
        etf_slippage_ticks: None,
        money_market_etf_slippage_bps: None,
        money_market_etf_slippage_ticks: None,
        risk_free_rate: Decimal::ZERO,
        max_volume_ratio: Decimal::ONE,
        holdings_attribution: false,
        market_manifest: Some("m1".into()),
        mounted_factors: vec![qsuite_worker_proto::WireBacktestFactor {
            slots: vec!["alpha".into()],
            source: rebased.clone(),
        }],
        params: BTreeMap::new(),
    };
    assert!(bt_req.affinity_scope().starts_with("bt:"));

    // verify_attachments depth overflow & pack_wire_factor_source depth overflow.
    let mut deep_wire = rebased;
    for _ in 0..=MAX_COMBINE_DEPTH {
        deep_wire = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsZscore,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: Some(3.0),
            train_universe: UniverseSpec::AllStock,
            train_benchmark: bench,
            train_min_list_days: 0,
            input_exprs: vec![],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![deep_wire],
            model_sha256: qsuite_worker_proto::sha256_hex(b_meta),
            model_blob: BlobRef { offset: 0, len: 0 },
        };
    }
    assert!(deep_wire.verify_attachments(&dst_blobs).is_err());

    let mut deep_spec = FactorSourceSpec::Expr {
        factor_id: 1,
        expr_toml: "[steps]\noutput = 'close / open - 1'".into(),
    };
    for lvl in 0..=MAX_COMBINE_DEPTH {
        deep_spec = FactorSourceSpec::Combine {
            factor_id: 100 + lvl as i64,
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsZscore,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: Some(3.0),
            train_universe: UniverseSpec::AllStock,
            train_benchmark: bench,
            train_min_list_days: 0,
            input_exprs: vec![],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![deep_spec],
            model_blob_sha256: BlobSha256::new("a".repeat(64)).unwrap(),
        };
    }
    let tmp = tempfile::tempdir().unwrap();
    let mut b = BlobAttachmentBuilder::new();
    assert!(qsuite_worker_proto::pack_wire_factor_source(deep_spec, tmp.path(), &mut b).is_err());

    // Multi-leg factor signal byte estimation via public helper.
    let est_bytes = qsuite_worker_proto::estimate_factor_signal_bytes(&meta, 100, 500);
    assert!(est_bytes > 0);
}

#[test]
fn eval_combine_and_corr_matrix_later_window_ema_extension_and_progress() {
    let (_dir, store, dates) = synthetic_market();
    let shared = Arc::new(SharedDataEngine::new(store));
    let kernel = ComputeKernel::new(
        shared,
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::default()),
    );
    let stop = AtomicBool::new(false);
    let bench: SecurityId = "000300.SH".parse().unwrap();
    let start = dates[15];
    let later_start = dates[30];
    let end = dates[75];
    let mut eval_full = EvalConfig::new(start);
    eval_full.end = Some(end);
    eval_full.universe = UniverseSpec::AllStock;
    eval_full.benchmark = Some(bench);
    eval_full.min_list_days = 0;
    eval_full.neutralize = Some(NeutralizeMode::None);

    let expr1 = "[steps]\noutput = 'close / open - 1'".to_string();
    let expr2 = "[steps]\noutput = 'volume / ts_mean(volume, 5) - 1'".to_string();
    let expr3 = "[steps]\noutput = '(high - low) / close'".to_string();

    // Base winsor_zscore with EMA halflife=2 on [dates[15], dates[75]].
    let wz_req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: Some(end),
        eval_template: eval_full.clone(),
        combine_config: CombineConfig {
            preprocess: FeaturePreprocess::CsZscore,
            signal_ema_halflife: Some(2.0),
            linear: Some(LinearTrainParams {
                method: LinearMethod::WinsorZscore,
                ..Default::default()
            }),
            ..Default::default()
        },
        inputs: vec![
            WireCombineInputFactor {
                id: Some(1),
                name: "f1".into(),
                expr_toml: expr1.clone(),
            },
            WireCombineInputFactor {
                id: Some(2),
                name: "f2".into(),
                expr_toml: expr2.clone(),
            },
        ],
        extra_inputs: vec![],
        leg_sources: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        blobs: vec![],
    });
    let ComputeResponse::CombineCompleted(wz_out) = kernel.execute(wz_req, &stop).unwrap() else {
        panic!("expected CombineCompleted");
    };

    // Level-1 fixed_weights with EMA halflife=2 + progress callback.
    let mut b1 = BlobAttachmentBuilder::new();
    let wz_ref = b1
        .attach_bytes(&wz_out.model_sha256, &wz_out.blobs)
        .unwrap();
    let wz_src = WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: Some(2.0),
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 0,
        input_exprs: vec![expr1.clone(), expr2],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![],
        model_sha256: wz_out.model_sha256.clone(),
        model_blob: wz_ref,
    };
    let expr3_src = WireFactorSource::Expr {
        expr_toml: expr3.clone(),
    };
    let run_req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: Some(end),
        eval_template: eval_full.clone(),
        combine_config: CombineConfig {
            preprocess: FeaturePreprocess::CsZscore,
            signal_ema_halflife: Some(2.0),
            linear: Some(LinearTrainParams {
                method: LinearMethod::FixedWeights,
                weights: Some(BTreeMap::from([(10, 0.6), (3, 0.4)])),
                missing_policy: MissingLegPolicy::Renormalize,
                ..Default::default()
            }),
            ..Default::default()
        },
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![
            WireCombineLeg {
                factor_id: 10,
                name: "wz".into(),
                expr_hash: wz_out.report.combo_hash.clone(),
                warmup_days: 5,
                source: wz_src.clone(),
            },
            WireCombineLeg {
                factor_id: 3,
                name: "e3".into(),
                expr_hash: "e3_h".into(),
                warmup_days: 0,
                source: expr3_src.clone(),
            },
        ],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        blobs: b1.into_bytes(),
    });
    let mut progress_events = 0usize;
    let mut on_progress = |_: qsuite_worker_proto::KernelProgress| {
        progress_events += 1;
    };
    let ComputeResponse::CombineCompleted(fw_out) = kernel
        .execute_with_progress(run_req, &stop, Some(&mut on_progress))
        .unwrap()
    else {
        panic!("expected CombineCompleted");
    };
    assert_eq!(progress_events, 2);

    // Evaluate on LATER sub-window [dates[30], dates[75]] where earliest < obs_dates[0]:
    // exercises extend_for_ema in EvalCombine AND in EvalGru::CorrMatrix (both multi-leg & base Combine)
    // AND nested Combine pred_start < eval.start!
    let mut eval_later = eval_full;
    eval_later.start = later_start;
    let mut b2 = BlobAttachmentBuilder::new();
    let wz_ref2 = b2
        .attach_bytes(&wz_out.model_sha256, &wz_out.blobs)
        .unwrap();
    let fw_ref2 = b2
        .attach_bytes(&fw_out.model_sha256, &fw_out.blobs)
        .unwrap();
    let mut wz_src2 = wz_src;
    if let WireFactorSource::Combine { model_blob, .. } = &mut wz_src2 {
        *model_blob = wz_ref2;
    }
    let fw_src = WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: Some(2.0),
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 0,
        input_exprs: vec![],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![wz_src2.clone(), expr3_src.clone()],
        model_sha256: fw_out.model_sha256.clone(),
        model_blob: fw_ref2,
    };
    let blobs2 = b2.into_bytes();

    // 1) EvalCombine on later window (extend_for_ema = true).
    let eval_req = ComputeRequest::EvalCombine(EvalCombineRequest {
        diagnose_cne5: false,
        scope_parent: None,
        segment_start: later_start,
        segment_end: Some(end),
        eval_template: eval_later.clone(),
        factor_expr_hash: fw_out.report.combo_hash.clone(),
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: Some(2.0),
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![wz_src2.clone(), expr3_src.clone()],
        fold_count: Some(1),
        model_sha256: fw_out.model_sha256.clone(),
        model_blob: fw_ref2,
        blobs: blobs2.clone(),
    });
    let ComputeResponse::CombineEvaluated(ev_out) = kernel.execute(eval_req, &stop).unwrap() else {
        panic!("expected CombineEvaluated");
    };
    assert!(ev_out.report.config.warmup_days >= 4);

    // 2) EvalGru::CorrMatrix on later window covering BOTH multi-leg fw_src & legacy wz_src2!
    let corr_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval_later.clone(),
        fp: Default::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(100, fw_src.clone()), (10, wz_src2)],
            targets: vec![(3, expr3_src)],
        },
        blobs: blobs2.clone(),
    });
    let ComputeResponse::EvalGru(corr_out) = kernel.execute(corr_req, &stop).unwrap() else {
        panic!("expected EvalGru");
    };
    let EvalGruResponse::CorrPairs(pairs) = *corr_out else {
        panic!("expected CorrPairs");
    };
    assert_eq!(pairs.len(), 2);

    // 3) Level-2 RunCombine on later window whose leg is multi-leg fw_src with earliest < later_start!
    let l2_req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: later_start,
        segment_end: Some(end),
        eval_template: eval_later,
        combine_config: CombineConfig {
            preprocess: FeaturePreprocess::CsRank,
            linear: Some(LinearTrainParams {
                method: LinearMethod::FixedWeights,
                weights: Some(BTreeMap::from([(100, 0.5), (1, 0.5)])),
                ..Default::default()
            }),
            ..Default::default()
        },
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![
            WireCombineLeg {
                factor_id: 100,
                name: "fw".into(),
                expr_hash: fw_out.report.combo_hash,
                warmup_days: 5,
                source: fw_src,
            },
            WireCombineLeg {
                factor_id: 1,
                name: "e1".into(),
                expr_hash: "e1_h".into(),
                warmup_days: 0,
                source: WireFactorSource::Expr { expr_toml: expr1 },
            },
        ],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        blobs: blobs2,
    });
    let ComputeResponse::CombineCompleted(l2_out) = kernel.execute(l2_req, &stop).unwrap() else {
        panic!("expected CombineCompleted");
    };
    assert!(l2_out.report.oos_predicted_cells > 0);
}
