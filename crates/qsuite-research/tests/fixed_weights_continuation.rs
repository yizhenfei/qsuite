use qsuite_core::{
    Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, MarketDomain, RiskStatus,
    SecurityId, SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{ComputePool, EvalConfig, EvalContext, NeutralizeMode, UniverseSpec};
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateStudyCombineRunInput, CreateStudyInput,
    DuplicatePolicy, FactorCreateOrigin, FactorDefinition, FactorService, FactorStatus,
    HoldoutCombinePolicy, PhaseKind, StudyFactorOrigin, StudyPhaseBinding, StudySegmentInput,
    UpdateFactorInput,
};
use qsuite_factor_types::combine::{
    CombineConfig, FeaturePreprocess, LinearMethod, LinearTrainParams, MissingLegPolicy,
};
use qsuite_research::FactorResearchExt;
use qsuite_store::DataStore;
use qsuite_worker_proto::KernelSession;
use std::collections::BTreeMap;

fn seed_market(dir: &std::path::Path) -> (DataStore, Vec<TradeDate>) {
    let store = DataStore::new(dir);
    let first = TradeDate::from_ymd(2020, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<_> = (0..120)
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
            let open = 100 + col * 5 + (row as u32) * (col + 1) % 29;
            let close = open + (col % 4) + ((row as u32 + col) % 3);
            let volume = 1000 + (col + 1) * 40 + (row as u32) * 15;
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
    (store, dates)
}

fn run_unaccepted_ancestors_case(accept_base: bool, accept_mid: bool) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let market_dir = dir.path().join("market");
    let blobs_dir = dir.path().join("blobs");
    std::fs::create_dir_all(&blobs_dir).unwrap();
    let (data_store, dates) = seed_market(&market_dir);
    let mut engine = DataEngine::new(data_store);
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let pool = ComputePool::new(2);

    let segs = [
        StudySegmentInput {
            name: "seg1".into(),
            start_date: dates[10].to_string(),
            end_date: Some(dates[60].to_string()),
        },
        StudySegmentInput {
            name: "seg2".into(),
            start_date: dates[61].to_string(),
            end_date: Some(dates[105].to_string()),
        },
    ];
    let phases = [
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
    ];
    let study = store
        .create_study(CreateStudyInput {
            name: "cont-meta",
            market: "cn_a",
            bar_interval: "1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 0.0,
            segments: &segs,
            phases: &phases,
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
        })
        .unwrap();

    // Create 4 expr factors and evaluate them on segment 1.
    let mut seg1_eval = EvalConfig::new(dates[10]);
    seg1_eval.end = Some(dates[60]);
    seg1_eval.universe = UniverseSpec::AllStock;
    seg1_eval.benchmark = Some("000300.SH".parse().unwrap());
    seg1_eval.min_list_days = 0;
    seg1_eval.neutralize = Some(NeutralizeMode::None);

    let exprs = [
        ("e1", "close / open - 1"),
        ("e2", "volume / ts_mean(volume, 5) - 1"),
        ("e3", "(high - low) / close"),
        ("e4", "(close - low) / close"),
    ];
    let mut fids = Vec::new();
    for (name, expr) in exprs {
        let toml = format!("[steps]\noutput = '{expr}'");
        let checked = qsuite_factor::compile_expr(MarketDomain::CnA, &toml).unwrap();
        let f = match store
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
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
        };
        store
            .attach_factor_to_study(study.id, f.id, StudyFactorOrigin::Manual)
            .unwrap();
        let spec = qsuite_factor::FactorSpec::parse_toml(&toml).unwrap();
        let ctx = EvalContext::prepare(
            &mut engine,
            &seg1_eval,
            checked.warmup_days,
            qsuite_factor::FieldSet::from_checked(&checked),
        )
        .unwrap();
        let report = ctx.evaluate(&spec, &seg1_eval).unwrap();
        store
            .save_factor_eval_in_study(study.id, Some(1), &f.id.to_string(), &report)
            .unwrap();
        fids.push(f.id);
    }

    let exec_combine = |engine: &mut DataEngine, run_id: i64| {
        store.mark_study_combine_run_running(run_id).unwrap();
        KernelSession::with_local_cache_and_lgbm(engine, &pool, None, |backend| {
            store.execute_study_combine_run_with_backend(run_id, backend, &blobs_dir, None)
        })
        .unwrap()
    };

    // base = winsor_zscore(e1, e2)
    let base_run = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("base_wz".into()),
                description: None,
                tags: vec![],
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![fids[0], fids[1]]),
                combine_config: CombineConfig {
                    preprocess: FeaturePreprocess::CsZscore,
                    linear: Some(LinearTrainParams {
                        method: LinearMethod::WinsorZscore,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let base_id = exec_combine(&mut engine, base_run.id)
        .result_factor_id
        .unwrap();

    // mid = fixed_weights(base, e3)
    let mid_run = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("mid_fw".into()),
                description: None,
                tags: vec![],
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: CombineConfig {
                    preprocess: FeaturePreprocess::CsZscore,
                    linear: Some(LinearTrainParams {
                        method: LinearMethod::FixedWeights,
                        weights: Some(BTreeMap::from([(base_id, 0.6), (fids[2], 0.4)])),
                        missing_policy: MissingLegPolicy::Renormalize,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let mid_id = exec_combine(&mut engine, mid_run.id)
        .result_factor_id
        .unwrap();

    // top = fixed_weights(mid, e4)
    let top_run = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("top_fw".into()),
                description: None,
                tags: vec![],
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: CombineConfig {
                    preprocess: FeaturePreprocess::CsRank,
                    linear: Some(LinearTrainParams {
                        method: LinearMethod::FixedWeights,
                        weights: Some(BTreeMap::from([(mid_id, 0.7), (fids[3], 0.3)])),
                        missing_policy: MissingLegPolicy::ZeroFill,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    let top_id = exec_combine(&mut engine, top_run.id)
        .result_factor_id
        .unwrap();

    let accept = |fid: i64| {
        let target = fid.to_string();
        store
            .update_factor_in_study(
                study.id,
                UpdateFactorInput {
                    target: &target,
                    status: Some(FactorStatus::Accepted),
                    name: None,
                    description: None,
                    status_note: None,
                },
            )
            .unwrap();
    };
    // Accept only the chosen subset; always accept `top`.
    if accept_base {
        accept(base_id);
    }
    if accept_mid {
        accept(mid_id);
    }
    accept(top_id);

    // Advance study to segment 2 and run SegmentEval: must causally continue full ancestor closure
    // (base -> mid -> top) even when base and/or mid are NOT accepted!
    store.advance_study(&study.id.to_string()).unwrap();
    let evaluated = KernelSession::with_local_cache_and_lgbm(&mut engine, &pool, None, |backend| {
        store.evaluate_accepted_lgbm_on_segment_with_backend(study.id, 2, backend, &blobs_dir, None)
    })
    .unwrap();
    let expected = 1 + usize::from(accept_base) + usize::from(accept_mid);
    assert_eq!(evaluated, expected);

    // All three models now have segment-2 continuation models persisted.
    assert!(
        store
            .get_segment_combine_model(base_id, study.id, 2)
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_segment_combine_model(mid_id, study.id, 2)
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_segment_combine_model(top_id, study.id, 2)
            .unwrap()
            .is_some()
    );
    evaluated
}

#[test]
fn rolling_continuation_continues_unaccepted_ancestors_base_mid_top() {
    // 1) Only top accepted (both base & mid unaccepted)
    assert_eq!(run_unaccepted_ancestors_case(false, false), 1);
    // 2) Base unaccepted, mid + top accepted
    assert_eq!(run_unaccepted_ancestors_case(false, true), 2);
    // 3) Mid unaccepted, base + top accepted
    assert_eq!(run_unaccepted_ancestors_case(true, false), 2);
}
