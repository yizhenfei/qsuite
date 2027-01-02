#[path = "factor_cne5/coverage.rs"]
mod coverage;
#[path = "factor_cne5/feature_observations.rs"]
mod feature_observations;
#[path = "factor_cne5/screen.rs"]
mod screen;

use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus,
    SecurityId, SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind, SECTOR_CODES, SPEC_VERSION},
};
use qsuite_data_engine::{DataEngine, SharedDataEngine};
use qsuite_eval::{
    ComputePool, DedupPanelCache, EvalConfig, NeutralizeMode, UniverseSpec, cne5::spec_hash,
};
use qsuite_factor_types::combine::{
    CombineConfig, CombineModelKind, FeaturePreprocess, LinearMethod, LinearTrainParams,
};
use qsuite_risk_cne5::{codec::decode_daily, signal_hash::day_digest};
use qsuite_store::{Cne5Source, DataStore, PartitionedTableManifest};
use qsuite_worker_proto::{
    ComputeKernel, ComputeRequest, ComputeResponse, EvalFactorCne5Request, MasterToWorker,
    RunCombineRequest, WireCombineInputFactor, WireFactorSource, WorkerToMaster,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::AtomicBool},
};

const EXPR: &str = "[params]\nw=2\n[steps]\noutput='cs_rank(ts_delta(close,w))'";
const N: u32 = 120;

fn snapshot(path: &std::path::Path, model: bool) -> (DataStore, Vec<TradeDate>) {
    snapshot_at(
        path,
        model,
        TradeDate::from_ymd(2024, 1, 2).unwrap(),
        N,
        false,
    )
}

fn snapshot_at(
    path: &std::path::Path,
    model: bool,
    first: TradeDate,
    scope_size: u32,
    change_future: bool,
) -> (DataStore, Vec<TradeDate>) {
    let store = DataStore::new(path);
    let first = first.days_since_epoch();
    let dates: Vec<_> = (0..37)
        .map(|d| TradeDate::from_days_since_epoch(first + d).unwrap())
        .collect();
    let index: SecurityId = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Bench", dates[0], None).unwrap()];
    let mut members = Vec::new();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut exposures = Vec::new();
    let mut factors = Vec::new();
    for i in 0..N {
        let id: SecurityId = format!("60{i:04}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Test", dates[0], None).unwrap());
        if i < scope_size {
            members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        }
        for (t, &date) in dates.iter().enumerate() {
            let market_t = if change_future && t > 31 {
                dates.len() + t
            } else {
                t
            };
            let open = 100 + i + (market_t as u32 * (i + 1)) % 19;
            let close = open + (i + market_t as u32) % 7;
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open.into(),
                high: close.into(),
                low: open.into(),
                close: close.into(),
                pre_close: open.into(),
                volume: 1000,
                amount: (1000 * open).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
            exposures.push(Cne5ExposureRow {
                security_id: id,
                trade_date: date,
                styles: std::array::from_fn(|k| {
                    ((((k + 1) * (i as usize + 17) + market_t * 5) % 23) as i32 % 7 - 3) as f32
                }),
                sector_code: SECTOR_CODES[i as usize % 4],
                in_est_universe: true,
                est_weight: 0.008333333333333333,
                specific_ret_c2c: (t + 1 < dates.len()).then_some(if i % 3 == 0 {
                    0.01
                } else {
                    -0.01
                }),
                specific_ret_o2o: (t + 2 < dates.len()).then_some(if i % 3 == 0 {
                    -0.01
                } else {
                    0.01
                }),
            });
        }
    }
    let index_bars: Vec<_> = dates
        .iter()
        .map(|&d| {
            let p = Decimal::from(1000);
            IndexDailyBar::new(index, d, p, p, p, p, p, 100, p).unwrap()
        })
        .collect();
    let mut calendar = vec![CALENDAR_START_DATE];
    calendar.extend(&dates);
    store
        .publish_trading_calendar(&TradingCalendar::new(calendar).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    if model {
        store.publish_security_industry(&[]).unwrap();
        store.publish_financial_report(&[]).unwrap();
        store.publish_share_capital(&[]).unwrap();
        let mut m = store.publish_daily_basic(&BTreeMap::new()).unwrap();
        let mut session = store.begin_publish().unwrap();
        for (t, &date) in dates.iter().enumerate() {
            let begin = factors.len();
            for ret_kind in [Cne5ReturnKind::C2c, Cne5ReturnKind::O2o] {
                if t + 1 + usize::from(ret_kind == Cne5ReturnKind::O2o) >= dates.len() {
                    continue;
                }
                factors.push(Cne5FactorReturnRow {
                    trade_date: date,
                    ret_kind,
                    country: 0.,
                    styles: [0.; 10],
                    industries: [0.; 31],
                    r2: 0.2,
                    adj_r2: 0.1,
                    sample_count: N as i32,
                });
            }
            let rows: Vec<_> = exposures
                .iter()
                .filter(|r| r.trade_date == date)
                .copied()
                .collect();
            m.tables
                .cne5_input_digests
                .insert(date, ["1".repeat(64), "2".repeat(64)]);
            m.tables
                .cne5_digests
                .insert(date, day_digest(&rows, &factors[begin..]));
        }
        m.tables.cne5_exposure = Some(PartitionedTableManifest {
            row_count: exposures.len() as u64,
            partitions: bars
                .keys()
                .map(|&year| {
                    let rows: Vec<_> = exposures
                        .iter()
                        .filter(|r| r.trade_date.year() == year)
                        .copied()
                        .collect();
                    session.stage_cne5_year(year, &rows).unwrap()
                })
                .collect(),
            latest_trade_date: Some(dates.last().unwrap().to_string()),
        });
        m.tables.cne5_factor_return = Some(session.stage_cne5_returns(&factors).unwrap());
        m.tables.cne5_input_source = Some(m.cne5_input_source());
        m.tables.cne5_source = Some(Cne5Source {
            spec_version: SPEC_VERSION.into(),
            snapshot_digest: m.cne5_source_hash().unwrap(),
            years: BTreeMap::new(),
            openings: BTreeMap::new(),
        });
        session.commit(m).unwrap();
        store.verify_cne5().unwrap();
    }
    (store, dates)
}

fn setup(store: &DataStore, dates: &[TradeDate]) -> (ComputeKernel, EvalFactorCne5Request) {
    let kernel = ComputeKernel::new(
        Arc::new(SharedDataEngine::new(store.clone())),
        Arc::new(ComputePool::new(1)),
        Arc::new(DedupPanelCache::new(0)),
    );
    let mut eval = EvalConfig::new(dates[7]);
    eval.end = Some(dates[31]);
    eval.universe = UniverseSpec::AllStock;
    eval.benchmark = Some("000300.SH".parse().unwrap());
    eval.min_list_days = 0;
    eval.neutralize = Some(NeutralizeMode::None);
    let id = DataEngine::new(store.clone())
        .verify_pinned_manifest()
        .unwrap()
        .as_str()
        .to_owned();
    (
        kernel,
        EvalFactorCne5Request {
            source: WireFactorSource::Expr {
                expr_toml: EXPR.into(),
            },
            eval,
            market_manifest: id,
            ret_kind: Cne5ReturnKind::O2o,
            unlocked_end: dates[31],
            blobs: vec![],
        },
    )
}

fn run(
    kernel: &ComputeKernel,
    req: EvalFactorCne5Request,
) -> Result<ComputeResponse, qsuite_worker_proto::ProtoError> {
    let bytes = MasterToWorker::Request {
        req_id: 8,
        manifest_id: Some(req.market_manifest.clone()),
        estimated_core_secs: None,
        payload: ComputeRequest::EvalFactorCne5(Box::new(req)),
    }
    .encode()?;
    let MasterToWorker::Request { payload, .. } = MasterToWorker::decode(&bytes)? else {
        unreachable!()
    };
    let response = kernel.execute(payload, &AtomicBool::new(false))?;
    let bytes = WorkerToMaster::Response {
        req_id: 8,
        result: Ok(response),
        telemetry: Default::default(),
        stats: Default::default(),
    }
    .encode()?;
    let WorkerToMaster::Response { result, .. } = WorkerToMaster::decode(&bytes)? else {
        unreachable!()
    };
    Ok(result.unwrap())
}

#[test]
fn visible_settlements_and_source_parameters_are_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dates) = snapshot(dir.path(), true);
    let (kernel, mut req) = setup(&store, &dates);
    req.eval.scope_universe = req.eval.benchmark;
    let ComputeResponse::FactorCne5(open) = run(&kernel, req.clone()).unwrap() else {
        unreachable!()
    };
    assert_eq!(open.summary.valid_days, 24);
    assert!(open.summary.raw_rank_ic_10d.is_some());
    assert!(open.summary.pure_rank_ic_5d.is_some());
    assert!(open.summary.pure_top5_ann_excess_5d.is_some());
    assert!(open.summary.fm_nw_tstat.is_some());
    assert_eq!(open.summary.extra.top_industries.len(), 3);
    let days = decode_daily(&open.blobs, dates[7], dates[31]).unwrap();
    assert_eq!(days.first().unwrap().date, dates[7]);
    assert_eq!(days.last().unwrap().date, dates[30]);
    req.eval.param_overrides = vec![("w".into(), "3".into())];
    let ComputeResponse::FactorCne5(edited) = run(&kernel, req.clone()).unwrap() else {
        unreachable!()
    };
    assert_ne!(edited.eval_config_hash, open.eval_config_hash);
    assert_ne!(edited.blobs, open.blobs);
    req.ret_kind = Cne5ReturnKind::C2c;
    let ComputeResponse::FactorCne5(close) = run(&kernel, req.clone()).unwrap() else {
        unreachable!()
    };
    assert_eq!(close.summary.valid_days, 24);
    assert_ne!(close.cne5_spec_hash, open.cne5_spec_hash);
    assert_ne!(close.summary.raw_rank_ic_1d, edited.summary.raw_rank_ic_1d);
    req.eval.end = Some(dates[32]);
    assert!(run(&kernel, req.clone()).is_err());
    req.eval.end = Some(req.unlocked_end);
    req.market_manifest.push('x');
    assert!(run(&kernel, req).is_err());
    let mut manifest = store.read_manifest().unwrap();
    let calendar = store.read_trading_calendar().unwrap();
    let key = |m: &qsuite_store::Manifest| {
        spec_hash(m, &calendar, dates[7], dates[31], Cne5ReturnKind::O2o).unwrap()
    };
    manifest
        .tables
        .cne5_input_digests
        .get_mut(&dates[32])
        .unwrap()[0] = "3".repeat(64);
    assert_eq!(key(&manifest), open.cne5_spec_hash);
    manifest
        .tables
        .cne5_input_digests
        .get_mut(&dates[1])
        .unwrap()[0] = "3".repeat(64);
    assert_ne!(key(&manifest), open.cne5_spec_hash);
    manifest
        .tables
        .cne5_input_digests
        .get_mut(&dates[1])
        .unwrap()[0] = "1".repeat(64);
    manifest.tables.cne5_digests.get_mut(&dates[30]).unwrap()[2] = "d".repeat(64);
    assert_eq!(key(&manifest), open.cne5_spec_hash);
    manifest.tables.cne5_digests.get_mut(&dates[29]).unwrap()[2] = "e".repeat(64);
    assert_ne!(key(&manifest), open.cne5_spec_hash);
}

#[test]
fn automatic_combine_retains_oos_matrix_and_absent_model_only_warns() {
    for model in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (store, dates) = snapshot(dir.path(), model);
        let (kernel, mut req) = setup(&store, &dates);
        let eval = req.eval.clone();
        let inputs = vec![EXPR.to_owned(), "[steps]\noutput='close/open - 1'".into()];
        let request = ComputeRequest::RunCombine(RunCombineRequest {
            segment_start: eval.start,
            segment_end: eval.end,
            eval_template: eval,
            combine_config: CombineConfig {
                preprocess: FeaturePreprocess::CsZscore,
                linear: Some(LinearTrainParams {
                    method: LinearMethod::WinsorZscore,
                    ..Default::default()
                }),
                ..Default::default()
            },
            inputs: inputs
                .iter()
                .enumerate()
                .map(|(i, s)| WireCombineInputFactor {
                    id: Some(i as i64 + 1),
                    name: format!("f{i}"),
                    expr_toml: s.clone(),
                })
                .collect(),
            extra_inputs: vec![],
            factor_set_slices: vec![],
            fold_index_offset: 0,
            leg_sources: vec![],
            blobs: vec![],
        });
        let ComputeResponse::CombineCompleted(out) =
            kernel.execute(request, &AtomicBool::new(false)).unwrap()
        else {
            unreachable!()
        };
        if !model {
            assert!(out.cne5.is_none());
            assert!(out.cne5_warning.unwrap().contains("CNE5"));
            assert!(run(&kernel, req).is_err());
            continue;
        }
        let attachment = out.cne5.unwrap();
        let auto = attachment.unpack(&out.blobs).unwrap();
        assert!(auto.summary.valid_days > 0);
        req.source = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsZscore,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: Some(3.0),
            train_universe: UniverseSpec::AllStock,
            train_benchmark: req.eval.benchmark.unwrap(),
            train_min_list_days: 0,
            input_exprs: inputs,
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![],
            model_sha256: out.model_sha256,
            model_blob: out.model_blob,
        };
        req.blobs = out.model_blob.bytes(&out.blobs).unwrap().to_vec();
        let ComputeResponse::FactorCne5(manual) = run(&kernel, req).unwrap() else {
            unreachable!()
        };
        assert_eq!(auto.cne5_spec_hash, manual.cne5_spec_hash);
        assert_eq!(auto.blobs, manual.blobs);
        assert!(attachment.unpack(&[]).is_err());
    }
}
