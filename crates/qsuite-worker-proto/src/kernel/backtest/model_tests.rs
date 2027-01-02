use super::*;
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, IndexDailyBar, RiskStatus, SecurityInfo,
    TradeStatus, TradingCalendar,
};
use qsuite_eval::UniverseSpec;
use qsuite_factor_types::combine::{
    CombineModelKind, FeaturePreprocess, FoldModelSnapshot, LinearFoldModel, Sampling,
    encode_fold_models_blob,
};
use qsuite_gru::{
    BuiltinFeatureSet, DevicePreference, GruModel, GruModelEntry, GruTrainConfig,
    encode_gru_models_blob,
};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{
    BarOpenContext, BaseContext, NoParams, OrderType, Qty, Strategy, StrategyMeta, StrategyResult,
    TradingContext,
};

pub(super) struct Fixture {
    pub(super) _dir: tempfile::TempDir,
    pub(super) store: DataStore,
    pub(super) dates: Vec<TradeDate>,
    pub(super) manifest: String,
}

impl Fixture {
    pub(super) fn new() -> Self {
        Self::with_width(6)
    }

    pub(super) fn with_width(width: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let dates: Vec<_> = (0..60)
            .map(|i| {
                TradeDate::from_days_since_epoch(
                    CALENDAR_START_DATE.days_since_epoch() + i + (i + 2) / 5 * 2,
                )
                .unwrap()
            })
            .collect();
        let bench = "000300.SH".parse().unwrap();
        let mut securities = vec![SecurityInfo::index(bench, "Index", dates[0], None).unwrap()];
        let mut bars = BTreeMap::<_, Vec<_>>::new();
        let mut caps = Vec::new();
        for col in 0..width {
            let id = format!("600{col:03}.SH").parse().unwrap();
            caps.push(qsuite_core::ShareCapital {
                security_id: id,
                change_date: dates[0],
                total_shares: 1_000_000_000,
                circulating_shares: 300_000_000 + col as i64 * 10_000_000,
            });
            securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
            for (row, &date) in dates.iter().enumerate() {
                let px = Decimal::from(20 + (row * (col + 1) + col * 2) % 11);
                let suspended = col == 2 && (29..=31).contains(&row);
                let volume = if suspended {
                    0
                } else {
                    100000 + (row * col) as i64
                };
                bars.entry(date.year()).or_default().push(DailyBar {
                    security_id: id,
                    trade_date: date,
                    open: px,
                    high: px,
                    low: px,
                    close: px,
                    pre_close: px,
                    volume,
                    amount: px * Decimal::from(volume),
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                    trade_status: if suspended {
                        TradeStatus::Suspended
                    } else {
                        TradeStatus::Trading
                    },
                    risk_status: RiskStatus::Normal,
                });
            }
        }
        let p = Decimal::from(1000);
        let index_bars: Vec<_> = dates
            .iter()
            .map(|&date| IndexDailyBar::new(bench, date, p, p, p, p, p, 100, p).unwrap())
            .collect();
        store
            .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
            .unwrap();
        securities.sort_by_key(|s| s.security_id);
        store.publish_security_info(&securities).unwrap();
        store.publish_index_tables(&index_bars, &[]).unwrap();
        store.publish_share_capital(&caps).unwrap();
        store.publish_market_tables(&[], &bars, true).unwrap();
        let manifest = MarketSnapshotBase::resolve_window(&store, dates[10], dates[40], 5)
            .unwrap()
            .manifest_id;
        Self {
            _dir: dir,
            store,
            dates,
            manifest,
        }
    }

    pub(super) fn linear(&self, ema: Option<f64>) -> (WireFactorSource, Vec<u8>) {
        let folds: Vec<_> = [(16, 31), (32, 59)]
            .into_iter()
            .enumerate()
            .map(|(i, (a, b))| FoldModelSnapshot {
                fold_index: i,
                pred_start: self.dates[a],
                pred_end: self.dates[b],
                best_iteration: 0,
                model_str: String::new(),
                members: vec![],
                linear: Some(LinearFoldModel {
                    intercept: 0.0,
                    weights: vec![1.0, -0.5],
                    feature_means: vec![0.0; 2],
                    feature_scales: vec![1.0; 2],
                    selected_alpha: 0.0,
                    min_valid_feature_ratio: 0.5,
                    missing_policy: qsuite_factor_types::combine::MissingLegPolicy::ZeroFill,
                }),
                active_input_indices: Some(vec![i as u16, 2]),
            })
            .collect();
        let bytes = encode_fold_models_blob(&folds).unwrap();
        let source = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsZscore,
            sampling: Some(Sampling {
                scope_universe: None,
                filter: Default::default(),
                rank_within_filtered: true,
                predict_scope: Default::default(),
            }),
            signal_ema_halflife: ema,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: UniverseSpec::AllStock,
            train_benchmark: "000300.SH".parse().unwrap(),
            train_min_list_days: 0,
            input_exprs: vec![
                "[steps]\noutput = 'ts_sma(close, 3, 2)'".into(),
                "[steps]\noutput = 'ts_mean(close, 3)'".into(),
            ],
            extra_exprs: vec!["[steps]\noutput = 'close'".into()],
            ts_norm_window: Some(10),
            ts_zscore_col_indices: vec![2],
            leg_sources: Vec::new(),
            model_sha256: sha256_hex(&bytes),
            model_blob: BlobRef {
                offset: 0,
                len: bytes.len() as u32,
            },
        };
        (source, bytes)
    }

    fn start_invariant_linear(&self, ema: Option<f64>) -> (WireFactorSource, Vec<u8>) {
        let (mut source, bytes) = self.linear(ema);
        let WireFactorSource::Combine {
            input_exprs,
            ts_zscore_col_indices,
            ..
        } = &mut source
        else {
            unreachable!()
        };
        input_exprs[0] = "[steps]\noutput = 'volume'".into();
        ts_zscore_col_indices.clear();
        (source, bytes)
    }

    pub(super) fn resolve(
        &self,
        cache: &Arc<BacktestSignalCache>,
        source: &WireFactorSource,
        bytes: &[u8],
        range: (usize, usize),
    ) -> Result<(Arc<DailyFactorTable>, CacheOrigin, usize), ProtoError> {
        self.resolve_with_window(cache, source, bytes, range, true)
    }

    fn resolve_with_window(
        &self,
        cache: &Arc<BacktestSignalCache>,
        source: &WireFactorSource,
        bytes: &[u8],
        range: (usize, usize),
        allow_alignment: bool,
    ) -> Result<(Arc<DailyFactorTable>, CacheOrigin, usize), ProtoError> {
        let mut data = DataEngine::new(self.store.clone());
        let pool = ComputePool::new(2);
        let (a, b) = (self.dates[range.0], self.dates[range.1]);
        let context = model::ModelContext {
            cache,
            manifest_id: &self.manifest,
            calendar: &self.dates,
            exact: (a, b),
            aligned: if allow_alignment {
                align_calendar_month_window(&self.dates, a, b, self.dates[59])
            } else {
                (a, b)
            },
            attachments: bytes,
            admission: None,
            sec_hint: 6,
            library: None,
            stop: &AtomicBool::new(false),
        };
        KernelSession::with_local_cache(&mut data, &pool, |session| {
            let mut calls = 0;
            let (_, table, origin) = context.resolve(session, source, &mut |_, _| calls += 1)?;
            let first = previous_calendar_date(&self.dates, a).unwrap();
            Ok((Arc::new(table.windowed(first, b)), origin, calls))
        })
    }

    pub(super) fn check_hot(
        &self,
        cache: &Arc<BacktestSignalCache>,
        source: &WireFactorSource,
        bytes: &[u8],
        range: (usize, usize),
    ) {
        let (hot, status, calls) = self.resolve(cache, source, bytes, range).unwrap();
        assert_eq!((status, calls), (CacheOrigin::Hit, 0));
        // A fresh cache alone still exercises the same monthly expansion.
        // Force the original dates for the reference, including T-1.
        let (cold, status, calls) = self
            .resolve_with_window(&Arc::default(), source, bytes, range, false)
            .unwrap();
        assert_eq!(status, CacheOrigin::Miss);
        assert!(calls > 0);
        assert!(!cold.is_empty());
        for (i, &date) in self.dates.iter().enumerate() {
            let actual = hot.slice_on(date);
            let expected = cold.slice_on(date);
            if i + 1 < range.0 || i > range.1 {
                assert!(actual.is_empty());
            }
            assert_eq!(actual.len(), expected.len(), "{date}");
            for (x, y) in actual.iter().zip(expected) {
                assert_eq!(x.symbol, y.symbol);
                assert_eq!(x.value.to_bits(), y.value.to_bits(), "{date}");
            }
        }
        // The export kernel uses the original unaligned preparation and EMA
        // trimming path. Give it a fresh cache so it cannot consume this table.
        let dates = &self.dates[range.0..=range.1];
        let request = ExportFactorScoresRequest {
            blobs: bytes.to_vec(),
            market_manifest: self.manifest.clone(),
            window_start: self.dates[range.0],
            window_end: self.dates[range.1],
            export_start: self.dates[range.0],
            export_end: self.dates[range.1],
            study_universe: UniverseSpec::AllStock,
            study_benchmark: None,
            study_min_list_days: 0,
            source: source.clone(),
            top_k: 6,
            bottom_k: 0,
            format: ExportScoreFormat::Csv,
        };
        let mut data = DataEngine::new(self.store.clone());
        let reference =
            KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
                session
                    .export_factor_scores(
                        request,
                        &AtomicBool::new(false),
                        None,
                        &Arc::default(),
                        None,
                        6,
                        || {},
                    )
                    .unwrap()
            });
        let ComputeResponse::FactorScoresExported(reference) = reference else {
            panic!("expected scores")
        };
        let (rows, _) = score_export::select_daily_scores(&hot, dates, 6, 0);
        assert_eq!(
            score_export::encode_score_rows(&rows, ExportScoreFormat::Csv).unwrap(),
            reference.payload
        );
        let trade = |table: Arc<DailyFactorTable>| {
            let mut cfg = BacktestConfig::new(self.dates[range.0], self.dates[range.1]);
            cfg.lookback_days = 5;
            let yesterday = table.slice_on(self.dates[range.0 - 1])[0].value.to_bits();
            bind_slots(
                &mut cfg.factors,
                vec!["alpha".into(), "other".into()],
                table,
            )
            .unwrap();
            let mut strategy = TradeSignals::default();
            let run =
                BacktestEngine::run(&self.store, cfg, &mut strategy, &BTreeMap::new()).unwrap();
            assert_eq!(strategy.first_open, Some(yesterday));
            assert!(run.fills.len() >= 2);
            run
        };
        let a = trade(hot);
        let b = trade(cold);
        assert_eq!(a.orders, b.orders);
        assert_eq!(a.fills, b.fills);
        assert_eq!(BacktestRunInput::from(&a), BacktestRunInput::from(&b));
    }
}

#[derive(Default)]
struct TradeSignals {
    first_open: Option<u64>,
}

impl Strategy for TradeSignals {
    type Params = NoParams;
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "test".into(),
            version: "1".into(),
            description: String::new(),
        }
    }
    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        let signal = ctx.factors("alpha")[0];
        self.first_open.get_or_insert(signal.value.to_bits());
        let qty = if ctx.trade_day_index().is_multiple_of(2) {
            if signal.value.is_sign_positive() {
                200
            } else {
                100
            }
        } else {
            0
        };
        ctx.order_target_qty(signal.symbol, Qty::shares(qty), OrderType::Market)?;
        Ok(())
    }
}

#[test]
fn ema_preserves_the_requested_window_across_the_first_fold() {
    let fixture = Fixture::new();
    let (source, bytes) = fixture.start_invariant_linear(Some(3.0));
    let cache = Arc::default();

    // The first prediction is at 16. A cached window that reaches the fold
    // must not seed a shorter request ending before it. The final case also
    // checks that a month entirely before the fold keeps its own EMA start.
    for range in [(13, 16), (13, 15), (16, 22), (17, 23), (28, 34), (6, 8)] {
        let (_, status, _) = fixture.resolve(&cache, &source, &bytes, range).unwrap();
        fixture.check_hot(&cache, &source, &bytes, range);
        assert_eq!(status, CacheOrigin::Miss, "{range:?}");
    }
    // With the same anchored history, the wider post-fold request is reusable.
    fixture.check_hot(&cache, &source, &bytes, (17, 22));
}

#[test]
fn ema_reuses_history_before_the_first_request_with_bit_exact_signals_and_trades() {
    let fixture = Fixture::new();
    let (mut source, mut bytes) = fixture.linear(Some(3.0));
    let cache = Arc::default();
    let (late, status, calls) = fixture.resolve(&cache, &source, &bytes, (40, 55)).unwrap();
    assert_eq!(status, CacheOrigin::Miss);
    assert!(calls > 0);
    assert!(late.slice_on(fixture.dates[38]).is_empty());
    fixture.check_hot(&cache, &source, &bytes, (24, 46));
    fixture.check_hot(&cache, &source, &bytes, (16, 42));
    assert_eq!(cache.len(), 1);
    let (wide, status, _) = fixture.resolve(&cache, &source, &bytes, (16, 55)).unwrap();
    assert_eq!(status, CacheOrigin::Hit);
    assert!(late.shares_storage_with(&wide));
    assert_eq!(wide.slice_on(fixture.dates[30]).len(), 5);
    assert_eq!(wide.slice_on(fixture.dates[33]).len(), 6);
    assert_eq!(cache.used_bytes(), wide.heap_bytes());
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (13, 48))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (13, 15))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    bytes[0] ^= 1;
    assert!(matches!(
        fixture.resolve(&cache, &source, &bytes, (24, 46)),
        Err(ProtoError::Invalid("blob sha256 mismatch"))
    ));
    if let WireFactorSource::Combine { model_sha256, .. } = &mut source {
        *model_sha256 = sha256_hex(&bytes);
    }
    assert!(matches!(
        fixture.resolve(&cache, &source, &bytes, (24, 46)),
        Err(ProtoError::Parse(_))
    ));
    cache.evict_idle();
    assert_eq!(cache.used_bytes(), 0);
}

#[test]
fn recursive_combine_only_reuses_same_start_and_keeps_projection_fields_separate() {
    let fixture = Fixture::new();
    let (mut source, bytes) = fixture.linear(None);
    let cache = Arc::default();
    let (wide, _, _) = fixture.resolve(&cache, &source, &bytes, (18, 55)).unwrap();
    fixture.check_hot(&cache, &source, &bytes, (18, 43));
    let (shifted, origin, _) = fixture.resolve(&cache, &source, &bytes, (23, 43)).unwrap();
    assert_eq!(origin, CacheOrigin::Miss);
    assert!(!wide.shares_storage_with(&shifted));
    if let WireFactorSource::Combine {
        winsor_clip_sigma, ..
    } = &mut source
    {
        *winsor_clip_sigma = Some(3.0);
    }
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (18, 55))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    let (ema, _) = fixture.linear(Some(3.0));
    assert_eq!(
        fixture.resolve(&cache, &ema, &bytes, (18, 55)).unwrap().1,
        CacheOrigin::Miss
    );
    if let WireFactorSource::Combine { input_exprs, .. } = &mut source {
        input_exprs.swap(0, 1);
    }
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (18, 55))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    if let WireFactorSource::Combine { sampling, .. } = &mut source {
        *sampling = None;
    }
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (18, 55))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    if let WireFactorSource::Combine { model_kind, .. } = &mut source {
        *model_kind = CombineModelKind::Lgbm;
    }
    assert!(matches!(
        fixture.resolve(&cache, &source, &bytes, (18, 55)),
        Err(ProtoError::Invalid(_))
    ));
}

pub(super) fn gru_source(fixture: &Fixture) -> (WireFactorSource, Vec<u8>) {
    let mut cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::None,
        seq_len: 3,
        ..Default::default()
    };
    cfg.gru.hidden_size = 4;
    let seed = cfg.gru.seeds[0];
    let model = GruModel::new(
        1,
        &cfg.gru,
        seed,
        &qsuite_gru::resolve_device(DevicePreference::Cpu).unwrap(),
    )
    .unwrap();
    let bytes = encode_gru_models_blob(&[GruModelEntry {
        fold_index: 0,
        seed,
        pred_start: fixture.dates[9],
        pred_end: fixture.dates[59],
        best_epoch: 1,
        active_extra_indices: None,
        safetensors_bytes: model.to_bytes().unwrap(),
    }])
    .unwrap();
    let source = WireFactorSource::Gru {
        spec_hash: "gru".into(),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: "000300.SH".parse().unwrap(),
        train_min_list_days: 0,
        gru_config: cfg,
        extra_factors: vec![WireCombineInputFactor {
            id: Some(1),
            name: "a".into(),
            expr_toml: "[steps]\noutput = 'ts_sma(close, 3, 2)'".into(),
        }],
        model_sha256: sha256_hex(&bytes),
        model_blob: BlobRef {
            offset: 0,
            len: bytes.len() as u32,
        },
    };
    (source, bytes)
}

#[test]
fn gru_reuses_validated_window_and_rejects_corrupt_attachment() {
    let fixture = Fixture::new();
    let (source, mut bytes) = gru_source(&fixture);
    let cache = Arc::default();
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (23, 45))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    fixture.check_hot(&cache, &source, &bytes, (23, 45));
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (24, 45))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    bytes[0] ^= 1;
    assert!(matches!(
        fixture.resolve(&cache, &source, &bytes, (23, 45)),
        Err(ProtoError::Invalid("blob sha256 mismatch"))
    ));
}

#[test]
fn lgbm_ema_and_shifted_attachment_reuse_the_same_warmup() {
    use qsuite_lgbm::{Booster, TrainParams};
    let mut fixture = Fixture::new();
    let params = TrainParams {
        num_threads: 1,
        min_data_in_leaf: 4,
        num_boost_round: 5,
        early_stopping_rounds: 0,
        ..Default::default()
    };
    let x: Vec<_> = (0..128)
        .flat_map(|i| [((i % 9) - 4) as f32, ((i % 5) - 2) as f32])
        .collect();
    let y: Vec<_> = x.as_chunks::<2>().0.iter().map(|row| row[0]).collect();
    let (model, summary) = Booster::train(&x, &y, None, 2, &params).unwrap();
    let bytes = encode_fold_models_blob(&[FoldModelSnapshot {
        fold_index: 0,
        pred_start: fixture.dates[16],
        pred_end: fixture.dates[59],
        best_iteration: summary.best_iteration,
        model_str: model.save_model_to_string(summary.best_iteration).unwrap(),
        members: vec![],
        linear: None,
        active_input_indices: Some(vec![0, 2]),
    }])
    .unwrap();
    let (mut source, _) = fixture.linear(Some(3.0));
    if let WireFactorSource::Combine {
        model_kind,
        model_sha256,
        model_blob,
        ..
    } = &mut source
    {
        *model_kind = CombineModelKind::Lgbm;
        *model_sha256 = sha256_hex(&bytes);
        model_blob.len = bytes.len() as u32;
    }
    let cache = Arc::default();
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (35, 56))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    let mut shifted = vec![5; 9];
    if let WireFactorSource::Combine {
        model_blob,
        model_sha256,
        ..
    } = &mut source
    {
        model_blob.offset = shifted.len() as u32;
        model_sha256.make_ascii_uppercase();
    }
    shifted.extend_from_slice(&bytes);
    fixture.check_hot(&cache, &source, &shifted, (22, 45));
    fixture.manifest.push('x');
    assert!(matches!(
        fixture.resolve(&cache, &source, &shifted, (22, 45)),
        Err(ProtoError::Invalid("backtest market snapshot changed"))
    ));
    assert_eq!(cache.len(), 1);
}

#[test]
fn aligned_model_reuses_month_and_checks_extra_inputs_and_exact_filter_values() {
    use qsuite_factor_types::combine::Threshold;
    let fixture = Fixture::new();
    let (mut source, bytes) = fixture.start_invariant_linear(None);
    let cache = Arc::default();
    assert_eq!(
        fixture
            .resolve(&cache, &source, &bytes, (13, 39))
            .unwrap()
            .1,
        CacheOrigin::Miss
    );
    fixture.check_hot(&cache, &source, &bytes, (15, 41));
    for pct in ["0.49999999999999999999", "0.5"] {
        if let WireFactorSource::Combine {
            sampling: Some(policy),
            ..
        } = &mut source
        {
            policy.filter.min_avg_amount_pct = Some(Threshold(pct.parse().unwrap()));
        }
        assert_eq!(
            fixture
                .resolve(&cache, &source, &bytes, (15, 41))
                .unwrap()
                .1,
            CacheOrigin::Miss
        );
    }
    if let WireFactorSource::Combine { extra_exprs, .. } = &mut source {
        extra_exprs[0] = "[steps]\noutput = 'unknown_field'".into();
    }
    assert!(fixture.resolve(&cache, &source, &bytes, (15, 41)).is_err());
    assert_eq!(cache.len(), 3);
}

// Exercise fail-fast PluginCacheMiss before factor signal binding and market loading,
// then verify mounted signal binding and market loading with a warm ref-only plugin cache.
pub(super) fn check_mounted_request(
    mut req: RunBacktestRequest,
    plugin_bytes: &[u8],
    plugin_sha256: &str,
) {
    let fixture = Fixture::new();
    let (source, bytes) = fixture.linear(Some(3.0));
    req.plugin_blob = None;
    req.blobs = bytes;
    req.market_manifest = Some(fixture.manifest);
    req.start_date = fixture.dates[36];
    req.end_date = Some(fixture.dates[56]);
    req.lookback_days = 3;
    req.mounted_factors[0].source = source;
    req.mounted_factors.push(WireBacktestFactor {
        slots: vec!["raw".into()],
        source: WireFactorSource::Expr {
            expr_toml: "[steps]\noutput = 'ts_sma(close, 3, 2)'".into(),
        },
    });
    let kernel = ComputeKernel::new(
        Arc::new(SharedDataEngine::new(fixture.store)),
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::new(0)),
    )
    .with_shared_cache_budget(16 * 1024 * 1024);
    let stop = AtomicBool::new(false);
    let run = |req: &RunBacktestRequest| {
        kernel.execute(ComputeRequest::RunBacktest(Box::new(req.clone())), &stop)
    };
    // Cold plugin cache must fail fast with zero factor computation, market loads, or progress.
    let mut progress_stages = Vec::new();
    let mut on_progress = |p: KernelProgress| {
        if let Some(stage) = p.stage {
            progress_stages.push(stage);
        }
    };
    let miss = kernel.execute_with_progress(
        ComputeRequest::RunBacktest(Box::new(req.clone())),
        &stop,
        Some(&mut on_progress),
    );
    assert!(
        matches!(miss, Err(ProtoError::PluginCacheMiss(_))),
        "{miss:?}"
    );
    assert!(kernel.signal_cache.is_empty());
    assert_eq!(kernel.market_cache.len(), 0);
    assert!(
        progress_stages.is_empty(),
        "unexpected progress on PluginCacheMiss: {progress_stages:?}"
    );

    // Warm the plugin cache and verify ref-only hot hits proceed through factor/market caching.
    drop(
        kernel
            .plugin_cache
            .acquire_strategy(
                &req.plugin_target_abi,
                plugin_sha256,
                Some(plugin_bytes),
                &stop,
            )
            .unwrap(),
    );
    for i in [36, 36, 24] {
        req.start_date = fixture.dates[i];
        let result = run(&req);
        assert!(
            matches!(result, Ok(ComputeResponse::BacktestCompleted(_))),
            "{result:?}"
        );
        assert_eq!(kernel.signal_cache.len(), if i == 36 { 2 } else { 3 });
        assert_eq!(kernel.market_cache.len(), if i == 36 { 1 } else { 2 });
    }
    req.blobs[0] ^= 1;
    assert!(matches!(
        run(&req),
        Err(ProtoError::Invalid("blob sha256 mismatch"))
    ));
    kernel.enforce_shared_cache_budget(0);
    assert!(kernel.signal_cache.is_empty());
}

#[test]
fn resolve_rejects_invalid_combine_post_neutralize() {
    use qsuite_factor_types::combine::{
        PostNeutralizeConfig, PostNeutralizeControls, PostNeutralizeStyle,
    };

    let fixture = Fixture::new();
    let (base_source, bytes) = fixture.start_invariant_linear(None);
    let cache = Arc::default();
    let valid = PostNeutralizeConfig {
        style: PostNeutralizeStyle::Vol,
        lookback_days: 20,
        strength: 0.5,
        controls: PostNeutralizeControls::SectorSize,
    };
    for bad in [
        PostNeutralizeConfig {
            strength: 0.0,
            ..valid.clone()
        },
        PostNeutralizeConfig {
            strength: -0.1,
            ..valid.clone()
        },
        PostNeutralizeConfig {
            strength: 1.1,
            ..valid.clone()
        },
        PostNeutralizeConfig {
            strength: f64::NAN,
            ..valid.clone()
        },
        PostNeutralizeConfig {
            strength: f64::INFINITY,
            ..valid.clone()
        },
        PostNeutralizeConfig {
            lookback_days: 4,
            ..valid.clone()
        },
        PostNeutralizeConfig {
            lookback_days: 251,
            ..valid
        },
    ] {
        let mut src = base_source.clone();
        if let WireFactorSource::Combine {
            post_neutralize, ..
        } = &mut src
        {
            *post_neutralize = Some(bad.clone());
        }
        let err = fixture
            .resolve(&cache, &src, &bytes, (15, 41))
            .expect_err(&format!("resolve must reject {bad:?}"));
        assert!(
            matches!(err, ProtoError::Invalid("invalid combine projection")),
            "expected invalid combine projection for {bad:?}, got {err:?}"
        );
    }
    assert!(cache.is_empty());
}
