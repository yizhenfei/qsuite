use super::*;
use crate::memory::{IncrementalMemoryGuard, ScratchDiskGuard};
use qsuite_combine::{CombineError, ScratchLease};
use qsuite_core::*;
use qsuite_eval::{NeutralizeMode, UniverseSpec};

const LONG: &str = "ts_mean(ts_sma(cs_rank(close), 20, 1), 7)";
fn expr(text: &str) -> String {
    format!("[steps]\noutput='{text}'")
}

fn request(eval: &EvalConfig, task: GruEvalTask) -> EvalGruRequest {
    EvalGruRequest {
        eval: eval.clone(),
        fp: Default::default(),
        task,
        blobs: vec![],
    }
}

fn pair(a: &str, b: &str) -> GruEvalTask {
    GruEvalTask::CorrPairSpill {
        left: (11, expr(a)),
        right: (22, expr(b)),
    }
}

fn matrix(a: &str, b: &str, same: bool) -> GruEvalTask {
    let source = |id, text| {
        (
            id,
            WireFactorSource::Expr {
                expr_toml: expr(text),
            },
        )
    };
    GruEvalTask::CorrMatrix {
        queries: vec![source(11, a)],
        targets: if same { vec![] } else { vec![source(22, b)] },
    }
}

fn market() -> (tempfile::TempDir, DataEngine, EvalConfig) {
    let dir = tempfile::tempdir().unwrap();
    let store = qsuite_store::DataStore::new(dir.path());
    let dates: Vec<_> =
        std::iter::successors(Some(TradeDate::from_ymd(2024, 1, 1).unwrap()), |d| {
            d.next_day().ok()
        })
        .take(215)
        .collect();
    let index = "000300.SH".parse().unwrap();
    let listed = "2020-01-01".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Index", listed, None).unwrap()];
    let mut bars = vec![];
    let mut members = vec![];
    for i in 0..32u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        // Warmup includes a former constituent before the base's first column.
        members.push(
            IndexConstituent::new(index, id, dates[0], (i == 0).then_some(dates[90])).unwrap(),
        );
        let mut prev = 10000;
        for (t, &trade_date) in dates.iter().enumerate() {
            let t = t as u32;
            let suspended = (t + 7 * i).is_multiple_of(29);
            let close = if suspended {
                prev
            } else {
                10000 + ((i + 3) * (t + 7) % 17) * 10
            };
            let volume = if suspended { 0 } else { 100 + (i * 3 + t) % 5 };
            bars.push(DailyBar {
                security_id: id,
                trade_date,
                open: close.into(),
                high: close.into(),
                low: close.into(),
                close: close.into(),
                pre_close: prev.into(),
                volume: volume.into(),
                amount: (volume * close).into(),
                has_price_limit: false,
                limit_up: Default::default(),
                limit_down: Default::default(),
                trade_status: if suspended {
                    TradeStatus::Suspended
                } else {
                    TradeStatus::Trading
                },
                risk_status: if (i + t).is_multiple_of(31) {
                    RiskStatus::St
                } else {
                    RiskStatus::Normal
                },
            });
            prev = close;
        }
    }
    let calendar = TradingCalendar::new(
        std::iter::once(CALENDAR_START_DATE)
            .chain(dates.iter().copied())
            .collect(),
    )
    .unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    store.publish_security_info(&securities).unwrap();
    let idx = IndexDailyBar::new(
        index,
        dates[0],
        10.into(),
        8.into(),
        10.into(),
        8.into(),
        10.into(),
        100,
        1000.into(),
    )
    .unwrap();
    store.publish_index_tables(&[idx], &members).unwrap();
    store
        .publish_market_tables(&[], &[(2024, bars)].into(), true)
        .unwrap();
    let mut eval = EvalConfig::new(dates[128]);
    eval.universe = UniverseSpec::Index(index);
    eval.neutralize = Some(NeutralizeMode::Market);
    eval.decay = 5;
    eval.min_list_days = 0;
    (dir, DataEngine::new(store), eval)
}

fn compare(
    session: &mut KernelSession<'_>,
    eval: &EvalConfig,
    a: &str,
    b: &str,
    same: bool,
) -> SignedCorrPair {
    let cache = session.panel_cache;
    cache.set_resident_target(0);
    assert!(cache.is_empty());
    cache.set_resident_target(1024 * 1024);
    let mut run = |task| {
        let EvalGruResponse::CorrPairs(mut pairs) = session
            .eval_gru(request(eval, task), &AtomicBool::new(false))
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(pairs.len(), 1);
        pairs.pop().unwrap()
    };
    let cold = run(matrix(a, b, same));
    assert_eq!(cache.len(), if same { 1 } else { 2 });
    let warm = run(matrix(a, b, same));
    cache.set_resident_target(0);
    let spilled = run(if same {
        GruEvalTask::CorrPairSpill {
            left: (11, expr(a)),
            right: (11, expr(b)),
        }
    } else {
        pair(a, b)
    });
    assert!(cache.is_empty());
    for actual in [warm, spilled] {
        assert_eq!(
            (actual.left_id, actual.right_id, actual.overlap_days),
            (cold.left_id, cold.right_id, cold.overlap_days)
        );
        assert_eq!(
            actual.mean_rank_corr.map(f64::to_bits),
            cold.mean_rank_corr.map(f64::to_bits),
            "{a} vs {b}"
        );
    }
    cold
}

#[test]
fn cold_warm_and_spilled_match_long_history_ties_and_grid_shifts() {
    let (_dir, mut data, mut eval) = market();
    let sessions = data.session_factory();
    let width = |warmup| {
        sessions
            .open()
            .prepare_projection_shared(&eval.signal_data_request(warmup, FieldSet::new()).unwrap())
            .unwrap()
            .securities()
            .len()
    };
    assert_eq!((width(0), width(107)), (31, 32));
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |s| {
        let smooth = compare(s, &eval, LONG, "ts_delta(ts_sma(volume, 8, 1), 19)", false);
        assert!(smooth.overlap_days > BLOCK_DAYS * 3);
        assert!(smooth.mean_rank_corr.is_some_and(|r| r.abs() < 0.99));
        assert!(
            compare(s, &eval, "close", "-close", false)
                .mean_rank_corr
                .is_some_and(|r| r < -0.99)
        );
        let sparse = "where(cs_rank(close)>0.93,cs_rank(volume),cs_rank(volume)/0)";
        assert!(compare(s, &eval, sparse, LONG, false).overlap_days > 0);
        assert_eq!(
            compare(s, &eval, "close", "close / 0", false).overlap_days,
            0
        );
        assert_eq!(
            compare(s, &eval, "close", "invalid", true).mean_rank_corr,
            Some(1.0)
        );
        assert_eq!(
            compare(s, &eval, "close - close", "close", true).mean_rank_corr,
            None
        );
        eval.neutralize = Some(NeutralizeMode::None);
        eval.decay = 37;
        assert!(
            compare(
                s,
                &eval,
                "ts_sma(ts_mean(close, 8), 12, 1)",
                "ts_rank(volume, 13)",
                false
            )
            .overlap_days
                > 50
        );
        eval.end = Some(eval.start.next_day().unwrap());
        assert_eq!(compare(s, &eval, "close", "volume", false).overlap_days, 1);
    });
}

#[test]
fn wire_capability_and_low_memory_admission() {
    let mut eval = EvalConfig::new("2015-12-31".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    let req = request(&eval, pair("close", LONG));
    let encoded = MasterToWorker::Request {
        req_id: 1,
        manifest_id: None,
        estimated_core_secs: None,
        payload: ComputeRequest::EvalGru(req.clone()),
    }
    .encode()
    .unwrap();
    let MasterToWorker::Request { payload, .. } = MasterToWorker::decode(&encoded).unwrap() else {
        panic!()
    };
    assert_eq!(payload.kind(), ComputeKind::RankCorrelation);
    assert_eq!(payload.estimated_units(), 1);
    assert!(!payload.requires_lightgbm());
    let mut caps = WorkerCapabilities::new(false);
    assert!(caps.supports(&payload));
    caps.compute_kinds
        .retain(|k| *k != ComputeKind::RankCorrelation);
    assert!(!caps.supports(&payload));
    let ComputeRequest::EvalGru(EvalGruRequest {
        task: GruEvalTask::CorrPairSpill { left, right },
        ..
    }) = payload
    else {
        panic!()
    };
    assert_eq!((left, right), ((11, expr("close")), (22, expr(LONG))));

    let (days, sec) = (516, 7463);
    let estimate =
        |req: &EvalGruRequest| estimate_eval_gru_private_bytes(req, days, sec, 16).unwrap();
    let normal = estimate(&request(&eval, matrix("close", LONG, false)));
    let reduced = estimate(&req);
    assert!(
        normal > 156 << 20 && reduced < 56 << 20,
        "normal={normal} reduced={reduced}"
    );
    let mut projected = req.clone();
    projected.eval.universe = UniverseSpec::Index("000300.SH".parse().unwrap());
    let index_bytes = estimate(&projected);
    assert!(index_bytes > reduced + days * sec * 24 && index_bytes < normal);
    assert_eq!(
        (normal >> 20, reduced >> 20, index_bytes >> 20),
        (166, 50, 156)
    );
    assert_eq!(
        reduced,
        estimate_eval_gru_private_bytes(&req, days, sec, 1).unwrap()
    );
    assert!(reduced > estimate(&request(&eval, pair("close", "open"))));
    let guard = IncrementalMemoryGuard::test_tight_512m_guard();
    let chunk = guard.enter(1, Default::default(), Default::default(), None);
    let _occupied = chunk.reserve_private(349 << 20).unwrap();
    assert!(matches!(
        chunk.reserve_entry(normal),
        Err(ProtoError::InsufficientMemory(_))
    ));
    let _held = chunk.reserve_entry(reduced).unwrap();
    assert!(matches!(
        chunk.reserve_private(56 << 20),
        Err(ProtoError::InsufficientMemory(_))
    ));
    assert!(estimate_eval_gru_private_bytes(&req, 1, u64::MAX / 10, 16).is_err());
    assert!(
        estimate_eval_gru_private_bytes(&request(&eval, pair("close", "bad_field")), days, sec, 1)
            .is_err()
    );
    assert_eq!(
        corr_pair_scratch_bytes(days, sec).unwrap(),
        combine_scratch_required_bytes(days * sec * 9, 0).unwrap()
    );
    assert!(corr_pair_scratch_bytes(u64::MAX, 2).is_err());
    assert!(corr_pair_scratch_bytes(u64::MAX / 9, 1).is_err());
}

#[test]
fn prepared_matrix_reprices_every_tile_and_does_not_charge_idle_threads() {
    let mut eval = EvalConfig::new("2015-12-31".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    let req = request(&eval, matrix("close", LONG, false));
    let plan = EvalMemoryPlan::prepare(&ComputeRequest::EvalGru(req.clone())).unwrap();
    let (days, securities) = (516, 7463);
    let estimate =
        |r: &EvalGruRequest, threads| plan.estimate(r, days, securities, threads).unwrap();
    let paired = estimate(&req, 2);
    assert_eq!(estimate(&req, 128), paired);
    assert!(paired > estimate(&req, 1));
    assert!(
        paired
            > estimate_eval_gru_private_bytes(
                &request(&eval, matrix("close", "open", false)),
                days,
                securities,
                2
            )
            .unwrap()
    );
    let diagonal = request(&eval, matrix("close", "", true));
    assert_eq!(estimate(&diagonal, 1), estimate(&diagonal, 128));
    for tile in [diagonal, request(&eval, pair("close", LONG))] {
        assert!(estimate(&tile, 2) < paired);
        for (d, n) in [(days, securities), (100, 800), (0, 800)] {
            assert_eq!(
                plan.estimate(&tile, d, n, 2).unwrap(),
                estimate_eval_gru_private_bytes(&tile, d, n, 2).unwrap()
            );
        }
    }
    eval.universe = UniverseSpec::Index("000300.SH".parse().unwrap());
    let index = request(&eval, matrix("close", LONG, false));
    assert!(
        estimate_eval_gru_private_bytes(&index, days, securities, 2).unwrap()
            > paired + days * securities * 48
    );
}

fn guard(available_bytes: u64) -> Arc<ScratchDiskGuard> {
    Arc::new(ScratchDiskGuard::with_probe(Some(0), move |_| {
        Some(ScratchVolumeStats {
            volume_id: "test".into(),
            total_bytes: 16 << 20,
            available_bytes,
        })
    }))
}

#[test]
fn scratch_exhaustion_busy_and_recovery_preserve_error_classes() {
    let (_dir, mut data, eval) = market();
    let stop = AtomicBool::new(false);
    let req = request(&eval, pair("close", "volume"));
    let bytes = corr_pair_scratch_bytes(86, 31).unwrap();
    KernelSession::with_local_cache(&mut data, &ComputePool::new(1), |s| {
        s.scratch = Some(guard(bytes - 1));
        assert!(matches!(
            s.eval_gru(req.clone(), &stop),
            Err(ProtoError::InsufficientTemporaryDisk(_))
        ));
        let disk = guard(bytes);
        s.scratch = Some(disk.clone());
        let held = disk.reserve(1, 1).unwrap();
        assert!(matches!(
            s.eval_gru(req.clone(), &stop),
            Err(ProtoError::ResourceBusy(_))
        ));
        drop(held);
        let EvalGruResponse::CorrPairs(rows) = s.eval_gru(req.clone(), &stop).unwrap() else {
            panic!()
        };
        assert_eq!(rows.len(), 1);
        assert!(rows[0].overlap_days > 0);
        assert!(matches!(
            s.eval_gru(request(&eval, pair("close", "not_a_field")), &stop),
            Err(ProtoError::Factor(_))
        ));
        let mut invalid = req.clone();
        invalid.blobs = vec![1];
        assert!(matches!(
            s.eval_gru(invalid, &stop),
            Err(ProtoError::Invalid(_))
        ));
        stop.store(true, Ordering::Release);
        assert!(matches!(s.eval_gru(req, &stop), Err(ProtoError::Cancelled)));
        let mut stats = WorkerTelemetry::default();
        disk.report(&mut stats);
        assert_eq!(
            (stats.scratch_reserved_bytes, stats.scratch_written_bytes),
            (0, 0)
        );
    });
    for kind in [io::ErrorKind::StorageFull, io::ErrorKind::QuotaExceeded] {
        assert!(matches!(
            disk_error(kind.into()),
            ProtoError::InsufficientTemporaryDisk(_)
        ));
    }
    assert!(
        matches!(disk_error(io::ErrorKind::UnexpectedEof.into()),ProtoError::Io(e) if e.kind()==io::ErrorKind::UnexpectedEof)
    );
}

struct CancelDuringWrite {
    guard: Arc<ScratchDiskGuard>,
    stop: Arc<AtomicBool>,
}

struct CancelLease {
    lease: Box<dyn ScratchLease>,
    stop: Arc<AtomicBool>,
}

impl ScratchAdmission for CancelDuringWrite {
    fn reserve(&self, logical: u64, required: u64) -> Result<Box<dyn ScratchLease>, CombineError> {
        assert_eq!(logical, 86 * 31 * 9);
        assert_eq!(required, corr_pair_scratch_bytes(86, 31).unwrap());
        Ok(Box::new(CancelLease {
            lease: self.guard.reserve(logical, required)?,
            stop: self.stop.clone(),
        }))
    }
}

impl ScratchLease for CancelLease {
    fn record_high_water(&self, bytes: u64) {
        self.lease.record_high_water(bytes);
        assert_eq!(bytes, 31 * 9);
        self.stop.store(true, Ordering::Release);
    }
}

#[test]
fn cancellation_during_write_releases_scratch_and_retry_succeeds() {
    let (_dir, data, eval) = market();
    let disk = CancelDuringWrite {
        guard: guard(corr_pair_scratch_bytes(86, 31).unwrap()),
        stop: Default::default(),
    };
    let run = |scratch: &dyn ScratchAdmission| {
        spill(
            &data.session_factory(),
            &eval,
            &(1, expr(LONG)),
            &(2, expr("volume")),
            Some(scratch),
            &disk.stop,
        )
    };
    assert!(matches!(run(&disk), Err(ProtoError::Cancelled)));
    assert!(disk.stop.load(Ordering::Acquire));
    let mut stats = WorkerTelemetry::default();
    disk.guard.report(&mut stats);
    assert_eq!(
        (stats.scratch_reserved_bytes, stats.scratch_written_bytes),
        (0, 0)
    );
    disk.stop.store(false, Ordering::Release);
    assert!(run(disk.guard.as_ref()).unwrap().overlap_days > 0);
}

#[test]
fn admitted_chunk_preserves_manifest_errors_and_completes_one_pair() {
    let (_dir, data, mut eval) = market();
    eval.end = Some(data.trading_dates_from(eval.start).unwrap()[57]);
    let kernel = ComputeKernel::new(
        data.shared().clone(),
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::new(0)),
    );
    let guard = IncrementalMemoryGuard::test_tight_512m_guard();
    let mut stats = ChunkExecStats::default();
    let mut run = |manifest| {
        kernel.execute_chunk(
            ComputeRequest::EvalGru(request(&eval, pair("close", "-close"))),
            ChunkContext {
                req_id: 1,
                guard: guard.clone(),
                stop: Default::default(),
                drain: Default::default(),
                manifest: Some(manifest),
            },
            None,
            &mut stats,
        )
    };
    assert!(matches!(
        run("0".repeat(64)),
        Err(ProtoError::ManifestMismatch(_))
    ));
    let ComputeResponse::EvalGru(result) =
        run(data.verify_pinned_manifest().unwrap().as_str().to_owned()).unwrap()
    else {
        panic!()
    };
    let EvalGruResponse::CorrPairs(pairs) = *result else {
        panic!()
    };
    assert_eq!(pairs.len(), 1);
    assert!(pairs[0].mean_rank_corr.is_some_and(|r| r < -0.99));
    assert_eq!(stats.completed_units, 1);
    let mut report = WorkerTelemetry::default();
    guard.report(&mut report);
    assert_eq!(
        (
            report.memory_reserved_mb,
            report.scratch_reserved_bytes,
            report.scratch_written_bytes
        ),
        (0, 0, 0)
    );
}
