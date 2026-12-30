mod cne5;
use super::*;
use qsuite_core::{Board, CALENDAR_START_DATE, SecurityInfo, TradeDate, TradingCalendar};
use qsuite_store::{DataStore, SnapshotTables};

fn make_kernel(store: DataStore) -> ComputeKernel {
    ComputeKernel::new(
        Arc::new(SharedDataEngine::new(store)),
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::new(0)),
    )
}

fn session(kernel: &ComputeKernel, id: Option<String>) -> DataEngine {
    let admission = IncrementalMemoryGuard::test_tight_512m_guard().enter(
        1,
        Default::default(),
        Default::default(),
        id,
    );
    kernel.admitted_session(admission)
}

fn request(task: GruEvalTask) -> EvalGruRequest {
    EvalGruRequest {
        eval: EvalConfig::new("2024-01-01".parse().unwrap()),
        fp: Default::default(),
        task,
        blobs: vec![],
    }
}

fn publish(store: &DataStore, days: &[u8], count: usize) -> String {
    let dates = std::iter::once(CALENDAR_START_DATE)
        .chain(
            days.iter()
                .map(|&day| TradeDate::from_ymd(2024, 1, day).unwrap()),
        )
        .collect();
    let securities = (0..count)
        .map(|i| {
            let id = format!("6000{i:02}.SH").parse().unwrap();
            SecurityInfo::stock(id, Board::Main, "Stock", CALENDAR_START_DATE, None).unwrap()
        })
        .collect::<Vec<_>>();
    store
        .publish_snapshot(
            &store.read_manifest().unwrap(),
            SnapshotTables {
                calendar: &TradingCalendar::new(dates).unwrap(),
                securities: &securities,
                index: None,
                industry: None,
                actions: &[],
                bars_by_year: &BTreeMap::new(),
            },
            true,
        )
        .unwrap();
    store.current_manifest_id().unwrap().unwrap()
}

#[test]
fn inclusive_weekdays_cover_every_start_and_end_weekday() {
    // 1969-12-22 was Monday. Span the epoch to check negative offsets too.
    for start_index in 0..7 {
        let date = |i| TradeDate::from_days_since_epoch(i - 10).unwrap();
        let start = date(start_index);
        for len in 1..=21 {
            let end = date(start_index + len - 1);
            let expected = (start_index..start_index + len)
                .filter(|i| i % 7 < 5)
                .count()
                .max(1) as u64;
            assert_eq!(estimate_trading_days(start, Some(end), None), expected);
            assert_eq!(estimate_trading_days(start, None, Some(end)), expected);
            assert_eq!(
                estimate_trading_days(start, Some(date(50)), Some(end)),
                expected
            );
        }
        assert_eq!(estimate_trading_days(start, None, None), 1);
        assert_eq!(estimate_trading_days(start, None, Some(date(-1))), 1);
    }
}

#[test]
fn advertised_training_limit_matches_guard_across_headroom_ranges() {
    for memory_limit_mb in [512, 8192, 65536] {
        let hello = WorkerHello {
            worker_id: "w".into(),
            session_id: "s".into(),
            memory_limit_mb,
            capabilities: WorkerCapabilities::new(true),
            name: "test".into(),
            kind: WorkerKind::Remote,
            build_id: QSUITE_BUILD_ID.into(),
            protocol_version: PROTOCOL_VERSION,
            pid: 1,
            cpu_cores: 4,
            compute_threads: 4,
            total_memory_mb: memory_limit_mb * 2,
            field_cache_limit_mb: 128,
            dedup_cache_limit_mb: 128,
            cas_disk_limit_mb: 0,
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
        };
        let guard = IncrementalMemoryGuard::new(&hello, || {});
        assert_eq!(hello.static_safe_limit_bytes(), guard.safe_limit_bytes());
    }
}

#[test]
fn estimated_bytes_follow_the_pin_across_cold_and_resident_generations() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE]).unwrap())
        .unwrap();
    let old_id = publish(&store, &[1, 4, 15], 3);
    let new_id = publish(&store, &[1, 4, 15, 22], 2);
    let kernel = make_kernel(store.clone());
    let old = session(&kernel, Some(old_id.clone()));
    let new = session(&kernel, Some(new_id));
    let legacy = session(&kernel, None);
    let expr = "[steps]\noutput = 'close'".to_string();
    let matrix = request(GruEvalTask::CorrMatrix {
        queries: vec![(
            1,
            WireFactorSource::Expr {
                expr_toml: expr.clone(),
            },
        )],
        targets: vec![],
    });
    let check = |data: &DataEngine, req: &EvalGruRequest, days, sec| {
        let expected = estimate_eval_gru_private_bytes(req, days, sec, 2).unwrap();
        assert!(expected > 0);
        assert_eq!(
            kernel
                .estimate_private_bytes_for_limit(&ComputeRequest::EvalGru(req.clone()), 0, data)
                .unwrap(),
            expected
        );
    };
    new.verify_pinned_manifest().unwrap();
    // Both bounds are Mondays. Jan 1 through Jan 15 includes 11 weekdays.
    check(&old, &matrix, 11, 3);
    assert_eq!(kernel.engine.security_count_hint(), 2);
    old.verify_pinned_manifest().unwrap();
    check(&new, &matrix, 16, 2);
    new.verify_pinned_manifest().unwrap();
    let archived = dir.path().join(format!("manifest.history/{old_id}.json"));
    std::fs::write(&archived, b"tampered").unwrap();
    // Resident metadata requires no further disk access and never promotes the old generation.
    check(&old, &matrix, 11, 3);
    check(&legacy, &matrix, 16, 2);
    let combine = RunCombineRequest {
        segment_start: matrix.eval.start,
        segment_end: None,
        eval_template: matrix.eval.clone(),
        combine_config: Default::default(),
        inputs: vec![],
        extra_inputs: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        leg_sources: vec![],
        blobs: vec![],
    };
    let rows = 11
        + combine.combine_config.required_history_days() as u64
        + combine.combine_config.train_window as u64;
    assert_eq!(
        kernel
            .estimate_private_bytes_for_limit(&ComputeRequest::RunCombine(combine.clone()), 0, &old)
            .unwrap(),
        rows * 3 * 4
    );
    let mut shard = RunCombineShardRequest {
        segment_start: combine.segment_start,
        segment_end: combine.segment_end,
        eval_template: combine.eval_template,
        combine_config: combine.combine_config,
        inputs: combine.inputs,
        extra_inputs: combine.extra_inputs,
        factor_set_slices: combine.factor_set_slices,
        fold_index_offset: 0,
        fold_start: 2,
        fold_end: 5,
        total_folds: 8,
    };
    shard.combine_config.sample_filter = Some(Box::default());
    let days = 3 * shard.combine_config.retrain_every as u64
        + shard.combine_config.required_history_days() as u64;
    let expected = (days + shard.combine_config.train_window as u64) * 3 * 4
        + 3 * (days * 2 + 366 * 16 + 1024);
    assert_eq!(
        kernel
            .estimate_private_bytes_for_limit(
                &ComputeRequest::RunCombineShard(shard),
                448 << 20,
                &old,
            )
            .unwrap(),
        expected
    );
    let mut bounded = matrix.clone();
    bounded.eval.end = Some("2024-01-05".parse().unwrap());
    check(&old, &bounded, 5, 3);
    bounded.eval.end = Some("2024-01-08".parse().unwrap());
    check(&old, &bounded, 6, 3);
    bounded.eval.end = Some("2024-02-02".parse().unwrap());
    check(&old, &bounded, 11, 3);
    check(&new, &bounded, 16, 2);
    check(&legacy, &bounded, 25, 2);
    let mut pair = request(GruEvalTask::CorrPairSpill {
        left: (1, expr.clone()),
        right: (2, expr),
    });
    check(&old, &pair, 3, 3);
    pair.eval.end = Some("2024-01-04".parse().unwrap());
    check(&old, &pair, 2, 3);
    pair.eval.end = Some("2024-01-22".parse().unwrap());
    check(&old, &pair, 3, 3);
    assert_eq!(
        old.market_window_shape("2024-01-16".parse().unwrap(), None)
            .unwrap(),
        (3, 0)
    );
    let cold = session(&make_kernel(store), Some(old_id));
    assert!(cold.pinned_market_shape().is_err());
}

#[test]
fn pinned_estimate_errors_keep_the_admission_classification() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let mut manifest = store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE]).unwrap())
        .unwrap();
    let kernel = make_kernel(store.clone());
    let run = |id| {
        kernel.execute_chunk(
            ComputeRequest::EvalGru(request(GruEvalTask::Prepare)),
            ChunkContext {
                req_id: 1,
                guard: IncrementalMemoryGuard::test_tight_512m_guard(),
                stop: Default::default(),
                drain: Default::default(),
                manifest: Some(id),
            },
            None,
            &mut ChunkExecStats::default(),
        )
    };
    for id in ["invalid".into(), "0".repeat(64)] {
        assert!(matches!(run(id), Err(ProtoError::ManifestMismatch(_))));
    }
    assert!(matches!(run(store.current_manifest_id().unwrap().unwrap()),
        Err(ProtoError::Eval(e)) if e.to_string().contains("security_info")));
    manifest.schema_version += 1;
    let bytes = serde_json::to_vec(&manifest).unwrap();
    std::fs::write(store.manifest_path(), &bytes).unwrap();
    assert!(matches!(run(qsuite_store::manifest_id_of_bytes(&bytes)),
        Err(ProtoError::Eval(e)) if e.to_string().contains("unsupported schema_version")));
}

#[test]
fn unrelated_estimates_ignore_an_unavailable_market_pin() {
    let dir = tempfile::tempdir().unwrap();
    let kernel = make_kernel(DataStore::new(dir.path()));
    let data = session(&kernel, Some("0".repeat(64)));
    let crypto = ComputeRequest::EvalCryptoFactor(Box::new(EvalCryptoFactorRequest {
        spec_toml: String::new(),
        params: BTreeMap::new(),
        instruments: vec![],
        eval_config: qsuite_factor_types::eval::TimeSeriesEvalConfig::new("1m".parse().unwrap(), 0),
        include_series: false,
    }));
    assert_eq!(
        kernel
            .estimate_private_bytes_for_limit(&crypto, 0, &data)
            .unwrap(),
        0
    );
    let cached = WireFingerprint {
        fp_config_hash: "hash".into(),
        data_latest_date: "2024-01-01".into(),
        start_date: "2024-01-01".into(),
        end_date: "2024-01-01".into(),
        universe: "all-stock".into(),
        neutralize: qsuite_eval::NeutralizeMode::None,
        sample_days: 1,
        security_count: 1,
        coverage_ratio: 1.0,
        encoding: FingerprintEncoding::Zlib,
        expanded_len: 1,
        blob_sha256: String::new(),
        data: BlobRef { offset: 0, len: 1 },
    };
    let mut screen = request(GruEvalTask::Screen {
        candidate: cached.clone(),
        threshold: 0.7,
        history: vec![(1, GruReference::Cached(cached))],
    });
    screen.blobs = vec![1; 20];
    let req = ComputeRequest::EvalGru(screen);
    assert_eq!(
        kernel
            .estimate_private_bytes_for_limit(&req, 0, &data)
            .unwrap(),
        20
    );
    let result = kernel.execute_chunk(
        ComputeRequest::FinalizeRound(FinalizeRoundBatch {
            panel_scope: "scope".into(),
            warmup_days: 0,
            accepted_promotions: vec![],
            invalidated_factor_ids: vec![1],
            clear_stash_hashes: vec![],
        }),
        ChunkContext {
            req_id: 2,
            guard: IncrementalMemoryGuard::test_tight_512m_guard(),
            stop: Arc::new(AtomicBool::new(true)),
            drain: Default::default(),
            manifest: Some("0".repeat(64)),
        },
        None,
        &mut ChunkExecStats::default(),
    );
    assert!(matches!(result, Ok(ComputeResponse::RoundFinalized)));
}
