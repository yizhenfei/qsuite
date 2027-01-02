use super::*;
use qsuite_core::{
    Board, DailyBar, Decimal, RiskStatus, SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_data_engine::SharedDataEngine;
use qsuite_eval::{ComputePool, DedupPanelCache, NeutralizeMode, UniverseSpec};
use qsuite_factor_types::combine::{
    CombineModelKind, FeaturePreprocess, FoldModelSnapshot, LinearFoldModel,
    encode_fold_models_blob,
};
use qsuite_factor_types::{BlobSha256, FactorSourceSpec};
use qsuite_worker_proto::{ComputeKernel, StreamChunkCallback, sha256_hex};

struct LocalCorrBackend<'a> {
    kernel: &'a ComputeKernel,
    dispatched_blocks: Vec<(usize, usize, bool)>,
    supply_log: Vec<(usize, usize, bool)>,
    fail_on_block: Option<usize>,
}

impl KernelBackend for LocalCorrBackend<'_> {
    fn execute_request(
        &mut self,
        _: ComputeRequest,
        _: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        panic!("factor_corr must use ordered streaming execution");
    }

    fn report_supply_spec(
        &mut self,
        stage: &str,
        spec: ComputeDemandSpec,
        units: usize,
        max_parallelism: usize,
    ) {
        assert_eq!(stage, "factor_corr");
        assert_eq!(spec.kind, ComputeKind::RankCorrelation);
        self.supply_log
            .push((units, max_parallelism, spec.requires_lightgbm));
    }

    fn execute_request_stream(
        &mut self,
        stream: RequestStream<'_>,
        stop: &AtomicBool,
        on_chunk: &mut StreamChunkCallback<'_>,
    ) -> std::result::Result<(), ProtoError> {
        let RequestStream::Ordered { source, .. } = stream else {
            panic!("expected ordered stream");
        };
        assert!(source.deliver_out_of_order());
        assert_eq!(source.kind(), ComputeKind::RankCorrelation);
        let len = source.len();
        let mut reqs = Vec::with_capacity(len);
        for i in 0..len {
            let spec = source.item_spec(i);
            let req = source.build_request(i)?;
            assert_eq!(spec.kind, ComputeKind::RankCorrelation);
            assert_eq!(spec.work_units, req.estimated_units());
            assert_eq!(spec.requires_lightgbm, req.requires_lightgbm());
            let ComputeRequest::EvalGru(ref eg) = req else {
                panic!("expected EvalGru");
            };
            let GruEvalTask::CorrMatrix {
                ref queries,
                ref targets,
            } = eg.task
            else {
                panic!("expected CorrMatrix");
            };
            self.dispatched_blocks
                .push((queries.len(), targets.len(), spec.requires_lightgbm));
            reqs.push(req);
        }

        // Execute out-of-order (reverse order) through a real Kernel to verify
        // out-of-order delivery and 100% bit-exactness.
        let mut responses = Vec::with_capacity(len);
        for (i, req) in reqs.into_iter().enumerate() {
            if self.fail_on_block == Some(i) {
                responses.push((
                    i,
                    Err(ProtoError::Storage("simulated block timeout".into())),
                ));
                continue;
            }
            let out = self.kernel.execute_with_progress(req, stop, None);
            responses.push((i, out));
        }
        for (i, res) in responses.into_iter().rev() {
            on_chunk(self, i..i + 1, res)?;
        }
        Ok(())
    }
}

fn seed_local_market() -> (tempfile::TempDir, ComputeKernel, EvalConfig) {
    let dir = tempfile::tempdir().unwrap();
    let store = qsuite_store::DataStore::new(dir.path());
    let dates: Vec<TradeDate> =
        std::iter::successors(Some(TradeDate::from_ymd(2024, 1, 2).unwrap()), |d| {
            d.next_day().ok()
        })
        .take(40)
        .collect();
    let listed = "2020-01-01".parse().unwrap();
    let mut securities =
        vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Idx", listed, None).unwrap()];
    let mut bars = Vec::new();
    for s in 0..12u32 {
        let id = format!("6000{s:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        let mut prev = 1000i64;
        for (t, &d) in dates.iter().enumerate() {
            let close = 1000 + ((s as i64 * 17 + t as i64 * 13) % 97);
            let open = 1000 + ((s as i64 * 11 + t as i64 * 7) % 89);
            let vol = 100 + ((s as i64 * 23 + t as i64 * 19) % 53);
            bars.push(DailyBar {
                security_id: id,
                trade_date: d,
                open: Decimal::from(open),
                high: Decimal::from(close.max(open)),
                low: Decimal::from(close.min(open)),
                close: Decimal::from(close),
                pre_close: Decimal::from(prev),
                volume: vol,
                amount: Decimal::from(close * vol),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
            prev = close;
        }
    }
    store
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(qsuite_core::CALENDAR_START_DATE)
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    store.publish_security_info(&securities).unwrap();
    store
        .publish_market_tables(&[], &[(2024, bars)].into(), true)
        .unwrap();
    let mut eval = EvalConfig::new(dates[10]);
    eval.end = Some(*dates.last().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.min_list_days = 0;
    let kernel = ComputeKernel::new(
        Arc::new(SharedDataEngine::new(store)),
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::new(64 * 1024 * 1024)),
    );
    (dir, kernel, eval)
}

fn build_factor_specs(
    count: usize,
    eval: &EvalConfig,
    blobs_dir: &Path,
) -> (Vec<i64>, BTreeMap<i64, FactorSourceSpec>) {
    let mut ids = Vec::with_capacity(count);
    let mut specs = BTreeMap::new();
    for i in 0..count {
        let id = (i + 1) as i64;
        ids.push(id);
        let spec = if i % 7 == 6 {
            let folds = vec![FoldModelSnapshot {
                fold_index: 0,
                pred_start: eval.start,
                pred_end: eval.end.unwrap(),
                best_iteration: 1,
                model_str: String::new(),
                members: vec![],
                linear: Some(LinearFoldModel {
                    intercept: 0.0,
                    weights: vec![[0.4, 0.55, 0.7, 0.85, 0.25][i % 5], -0.6],
                    feature_means: vec![0.0, 0.0],
                    feature_scales: vec![1.0, 1.0],
                    selected_alpha: 0.0,
                    min_valid_feature_ratio: 0.5,
                    missing_policy: Default::default(),
                }),
                active_input_indices: None,
            }];
            let bytes = encode_fold_models_blob(&folds).unwrap();
            let sha = sha256_hex(&bytes);
            let sub = blobs_dir.join(&sha[..2]);
            std::fs::create_dir_all(&sub).unwrap();
            std::fs::write(sub.join(&sha), &bytes).unwrap();
            FactorSourceSpec::Combine {
                factor_id: id,
                model_kind: CombineModelKind::Linear,
                preprocess: FeaturePreprocess::CsRank,
                sampling: None,
                signal_ema_halflife: None,
                post_neutralize: None,
                feature_neutralize: None,
                winsor_clip_sigma: None,
                train_universe: eval.universe.clone(),
                train_benchmark: eval.resolved_benchmark(),
                train_min_list_days: 0,
                input_exprs: vec![
                    "[steps]\noutput='open'".into(),
                    "[steps]\noutput='close'".into(),
                ],
                extra_exprs: vec![],
                ts_norm_window: None,
                ts_zscore_col_indices: vec![],
                leg_sources: vec![],
                model_blob_sha256: BlobSha256::new(sha).unwrap(),
            }
        } else {
            let expr = match i % 6 {
                0 => format!("close * {}.0", (i % 5) + 1),
                1 => format!("open - close * 0.{}", (i % 9) + 1),
                2 => format!("ts_mean(close, {})", (i % 5) + 2),
                3 => format!("ts_mean(volume, {})", (i % 4) + 2),
                4 => "-close".to_owned(), // duplicate expr across distinct ids
                _ => format!("cs_rank(close) + cs_rank(volume) * 0.{}", (i % 7) + 1),
            };
            FactorSourceSpec::Expr {
                factor_id: id,
                expr_toml: format!("[steps]\noutput='{expr}'"),
            }
        };
        specs.insert(id, spec);
    }
    (ids, specs)
}

fn monolithic_pairs(
    kernel: &ComputeKernel,
    eval: &EvalConfig,
    q_ids: &[i64],
    t_ids: &[i64],
    specs: &BTreeMap<i64, FactorSourceSpec>,
    blobs_dir: &Path,
) -> CorrPairsMap {
    let mut builder = qsuite_worker_proto::BlobAttachmentBuilder::new();
    let mut pack = |ids: &[i64]| {
        ids.iter()
            .map(|&id| {
                let src = qsuite_worker_proto::pack_wire_factor_source(
                    specs[&id].clone(),
                    blobs_dir,
                    &mut builder,
                )
                .unwrap();
                (id, src)
            })
            .collect::<Vec<_>>()
    };
    let queries = pack(q_ids);
    let targets = pack(t_ids);
    let blobs = builder.into_bytes();
    let ComputeResponse::EvalGru(out) = kernel
        .execute_with_progress(
            ComputeRequest::EvalGru(EvalGruRequest {
                eval: eval.clone(),
                fp: FingerprintConfig::default(),
                task: GruEvalTask::CorrMatrix { queries, targets },
                blobs,
            }),
            &AtomicBool::new(false),
            None,
        )
        .unwrap()
    else {
        panic!("expected EvalGru");
    };
    let EvalGruResponse::CorrPairs(pairs) = *out else {
        panic!("expected CorrPairs");
    };
    pairs
        .into_iter()
        .map(|p| {
            (
                pair_key(p.left_id, p.right_id),
                (p.mean_rank_corr, p.overlap_days),
            )
        })
        .collect()
}

#[test]
fn factor_corr_blocks_15x15_and_30x30_are_bit_exact_and_bounded() {
    let (_mkt_dir, kernel, eval) = seed_local_market();
    let blobs_dir = tempfile::tempdir().unwrap();

    for (n, expected_blocks, expected_diag) in
        [(15usize, 10usize, 4usize), (30usize, 36usize, 8usize)]
    {
        let (ids, specs) = build_factor_specs(n, &eval, blobs_dir.path());
        let q_blocks = pack_blocks(&ids, &specs, blobs_dir.path()).unwrap();
        assert!(q_blocks.iter().all(|(s, _)| s.len() <= BLOCK_MAX_SOURCES));

        let expected = monolithic_pairs(&kernel, &eval, &ids, &[], &specs, blobs_dir.path());
        let mut backend = LocalCorrBackend {
            kernel: &kernel,
            dispatched_blocks: Vec::new(),
            supply_log: Vec::new(),
            fail_on_block: None,
        };
        let actual = execute_factor_corr_blocks(
            &mut backend,
            &eval,
            &q_blocks,
            &[],
            false,
            &AtomicBool::new(false),
        )
        .unwrap();

        assert_eq!(backend.dispatched_blocks.len(), expected_blocks);
        // Diagonal blocks must be scheduled first (targets == 0), then off-diagonal blocks.
        assert!(
            backend.dispatched_blocks[..expected_diag]
                .iter()
                .all(|&(q, t, _)| q <= BLOCK_MAX_SOURCES && t == 0)
        );
        assert!(
            backend.dispatched_blocks[expected_diag..]
                .iter()
                .all(|&(q, t, _)| q <= BLOCK_MAX_SOURCES && t > 0 && t <= BLOCK_MAX_SOURCES)
        );
        assert_eq!(actual.len(), expected.len());
        for (key, &(exp_c, exp_d)) in &expected {
            let &(act_c, act_d) = actual.get(key).expect("missing pair");
            assert_eq!(act_d, exp_d, "overlap mismatch on {key:?}");
            assert_eq!(
                act_c.map(f64::to_bits),
                exp_c.map(f64::to_bits),
                "bit-exact mismatch on {key:?}"
            );
        }
        assert_eq!(backend.supply_log.len(), 2);
        assert_eq!(backend.supply_log[0].0, n * (n + 1) / 2);
        assert_eq!(backend.supply_log[1], (0, 0, false));
    }
}

#[test]
fn factor_corr_against_set_skips_self_only_block_and_clears_supply_on_error() {
    let (_mkt_dir, kernel, eval) = seed_local_market();
    let blobs_dir = tempfile::tempdir().unwrap();
    let (ids, specs) = build_factor_specs(10, &eval, blobs_dir.path());
    let q_ids = &ids[0..5];
    let t_ids = &ids[3..10]; // overlaps ids 4, 5
    let q_blocks = pack_blocks(q_ids, &specs, blobs_dir.path()).unwrap();
    let t_blocks = pack_blocks(t_ids, &specs, blobs_dir.path()).unwrap();

    let expected = monolithic_pairs(&kernel, &eval, q_ids, t_ids, &specs, blobs_dir.path());
    let mut backend = LocalCorrBackend {
        kernel: &kernel,
        dispatched_blocks: Vec::new(),
        supply_log: Vec::new(),
        fail_on_block: None,
    };
    let actual = execute_factor_corr_blocks(
        &mut backend,
        &eval,
        &q_blocks,
        &t_blocks,
        true,
        &AtomicBool::new(false),
    )
    .unwrap();
    assert_eq!(actual.len(), expected.len());
    for (key, &(exp_c, exp_d)) in &expected {
        let &(act_c, act_d) = actual.get(key).expect("missing against_set pair");
        assert_eq!(act_d, exp_d);
        assert_eq!(act_c.map(f64::to_bits), exp_c.map(f64::to_bits));
    }

    // Degenerate 1x1 self-only against_set produces 0 tasks cleanly.
    let self_block = pack_blocks(&[ids[0]], &specs, blobs_dir.path()).unwrap();
    let empty = execute_factor_corr_blocks(
        &mut backend,
        &eval,
        &self_block,
        &self_block,
        true,
        &AtomicBool::new(false),
    )
    .unwrap();
    assert!(empty.is_empty());

    // Error path must still clear SupplyForecast via CorrSupplyGuard.
    let mut failing = LocalCorrBackend {
        kernel: &kernel,
        dispatched_blocks: Vec::new(),
        supply_log: Vec::new(),
        fail_on_block: Some(0),
    };
    let err = execute_factor_corr_blocks(
        &mut failing,
        &eval,
        &q_blocks,
        &t_blocks,
        true,
        &AtomicBool::new(false),
    )
    .unwrap_err();
    assert!(err.to_string().contains("simulated block timeout"));
    assert_eq!(failing.supply_log.len(), 2);
    assert_eq!(failing.supply_log[1], (0, 0, false));
}

#[test]
fn factor_corr_blocks_validate_malformed_responses_and_lgbm_capability() {
    #[derive(Clone, Copy)]
    enum Fault {
        Truncate,
        Duplicate,
        WrongResp,
        WrongEvalGru,
        BadPairCount,
    }
    struct FaultBackend {
        fault: Fault,
        saw_lgbm: bool,
    }
    impl KernelBackend for FaultBackend {
        fn execute_request(
            &mut self,
            _: ComputeRequest,
            _: &AtomicBool,
        ) -> std::result::Result<ComputeResponse, ProtoError> {
            unreachable!()
        }
        fn report_supply_spec(&mut self, _: &str, spec: ComputeDemandSpec, _: usize, _: usize) {
            self.saw_lgbm |= spec.requires_lightgbm;
        }
        fn execute_request_stream(
            &mut self,
            stream: RequestStream<'_>,
            _: &AtomicBool,
            on_chunk: &mut StreamChunkCallback<'_>,
        ) -> std::result::Result<(), ProtoError> {
            let RequestStream::Ordered { source, .. } = stream else {
                panic!("expected ordered")
            };
            assert!(source.item_spec(0).requires_lightgbm);
            let _ = source.build_request(0)?;
            match self.fault {
                Fault::Truncate => Ok(()),
                Fault::Duplicate => {
                    let ok = ComputeResponse::EvalGru(Box::new(EvalGruResponse::CorrPairs(vec![
                        qsuite_worker_proto::SignedCorrPair {
                            left_id: 1,
                            right_id: 1,
                            mean_rank_corr: Some(1.0),
                            overlap_days: 5,
                        },
                    ])));
                    on_chunk(self, 0..1, Ok(ok.clone()))?;
                    on_chunk(self, 0..1, Ok(ok))?;
                    Ok(())
                }
                Fault::WrongResp => {
                    on_chunk(self, 0..1, Ok(ComputeResponse::RoundFinalized))?;
                    Ok(())
                }
                Fault::WrongEvalGru => {
                    on_chunk(
                        self,
                        0..1,
                        Ok(ComputeResponse::EvalGru(Box::new(
                            EvalGruResponse::Screened(vec![]),
                        ))),
                    )?;
                    Ok(())
                }
                Fault::BadPairCount => {
                    on_chunk(
                        self,
                        0..1,
                        Ok(ComputeResponse::EvalGru(Box::new(
                            EvalGruResponse::CorrPairs(vec![]),
                        ))),
                    )?;
                    Ok(())
                }
            }
        }
    }

    let eval = EvalConfig::new("2024-01-02".parse().unwrap());
    let lgbm_block: CorrBlock = (
        vec![(
            1,
            WireFactorSource::Combine {
                model_kind: CombineModelKind::Lgbm,
                preprocess: FeaturePreprocess::CsRank,
                sampling: None,
                signal_ema_halflife: None,
                post_neutralize: None,
                feature_neutralize: None,
                winsor_clip_sigma: None,
                train_universe: eval.universe.clone(),
                train_benchmark: eval.resolved_benchmark(),
                train_min_list_days: 0,
                input_exprs: vec!["[steps]\noutput='close'".into()],
                extra_exprs: vec![],
                ts_norm_window: None,
                ts_zscore_col_indices: vec![],
                leg_sources: vec![],
                model_sha256: "a".repeat(64),
                model_blob: BlobRef { offset: 0, len: 0 },
            },
        )],
        Vec::new(),
    );
    for fault in [
        Fault::Truncate,
        Fault::Duplicate,
        Fault::WrongResp,
        Fault::WrongEvalGru,
        Fault::BadPairCount,
    ] {
        let mut backend = FaultBackend {
            fault,
            saw_lgbm: false,
        };
        assert!(
            execute_factor_corr_blocks(
                &mut backend,
                &eval,
                std::slice::from_ref(&lgbm_block),
                &[],
                false,
                &AtomicBool::new(false),
            )
            .is_err()
        );
        assert!(backend.saw_lgbm);
    }
}

#[test]
fn overlapping_against_set_supply_forecast_debits_exact_dedup_units_without_early_exhaustion() {
    let (_mkt_dir, kernel, eval) = seed_local_market();
    let blobs_dir = tempfile::tempdir().unwrap();
    let (ids, specs) = build_factor_specs(10, &eval, blobs_dir.path());

    struct SupplyProbeBackend<'a> {
        kernel: &'a ComputeKernel,
        reported_units: Vec<usize>,
        remaining_units: usize,
        remaining_parallelism: usize,
        prefix_remaining_units: Vec<usize>,
        prefix_remaining_parallelism: Vec<usize>,
    }

    impl KernelBackend for SupplyProbeBackend<'_> {
        fn execute_request(
            &mut self,
            _: ComputeRequest,
            _: &AtomicBool,
        ) -> std::result::Result<ComputeResponse, ProtoError> {
            unreachable!()
        }

        fn report_supply_spec(
            &mut self,
            stage: &str,
            spec: ComputeDemandSpec,
            units: usize,
            max_parallelism: usize,
        ) {
            assert_eq!(stage, "factor_corr");
            assert_eq!(spec.kind, ComputeKind::RankCorrelation);
            self.reported_units.push(units);
            self.remaining_units = units;
            self.remaining_parallelism = max_parallelism.min(units);
        }

        fn execute_request_stream(
            &mut self,
            stream: RequestStream<'_>,
            stop: &AtomicBool,
            on_chunk: &mut StreamChunkCallback<'_>,
        ) -> std::result::Result<(), ProtoError> {
            let RequestStream::Ordered { source, .. } = stream else {
                panic!("expected ordered stream");
            };
            let len = source.len();
            assert!(len >= 2, "expected multi-block overlapping against_set");
            for i in 0..len {
                let spec = source.item_spec(i);
                let req = source.build_request(i)?;
                // Matches ClusterBackend::run_ordered debit_forecast_item exact debit inputs.
                let debited = req.estimated_units().max(1);
                let par_delta = spec.max_parallelism.max(1);
                assert_eq!(spec.work_units, debited);
                let take = debited.min(self.remaining_units);
                self.remaining_units = self.remaining_units.saturating_sub(take);
                self.remaining_parallelism = self.remaining_parallelism.saturating_sub(par_delta);
                self.prefix_remaining_units.push(self.remaining_units);
                self.prefix_remaining_parallelism
                    .push(self.remaining_parallelism);
                let out = self.kernel.execute_with_progress(req, stop, None);
                on_chunk(self, i..i + 1, out)?;
            }
            Ok(())
        }
    }

    for (q_ids, t_ids, expected_total) in [
        // q=[1..=5] (blocks [1..=4],[5]) vs t=[4..=10] (blocks [4..=7],[8..=10]):
        // 5*7 - 2 self-pairs (4,4) & (5,5) = 33
        (&ids[0..5], &ids[3..10], 33usize),
        // q=[1..=4] (1 block) vs t=[1..=8] (blocks [1..=4],[5..=8]):
        // block 0 has 4*4-4=12, block 1 has 4*4=16 -> total 28
        (&ids[0..4], &ids[0..8], 28usize),
    ] {
        let q_blocks = pack_blocks(q_ids, &specs, blobs_dir.path()).unwrap();
        let t_blocks = pack_blocks(t_ids, &specs, blobs_dir.path()).unwrap();
        let mut backend = SupplyProbeBackend {
            kernel: &kernel,
            reported_units: Vec::new(),
            remaining_units: 0,
            remaining_parallelism: 0,
            prefix_remaining_units: Vec::new(),
            prefix_remaining_parallelism: Vec::new(),
        };
        let actual = execute_factor_corr_blocks(
            &mut backend,
            &eval,
            &q_blocks,
            &t_blocks,
            true,
            &AtomicBool::new(false),
        )
        .unwrap();
        assert!(!actual.is_empty());
        assert_eq!(backend.reported_units, vec![expected_total, 0]);
        let blocks = backend.prefix_remaining_units.len();
        assert!(blocks >= 2);
        // Every prefix before the final block must still have positive remaining supply units.
        for &rem in &backend.prefix_remaining_units[..blocks - 1] {
            assert!(
                rem > 0,
                "supply forecast exhausted prematurely: {:?} (expected_total={expected_total})",
                backend.prefix_remaining_units
            );
        }
        assert_eq!(backend.prefix_remaining_units[blocks - 1], 0);
        assert_eq!(backend.prefix_remaining_parallelism[blocks - 1], 0);
        // CorrSupplyGuard drop must leave forecast completely cleared.
        assert_eq!(backend.remaining_units, 0);
        assert_eq!(backend.remaining_parallelism, 0);
    }
}
