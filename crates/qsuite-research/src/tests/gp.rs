use super::*;
use crate::gp::{
    GpCheckpointState, GpRunOutcome, ScreenBatchCtx, ScreenCandidate, ScreenFrameLimits,
    execute_gp_run, screen_evolution_corrs, screen_gate2_suspects,
};
use qsuite_core::MarketDomain;
use qsuite_factor_types::gp::{
    GpEliteOutcome, GpEvolutionConfig, GpFastMetrics, GpMineConfig, GpSeedConfig, GpSeedMode,
    GpSeedSource,
};
use qsuite_worker_proto::*;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[derive(Default)]
struct GpMockTrace {
    eval_gp_calls: usize,
    candidate_batches: Vec<EvalCandidatesBatch>,
    flip_candidates: bool,
    corrupt_batch: Option<usize>,
    screen_calls: usize,
    exact_dedup_calls: usize,
}

#[derive(Clone)]
struct GpMockBackend {
    hist_factor_id: i64,
    arena_end: String,
    blobs_dir: PathBuf,
    trace: Arc<Mutex<GpMockTrace>>,
    eval_seq: Arc<AtomicUsize>,
    fail_screen_on_call: Option<usize>,
    fail_screen_kind: ScreenFailKind,
}

#[derive(Clone, Copy)]
enum ScreenFailKind {
    TooLarge,
    Cancelled,
}

fn mock_report(expr_hash: &str, end_date: &str) -> FactorEvalReport {
    let start = "2020-01-01".parse().unwrap();
    let end = end_date.parse().unwrap();
    let ic = IcSummary {
        periods: 200,
        mean: Some(0.06),
        std: Some(0.08),
        ir: Some(0.75),
        annualized_ir: Some(2.5),
        t_stat: Some(4.0),
        win_rate: Some(0.65),
    };
    FactorEvalReport {
        research: None,
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: "gp-mock-eval".into(),
        param_overrides_json: "{}".into(),
        config: EvalSummaryConfig {
            start_date: start,
            end_date: end,
            data_latest_date: end,
            trading_days: 200,
            warmup_days: 0,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Sector,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: true,
        },
        ic: ic.clone(),
        rank_ic: ic,
        portfolio: PortfolioMetrics {
            excess_pnl: 1.0,
            total_excess_return: 0.15,
            ann_excess_return: 0.15,
            ann_raw_return: 0.18,
            ann_excess_vol: Some(0.10),
            ir: Some(1.5),
            max_drawdown: 0.05,
            max_dd_days: 5,
            calmar: Some(3.0),
            win_days_ratio: 0.6,
            fitness: Some(2.5),
            avg_long_count: 50.0,
            avg_pool_count: 100.0,
            one_sided_turnover: Some(0.15),
            two_sided_turnover: Some(0.30),
            margin_bps: Some(10.0),
        },
        constraints: ConstraintStats::default(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

fn mock_wire_fp(
    tag: &str,
    blobs_dir: &Path,
    builder: &mut BlobAttachmentBuilder,
) -> WireFingerprint {
    let fp = FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(tag).unwrap(),
        data_latest_date: "2024-12-31".parse().unwrap(),
        start_date: "2020-01-01".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days: 4,
        security_count: 4,
        coverage_ratio: 1.0,
        data: vec![1i8, 2, -1, -2, 3, -3, 4, -4, 1, 2, -1, -2, 3, -3, 4, -4],
    };
    let sha = FactorService::prepare_fingerprint_blob_in(blobs_dir, &fp).unwrap();
    let bytes = std::fs::read(qsuite_storage::blobs::blob_path(blobs_dir, &sha).unwrap()).unwrap();
    let data = builder.attach_bytes(&sha, &bytes).unwrap();
    WireFingerprint {
        fp_config_hash: tag.to_owned(),
        data_latest_date: "2024-12-31".into(),
        start_date: "2020-01-01".into(),
        end_date: "2024-12-31".into(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days: 4,
        security_count: 4,
        coverage_ratio: 1.0,
        encoding: FingerprintEncoding::Zlib,
        expanded_len: 16,
        blob_sha256: sha,
        data,
    }
}

impl KernelBackend for GpMockBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        _stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        match req {
            ComputeRequest::EvalGpBatch(batch) => {
                self.trace.lock().unwrap().eval_gp_calls += 1;
                let mut builder = BlobAttachmentBuilder::new();
                let items = batch
                    .items
                    .into_iter()
                    .map(|item| {
                        let k = self.eval_seq.fetch_add(1, Ordering::Relaxed);
                        let ir = 1.2 + (k % 10) as f64 * 0.15;
                        EvalGpBatchItemResult {
                            key_id: item.key_id,
                            metrics: Ok(GpFastMetrics {
                                coverage_ratio: 0.9,
                                max_tie_ratio: 0.05,
                                ic_periods: 120,
                                rank_ic_mean: Some(0.05),
                                rank_ic_std: Some(0.06),
                                rank_ic_ann_ir: Some(ir),
                                pos_subperiod_ratio: 0.75,
                                rank_autocorr_1d: Some(0.5),
                                viable: true,
                            }),
                            fingerprint: batch
                                .fp
                                .as_ref()
                                .map(|_| mock_wire_fp("gp-mock-fp", &self.blobs_dir, &mut builder)),
                        }
                    })
                    .collect();
                Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                    meta: ContextMeta {
                        warmup_days: batch.warmup_days,
                        fp_config_hash: "gp-mock-fp".into(),
                        panel_scope: "mock_scope".into(),
                        expected_dims: (4, 4),
                    },
                    items,
                    perf: DataEnginePerf::default(),
                    batch: EvalBatchPerf::default(),
                    blobs: builder.into_bytes(),
                }))
            }
            ComputeRequest::EvalCandidates(batch) => {
                let (flip, corrupt) = {
                    let mut trace = self.trace.lock().unwrap();
                    trace.candidate_batches.push(batch.clone());
                    (
                        trace.flip_candidates && batch.quality_gate.auto_flip_sign,
                        trace.corrupt_batch == Some(trace.candidate_batches.len()),
                    )
                };
                let mut builder = BlobAttachmentBuilder::new();
                let item_count = batch.items.len();
                let items = batch
                    .items
                    .into_iter()
                    .enumerate()
                    .map(|(idx, mut item)| {
                        if flip {
                            item.unflipped_toml = Some(item.expr_toml.clone());
                            item.expr_toml =
                                qsuite_worker_proto::gate::negate_factor_toml(&item.expr_toml)
                                    .unwrap();
                        }
                        let checked =
                            qsuite_factor::compile_expr(MarketDomain::CnA, &item.expr_toml)
                                .unwrap();
                        let passed = if batch.probe {
                            true
                        } else {
                            idx != 0 || item_count == 1
                        };
                        let mut report = mock_report(&checked.expr_hash, &self.arena_end);
                        if batch.probe {
                            report.rank_ic.mean = Some(0.03);
                            report.portfolio.fitness = Some(1.5 + idx as f64 * 0.1);
                            report.portfolio.two_sided_turnover = Some(0.3);
                        }
                        if corrupt {
                            report.expr_hash = "wrong".into();
                        }
                        let eval = CandidateEvaluation {
                            report,
                            verdict: QualityVerdict {
                                passed,
                                coverage_ratio: 0.9,
                                positive_period_ratio: 0.7,
                                max_single_period_share: 0.2,
                                failures: Vec::new(),
                            },
                            health: SignalHealthSummary {
                                valid_days: 120,
                                coverage_ratio: 0.9,
                                max_tie_ratio: 0.05,
                                rank_autocorr_1d: Some(0.5),
                                max_pos_rank_ic: 0.06,
                                max_pos_rank_ic_t_stat: 4.0,
                                max_abs_rank_ic: 0.06,
                                max_abs_rank_ic_t_stat: 4.0,
                            },
                            universe_avg: 100.0,
                            fingerprint: Some(mock_wire_fp(
                                "gp-mock-fp",
                                &self.blobs_dir,
                                &mut builder,
                            )),
                        };
                        EvalCandidateResult {
                            key_id: item.key_id,
                            expr_toml: item.expr_toml,
                            unflipped_toml: item.unflipped_toml,
                            raw_rank_ic_mean: Some(0.05),
                            evaluation: Ok(Some(eval)),
                        }
                    })
                    .collect();
                Ok(ComputeResponse::CandidatesEvaluated(EvalCandidatesOutput {
                    meta: ContextMeta {
                        warmup_days: batch.warmup_days,
                        fp_config_hash: "gp-mock-fp".into(),
                        panel_scope: "mock_scope".into(),
                        expected_dims: (4, 4),
                    },
                    items,
                    perf: DataEnginePerf::default(),
                    batch: EvalBatchPerf::default(),
                    memory: None,
                    blobs: builder.into_bytes(),
                }))
            }
            ComputeRequest::CurateScreen(batch) => {
                let call_no = {
                    let mut trace = self.trace.lock().unwrap();
                    trace.screen_calls += 1;
                    trace.screen_calls
                };
                if self.fail_screen_on_call == Some(call_no) {
                    return match self.fail_screen_kind {
                        ScreenFailKind::TooLarge => Err(ProtoError::TooLarge),
                        ScreenFailKind::Cancelled => Err(ProtoError::Cancelled),
                    };
                }
                let mut matches = vec![Vec::new(); batch.candidates.len()];
                if batch.candidates.len() >= 2 {
                    // Mark candidate 1 as suspected historical duplicate and intra-batch match.
                    matches[1].push(CoarseMatchWire {
                        id: self.hist_factor_id,
                        approx_abs_corr: 0.95,
                        approx_corr: 0.95,
                    });
                    matches[1].push(CoarseMatchWire {
                        id: -1,
                        approx_abs_corr: 0.94,
                        approx_corr: 0.94,
                    });
                }
                Ok(ComputeResponse::CurationScreened(
                    CurateScreenOutput::Screened {
                        comparisons: batch.candidates.len() as u64,
                        matches,
                    },
                ))
            }
            ComputeRequest::ExactDedup(batch) => {
                self.trace.lock().unwrap().exact_dedup_calls += 1;
                let mut historical_conflicts_by_pos = BTreeMap::new();
                if let Some(c) = batch
                    .candidates
                    .iter()
                    .find(|c| !c.historical_suspect_ids.is_empty())
                {
                    historical_conflicts_by_pos
                        .insert(c.candidate_pos, vec![(self.hist_factor_id, 0.97)]);
                }
                let intra_round_corrs = batch
                    .intra_round_pairs
                    .into_iter()
                    .map(|(a, b)| (a, b, 0.96))
                    .collect();
                Ok(ComputeResponse::DedupCompleted(ExactDedupOutput {
                    historical_conflicts_by_pos,
                    intra_round_corrs,
                    replacement_portfolios: BTreeMap::new(),
                    perf: DataEnginePerf::default(),
                    dedup: DedupWorkerPerf::default(),
                }))
            }
            other => Err(ProtoError::Invalid(Box::leak(
                format!("unexpected request in GP mock: {other:?}").into_boxed_str(),
            ))),
        }
    }
}

#[test]
fn gp_finalists_retry_stored_equivalent_after_flip_and_keep_other_direction() {
    let f = Fixture::new();
    let id = expression(&f.store, "close - open", FactorSource::Manual);
    let mut backend = GpMockBackend {
        hist_factor_id: id,
        arena_end: "2024-12-31".into(),
        blobs_dir: f.store.blobs_dir(),
        trace: Default::default(),
        eval_seq: Default::default(),
        fail_screen_on_call: None,
        fail_screen_kind: ScreenFailKind::TooLarge,
    };
    backend.trace.lock().unwrap().flip_candidates = true;
    let mut quality_gate = GpMineConfig::default().quality_gate;
    quality_gate.auto_flip_sign = true;
    let batch = EvalCandidatesBatch {
        eval: EvalConfig::new("2020-01-01".parse().unwrap()),
        fp: FingerprintConfig::default(),
        quality_gate,
        warmup_days: 7,
        probe: false,
        extra_fields: vec![],
        items: ["close", "open - close"]
            .into_iter()
            .enumerate()
            .map(|(pos, expr)| EvalCandidateItem {
                key_id: pos,
                candidate_index: pos,
                expr_toml: format!("[steps]\noutput = '{expr}'"),
                unflipped_toml: None,
            })
            .collect(),
    };
    let stop = AtomicBool::new(false);
    let (out, finalists) =
        crate::gp::eval_gp_finalists(&f.store, &mut backend, &stop, batch.clone()).unwrap();
    let mut trace = backend.trace.lock().unwrap();
    assert_eq!(trace.candidate_batches.len(), 2);
    let retry = &trace.candidate_batches[1];
    assert!(!retry.quality_gate.auto_flip_sign);
    assert_eq!(retry.warmup_days, 7);
    assert_eq!(retry.items.len(), 2);
    assert_eq!(
        retry.items[0].expr_toml,
        qsuite_worker_proto::gate::negate_factor_toml(&batch.items[0].expr_toml).unwrap()
    );
    assert_eq!(retry.items[1].expr_toml, "[steps]\noutput = 'close - open'");
    assert_eq!(out.items.len(), 2);
    for (pos, item) in out.items.iter().enumerate() {
        assert_eq!((item.key_id, retry.items[pos].candidate_index), (pos, pos));
        assert_eq!(item.expr_toml, retry.items[pos].expr_toml);
        let eval = item.evaluation.as_ref().unwrap().as_ref().unwrap();
        assert_eq!(eval.report.expr_hash, finalists.checked[&pos].expr_hash);
        assert!(
            !eval
                .fingerprint
                .as_ref()
                .unwrap()
                .data
                .bytes(&out.blobs)
                .unwrap()
                .is_empty()
        );
    }
    let diagnostic = |pos| {
        serde_json::from_str::<serde_json::Value>(
            &finalists.diagnostic(pos, serde_json::json!({"reason": "test"})),
        )
        .unwrap()
    };
    assert_eq!(
        diagnostic(1),
        serde_json::json!({"reason":"test", "raw_expr_toml":batch.items[1].expr_toml})
    );
    assert_eq!(diagnostic(0), serde_json::json!({"reason":"test"}));
    trace.corrupt_batch = Some(4);
    drop(trace);
    let err =
        crate::gp::eval_gp_finalists(&f.store, &mut backend, &stop, batch.clone()).unwrap_err();
    assert!(err.to_string().contains("report hash mismatch"));
    backend.trace.lock().unwrap().corrupt_batch = Some(5);
    let err = crate::gp::eval_gp_finalists(&f.store, &mut backend, &stop, batch).unwrap_err();
    assert!(err.to_string().contains("report hash mismatch"));
}

#[test]
fn execute_gp_run_covers_seeding_screening_dedup_admission_and_guards() {
    let f = Fixture::new();
    let svc = &f.store;
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp_exec_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let crypto_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "gp_crypto_arena",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let archived_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp_archived_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    svc.update_mining_arena(
        "gp_archived_arena",
        UpdateMiningArenaInput {
            status: Some(MiningArenaStatus::Archived),
            ..Default::default()
        },
    )
    .unwrap();

    // Seed 1 accepted factor with stored fingerprint blob and 1 rejection in active arena.
    let seed_expr = "[steps]\noutput = 'close'";
    let seed_checked = qsuite_factor::compile_expr(MarketDomain::CnA, seed_expr).unwrap();
    let seed_report = mock_report(&seed_checked.expr_hash, "2024-12-31");
    let fp = FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("gp-mock-fp").unwrap(),
        data_latest_date: "2024-12-31".parse().unwrap(),
        start_date: "2020-01-01".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days: 4,
        security_count: 4,
        coverage_ratio: 1.0,
        data: vec![1i8, -1, 2, -2, 1, -1, 2, -2, 1, -1, 2, -2, 1, -1, 2, -2],
    };
    let saved = svc
        .arenas()
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("seed_close"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &seed_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&seed_report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    svc.evals()
        .upsert_fingerprints(&[(saved.factor.id, &fp)])
        .unwrap();
    let rej_checked =
        qsuite_factor::compile_expr(MarketDomain::CnA, "[steps]\noutput = 'volume'").unwrap();
    svc.arenas()
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: arena.id,
            checked: &rej_checked,
            origin: ArenaRejectionOrigin::Llm,
            source_model: Some("m1"),
            hypothesis: None,
            reason: ArenaRejectReason::QualityFailed,
            summary_json: "{}",
        })
        .unwrap();

    let cfg = GpMineConfig {
        name: "gp_mock_run".into(),
        seed: GpSeedConfig {
            mode: GpSeedMode::Hybrid,
            source: GpSeedSource::ArenaAccepted,
            seed_factor_ids: Vec::new(),
            seed_ratio: 0.25,
            building_block_prob: 0.5,
        },
        evolution: GpEvolutionConfig {
            population_size: 12,
            generations: 2,
            rng_seed: 7,
            elitism_count: 3,
            tournament_size: 2,
            max_accepted: 5,
            ..Default::default()
        },
        window_probe: qsuite_factor_types::gate::WindowProbeConfig {
            enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };

    let mut backend = GpMockBackend {
        hist_factor_id: saved.factor.id,
        arena_end: "2024-12-31".into(),
        blobs_dir: svc.blobs_dir(),
        trace: Default::default(),
        eval_seq: Arc::new(AtomicUsize::new(0)),
        fail_screen_on_call: None,
        fail_screen_kind: ScreenFailKind::TooLarge,
    };
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);

    // Reject archived and crypto arenas cleanly.
    let arch_run = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: archived_arena.id,
            name: "bad_arch",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap_err();
    assert!(matches!(arch_run, FactorServiceError::Conflict(_)));
    let crypto_run = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: crypto_arena.id,
            name: "bad_crypto",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap_err();
    assert!(matches!(crypto_run, FactorServiceError::InvalidInput(_)));

    let run = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp_mock_run",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();
    let mut checkpoints: Vec<GpCheckpointState> = Vec::new();
    let mut stages = Vec::new();
    let mut on_progress = |p: qsuite_factor_types::gp::GpLiveProgress| stages.push(p.stage);
    let outcome = execute_gp_run(
        svc,
        run.task_id,
        &mut backend,
        &svc.blobs_dir(),
        None,
        &stop,
        &pause,
        |state| {
            checkpoints.push(state.clone());
            Ok(())
        },
        Some(&mut on_progress),
    )
    .unwrap();
    assert_eq!(outcome, GpRunOutcome::Completed);
    assert!(!checkpoints.is_empty());
    assert!(!stages.is_empty());

    let detail = svc
        .get_gp_mining_run_detail(run.task_id, Some(arena.id))
        .unwrap();
    assert!(!detail.elites.is_empty());
    assert!(
        detail.elites.iter().any(|e| matches!(
            e.outcome,
            GpEliteOutcome::Accepted | GpEliteOutcome::Gate2Dup | GpEliteOutcome::Gate1Failed
        )),
        "elites: {:?}",
        detail.elites
    );
    let trace = backend.trace.lock().unwrap();
    assert!(trace.eval_gp_calls >= 2);
    assert_eq!(trace.candidate_batches.len(), 1);
}

struct RecordedFrame {
    wire_frame_bytes: usize,
    expanded: usize,
    include_intra: bool,
    cand_ids: Vec<i64>,
}

#[derive(Default)]
struct RecordingScreenBackend {
    frames: Vec<RecordedFrame>,
    force_response: Option<ForceScreenResponse>,
}

enum ForceScreenResponse {
    NeedsFullSync,
    WrongLen,
    TooLarge,
}

impl KernelBackend for RecordingScreenBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        _stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        let ComputeRequest::CurateScreen(batch) = req else {
            return Err(ProtoError::Invalid("unexpected request"));
        };
        if let Some(force) = &self.force_response {
            return match force {
                ForceScreenResponse::NeedsFullSync => Ok(ComputeResponse::CurationScreened(
                    CurateScreenOutput::NeedsFullSync,
                )),
                ForceScreenResponse::WrongLen => Ok(ComputeResponse::CurationScreened(
                    CurateScreenOutput::Screened {
                        comparisons: 0,
                        matches: Vec::new(),
                    },
                )),
                ForceScreenResponse::TooLarge => Err(ProtoError::TooLarge),
            };
        }
        let expanded = batch.expanded_bytes()?;
        let blobs_len = batch.blobs.len();
        let cand_ids: Vec<i64> = batch.candidates.iter().map(|c| c.factor_id).collect();
        let rep_ids: Vec<i64> = batch.added_reps.iter().map(|r| r.factor_id).collect();
        let include_intra = batch.include_intra_candidates;
        let envelope = MasterToWorker::Request {
            req_id: u64::MAX,
            manifest_id: Some("f".repeat(64)),
            estimated_core_secs: Some(1234.5),
            payload: ComputeRequest::CurateScreen(batch),
        };
        let json_len = serde_json::to_vec(&envelope).unwrap().len();
        let wire_frame_bytes = json_len + 4 + blobs_len;
        self.frames.push(RecordedFrame {
            wire_frame_bytes,
            expanded,
            include_intra,
            cand_ids: cand_ids.clone(),
        });
        let mut matches = vec![Vec::new(); cand_ids.len()];
        for (i, &cand_id) in cand_ids.iter().enumerate() {
            for &rep_id in &rep_ids {
                if rep_id < 0 {
                    // Record every cross-chunk intra-candidate pair.
                    matches[i].push(CoarseMatchWire {
                        id: rep_id,
                        approx_abs_corr: 0.91,
                        approx_corr: 0.91,
                    });
                } else {
                    // Assign highest correlation to the highest/last historical factor_id.
                    let score = (rep_id as f64 / 100.0).min(0.99);
                    matches[i].push(CoarseMatchWire {
                        id: rep_id,
                        approx_abs_corr: score,
                        approx_corr: score,
                    });
                }
            }
            if include_intra && i > 0 {
                matches[i].push(CoarseMatchWire {
                    id: cand_ids[0],
                    approx_abs_corr: 0.92,
                    approx_corr: 0.92,
                });
            }
            let _ = cand_id;
        }
        Ok(ComputeResponse::CurationScreened(
            CurateScreenOutput::Screened {
                comparisons: (cand_ids.len() * rep_ids.len()) as u64,
                matches,
            },
        ))
    }
}

fn seed_fp_record(
    blobs_dir: &Path,
    factor_id: i64,
    tag: &str,
    sample_days: usize,
    security_count: usize,
    seed_byte: i8,
) -> qsuite_factor_types::FingerprintRecord {
    let data = vec![seed_byte; sample_days * security_count];
    let fp = FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(tag).unwrap(),
        data_latest_date: "2024-12-31".parse().unwrap(),
        start_date: "2020-01-01".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days,
        security_count,
        coverage_ratio: 1.0,
        data,
    };
    let sha = FactorService::prepare_fingerprint_blob_in(blobs_dir, &fp).unwrap();
    qsuite_factor_types::FingerprintRecord {
        factor_id,
        fp_config_hash: fp.fp_config_hash,
        data_latest_date: fp.data_latest_date,
        start_date: fp.start_date,
        end_date: fp.end_date,
        universe: fp.universe,
        neutralize: fp.neutralize,
        sample_days,
        security_count,
        coverage_ratio: 1.0,
        blob_sha256: qsuite_factor_types::BlobSha256::new(sha).unwrap(),
    }
}

fn mock_cand_wire(
    tag: &str,
    blobs_dir: &Path,
    builder: &mut BlobAttachmentBuilder,
    sample_days: usize,
    security_count: usize,
    seed_byte: i8,
) -> WireFingerprint {
    let data_vec = vec![seed_byte; sample_days * security_count];
    let fp = FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(tag).unwrap(),
        data_latest_date: "2024-12-31".parse().unwrap(),
        start_date: "2020-01-01".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days,
        security_count,
        coverage_ratio: 1.0,
        data: data_vec,
    };
    let sha = FactorService::prepare_fingerprint_blob_in(blobs_dir, &fp).unwrap();
    let bytes = std::fs::read(qsuite_storage::blobs::blob_path(blobs_dir, &sha).unwrap()).unwrap();
    let data = builder.attach_bytes(&sha, &bytes).unwrap();
    WireFingerprint {
        fp_config_hash: tag.to_owned(),
        data_latest_date: "2024-12-31".into(),
        start_date: "2020-01-01".into(),
        end_date: "2024-12-31".into(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days,
        security_count,
        coverage_ratio: 1.0,
        encoding: FingerprintEncoding::Zlib,
        expanded_len: sample_days * security_count,
        blob_sha256: sha,
        data,
    }
}

#[test]
fn curate_screen_chunks_within_json_envelope_and_expanded_budgets_without_dropping_reps() {
    let f = Fixture::new();
    let blobs_dir = f.store.blobs_dir();
    let tag = "gp-chunk-fp";
    let fp_cfg = FingerprintConfig {
        sample_days: 4,
        ..FingerprintConfig::default()
    };
    let stop = AtomicBool::new(false);

    // Identical tiny zlib blobs force chunking purely via serialized JSON metadata + envelope overhead.
    let mut rows: Vec<qsuite_factor_types::FingerprintRecord> = (1..=12)
        .map(|id| seed_fp_record(&blobs_dir, id, tag, 4, 4, 1))
        .collect();
    // Append one missing-blob record to ensure unreadable historical blobs are skipped without failing.
    let mut missing = seed_fp_record(&blobs_dir, 99, tag, 4, 4, 2);
    missing.blob_sha256 = qsuite_factor_types::BlobSha256::new("0".repeat(64)).unwrap();
    rows.push(missing);
    // Place the highest-correlation historical factor at the very end to prove nothing is dropped.
    rows.push(seed_fp_record(&blobs_dir, 50, tag, 4, 4, 3));

    let mut cand_builder = BlobAttachmentBuilder::new();
    let fp_a = mock_cand_wire(tag, &blobs_dir, &mut cand_builder, 4, 4, 1);
    let fp_b = mock_cand_wire(tag, &blobs_dir, &mut cand_builder, 4, 4, 3);
    let cand_blobs = cand_builder.into_bytes();

    // Budget fits ~3-4 WireCurationRep JSON entries per frame once envelope overhead is accounted for.
    let json_limits = ScreenFrameLimits {
        max_frame_bytes: 3_600,
        max_expanded_bytes: 1024 * 1024,
        envelope_headroom_bytes: 512,
    };
    let mut backend = RecordingScreenBackend::default();
    let mut ctx = ScreenBatchCtx {
        backend: &mut backend,
        blobs_dir: &blobs_dir,
        fp_hash: tag,
        threshold: 0.5,
        fp_cfg: &fp_cfg,
        include_intra_candidates: false,
        limits: json_limits,
        stop: &stop,
    };
    // Sparse key_ids (2, 5) also verify candidate IDs stay negative and map back by key_id, not row index.
    let max_corrs = screen_evolution_corrs(
        &mut ctx,
        vec![(2, fp_a.clone()), (5, fp_b.clone())],
        &cand_blobs,
        &rows,
    )
    .unwrap();
    assert!(
        backend.frames.len() >= 3,
        "expected JSON-budget chunking, got {} frames",
        backend.frames.len()
    );
    for frame in &backend.frames {
        assert!(
            frame.wire_frame_bytes <= json_limits.max_frame_bytes,
            "frame overflow: {} > {}",
            frame.wire_frame_bytes,
            json_limits.max_frame_bytes
        );
        assert!(frame.expanded <= json_limits.max_expanded_bytes);
        assert!(!frame.include_intra);
        assert!(frame.cand_ids.iter().all(|&id| id < 0));
    }
    assert_eq!(max_corrs.get(&2).copied(), Some(0.50));
    assert_eq!(max_corrs.get(&5).copied(), Some(0.50));
    assert!(!max_corrs.contains_key(&0));

    // Expanded-bytes budget forces chunking across BOTH candidates and reps, including cross-chunk intra pairs.
    let expanded_rows = vec![
        seed_fp_record(&blobs_dir, 10, tag, 4, 25, 1),
        seed_fp_record(&blobs_dir, 20, tag, 4, 25, 2),
        seed_fp_record(&blobs_dir, 30, tag, 4, 25, 3),
    ];
    let mut big_builder = BlobAttachmentBuilder::new();
    let c0 = mock_cand_wire(tag, &blobs_dir, &mut big_builder, 4, 25, 1);
    let c1 = mock_cand_wire(tag, &blobs_dir, &mut big_builder, 4, 25, 2);
    let c2 = mock_cand_wire(tag, &blobs_dir, &mut big_builder, 4, 25, 3);
    let big_blobs = big_builder.into_bytes();
    let screen_cands = vec![
        ScreenCandidate::new(-1, c0, &big_blobs).unwrap(),
        ScreenCandidate::new(-2, c1, &big_blobs).unwrap(),
        ScreenCandidate::new(-3, c2, &big_blobs).unwrap(),
    ];
    let cand_pos_map = vec![100, 200, 300];
    let expanded_limits = ScreenFrameLimits {
        max_frame_bytes: 128 * 1024,
        max_expanded_bytes: 250, // each factor is 100 bytes expanded -> max 1 cand + 1 rep per frame
        envelope_headroom_bytes: 512,
    };
    let mut gate2_backend = RecordingScreenBackend::default();
    let mut gate2_ctx = ScreenBatchCtx {
        backend: &mut gate2_backend,
        blobs_dir: &blobs_dir,
        fp_hash: tag,
        threshold: 0.5,
        fp_cfg: &fp_cfg,
        include_intra_candidates: true,
        limits: expanded_limits,
        stop: &stop,
    };
    let suspects =
        screen_gate2_suspects(&mut gate2_ctx, &screen_cands, &cand_pos_map, &expanded_rows)
            .unwrap();
    assert!(
        gate2_backend.frames.len() >= 9,
        "frames: {}",
        gate2_backend.frames.len()
    );
    for frame in &gate2_backend.frames {
        assert!(frame.wire_frame_bytes <= expanded_limits.max_frame_bytes);
        assert!(frame.expanded <= expanded_limits.max_expanded_bytes);
    }
    assert_eq!(suspects.hist_ids, BTreeSet::from([10, 20, 30]));
    assert_eq!(
        suspects.intra_pairs,
        vec![(100, 200), (100, 300), (200, 300)]
    );
    assert_eq!(suspects.positions, BTreeSet::from([100, 200, 300]));

    // Empty historical rows with multiple candidates must still emit intra-candidate screening.
    let mut intra_only_backend = RecordingScreenBackend::default();
    let mut intra_only_ctx = ScreenBatchCtx {
        backend: &mut intra_only_backend,
        blobs_dir: &blobs_dir,
        fp_hash: tag,
        threshold: 0.5,
        fp_cfg: &fp_cfg,
        include_intra_candidates: true,
        limits: expanded_limits,
        stop: &stop,
    };
    let intra_only =
        screen_gate2_suspects(&mut intra_only_ctx, &screen_cands[..2], &[10, 20], &[]).unwrap();
    assert_eq!(intra_only.intra_pairs, vec![(10, 20)]);
    assert_eq!(intra_only_backend.frames.len(), 1);
    assert!(!intra_only_backend.frames[0].include_intra);
}

#[test]
fn curate_screen_propagates_errors_instead_of_silently_bypassing_gate2() {
    let f = Fixture::new();
    let svc = &f.store;
    let blobs_dir = svc.blobs_dir();
    let tag = "gp-err-fp";
    let fp_cfg = FingerprintConfig {
        sample_days: 4,
        ..FingerprintConfig::default()
    };
    let stop = AtomicBool::new(false);
    let rows = vec![seed_fp_record(&blobs_dir, 1, tag, 4, 4, 1)];
    let mut cb = BlobAttachmentBuilder::new();
    let fp = mock_cand_wire(tag, &blobs_dir, &mut cb, 4, 4, 1);
    let cblobs = cb.into_bytes();
    let cand = vec![ScreenCandidate::new(-1, fp.clone(), &cblobs).unwrap()];

    // Non-Screened response, wrong length, and TooLarge must all return Err.
    for force in [
        ForceScreenResponse::NeedsFullSync,
        ForceScreenResponse::WrongLen,
        ForceScreenResponse::TooLarge,
    ] {
        let mut backend = RecordingScreenBackend {
            frames: Vec::new(),
            force_response: Some(force),
        };
        let mut ctx = ScreenBatchCtx {
            backend: &mut backend,
            blobs_dir: &blobs_dir,
            fp_hash: tag,
            threshold: 0.5,
            fp_cfg: &fp_cfg,
            include_intra_candidates: false,
            limits: ScreenFrameLimits::default(),
            stop: &stop,
        };
        assert!(screen_gate2_suspects(&mut ctx, &cand, &[0], &rows).is_err());
    }

    // Single historical rep exceeding frame/expanded budget alongside candidate must fail instead of dropping or looping.
    for limits in [
        ScreenFrameLimits {
            max_frame_bytes: 1_500,
            max_expanded_bytes: 1024,
            envelope_headroom_bytes: 256,
        },
        ScreenFrameLimits {
            max_frame_bytes: 128 * 1024,
            max_expanded_bytes: 24, // cand is 16 bytes, rep is 16 bytes -> 32 > 24
            envelope_headroom_bytes: 256,
        },
    ] {
        let mut backend = RecordingScreenBackend::default();
        let mut ctx = ScreenBatchCtx {
            backend: &mut backend,
            blobs_dir: &blobs_dir,
            fp_hash: tag,
            threshold: 0.5,
            fp_cfg: &fp_cfg,
            include_intra_candidates: false,
            limits,
            stop: &stop,
        };
        let err = screen_gate2_suspects(&mut ctx, &cand, &[0], &rows).unwrap_err();
        assert!(
            err.to_string().contains("message exceeds size limit"),
            "unexpected error for limits {limits:?}: {err}"
        );
    }

    // End-to-end execute_gp_run: CurateScreen TooLarge in evolution and in finalization must fail.
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp_err_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let seed_checked =
        qsuite_factor::compile_expr(MarketDomain::CnA, "[steps]\noutput = 'close'").unwrap();
    let seed_report = mock_report(&seed_checked.expr_hash, "2024-12-31");
    let saved = svc
        .arenas()
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("seed_close_err"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &seed_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&seed_report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    let hist_fp = FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("gp-mock-fp").unwrap(),
        data_latest_date: "2024-12-31".parse().unwrap(),
        start_date: "2020-01-01".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days: 4,
        security_count: 4,
        coverage_ratio: 1.0,
        data: vec![1i8; 16],
    };
    svc.evals()
        .upsert_fingerprints(&[(saved.factor.id, &hist_fp)])
        .unwrap();

    let cfg = GpMineConfig {
        name: "gp_err_run".into(),
        seed: GpSeedConfig {
            mode: GpSeedMode::Hybrid,
            source: GpSeedSource::ArenaAccepted,
            seed_factor_ids: Vec::new(),
            seed_ratio: 0.25,
            building_block_prob: 0.5,
        },
        evolution: GpEvolutionConfig {
            population_size: 12,
            generations: 1,
            rng_seed: 11,
            elitism_count: 3,
            tournament_size: 2,
            max_accepted: 3,
            ..Default::default()
        },
        window_probe: qsuite_factor_types::gate::WindowProbeConfig {
            enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };

    for (label, fail_call, kind, expect_substr) in [
        (
            "evo_too_large",
            1usize,
            ScreenFailKind::TooLarge,
            "message exceeds size limit",
        ),
        (
            "gate2_too_large",
            2usize,
            ScreenFailKind::TooLarge,
            "message exceeds size limit",
        ),
        ("evo_cancelled", 1usize, ScreenFailKind::Cancelled, "paused"),
    ] {
        let run = svc
            .create_gp_mining_run(CreateGpMiningRunInput {
                mining_arena_id: arena.id,
                name: &format!("gp_err_{label}"),
                config: &cfg,
                submitted_by: None,
            })
            .unwrap();
        let mut backend = GpMockBackend {
            hist_factor_id: saved.factor.id,
            arena_end: "2024-12-31".into(),
            blobs_dir: blobs_dir.clone(),
            trace: Default::default(),
            eval_seq: Arc::new(AtomicUsize::new(0)),
            fail_screen_on_call: Some(fail_call),
            fail_screen_kind: kind,
        };
        let pause = AtomicBool::new(false);
        let err = execute_gp_run(
            svc,
            run.task_id,
            &mut backend,
            &blobs_dir,
            None,
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains(expect_substr),
            "unexpected error for call {fail_call}: {err}"
        );
        let detail = svc
            .get_gp_mining_run_detail(run.task_id, Some(arena.id))
            .unwrap();
        assert!(
            detail
                .elites
                .iter()
                .all(|e| e.outcome != GpEliteOutcome::Accepted),
            "must not admit elites when CurateScreen fails: {:?}",
            detail.elites
        );
    }
}

#[test]
fn gp_window_probe_and_quota_exceeded_are_recorded() {
    let f = Fixture::empty();
    let svc = &f.store;
    let blobs_dir = f.dir.join("blobs");
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-probe-arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let seed_expr = "[steps]\noutput = 'cs_rank(ts_mean(close, 10))'";
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, seed_expr).unwrap();
    let seed_report = mock_report(&checked.expr_hash, "2024-12-31");
    let saved = svc
        .arenas()
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("seed_probe"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&seed_report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    let hist_fp = FactorFingerprint {
        fp_config_hash: "gp-mock-fp".parse().unwrap(),
        data_latest_date: "2024-12-31".parse().unwrap(),
        start_date: "2020-01-01".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days: 4,
        security_count: 4,
        coverage_ratio: 1.0,
        data: vec![1i8, -1, 2, -2, 1, -1, 2, -2, 1, -1, 2, -2, 1, -1, 2, -2],
    };
    svc.evals()
        .upsert_fingerprints(&[(saved.factor.id, &hist_fp)])
        .unwrap();

    let cfg = GpMineConfig {
        name: "gp_probe_quota".into(),
        seed: GpSeedConfig {
            mode: GpSeedMode::Hybrid,
            source: GpSeedSource::ArenaAccepted,
            seed_factor_ids: Vec::new(),
            seed_ratio: 0.25,
            building_block_prob: 0.5,
        },
        evolution: GpEvolutionConfig {
            population_size: 16,
            generations: 1,
            rng_seed: 23,
            elitism_count: 4,
            tournament_size: 2,
            max_accepted: 1,
            ..Default::default()
        },
        window_probe: qsuite_factor_types::gate::WindowProbeConfig {
            enabled: true,
            grid: vec![5, 10, 20, 40],
            require_neighbor_support: true,
        },
        dedup_gate: qsuite_factor_types::gate::DedupGateConfig {
            max_abs_rank_corr: 0.99,
            coarse_margin: 0.01,
            ..Default::default()
        },
        ..Default::default()
    };

    struct ProbeBackend {
        arena_end: String,
        blobs_dir: std::path::PathBuf,
        probe_calls: usize,
        probe_pass: bool,
        seq: AtomicUsize,
    }
    impl KernelBackend for ProbeBackend {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match req {
                ComputeRequest::EvalGpBatch(batch) => {
                    let mut builder = BlobAttachmentBuilder::new();
                    let items = batch
                        .items
                        .into_iter()
                        .map(|item| {
                            let k = self.seq.fetch_add(1, Ordering::Relaxed);
                            EvalGpBatchItemResult {
                                key_id: item.key_id,
                                metrics: Ok(GpFastMetrics {
                                    coverage_ratio: 0.9,
                                    max_tie_ratio: 0.05,
                                    ic_periods: 120,
                                    rank_ic_mean: Some(0.05),
                                    rank_ic_std: Some(0.06),
                                    rank_ic_ann_ir: Some(1.2 + (k % 10) as f64 * 0.1),
                                    pos_subperiod_ratio: 0.75,
                                    rank_autocorr_1d: Some(0.5),
                                    viable: true,
                                }),
                                fingerprint: batch.fp.as_ref().map(|_| {
                                    mock_wire_fp("gp-mock-fp", &self.blobs_dir, &mut builder)
                                }),
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: "gp-mock-fp".into(),
                            panel_scope: "probe_scope".into(),
                            expected_dims: (4, 4),
                        },
                        items,
                        perf: DataEnginePerf::default(),
                        batch: EvalBatchPerf::default(),
                        blobs: builder.into_bytes(),
                    }))
                }
                ComputeRequest::EvalCandidates(batch) => {
                    if batch.probe {
                        self.probe_calls += 1;
                    }
                    let mut builder = BlobAttachmentBuilder::new();
                    let items = batch
                        .items
                        .into_iter()
                        .enumerate()
                        .map(|(idx, item)| {
                            if batch.probe && idx == 0 {
                                return EvalCandidateResult {
                                    key_id: item.key_id,
                                    expr_toml: item.expr_toml,
                                    unflipped_toml: None,
                                    raw_rank_ic_mean: Some(0.01),
                                    evaluation: Ok(None),
                                };
                            }
                            if batch.probe && !self.probe_pass && idx == 2 {
                                return EvalCandidateResult {
                                    key_id: item.key_id,
                                    expr_toml: item.expr_toml,
                                    unflipped_toml: None,
                                    raw_rank_ic_mean: None,
                                    evaluation: Err(ProtoError::Invalid("probe err").into()),
                                };
                            }
                            let expr_toml = if batch.probe && self.probe_pass && idx == 1 {
                                "[steps]\noutput = 'cs_rank(ts_mean(close, 10))'".to_owned()
                            } else {
                                item.expr_toml
                            };
                            let checked =
                                qsuite_factor::compile_expr(MarketDomain::CnA, &expr_toml).unwrap();
                            let mut report = mock_report(&checked.expr_hash, &self.arena_end);
                            report.rank_ic.mean = Some(0.03);
                            report.portfolio.fitness =
                                Some(if batch.probe && self.probe_pass && idx == 1 {
                                    10.0
                                } else {
                                    1.5 + idx as f64 * 0.1
                                });
                            report.portfolio.two_sided_turnover = Some(0.3);
                            let passed = if batch.probe {
                                self.probe_pass
                            } else {
                                idx >= 2
                            };
                            let failures = if passed {
                                Vec::new()
                            } else {
                                vec![qsuite_worker_proto::QualityFailure::LowRankIcIr]
                            };
                            let eval = CandidateEvaluation {
                                report,
                                verdict: QualityVerdict {
                                    passed,
                                    coverage_ratio: 0.9,
                                    positive_period_ratio: 0.7,
                                    max_single_period_share: 0.2,
                                    failures,
                                },
                                health: SignalHealthSummary {
                                    valid_days: 120,
                                    coverage_ratio: 0.9,
                                    max_tie_ratio: 0.05,
                                    rank_autocorr_1d: Some(0.5),
                                    max_pos_rank_ic: 0.06,
                                    max_pos_rank_ic_t_stat: 4.0,
                                    max_abs_rank_ic: 0.06,
                                    max_abs_rank_ic_t_stat: 4.0,
                                },
                                universe_avg: 100.0,
                                fingerprint: Some(mock_wire_fp(
                                    "gp-mock-fp",
                                    &self.blobs_dir,
                                    &mut builder,
                                )),
                            };
                            EvalCandidateResult {
                                key_id: item.key_id,
                                expr_toml,
                                unflipped_toml: None,
                                raw_rank_ic_mean: Some(0.03),
                                evaluation: Ok(Some(eval)),
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::CandidatesEvaluated(EvalCandidatesOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: "gp-mock-fp".into(),
                            panel_scope: "probe_scope".into(),
                            expected_dims: (4, 4),
                        },
                        items,
                        perf: DataEnginePerf::default(),
                        batch: EvalBatchPerf::default(),
                        memory: None,
                        blobs: builder.into_bytes(),
                    }))
                }
                ComputeRequest::CurateScreen(batch) => {
                    let matches = vec![Vec::new(); batch.candidates.len()];
                    Ok(ComputeResponse::CurationScreened(
                        CurateScreenOutput::Screened {
                            comparisons: batch.candidates.len() as u64,
                            matches,
                        },
                    ))
                }
                ComputeRequest::ExactDedup(_) => {
                    Ok(ComputeResponse::DedupCompleted(ExactDedupOutput::default()))
                }
                _ => Err(ProtoError::Invalid("unexpected request in probe test")),
            }
        }
    }

    for (label, probe_pass) in [("pass", true), ("fail", false)] {
        let run = svc
            .create_gp_mining_run(CreateGpMiningRunInput {
                mining_arena_id: arena.id,
                name: &format!("gp_probe_{label}"),
                config: &cfg,
                submitted_by: None,
            })
            .unwrap();
        let mut backend = ProbeBackend {
            arena_end: "2024-12-31".into(),
            blobs_dir: blobs_dir.clone(),
            probe_calls: 0,
            probe_pass,
            seq: AtomicUsize::new(0),
        };
        let stop = AtomicBool::new(false);
        let pause = AtomicBool::new(false);
        let outcome = execute_gp_run(
            svc,
            run.task_id,
            &mut backend,
            &blobs_dir,
            None,
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap();
        assert_eq!(outcome, GpRunOutcome::Completed);
        let detail = svc
            .get_gp_mining_run_detail(run.task_id, Some(arena.id))
            .unwrap();
        assert!(
            detail
                .elites
                .iter()
                .any(|e| e.outcome == GpEliteOutcome::QuotaExceeded),
            "expected QuotaExceeded elite in {label}: {:?}",
            detail.elites
        );
        if !probe_pass && backend.probe_calls > 0 {
            assert!(
                detail
                    .elites
                    .iter()
                    .any(|e| e.outcome == GpEliteOutcome::WindowProbeFailed),
                "expected WindowProbeFailed elite: {:?}",
                detail.elites
            );
        }
    }
}
