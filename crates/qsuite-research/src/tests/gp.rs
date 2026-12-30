mod evolution_corr;
mod style_gate;
use super::*;
use crate::gp::{
    GpCheckpointState, GpRunOutcome, ScreenBatchCtx, ScreenCandidate, ScreenFrameLimits,
    compute_split_dates, execute_gp_run, screen_gate2_suspects,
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
        scope_coverage: None,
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
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

const MOCK_TRAIN_FP: &str = "gp-mock-train-fp";

fn seed_mock_training_cache(
    svc: &FactorService,
    arena_id: i64,
    cfg: &GpMineConfig,
    sample: &FactorFingerprint,
) {
    let split = compute_split_dates(
        &sample.start_date.to_string(),
        &sample.end_date.to_string(),
        cfg.split.evo_train_ratio,
    )
    .unwrap();
    let fp = FactorFingerprint {
        fp_config_hash: MOCK_TRAIN_FP.parse().unwrap(),
        start_date: split.train_start,
        end_date: split.train_end,
        ..sample.clone()
    };
    let rows: Vec<_> = svc
        .accepted_factor_ids_in_arena(arena_id)
        .unwrap()
        .into_iter()
        .map(|id| (id, &fp))
        .collect();
    svc.evals().upsert_fingerprints(&rows).unwrap();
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
                            fingerprint: batch.fp.as_ref().map(|_| WireFingerprint {
                                start_date: batch.eval.start.to_string(),
                                end_date: batch.eval.end.unwrap().to_string(),
                                ..mock_wire_fp(MOCK_TRAIN_FP, &self.blobs_dir, &mut builder)
                            }),
                        }
                    })
                    .collect();
                Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                    meta: ContextMeta {
                        warmup_days: batch.warmup_days,
                        fp_config_hash: MOCK_TRAIN_FP.into(),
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
                                positive_month_ratio: None,
                                max_single_month_pnl_share: None,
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
                    if batch.include_intra_candidates {
                        matches[1].push(CoarseMatchWire {
                            id: -1,
                            approx_abs_corr: 0.94,
                            approx_corr: 0.94,
                        });
                    }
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
            job_id: None,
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
            job_id: None,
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

    seed_mock_training_cache(svc, arena.id, &cfg, &fp);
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
    // A missing blob goes directly to exact review alongside the candidates found by screening.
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
    let candidates = [
        ScreenCandidate::new(-1, fp_a, &cand_blobs).unwrap(),
        ScreenCandidate::new(-2, fp_b, &cand_blobs).unwrap(),
    ];
    let suspects = screen_gate2_suspects(&mut ctx, &candidates, &[2, 5], &rows).unwrap();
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
    let expected = (1..=12).chain([50, 99]).collect::<Vec<_>>();
    assert_eq!(suspects.hist_by_pos[&2], expected);
    assert_eq!(suspects.hist_by_pos[&5], expected);
    assert_eq!(suspects.positions, BTreeSet::from([2, 5]));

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
            job_id: None,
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

    seed_mock_training_cache(svc, arena.id, &cfg, &hist_fp);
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
    let blobs_dir = svc.blobs_dir();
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
            job_id: None,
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
                                fingerprint: batch.fp.as_ref().map(|_| WireFingerprint {
                                    start_date: batch.eval.start.to_string(),
                                    end_date: batch.eval.end.unwrap().to_string(),
                                    ..mock_wire_fp(MOCK_TRAIN_FP, &self.blobs_dir, &mut builder)
                                }),
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: MOCK_TRAIN_FP.into(),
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
                                    positive_month_ratio: None,
                                    max_single_month_pnl_share: None,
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
        seed_mock_training_cache(svc, arena.id, &cfg, &hist_fp);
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

#[test]
fn gp_window_probe_rebinds_stored_equivalent_and_tightens_watermark() {
    let f = Fixture::empty();
    let svc = &f.store;
    let blobs_dir = f.dir.join("blobs");
    let arena_late = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-probe-late-2026",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2026-12-04",
            ..Default::default()
        })
        .unwrap();
    let arena_early = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-probe-early-2024",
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

    // Arena 1 stores a verbose equivalent spelling with different expr_hash and same oriented_canonical_hash.
    let verbose_toml = "[steps]\noutput = 'cs_rank(cs_rank(ts_mean(close, 20)))'";
    let concise_toml = "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'";
    let verbose_checked = qsuite_factor::compile_expr(MarketDomain::CnA, verbose_toml).unwrap();
    let concise_checked = qsuite_factor::compile_expr(MarketDomain::CnA, concise_toml).unwrap();
    assert_eq!(
        verbose_checked.oriented_canonical_hash,
        concise_checked.oriented_canonical_hash
    );
    assert_ne!(verbose_checked.expr_hash, concise_checked.expr_hash);

    let late_report = mock_report(&verbose_checked.expr_hash, "2026-12-04");
    let late_saved = svc
        .arenas()
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_late.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("gp_late_equiv"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &verbose_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Gp,
                    source_model: Some("stgp"),
                    arena_id: arena_late.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&late_report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    assert_eq!(
        late_saved.factor.discovery_end_date.as_deref(),
        Some("2026-12-04")
    );

    let cfg = GpMineConfig {
        name: "gp_probe_rebind".into(),
        seed: GpSeedConfig {
            mode: GpSeedMode::Random,
            source: GpSeedSource::ArenaAccepted,
            seed_factor_ids: Vec::new(),
            seed_ratio: 0.0,
            building_block_prob: 0.0,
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
            require_neighbor_support: false,
        },
        dedup_gate: qsuite_factor_types::gate::DedupGateConfig {
            max_abs_rank_corr: 0.99,
            coarse_margin: 0.01,
            ..Default::default()
        },
        ..Default::default()
    };

    struct ProbeRebindBackend {
        blobs_dir: std::path::PathBuf,
        concise_toml: String,
        verbose_toml: String,
        rebind_calls: usize,
        mismatch_rebind: bool,
        seq: AtomicUsize,
    }
    impl KernelBackend for ProbeRebindBackend {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match req {
                ComputeRequest::EvalGpBatch(batch) => {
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
                                fingerprint: None,
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: "gp-rebind-fp".into(),
                            panel_scope: "rebind_scope".into(),
                            expected_dims: (4, 4),
                        },
                        items,
                        perf: DataEnginePerf::default(),
                        batch: EvalBatchPerf::default(),
                        blobs: Vec::new(),
                    }))
                }
                ComputeRequest::EvalCandidates(batch) => {
                    let is_rebind = !batch.probe
                        && !batch.quality_gate.auto_flip_sign
                        && batch.items.iter().any(|i| i.expr_toml == self.verbose_toml);
                    if is_rebind {
                        self.rebind_calls += 1;
                    }
                    let mut builder = BlobAttachmentBuilder::new();
                    let items = batch
                        .items
                        .into_iter()
                        .enumerate()
                        .map(|(idx, item)| {
                            let expr_toml = if batch.probe {
                                self.concise_toml.clone()
                            } else {
                                item.expr_toml
                            };
                            let checked =
                                qsuite_factor::compile_expr(MarketDomain::CnA, &expr_toml).unwrap();
                            let mut report = mock_report(&checked.expr_hash, "2024-12-31");
                            if is_rebind && self.mismatch_rebind {
                                report.expr_hash = "deadbeef".into();
                            }
                            report.rank_ic.mean = Some(0.04);
                            report.portfolio.fitness = Some(2.0 + idx as f64 * 0.1);
                            report.portfolio.two_sided_turnover = Some(0.25);
                            // Initial batch fails Gate 1 (triggers window_probe); probe & rebind pass.
                            let passed = batch.probe || is_rebind;
                            let failures = if passed {
                                Vec::new()
                            } else {
                                vec![qsuite_worker_proto::QualityFailure::LowRankIcIr]
                            };
                            EvalCandidateResult {
                                key_id: item.key_id,
                                expr_toml,
                                unflipped_toml: None,
                                raw_rank_ic_mean: Some(0.04),
                                evaluation: Ok(Some(CandidateEvaluation {
                                    report,
                                    verdict: QualityVerdict {
                                        passed,
                                        coverage_ratio: 0.9,
                                        positive_period_ratio: 0.7,
                                        positive_month_ratio: None,
                                        max_single_month_pnl_share: None,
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
                                        "gp-rebind-fp",
                                        &self.blobs_dir,
                                        &mut builder,
                                    )),
                                })),
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::CandidatesEvaluated(EvalCandidatesOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: "gp-rebind-fp".into(),
                            panel_scope: "rebind_scope".into(),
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
                _ => Err(ProtoError::Invalid(
                    "unexpected request in probe rebind test",
                )),
            }
        }
    }

    // 1. Mismatch on probe stored-equiv rebind fails explicitly with hash mismatch error.
    let run_err = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_early.id,
            name: "gp_probe_rebind_mismatch",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();
    let mut bad_backend = ProbeRebindBackend {
        blobs_dir: blobs_dir.clone(),
        concise_toml: concise_toml.into(),
        verbose_toml: verbose_toml.into(),
        rebind_calls: 0,
        mismatch_rebind: true,
        seq: AtomicUsize::new(0),
    };
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);
    let err = execute_gp_run(
        svc,
        run_err.task_id,
        &mut bad_backend,
        &blobs_dir,
        None,
        &stop,
        &pause,
        |_| Ok(()),
        None,
    )
    .unwrap_err();
    assert!(bad_backend.rebind_calls >= 1);
    assert!(err.to_string().contains("hash mismatch"), "got {err}");

    // 2. Clean rebind accepts the elite reusing late_saved.factor.id and tightens watermark to 2024-12-31.
    let run_ok = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_early.id,
            name: "gp_probe_rebind_ok",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();
    let mut ok_backend = ProbeRebindBackend {
        blobs_dir: blobs_dir.clone(),
        concise_toml: concise_toml.into(),
        verbose_toml: verbose_toml.into(),
        rebind_calls: 0,
        mismatch_rebind: false,
        seq: AtomicUsize::new(0),
    };
    let outcome = execute_gp_run(
        svc,
        run_ok.task_id,
        &mut ok_backend,
        &blobs_dir,
        None,
        &stop,
        &pause,
        |_| Ok(()),
        None,
    )
    .unwrap();
    assert_eq!(outcome, GpRunOutcome::Completed);
    assert!(ok_backend.rebind_calls >= 1);
    let detail = svc
        .get_gp_mining_run_detail(run_ok.task_id, Some(arena_early.id))
        .unwrap();
    let accepted = detail
        .elites
        .iter()
        .find(|e| e.outcome == GpEliteOutcome::Accepted)
        .expect("expected accepted probe elite");
    assert_eq!(accepted.factor_id, Some(late_saved.factor.id));
    assert_eq!(
        svc.get_global_factor(&late_saved.factor.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2024-12-31")
    );
}

#[test]
fn gp_window_probe_rebind_failed_quality_rejects_and_preserves_watermark() {
    let f = Fixture::empty();
    let svc = &f.store;
    let blobs_dir = f.dir.join("blobs");
    let arena_late = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-rebind-fail-late-2026",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2026-12-04",
            ..Default::default()
        })
        .unwrap();
    let arena_early = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-rebind-fail-early-2024",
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

    // Arena 1 stores `neg(ts_corr(volume, close, 2))` (2026-12-04).
    // Arena 2 window_probe picks `neg(ts_corr(close, volume, 2))` (same oriented_canonical_hash,
    // different expr_hash), then rebind re-evaluation returns WeakRankIc with no fingerprint.
    let stored_toml = "[steps]\noutput = 'neg(ts_corr(volume, close, 2))'";
    let probed_toml = "[steps]\noutput = 'neg(ts_corr(close, volume, 2))'";
    let stored_checked = qsuite_factor::compile_expr(MarketDomain::CnA, stored_toml).unwrap();
    let probed_checked = qsuite_factor::compile_expr(MarketDomain::CnA, probed_toml).unwrap();
    assert_eq!(
        stored_checked.oriented_canonical_hash,
        probed_checked.oriented_canonical_hash
    );
    assert_ne!(stored_checked.expr_hash, probed_checked.expr_hash);

    let late_report = mock_report(&stored_checked.expr_hash, "2026-12-04");
    let late_saved = svc
        .arenas()
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_late.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("gp_late_corr_pair"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &stored_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Gp,
                    source_model: Some("stgp"),
                    arena_id: arena_late.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&late_report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    assert_eq!(
        late_saved.factor.discovery_end_date.as_deref(),
        Some("2026-12-04")
    );

    let cfg = GpMineConfig {
        name: "gp_rebind_fail_gate1".into(),
        seed: GpSeedConfig {
            mode: GpSeedMode::Random,
            source: GpSeedSource::ArenaAccepted,
            seed_factor_ids: Vec::new(),
            seed_ratio: 0.0,
            building_block_prob: 0.0,
        },
        evolution: GpEvolutionConfig {
            population_size: 16,
            generations: 1,
            rng_seed: 23,
            elitism_count: 4,
            tournament_size: 2,
            max_accepted: 4,
            ..Default::default()
        },
        window_probe: qsuite_factor_types::gate::WindowProbeConfig {
            enabled: true,
            grid: vec![2, 5, 10, 20],
            require_neighbor_support: false,
        },
        dedup_gate: qsuite_factor_types::gate::DedupGateConfig {
            max_abs_rank_corr: 0.80,
            coarse_margin: 0.01,
            ..Default::default()
        },
        ..Default::default()
    };

    #[derive(Clone, Copy)]
    enum RebindFailMode {
        WeakRankIc,
        MissingFingerprint,
    }

    struct RebindFailBackend {
        blobs_dir: std::path::PathBuf,
        probed_toml: String,
        stored_toml: String,
        mode: RebindFailMode,
        rebind_calls: usize,
        seq: AtomicUsize,
    }
    impl KernelBackend for RebindFailBackend {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            _stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match req {
                ComputeRequest::EvalGpBatch(batch) => {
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
                                fingerprint: None,
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: "gp-rebind-fail-fp".into(),
                            panel_scope: "rebind_fail_scope".into(),
                            expected_dims: (4, 4),
                        },
                        items,
                        perf: DataEnginePerf::default(),
                        batch: EvalBatchPerf::default(),
                        blobs: Vec::new(),
                    }))
                }
                ComputeRequest::EvalCandidates(batch) => {
                    let is_rebind = !batch.probe
                        && !batch.quality_gate.auto_flip_sign
                        && batch.items.iter().any(|i| i.expr_toml == self.stored_toml);
                    if is_rebind {
                        self.rebind_calls += 1;
                    }
                    let mut builder = BlobAttachmentBuilder::new();
                    let items = batch
                        .items
                        .into_iter()
                        .map(|item| {
                            let expr_toml = if batch.probe {
                                self.probed_toml.clone()
                            } else {
                                item.expr_toml
                            };
                            let checked =
                                qsuite_factor::compile_expr(MarketDomain::CnA, &expr_toml).unwrap();
                            let mut report = mock_report(&checked.expr_hash, "2024-12-31");
                            report.portfolio.fitness = Some(2.0);
                            report.portfolio.two_sided_turnover = Some(0.25);
                            let (passed, failures, rank_ic, fp) = if batch.probe {
                                (
                                    true,
                                    Vec::new(),
                                    0.04281,
                                    Some(mock_wire_fp(
                                        "gp-rebind-fail-fp",
                                        &self.blobs_dir,
                                        &mut builder,
                                    )),
                                )
                            } else if is_rebind {
                                match self.mode {
                                    RebindFailMode::WeakRankIc => (
                                        false,
                                        vec![qsuite_worker_proto::QualityFailure::WeakRankIc],
                                        0.03384,
                                        None,
                                    ),
                                    RebindFailMode::MissingFingerprint => {
                                        (true, Vec::new(), 0.045, None)
                                    }
                                }
                            } else {
                                (
                                    false,
                                    vec![qsuite_worker_proto::QualityFailure::LowRankIcIr],
                                    0.04281,
                                    None,
                                )
                            };
                            report.rank_ic.mean = Some(rank_ic);
                            EvalCandidateResult {
                                key_id: item.key_id,
                                expr_toml,
                                unflipped_toml: None,
                                raw_rank_ic_mean: Some(rank_ic),
                                evaluation: Ok(Some(CandidateEvaluation {
                                    report,
                                    verdict: QualityVerdict {
                                        passed,
                                        coverage_ratio: 0.9,
                                        positive_period_ratio: 0.7,
                                        positive_month_ratio: None,
                                        max_single_month_pnl_share: None,
                                        max_single_period_share: 0.2,
                                        failures,
                                    },
                                    health: SignalHealthSummary {
                                        valid_days: 120,
                                        coverage_ratio: 0.9,
                                        max_tie_ratio: 0.05,
                                        rank_autocorr_1d: Some(0.5),
                                        max_pos_rank_ic: rank_ic,
                                        max_pos_rank_ic_t_stat: 3.0,
                                        max_abs_rank_ic: rank_ic,
                                        max_abs_rank_ic_t_stat: 3.0,
                                    },
                                    universe_avg: 100.0,
                                    fingerprint: fp,
                                })),
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::CandidatesEvaluated(EvalCandidatesOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: "gp-rebind-fail-fp".into(),
                            panel_scope: "rebind_fail_scope".into(),
                            expected_dims: (4, 4),
                        },
                        items,
                        perf: DataEnginePerf::default(),
                        batch: EvalBatchPerf::default(),
                        memory: None,
                        blobs: builder.into_bytes(),
                    }))
                }
                _ => Err(ProtoError::Invalid(
                    "unexpected request when rebound probe fails Gate 1",
                )),
            }
        }
    }

    for (label, mode) in [
        ("weak_rank_ic", RebindFailMode::WeakRankIc),
        ("missing_fp", RebindFailMode::MissingFingerprint),
    ] {
        let run = svc
            .create_gp_mining_run(CreateGpMiningRunInput {
                mining_arena_id: arena_early.id,
                name: &format!("gp_rebind_fail_{label}"),
                config: &cfg,
                submitted_by: None,
            })
            .unwrap();
        let mut backend = RebindFailBackend {
            blobs_dir: blobs_dir.clone(),
            probed_toml: probed_toml.into(),
            stored_toml: stored_toml.into(),
            mode,
            rebind_calls: 0,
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
        assert_eq!(outcome, GpRunOutcome::Completed, "mode={label}");
        assert!(backend.rebind_calls >= 1, "mode={label}");
        let detail = svc
            .get_gp_mining_run_detail(run.task_id, Some(arena_early.id))
            .unwrap();
        assert!(
            detail
                .elites
                .iter()
                .all(|e| e.outcome != GpEliteOutcome::Accepted),
            "rebound failure ({label}) must never be Accepted: {:?}",
            detail.elites
        );
        assert!(
            detail
                .elites
                .iter()
                .any(|e| e.outcome == GpEliteOutcome::Gate1Failed && e.factor_id.is_none()),
            "rebound failure ({label}) must record Gate1Failed with factor_id=None: {:?}",
            detail.elites
        );
        if matches!(mode, RebindFailMode::WeakRankIc) {
            assert!(
                detail
                    .elites
                    .iter()
                    .any(|e| e.diagnostic_json.contains("weak_rank_ic")),
                "diagnostic_json should preserve WeakRankIc verdict: {:?}",
                detail.elites
            );
        }
        assert!(
            svc.list_mining_arena_factors(&arena_early.id.to_string(), &Default::default())
                .unwrap()
                .items
                .is_empty(),
            "mode={label} must not insert into mining_arena_factors"
        );
        assert_eq!(
            svc.get_global_factor(&late_saved.factor.id.to_string())
                .unwrap()
                .discovery_end_date
                .as_deref(),
            Some("2026-12-04"),
            "mode={label} must NOT tighten global discovery_end_date"
        );
    }
}

#[test]
fn gp_gate2_intra_batch_dedup_is_order_independent_for_mixed_and_plain_batches() {
    #[derive(Clone, Copy)]
    enum OrderMode {
        /// pos=0 passes via window_probe (appended AFTER pos=1 in gate1_passed) without rebind.
        ReverseNoRebind,
        /// pos=0 passes via window_probe and rebinds to an Arena 1 (2026-12-04) stored equivalent,
        /// appended AFTER pos=1 in gate1_passed.
        ReverseWithRebind,
        /// pos=0 passes directly, pos=1 passes via window_probe (forward pos order [0, 1]).
        Forward,
    }

    for (label, mode) in [
        ("reverse_no_rebind", OrderMode::ReverseNoRebind),
        ("reverse_with_rebind", OrderMode::ReverseWithRebind),
        ("forward", OrderMode::Forward),
    ] {
        let f = Fixture::empty();
        let svc = &f.store;
        let blobs_dir = f.dir.join("blobs");
        let arena_late = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: &format!("gp-g2-late-{label}"),
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                start_date: "2020-01-01",
                end_date: "2026-12-04",
                ..Default::default()
            })
            .unwrap();
        let arena_early = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: &format!("gp-g2-early-{label}"),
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

        let stored_toml = "[steps]\noutput = 'cs_rank(cs_rank(ts_mean(close, 20)))'";
        let probed_toml = "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'";
        let plain_toml = "[steps]\noutput = 'cs_rank(ts_mean(open, 20))'";

        let late_factor_id = if matches!(mode, OrderMode::ReverseWithRebind) {
            let stored_checked =
                qsuite_factor::compile_expr(MarketDomain::CnA, stored_toml).unwrap();
            let late_report = mock_report(&stored_checked.expr_hash, "2026-12-04");
            let saved = svc
                .arenas()
                .save_mined_factor(SaveMinedFactorCmd {
                    arena_id: arena_late.id,
                    job_id: None,
                    factor: CreateFactorCmd {
                        market: MarketDomain::CnA,
                        name: Some("gp_late_g2_equiv"),
                        description: None,
                        definition: FactorDefinition::Expr {
                            checked: &stored_checked,
                            parents: &[],
                        },
                        origin: FactorCreateOrigin::Mined {
                            source: MinedFactorSource::Gp,
                            source_model: Some("stgp"),
                            arena_id: arena_late.id,
                        },
                        on_duplicate: DuplicatePolicy::ReuseOriented,
                    },
                    eval: EvalReportPayload::CrossSectional(&late_report),
                    fingerprint: None,
                    status: MiningArenaFactorStatus::Accepted,
                    status_note: None,
                })
                .unwrap();
            Some(saved.factor.id)
        } else {
            None
        };

        let cfg = GpMineConfig {
            name: format!("gp_g2_{label}"),
            seed: GpSeedConfig {
                mode: GpSeedMode::Random,
                source: GpSeedSource::ArenaAccepted,
                seed_factor_ids: Vec::new(),
                seed_ratio: 0.0,
                building_block_prob: 0.0,
            },
            evolution: GpEvolutionConfig {
                population_size: 16,
                generations: 1,
                rng_seed: 23,
                elitism_count: 4,
                tournament_size: 2,
                // Larger than 2 so quota cannot mask intra-batch dedup failure.
                max_accepted: 4,
                ..Default::default()
            },
            window_probe: qsuite_factor_types::gate::WindowProbeConfig {
                enabled: true,
                grid: vec![5, 10, 20, 40],
                require_neighbor_support: false,
            },
            dedup_gate: qsuite_factor_types::gate::DedupGateConfig {
                max_abs_rank_corr: 0.80,
                coarse_margin: 0.01,
                ..Default::default()
            },
            ..Default::default()
        };

        struct Gate2OrderBackend {
            blobs_dir: std::path::PathBuf,
            mode: OrderMode,
            probed_toml: String,
            stored_toml: String,
            plain_toml: String,
            rebind_calls: usize,
            exact_pairs_seen: Vec<(usize, usize)>,
            seq: AtomicUsize,
        }
        impl KernelBackend for Gate2OrderBackend {
            fn execute_request(
                &mut self,
                req: ComputeRequest,
                _stop: &AtomicBool,
            ) -> Result<ComputeResponse, ProtoError> {
                match req {
                    ComputeRequest::EvalGpBatch(batch) => {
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
                                    fingerprint: None,
                                }
                            })
                            .collect();
                        Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                            meta: ContextMeta {
                                warmup_days: batch.warmup_days,
                                fp_config_hash: "gp-g2-fp".into(),
                                panel_scope: "g2_scope".into(),
                                expected_dims: (4, 4),
                            },
                            items,
                            perf: DataEnginePerf::default(),
                            batch: EvalBatchPerf::default(),
                            blobs: Vec::new(),
                        }))
                    }
                    ComputeRequest::EvalCandidates(batch) => {
                        let is_rebind = !batch.probe
                            && !batch.quality_gate.auto_flip_sign
                            && batch.items.iter().any(|i| i.expr_toml == self.stored_toml);
                        if is_rebind {
                            self.rebind_calls += 1;
                        }
                        let mut builder = BlobAttachmentBuilder::new();
                        let items = batch
                            .items
                            .into_iter()
                            .map(|item| {
                                // Only keep two elites active (key_id 0 and 1); fail others with LowCoverage
                                // so they don't trigger window_probe.
                                let (expr_toml, passed, failures) = if batch.probe {
                                    (self.probed_toml.clone(), true, Vec::new())
                                } else if is_rebind {
                                    (item.expr_toml, true, Vec::new())
                                } else {
                                    match (self.mode, item.key_id) {
                                        (
                                            OrderMode::ReverseNoRebind
                                            | OrderMode::ReverseWithRebind,
                                            0,
                                        ) => (
                                            item.expr_toml,
                                            false,
                                            vec![qsuite_worker_proto::QualityFailure::LowRankIcIr],
                                        ),
                                        (
                                            OrderMode::ReverseNoRebind
                                            | OrderMode::ReverseWithRebind,
                                            1,
                                        ) => (self.plain_toml.clone(), true, Vec::new()),
                                        (OrderMode::Forward, 0) => {
                                            (self.plain_toml.clone(), true, Vec::new())
                                        }
                                        (OrderMode::Forward, 1) => (
                                            item.expr_toml,
                                            false,
                                            vec![qsuite_worker_proto::QualityFailure::LowRankIcIr],
                                        ),
                                        _ => (
                                            item.expr_toml,
                                            false,
                                            vec![qsuite_worker_proto::QualityFailure::LowCoverage],
                                        ),
                                    }
                                };
                                let checked =
                                    qsuite_factor::compile_expr(MarketDomain::CnA, &expr_toml)
                                        .unwrap();
                                let mut report = mock_report(&checked.expr_hash, "2024-12-31");
                                report.rank_ic.mean = Some(0.05);
                                report.portfolio.fitness = Some(2.0);
                                report.portfolio.two_sided_turnover = Some(0.25);
                                let fp = passed.then(|| {
                                    mock_wire_fp("gp-g2-fp", &self.blobs_dir, &mut builder)
                                });
                                EvalCandidateResult {
                                    key_id: item.key_id,
                                    expr_toml,
                                    unflipped_toml: None,
                                    raw_rank_ic_mean: Some(0.05),
                                    evaluation: Ok(Some(CandidateEvaluation {
                                        report,
                                        verdict: QualityVerdict {
                                            passed,
                                            coverage_ratio: if passed { 0.9 } else { 0.5 },
                                            positive_period_ratio: 0.7,
                                            positive_month_ratio: None,
                                            max_single_month_pnl_share: None,
                                            max_single_period_share: 0.2,
                                            failures,
                                        },
                                        health: SignalHealthSummary {
                                            valid_days: 120,
                                            coverage_ratio: 0.9,
                                            max_tie_ratio: 0.05,
                                            rank_autocorr_1d: Some(0.5),
                                            max_pos_rank_ic: 0.05,
                                            max_pos_rank_ic_t_stat: 3.5,
                                            max_abs_rank_ic: 0.05,
                                            max_abs_rank_ic_t_stat: 3.5,
                                        },
                                        universe_avg: 100.0,
                                        fingerprint: fp,
                                    })),
                                }
                            })
                            .collect();
                        Ok(ComputeResponse::CandidatesEvaluated(EvalCandidatesOutput {
                            meta: ContextMeta {
                                warmup_days: batch.warmup_days,
                                fp_config_hash: "gp-g2-fp".into(),
                                panel_scope: "g2_scope".into(),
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
                        // Simulate real CurateScreen: for each candidate i, report high correlation
                        // against earlier candidates j < i (negative factor_ids).
                        let mut matches = Vec::with_capacity(batch.candidates.len());
                        for (i, _cand) in batch.candidates.iter().enumerate() {
                            let mut row = Vec::new();
                            if batch.include_intra_candidates {
                                for prev in &batch.candidates[..i] {
                                    row.push(CoarseMatchWire {
                                        id: prev.factor_id,
                                        approx_abs_corr: 0.985877,
                                        approx_corr: 0.985877,
                                    });
                                }
                            }
                            matches.push(row);
                        }
                        Ok(ComputeResponse::CurationScreened(
                            CurateScreenOutput::Screened {
                                comparisons: batch.candidates.len() as u64,
                                matches,
                            },
                        ))
                    }
                    ComputeRequest::ExactDedup(batch) => {
                        self.exact_pairs_seen.extend(&batch.intra_round_pairs);
                        let intra_round_corrs = batch
                            .intra_round_pairs
                            .into_iter()
                            .map(|(a, b)| (a, b, 0.985877))
                            .collect();
                        Ok(ComputeResponse::DedupCompleted(ExactDedupOutput {
                            intra_round_corrs,
                            ..Default::default()
                        }))
                    }
                    _ => Err(ProtoError::Invalid(
                        "unexpected request in Gate 2 order test",
                    )),
                }
            }
        }

        let run = svc
            .create_gp_mining_run(CreateGpMiningRunInput {
                mining_arena_id: arena_early.id,
                name: &format!("gp_g2_run_{label}"),
                config: &cfg,
                submitted_by: None,
            })
            .unwrap();
        let mut backend = Gate2OrderBackend {
            blobs_dir: blobs_dir.clone(),
            mode,
            probed_toml: probed_toml.into(),
            stored_toml: stored_toml.into(),
            plain_toml: plain_toml.into(),
            rebind_calls: 0,
            exact_pairs_seen: Vec::new(),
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
        assert_eq!(outcome, GpRunOutcome::Completed, "mode={label}");
        assert!(
            !backend.exact_pairs_seen.is_empty(),
            "mode={label} must exercise ExactDedup intra_round_pairs"
        );
        if matches!(mode, OrderMode::ReverseWithRebind) {
            assert!(
                backend.rebind_calls >= 1,
                "mode={label} must exercise stored_equivalent_expr rebind"
            );
        }
        let detail = svc
            .get_gp_mining_run_detail(run.task_id, Some(arena_early.id))
            .unwrap();
        let accepted_cnt = detail
            .elites
            .iter()
            .filter(|e| e.outcome == GpEliteOutcome::Accepted)
            .count();
        let gate2_dup_cnt = detail
            .elites
            .iter()
            .filter(|e| e.outcome == GpEliteOutcome::Gate2Dup)
            .count();
        assert_eq!(
            accepted_cnt, 1,
            "mode={label} must accept at most 1 of two 0.985877-correlated candidates: {:?}",
            detail.elites
        );
        assert_eq!(
            gate2_dup_cnt, 1,
            "mode={label} must reject the second correlated candidate as Gate2Dup: {:?}",
            detail.elites
        );
        if let Some(fid) = late_factor_id {
            assert_eq!(
                svc.get_global_factor(&fid.to_string())
                    .unwrap()
                    .discovery_end_date
                    .as_deref(),
                Some("2026-12-04"),
                "mode={label} Gate2Dup candidate must NOT tighten Arena 1 watermark"
            );
        }
    }
}
