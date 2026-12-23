use super::*;
use crate::gp::{GpCheckpointState, GpRunOutcome, execute_gp_run};
use qsuite_core::MarketDomain;
use qsuite_factor_types::gp::{
    GpEliteOutcome, GpEvolutionConfig, GpFastMetrics, GpMineConfig, GpSeedConfig, GpSeedMode,
    GpSeedSource,
};
use qsuite_worker_proto::*;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[derive(Default)]
struct GpMockTrace {
    eval_gp_calls: usize,
    eval_cand_calls: usize,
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
                self.trace.lock().unwrap().eval_cand_calls += 1;
                let mut builder = BlobAttachmentBuilder::new();
                let item_count = batch.items.len();
                let items = batch
                    .items
                    .into_iter()
                    .enumerate()
                    .map(|(idx, item)| {
                        let checked =
                            qsuite_factor::compile_expr(MarketDomain::CnA, &item.expr_toml)
                                .unwrap();
                        let passed = idx != 0 || item_count == 1;
                        let eval = CandidateEvaluation {
                            report: mock_report(&checked.expr_hash, &self.arena_end),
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
                            unflipped_toml: None,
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
                self.trace.lock().unwrap().screen_calls += 1;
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
    assert_eq!(trace.eval_cand_calls, 1);
}
